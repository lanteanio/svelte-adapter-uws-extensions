import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import { afterEach, describe, expect, it } from 'vitest';
import { CONFIRM_MEMBER_SCRIPT, FINALIZE_JOIN_SCRIPT, JOIN_SCRIPT } from '../../../src/redis/presence/lua.js';
import { evalCachedName } from '../../../src/shared/eval-cached.js';
import { createPresence } from '../../../src/redis/presence.js';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { hashFieldTtl } from '../helpers/capabilities.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { clientRoster, holdFrames } from '../../helpers/park-frame.js';
import { mockWs } from '../../helpers/mock-ws.js';

const poll = read => expect.poll(read, { timeout: 5000, interval: 10 });
const cleanups = [];

/** Hold the next call of a script before Redis runs it, or only its reply. */
function hold({ redis }, script, part) {
	const name = evalCachedName(redis, script), original = redis[name];
	const arrived = Promise.withResolvers(), resume = Promise.withResolvers();
	redis[name] = async function (...args) {
		redis[name] = original;
		const call = () => original.apply(this, args);
		const reply = part === 'reply' ? await call() : undefined;
		arrived.resolve();
		await resume.promise;
		return part === 'reply' ? reply : call();
	};
	return { arrived: arrived.promise, release: resume.resolve };
}

/** Hold the replies of the next pipeline that has a call of a script. */
function holdPipeline({ redis }, script) {
	const name = evalCachedName(redis, script), pipeline = redis.pipeline;
	const arrived = Promise.withResolvers(), resume = Promise.withResolvers();
	redis.pipeline = function (...args) {
		const pipe = pipeline.apply(this, args), call = pipe[name], exec = pipe.exec;
		let holds = false;
		pipe[name] = function (...values) { holds = true; return call.apply(this, values); };
		pipe.exec = async function (...values) {
			if (holds) redis.pipeline = pipeline;
			const replies = await exec.apply(this, values);
			if (holds) {
				arrived.resolve();
				await resume.promise;
			}
			return replies;
		};
		return pipe;
	};
	return { arrived: arrived.promise, release: resume.resolve };
}

describe.skipIf(!hashFieldTtl)('latest data of a presence member', () => {
	afterEach(async () => { for (const cleanup of cleanups.splice(0).reverse()) await cleanup(); });

	/** Servers on one Redis. `holds` selects the peer frames the last one gets late. */
	function start(count, { holds, ...options } = {}) {
		const keyPrefix = 'latest-data:' + randomUUID() + ':';
		let held;
		const servers = Array.from({ length: count }, (_, i) => {
			const client = createBackendClient({ keyPrefix });
			if (holds && i === count - 1) held = holdFrames(client, holds);
			const platform = mockPlatform();
			const tracker = createPresence(client, {
				binary: false, heartbeat: 600000, topicThrottle: 0, select: ({ id, name }) => ({ id, name }), ...options
			});
			cleanups.push(async () => {
				tracker.destroy();
				await resetBackendKeys(client);
				await client.quit();
			});
			return {
				client, redis: client.redis, tracker,
				async join(name, id = 'alice') {
					const ws = mockWs({ id, name });
					await tracker.join(ws, 'room', platform);
					return ws;
				},
				watch: () => tracker.sync(mockWs({}), 'room', platform),
				leave: ws => tracker.leave(ws, platform),
				update: (ws, fields) => tracker.update(ws, 'room', fields, platform),
				platform,
				/** The name viewers of this server see. */
				name: (id = 'alice') => clientRoster(platform.published)[id]?.name,
				/** The name this server would tell a new viewer or a heartbeat. */
				async stored(id = 'alice') {
					return JSON.parse(await client.redis.hget(client.key('presence:topic:{room}'), id))?.data.name;
				}
			};
		});
		return { servers, held };
	}

	it.each(['viewer', 'member'])('stays when an earlier join arrives later at a server with another %s', async role => {
		const { servers: [a, b, c], held } = start(3, { holds: frame => frame.payload?.data?.name === 'Old' });
		await (role === 'viewer' ? c.watch() : c.join('Bob', 'bob'));
		await a.join('Old');
		await b.join('New');
		await poll(() => c.name()).toBe('New');
		await poll(() => held.frames.length).toBe(1);
		held.releaseAll();
		c.tracker.flushDiffs();
		expect(c.name()).toBe('New');
		// A later change and a new membership still get through.
		await a.join('Newer');
		await poll(() => c.name()).toBe('Newer');
	});

	it('follows a member who left and joined again', async () => {
		const { servers: [a, b, c], held } = start(3, { holds: frame => frame.payload?.data?.name === 'Second' });
		await c.watch();
		await a.leave(await a.join('First'));
		const second = await a.join('Second');
		await b.join('Third');
		await poll(() => c.name()).toBe('Third');
		await a.leave(second);
		await poll(() => held.frames.length).toBe(1);
		held.releaseAll();
		c.tracker.flushDiffs();
		expect(c.name()).toBe('Third');
	});

	it('comes from the other server when its event overtakes the reply of a local join', async () => {
		const { servers: [a, b] } = start(2);
		await a.watch();
		const reply = hold(a, FINALIZE_JOIN_SCRIPT, 'reply');
		const joining = a.join('Old');
		await reply.arrived;
		await b.join('New');
		await poll(() => a.name()).toBe('New');
		reply.release();
		await joining;
		a.tracker.flushDiffs();
		expect(await b.stored()).toBe('New');
		expect(a.name()).toBe('New');
		expect(a.tracker._consistencyAuditor?.runOnce() ?? []).toEqual([]);
		// The server also keeps it as its own: it is what the next tab gets.
		await a.join('New');
		await b.watch();
		expect(await b.stored()).toBe('New');
		expect(a.name()).toBe('New');
	});

	it('reaches every server when a restored row lands between the steps of a join', async () => {
		const { servers: [a, b, c] } = start(3, { heartbeat: 40 });
		await c.watch();
		await a.join('Old');
		await poll(() => c.name()).toBe('Old');
		await resetBackendKeys(b.client);
		const step = hold(b, FINALIZE_JOIN_SCRIPT, 'call');
		const joining = b.join('New');
		await step.arrived;
		await poll(() => b.stored()).toBe('Old');
		step.release();
		await joining;
		expect(await b.stored()).toBe('New');
		await poll(() => [a, b, c].map(server => server.name())).toEqual(['New', 'New', 'New']);
	});

	it.each(['a restored row', 'a field change'])('goes through when Redis runs the join after %s', async cause => {
		const { servers: [a, b, c] } = start(3, { heartbeat: 40 });
		await c.watch();
		const tab = await a.join('Old');
		await poll(() => c.name()).toBe('Old');
		// The join takes its time first and reaches Redis last.
		const step = hold(b, JOIN_SCRIPT, 'call');
		const joining = b.join('New');
		await step.arrived;
		await delay(5);
		if (cause === 'a restored row') {
			await resetBackendKeys(b.client);
			await poll(() => b.stored()).toBe('Old');
		} else await a.update(tab, { color: 'red' });
		step.release();
		await joining;
		expect(await b.stored()).toBe('New');
		await poll(() => [a, b, c].map(server => server.name())).toEqual(['New', 'New', 'New']);
	});

	it('wins over the row a server takes back after Redis lost its data', async () => {
		const { servers: [a, b, c] } = start(3, { heartbeat: 40 });
		await c.watch();
		await a.join('Old');
		await resetBackendKeys(b.client);
		// Server A reads the first new identity. The second one overtakes the reply.
		await b.join('New');
		const reply = holdPipeline(a, CONFIRM_MEMBER_SCRIPT);
		await reply.arrived;
		await b.join('Newest');
		await poll(() => c.name()).toBe('Newest');
		reply.release();
		await poll(() => [a, b, c].map(server => server.name())).toEqual(['Newest', 'Newest', 'Newest']);
		expect(await b.stored()).toBe('Newest');
	});

	it('is restored after Redis lost its data when nobody replaced it', async () => {
		const { servers: [a, b] } = start(2, { heartbeat: 40 });
		await b.watch();
		await a.join('Alice');
		await resetBackendKeys(b.client);
		await poll(() => b.stored()).toBe('Alice');
		await poll(() => b.tracker.count('room')).toBe(1);
		expect(b.name()).toBe('Alice');
	});

	it('comes from a server that does not number its events until one is numbered', async () => {
		const { servers: [a, b] } = start(2);
		await b.watch();
		const tell = (event, name) => a.redis.publish(a.client.key('presence:events:room'), JSON.stringify({
			instanceId: 'other', topic: 'room', event, payload: { key: 'alice', data: { id: 'alice', name } }
		}));
		for (const [event, name] of [['join', 'Plain'], ['updated', 'Renamed']]) {
			await tell(event, name);
			await poll(() => b.name()).toBe(name);
		}
		await a.join('Numbered');
		await poll(() => b.name()).toBe('Numbered');
		await tell('updated', 'Renamed');
		await a.join('Numbered again');
		await poll(() => b.name()).toBe('Numbered again');
	});

	it('is the same everywhere after concurrent joins', async () => {
		const { servers } = start(3);
		await Promise.all(servers.map(server => server.join('Guest', 'guest')));
		for (let round = 0; round < 60; round++) {
			const joined = await Promise.all(servers.slice(0, 2 + round % 2).map((server, i) => server.join(round + '-' + i)));
			const latest = await servers[0].stored();
			await poll(() => servers.map(server => server.name())).toEqual(servers.map(() => latest));
			await Promise.all(joined.map((ws, i) => servers[i].leave(ws)));
			await poll(() => servers.map(server => server.name())).toEqual(servers.map(() => undefined));
		}
	}, 60000);
});

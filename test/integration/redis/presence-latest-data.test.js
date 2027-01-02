import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import { afterEach, describe, expect, it } from 'vitest';
import { CONFIRM_MEMBER_SCRIPT, FINALIZE_JOIN_SCRIPT, JOIN_SCRIPT, RESTORE_IDENTITY_SCRIPT, ROLLBACK_JOIN_SCRIPT, UPDATE_SCRIPT } from '../../../src/redis/presence/lua.js';
import { RESUME_MEMBERSHIP_SCRIPT } from '../../../src/redis/presence/lease.js';
import { evalCachedName } from '../../../src/shared/eval-cached.js';
import { createPresence } from '../../../src/redis/presence.js';
import { createBackendClient, isClusterBackend, loseBackendKeys, resetBackendKeys } from '../helpers/backend.js';
import { hashFieldTtl } from '../helpers/capabilities.js';
import { subscriberGap } from '../helpers/subscriber-gap.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { clientRoster, holdFrames } from '../../helpers/park-frame.js';
import { mockWs } from '../../helpers/mock-ws.js';

const poll = read => expect.poll(read, { timeout: 5000, interval: 10 });
const cleanups = [];

/** Hold the next call of a script before Redis runs it, or only its reply. */
function hold({ redis }, script, part) {
	return holdCommand(redis, evalCachedName(redis, script), part);
}

/** Hold the next event that a server publishes on its own, before Redis gets it. */
function holdEvent({ redis }) {
	return holdCommand(redis, isClusterBackend() ? evalCachedName(redis, "return redis.call('PUBLISH', ARGV[1], ARGV[2])") : 'publish');
}

function holdCommand(redis, name, part) {
	const original = redis[name];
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

/** Hold the replies of the next pipeline that has a call of a script. It is sent once `ready` resolves. */
function holdPipeline({ redis }, script, ready) {
	const name = evalCachedName(redis, script), pipeline = redis.pipeline;
	const arrived = Promise.withResolvers(), resume = Promise.withResolvers();
	redis.pipeline = function (...args) {
		const pipe = pipeline.apply(this, args), call = pipe[name], exec = pipe.exec;
		let holds = false;
		pipe[name] = function (...values) { holds = true; return call.apply(this, values); };
		pipe.exec = async function (...values) {
			if (holds) {
				redis.pipeline = pipeline;
				await ready;
			}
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

/** Join after Redis evicted only the private key, which starts a new membership. */
async function joinAnew(server, name) {
	const { redis, client } = server, script = evalCachedName(redis, JOIN_SCRIPT), join = redis[script];
	redis[script] = function (...args) {
		redis[script] = join;
		redis.unlink(client.key('presence:pending:{room}')).catch(() => {});
		return join.apply(this, args);
	};
	const tab = await server.join(name);
	expect(await server.stored()).toBe(name);
	return tab;
}

describe.skipIf(!hashFieldTtl)('latest data of a presence member', () => {
	afterEach(async () => { for (const cleanup of cleanups.splice(0).reverse()) await cleanup(); });

	/** Servers on one Redis. `holds` selects the peer frames the last one gets late. */
	function start(count, { holds, gap, ...options } = {}) {
		const keyPrefix = 'latest-data:' + randomUUID() + ':';
		const gaps = [];
		let held;
		const servers = Array.from({ length: count }, (_, i) => {
			const client = createBackendClient({ keyPrefix });
			if (holds && i === count - 1) held = holdFrames(client, holds);
			if (gap) gaps.push(subscriberGap(client));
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
				async watch() {
					const ws = mockWs({});
					this.close = () => tracker.leave(ws, platform);
					await tracker.sync(ws, 'room', platform);
				},
				leave: ws => tracker.leave(ws, platform),
				update: (ws, fields) => tracker.update(ws, 'room', fields, platform),
				platform,
				/** The name viewers of this server see. */
				name: (id = 'alice') => clientRoster(platform.published)[id]?.name,
				/** What the next heartbeat of this server says of a member. */
				async beat(id = 'alice') {
					platform.reset();
					const next = () => platform.published.find(frame => frame.event === 'heartbeat' && frame.data[id])?.data[id];
					await poll(next).toBeDefined();
					return next();
				},
				/** The name this server would tell a new viewer or a heartbeat. */
				async stored(id = 'alice') {
					return JSON.parse(await client.redis.hget(client.key('presence:topic:{room}'), id))?.data.name;
				}
			};
		});
		return { servers, held, gaps };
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
		await loseBackendKeys(b.client);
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
			await loseBackendKeys(b.client);
			await poll(() => b.stored()).toBe('Old');
		} else await a.update(tab, { color: 'red' });
		step.release();
		await joining;
		expect(await b.stored()).toBe('New');
		await poll(() => [a, b, c].map(server => server.name())).toEqual(['New', 'New', 'New']);
	});

	it('reaches a server whose own rows are all there when Redis lost only the private one', async () => {
		const { servers: [a, b, c] } = start(3, { heartbeat: 40 });
		await c.watch();
		const old = await a.join('Old');
		await poll(() => c.name()).toBe('Old');
		const tab = await joinAnew(b, 'New');
		await poll(() => [a, b, c].map(server => server.name())).toEqual(['New', 'New', 'New']);
		// Both tabs belong to it now.
		await a.leave(old);
		expect(await c.tracker.list('room')).toEqual([{ id: 'alice', name: 'New' }]);
		await b.leave(tab);
		await poll(() => c.name()).toBeUndefined();
	});

	describe('reaches a server that asks Redis about a new membership', () => {
		/** Server A, a tab of it in the old membership, and the events it has heard. */
		async function outdated(count) {
			const heard = [];
			const { servers } = start(count, { heartbeat: 40, holds: frame => { if (frame.event !== 'heartbeat') heard.push(frame.payload); } });
			const a = servers.pop();
			await servers.at(-1).watch();
			const tab = await a.join('Old');
			await poll(() => servers.at(-1).name()).toBe('Old');
			return { a, servers, tab, hears: test => poll(() => heard.some(test)).toBe(true) };
		}
		/** Let three heartbeats of a server end. */
		async function beats(server) { for (let i = 0; i < 3; i++) await server.beat(); }

		it.each(['before', 'after'])('when the next one begins %s the answer', async when => {
			const { a, servers: [b, c, d], hears } = await outdated(4);
			const reply = holdPipeline(a, CONFIRM_MEMBER_SCRIPT);
			await joinAnew(b, 'Middle');
			await reply.arrived;
			if (when === 'after') reply.release();
			await joinAnew(c, 'New');
			await hears(payload => payload.data?.name === 'New');
			await beats(a);
			reply.release();
			await poll(() => [a, b, c, d].map(server => server.name())).toEqual(['New', 'New', 'New', 'New']);
			expect((await a.beat()).name).toBe('New');
		});

		it('when a field of it changes before the answer', async () => {
			const { a, servers: [b, c], hears } = await outdated(3);
			const reply = holdPipeline(a, CONFIRM_MEMBER_SCRIPT);
			const tab = await joinAnew(b, 'New');
			await reply.arrived;
			await b.update(tab, { color: 'red' });
			await hears(payload => payload.durable?.color === 'red');
			await beats(a);
			reply.release();
			await poll(() => [a, c].map(server => clientRoster(server.platform.published).alice)).toEqual(Array(2).fill({ id: 'alice', name: 'New', color: 'red' }));
			expect((await a.beat()).color).toBe('red');
		});

		it('when the answer is lost', async () => {
			const { a, servers: [b, c], hears } = await outdated(3);
			const { redis } = a, script = evalCachedName(redis, CONFIRM_MEMBER_SCRIPT), { pipeline } = redis;
			let asked = 0;
			redis.pipeline = function (...args) {
				const pipe = pipeline.apply(this, args), confirm = pipe[script], { exec } = pipe;
				let lost = false;
				pipe[script] = function (...values) { lost = ++asked === 1; return confirm.apply(this, values); };
				pipe.exec = async function (...values) {
					const replies = await exec.apply(this, values);
					return lost ? replies.map(() => [new Error('Connection is closed.'), null]) : replies;
				};
				return pipe;
			};
			await joinAnew(b, 'New');
			await hears(payload => payload.data?.name === 'New');
			await poll(() => asked).toBeGreaterThan(0);
			await poll(() => [a, b, c].map(server => server.name())).toEqual(['New', 'New', 'New']);
			// One answer is enough.
			await beats(a);
			expect(asked).toBe(2);
		});
	});

	it.each(['before', 'after'])('reaches a server whose own second tab gets its answer %s the one about the new membership', async when => {
		const { servers: [b, c, a] } = start(3, { heartbeat: 40 });
		await c.watch();
		await a.join('Old');
		await poll(() => c.name()).toBe('Old');
		// Redis runs the second join first.
		const joined = hold(a, FINALIZE_JOIN_SCRIPT, 'reply'), joining = a.join('Second');
		await joined.arrived;
		const reply = holdPipeline(a, CONFIRM_MEMBER_SCRIPT);
		await joinAnew(b, 'New');
		await reply.arrived;
		if (when === 'after') {
			reply.release();
			await poll(() => a.name()).toBe('New');
		}
		joined.release();
		await joining;
		reply.release();
		await poll(async () => (await a.beat()).name).toBe('New');
		expect(await a.stored()).toBe('New');
		expect(c.name()).toBe('New');
	});

	it('takes a field change that finds the row lost again while the server asks about the first loss', async () => {
		const { servers: [a, b] } = start(2, { heartbeat: 40 });
		await b.join('Alice');
		const tab = await a.join('Alice'), lose = () => a.redis.unlink(a.client.key('presence:pending:{room}'));
		const reply = holdPipeline(a, CONFIRM_MEMBER_SCRIPT), written = Promise.withResolvers();
		// The other server would write the row back as well.
		holdPipeline(b, CONFIRM_MEMBER_SCRIPT, written.promise).release();
		await lose();
		await reply.arrived;
		await lose();
		const writes = [], script = evalCachedName(a.redis, UPDATE_SCRIPT), write = a.redis[script];
		a.redis[script] = async function (...args) {
			const result = await write.apply(this, args);
			writes.push(result);
			return result;
		};
		const updating = a.update(tab, { color: 'red' });
		await poll(() => writes.length).toBe(1);
		reply.release();
		await updating;
		written.resolve();
		expect(writes.at(-1)).toBeGreaterThan(0);
		await poll(async () => (await b.beat()).color).toBe('red');
	});

	it('stays when the event of an earlier membership arrives at a server with a tab', async () => {
		const { servers: [b, a], held } = start(2, { heartbeat: 40, holds: frame => frame.payload?.data?.name === 'First' });
		await a.watch();
		await b.leave(await b.join('First'));
		await a.join('Second');
		await poll(() => held.frames.length).toBe(2); // the join and the leave
		const row = () => a.redis.hget(a.client.key('presence:pending:{room}'), 'alice'), before = await row();
		held.releaseAll();
		await a.beat();
		await a.beat();
		expect(await a.stored()).toBe('Second');
		expect((await a.tracker.list('room')).map(member => member.name)).toEqual(['Second']);
		expect(await row()).toBe(before);
	});

	it('wins over the row a server takes back after Redis lost its data', async () => {
		const { servers: [a, b, c] } = start(3, { heartbeat: 40 });
		await c.watch();
		await a.join('Old');
		// Server A reads the first new identity. The second one overtakes the reply.
		const written = Promise.withResolvers();
		const reply = holdPipeline(a, CONFIRM_MEMBER_SCRIPT, written.promise);
		await loseBackendKeys(b.client);
		await b.join('New');
		written.resolve();
		await reply.arrived;
		await b.join('Newest');
		await poll(() => c.name()).toBe('Newest');
		reply.release();
		await poll(() => [a, b, c].map(server => server.name())).toEqual(['Newest', 'Newest', 'Newest']);
		expect(await b.stored()).toBe('Newest');
	});

	it.each(['the server that wrote it last', 'the server that hears it too late'])('replaces the older row that was written back first, by %s', async by => {
		const { servers: [b, c, a], held } = start(3, { heartbeat: 40, holds: frame => frame.event === 'updated' && frame.payload.data.name === 'New' });
		await c.watch();
		await a.join('Old');
		const tab = await b.join('New');
		await poll(() => c.name()).toBe('New');
		await poll(() => held.frames.length).toBe(1);
		// Server A has the old name until the held event arrives.
		const wiped = Promise.withResolvers(), written = Promise.withResolvers();
		const restoring = by === 'the server that wrote it last' && holdPipeline(b, CONFIRM_MEMBER_SCRIPT, written.promise);
		const reply = holdPipeline(a, CONFIRM_MEMBER_SCRIPT, wiped.promise);
		if (!restoring) await b.leave(tab);
		await loseBackendKeys(b.client);
		wiped.resolve();
		await reply.arrived;
		expect(await b.stored()).toBe('Old');
		held.releaseAll();
		reply.release();
		written.resolve();
		if (restoring) {
			await restoring.arrived;
			restoring.release();
		}
		await poll(() => b.stored()).toBe('New');
		await poll(() => [a, b, c].map(server => server.name())).toEqual(['New', 'New', 'New']);
	});

	it('reaches a server that learns the number of a later join from its heartbeat first', async () => {
		const { servers: [b, a], held } = start(2, { heartbeat: 40, holds: frame => frame.payload?.data?.name === 'New' });
		await a.watch();
		await b.watch();
		await b.join('Old');
		await a.join('Old');
		// Only this membership is gone, and the row holds the later identity.
		await b.join('New');
		const reply = holdPipeline(a, CONFIRM_MEMBER_SCRIPT);
		await a.redis.del(a.client.key('presence:user:{room}:alice'));
		await reply.arrived;
		reply.release();
		await poll(() => a.redis.hlen(a.client.key('presence:user:{room}:alice'))).toBe(2);
		await poll(() => held.frames.length).toBe(1);
		held.releaseAll();
		await poll(() => [a, b].map(server => server.name())).toEqual(['New', 'New']);
	});

	it('is restored after Redis lost its data when nobody replaced it', async () => {
		const { servers: [a, b] } = start(2, { heartbeat: 40 });
		await b.watch();
		await a.join('Alice');
		const number = async () => JSON.parse(await b.redis.hget(b.client.key('presence:pending:{room}'), 'alice'))?.revision;
		const before = await number();
		await loseBackendKeys(b.client);
		await poll(() => b.stored()).toBe('Alice');
		// Not a new write, or it could pass for a later one.
		expect(await number()).toBe(before);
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

	it('reaches every server when the old data is written back over a change that Redis ran in between', async () => {
		const { servers: [a, b, c, d] } = start(4);
		await d.watch();
		await a.join('Old');
		const renaming = hold(b, FINALIZE_JOIN_SCRIPT, 'call'), returning = hold(c, FINALIZE_JOIN_SCRIPT, 'call');
		const first = b.join('New');
		await renaming.arrived;
		const second = c.join('Old');
		await returning.arrived;
		renaming.release();
		await first;
		await poll(() => d.name()).toBe('New');
		returning.release();
		await second;
		expect(await a.stored()).toBe('Old');
		await poll(() => [a, b, c, d].map(server => server.name())).toEqual(['Old', 'Old', 'Old', 'Old']);
	});

	describe('wins after Redis lost writes', () => {
		it('all of them, while two servers know different numbers', async () => {
			const { servers: [a, b, c, d] } = start(4, { heartbeat: 40 });
			await d.watch();
			await a.join('Old');
			// Every return of this tab raises the number, and only its server knows.
			for (let i = 0; i < 5; i++) await b.leave(await b.join('Old'));
			await b.join('Old');
			await loseBackendKeys(a.client);
			// One of them writes the row back, and the other finds it complete.
			await poll(() => a.stored()).toBe('Old');
			await delay(100);
			await c.join('New');
			await poll(() => [a, b, c, d].map(server => server.name())).toEqual(['New', 'New', 'New', 'New']);
		});

		it('all of them, on the server that wrote last', async () => {
			const { servers: [a, b, c] } = start(3);
			await c.watch();
			for (const name of ['One', 'Two', 'Three']) await a.join(name);
			await poll(() => c.name()).toBe('Three');
			await loseBackendKeys(a.client);
			await b.join('Three');
			await a.join('New');
			await poll(() => [a, b, c].map(server => server.name())).toEqual(['New', 'New', 'New']);
			expect(await a.stored()).toBe('New');
		});

		it.each([1, 2])('the last ones, in a failover (%s)', async lost => {
			const { servers: [a, b, c, d] } = start(4);
			await d.watch();
			await a.join('First');
			const { redis, client } = a;
			const keys = ['topic:{room}', 'pending:{room}', 'user:{room}:alice'].map(key => client.key('presence:' + key));
			const saved = await Promise.all(keys.map(key => redis.hgetall(key)));
			for (let i = 0; i < lost; i++) await b.join('Lost ' + i);
			await poll(() => [a, d].map(server => server.name())).toEqual(Array(2).fill('Lost ' + (lost - 1)));
			for (let i = 0; i < keys.length; i++) {
				await redis.del(keys[i]);
				await redis.hset(keys[i], saved[i]);
				await redis.hpexpire(keys[i], 90000, 'FIELDS', Object.keys(saved[i]).length, ...Object.keys(saved[i]));
			}
			await c.join('Third');
			await poll(() => [a, b, c, d].map(server => server.name())).toEqual(['Third', 'Third', 'Third', 'Third']);
			expect(await a.stored()).toBe('Third');
			// Durable fields are numbered the same way.
			await c.update(await c.join('Third'), { color: 'red' });
			for (const server of [a, b, d]) await poll(() => clientRoster(server.platform.published).alice.color).toBe('red');
			await b.join('Third');
			expect(b.tracker._consistencyAuditor?.runOnce() ?? []).toEqual([]);
		});
	});

	it.each(['name', 'field'])('stays when another tab reads the row before a changed %s and joins after it', async change => {
		const { servers: [a, b, c] } = start(3, { heartbeat: 40 });
		await c.watch();
		const tab = await a.join('Old');
		await a.update(tab, { color: 'red' });
		const other = await b.join('Old');
		const { hgetall } = a.redis, arrived = Promise.withResolvers(), resume = Promise.withResolvers();
		a.redis.hgetall = async function (...args) {
			const rows = await hgetall.apply(this, args);
			arrived.resolve();
			await resume.promise;
			return rows;
		};
		const joining = a.join('Old');
		await arrived.promise;
		a.redis.hgetall = hgetall;
		const now = change === 'name' ? { id: 'alice', name: 'New', color: 'red' } : { id: 'alice', name: 'Old', color: 'blue' };
		if (change === 'name') await b.join('New'); else await b.update(other, { color: 'blue' });
		await poll(() => clientRoster(a.platform.published).alice).toEqual(now);
		resume.resolve();
		await joining;
		expect(await a.beat()).toEqual(now);
		const own = await a.join('Late', 'late');
		for (const server of [a, c]) {
			await poll(() => { server.tracker.flushDiffs(); return clientRoster(server.platform.published).alice; }).toEqual(now);
		}
		expect(a.platform.sent.findLast(f => f.ws === own && f.event === 'state').data.alice).toEqual(now);
		expect(a.tracker._consistencyAuditor?.runOnce() ?? []).toEqual([]);
	});

	it('replaces what a server kept of a member through a gap of its subscription', async () => {
		const { servers: [a, b, c], gaps } = start(3, { gap: true, heartbeat: 40 });
		await c.watch();
		await a.join('Old');
		await poll(() => c.name()).toBe('Old');
		await gaps[0].reconnect(async () => { await b.join('New'); });
		await poll(() => a.name()).toBe('New');
		// Its own heartbeats name the member as well.
		await delay(150);
		expect([a, b, c].map(server => server.name())).toEqual(['New', 'New', 'New']);
	});

	it.each(['the other server', 'this server'])('takes a field change of %s when the new membership began in a gap', async side => {
		const { servers: [a, b, c], gaps } = start(3, { gap: true, heartbeat: 40 });
		await c.watch();
		const old = await a.join('Old');
		await poll(() => c.name()).toBe('Old');
		let tab;
		await gaps[0].reconnect(async () => { tab = await joinAnew(b, 'New'); });
		await poll(() => a.name()).toBe('New');
		if (side === 'this server') await a.update(old, { color: 'red' });
		else await b.update(tab, { color: 'red' });
		for (const server of [a, b]) await poll(async () => (await server.beat()).color).toBe('red');
		await poll(() => clientRoster(c.platform.published).alice.color).toBe('red');
	});

	it('follows Redis after a gap when other changes kept the first reads from ending', async () => {
		const { servers: [a, b], gaps } = start(2, { gap: true, heartbeat: 40 });
		await a.join('Alice');
		const tab = await b.join('Alice'), { redis } = a;
		let changes = 0, reads = 0;
		const heard = n => poll(() => clientRoster(a.platform.published).alice?.n).toBe(n);
		for (const name of ['hgetall', 'hmget']) {
			const read = redis[name];
			redis[name] = async function (...args) {
				const rows = await read.apply(this, args);
				// Two attempts, each with one read of the roster and three of the changed rows.
				if (++reads > 8) return rows;
				await b.update(tab, { n: ++changes });
				await a.tracker.flushDiffs();
				await heard(changes);
				return rows;
			};
		}
		await gaps[0].reconnect(async () => { await b.update(tab, { color: 'red' }); });
		await poll(async () => (await a.beat()).color).toBe('red');
		expect(changes).toBe(8);
	});

	it.each(['another server keeps the member', 'its hold outlives them'])('goes back to the name of an earlier tab when both tabs close at once and %s', async keeper => {
		const held = keeper === 'its hold outlives them';
		const { servers: [a, b, c] } = start(3, held ? { grace: 60000, heartbeat: 40 } : {});
		for (const server of [a, b, c]) await server.watch();
		if (!held) await b.join('Old');
		const first = await a.join('Old'), second = await a.join('New');
		await poll(() => [a, b, c].map(server => server.name())).toEqual(['New', 'New', 'New']);
		const reply = hold(a, RESTORE_IDENTITY_SCRIPT, 'reply');
		const close = ws => held ? a.tracker.hooks.close(ws, { platform: a.platform, code: 1006 }) : a.leave(ws);
		const closing = [close(second), close(first)];
		await reply.arrived;
		reply.release();
		await Promise.all(closing);
		expect(await a.stored()).toBe('Old');
		await poll(() => [a, b, c].map(server => server.name())).toEqual(['Old', 'Old', 'Old']);
		if (held) expect(await a.beat()).toEqual({ id: 'alice', name: 'Old' });
	});

	it('reaches a server whose own join of the user is overtaken while its roster recovers', async () => {
		const { servers: [b, a], gaps, held } = start(2, { gap: true, holds: frame => frame.payload?.data?.name === 'New' });
		await a.watch();
		await b.join('Old');
		await poll(() => a.name()).toBe('Old');
		const step = hold(a, FINALIZE_JOIN_SCRIPT, 'call');
		const { hgetall } = a.redis, read = Promise.withResolvers(), resume = Promise.withResolvers();
		let joining;
		await gaps[1].reconnect(async () => {
			joining = a.join('Old');
			await step.arrived;
			a.redis.hgetall = async function (...args) {
				const rows = await hgetall.apply(this, args);
				read.resolve();
				await resume.promise;
				return rows;
			};
		});
		await read.promise;
		a.redis.hgetall = hgetall;
		await b.join('New');
		await poll(() => held.frames.length).toBe(1);
		step.release();
		await joining;
		held.releaseAll();
		resume.resolve();
		await poll(() => a.platform.published.findLast(frame => frame.event === 'state')?.data.alice?.name).toBe('New');
	});

	it('keeps the field another server changes while a join of the same user waits for its answer', async () => {
		const { servers: [a, b, c] } = start(3, { heartbeat: 40 });
		for (const server of [a, c]) await server.watch();
		const tab = await b.join('Alice');
		await b.update(tab, { color: 'red' });
		const reply = hold(a, FINALIZE_JOIN_SCRIPT, 'reply');
		const joining = a.join('Alice');
		await reply.arrived;
		await b.update(tab, { color: 'blue' });
		const seen = server => clientRoster(server.platform.published).alice?.color;
		await poll(() => [a, c].map(seen)).toEqual(['blue', 'blue']);
		reply.release();
		await joining;
		expect(await a.beat()).toEqual({ id: 'alice', name: 'Alice', color: 'blue' });
	});

	it('replaces the older field value that was written back first', async () => {
		const { servers: [b, c, a], held } = start(3, { heartbeat: 40, holds: frame => frame.event === 'fields' && frame.payload.durable.color === 'blue' });
		await c.watch();
		const tab = await b.join('Alice');
		await a.join('Alice');
		await b.update(tab, { color: 'red' });
		await poll(() => clientRoster(c.platform.published).alice.color).toBe('red');
		await b.update(tab, { color: 'blue' });
		await poll(() => held.frames.length).toBe(1);
		const wiped = Promise.withResolvers(), written = Promise.withResolvers();
		const restoring = holdPipeline(b, CONFIRM_MEMBER_SCRIPT, written.promise), reply = holdPipeline(a, CONFIRM_MEMBER_SCRIPT, wiped.promise);
		await loseBackendKeys(b.client);
		wiped.resolve();
		await reply.arrived;
		held.releaseAll();
		reply.release();
		written.resolve();
		await restoring.arrived;
		restoring.release();
		await poll(async () => (await c.tracker.list('room'))[0]).toEqual({ id: 'alice', name: 'Alice', color: 'blue' });
	});

	it('follows Redis when a tab closes before its join is answered and another tab of the server stays', async () => {
		const { servers: [a, b, c] } = start(3);
		for (const server of [a, c]) await server.watch();
		await b.join('Alice');
		const reply = hold(a, FINALIZE_JOIN_SCRIPT, 'reply');
		const stays = a.join('One');
		await reply.arrived;
		const second = hold(a, FINALIZE_JOIN_SCRIPT, 'reply');
		const closed = mockWs({ id: 'alice', name: 'Two' });
		const joining = a.tracker.join(closed, 'room', a.platform);
		await second.arrived;
		await a.leave(closed);
		const rollback = hold(a, ROLLBACK_JOIN_SCRIPT, 'reply');
		second.release();
		await rollback.arrived;
		reply.release();
		await stays;
		rollback.release();
		await expect(joining).rejects.toMatchObject({ code: 'WS_CLOSED' });
		const stored = await a.stored();
		await poll(() => [a, b, c].map(server => server.name())).toEqual([stored, stored, stored]);
	});

	it('follows Redis when a join is given up on a server whose subscription was interrupted before', async () => {
		const { servers: [a, b, c], gaps } = start(3, { gap: true });
		for (const server of [a, c]) await server.watch();
		await b.join('Alice');
		await a.join('One');
		await gaps[0].reconnect(async () => {});
		await poll(() => a.platform.published.some(frame => frame.event === 'state')).toBe(true);
		const reply = hold(a, FINALIZE_JOIN_SCRIPT, 'reply');
		const closed = mockWs({ id: 'alice', name: 'Two' });
		const joining = a.tracker.join(closed, 'room', a.platform);
		await reply.arrived;
		await a.leave(closed);
		reply.release();
		await expect(joining).rejects.toMatchObject({ code: 'WS_CLOSED' });
		expect(await a.stored()).toBe('Two');
		await poll(() => [a, b, c].map(server => server.name())).toEqual(['Two', 'Two', 'Two']);
	});

	it('reaches the viewers of a server that takes it over from a join that was given up', async () => {
		const { servers: [b, a], held, gaps } = start(2, { gap: true, holds: frame => frame.payload?.data?.name === 'New' });
		await a.watch();
		await a.join('Old');
		await gaps[1].reconnect(async () => {});
		await b.join('New');
		await poll(() => held.frames.length).toBe(1);
		const read = holdCommand(a.redis, 'hgetall', 'reply');
		const closed = mockWs({ id: 'alice', name: 'Other' });
		const joining = a.tracker.join(closed, 'room', a.platform);
		await read.arrived;
		await a.leave(closed);
		read.release();
		await expect(joining).rejects.toMatchObject({ code: 'WS_CLOSED' });
		expect(await b.stored()).toBe('New');
		held.releaseAll();
		await poll(() => [a, b].map(server => server.name())).toEqual(['New', 'New']);
	});

	it('comes from the row that refused a join, not from an older roster read', async () => {
		const { servers: [a, b, c] } = start(3);
		for (const server of [a, c]) await server.watch();
		await a.join('Bob', 'bob');
		const read = holdCommand(a.redis, 'hgetall', 'reply');
		const watching = a.watch();
		await read.arrived;
		// The join reads its clock first and reaches Redis after the other one.
		const write = hold(a, JOIN_SCRIPT, 'call');
		const joining = a.join('Old');
		await write.arrived;
		await delay(5);
		await b.join('New');
		write.release();
		await poll(() => a.redis.hlen(a.client.key('presence:user:{room}:alice'))).toBe(2);
		await delay(50);
		read.release();
		const [, tab] = await Promise.all([watching, joining]);
		a.tracker.flushDiffs();
		// The new tab, and with it every heartbeat of this server.
		expect(a.platform.sent.find(frame => frame.ws === tab && frame.event === 'state').data.alice.name).toBe('New');
		expect(await b.stored()).toBe('New');
		await poll(() => [a, b, c].map(server => server.name())).toEqual(['New', 'New', 'New']);
		expect(await a.tracker.list('room')).toContainEqual({ id: 'alice', name: 'New' });
	});

	it('is not shown once the member is gone', async () => {
		const { servers: [a, b] } = start(2, { transient: ['typing'] });
		const alice = await a.join('Alice');
		const announcing = holdEvent(a);
		const updating = a.update(alice, { typing: true });
		await announcing.arrived;
		await a.leave(alice);
		await b.watch();
		announcing.release();
		await updating;
		// This server hears later events, so the late one has passed.
		await a.join('Carol', 'carol');
		await poll(() => b.name('carol')).toBe('Carol');
		expect(JSON.stringify(b.platform.published)).not.toContain('typing');
	});

	it.each(['an erasure', 'a closed tab', 'a lost connection'])('ends right on every server when %s stops a join that Redis has announced already', async cause => {
		const { servers: [a, b, c] } = start(3, { grace: 60000 });
		for (const server of [a, b]) await server.watch();
		if (cause === 'a lost connection') {
			const name = evalCachedName(a.redis, RESUME_MEMBERSHIP_SCRIPT), run = a.redis[name];
			a.redis[name] = async () => { a.redis[name] = run; throw new Error('connection lost'); };
		}
		const step = hold(a, RESUME_MEMBERSHIP_SCRIPT, 'call');
		const ws = mockWs({ id: 'alice', name: 'Alice' });
		const joining = a.tracker.join(ws, 'room', a.platform).then(() => 'joined', () => 'failed');
		await step.arrived;
		await poll(() => b.name()).toBe('Alice');
		if (cause === 'an erasure') await c.tracker.purgeUser(null, 'alice');
		else if (cause === 'a closed tab') await a.tracker.hooks.close(ws, { platform: a.platform, code: 1006 });
		step.release();
		const back = cause === 'an erasure';
		expect(await joining).toBe(back ? 'joined' : 'failed');
		await poll(() => [a, b].map(server => server.name())).toEqual(Array(2).fill(back ? 'Alice' : undefined));
		expect(await c.tracker.list('room')).toEqual(back ? [{ id: 'alice', name: 'Alice' }] : []);
	});

	it.each(['typing', 'color'])('reaches the other servers after Redis lost its data, before the next heartbeat (%s)', async name => {
		const { servers: [a, b] } = start(2, { transient: ['typing'] });
		await b.watch();
		const alice = await a.join('Alice');
		await poll(() => b.name()).toBe('Alice');
		await loseBackendKeys(a.client);
		await a.join('Bob', 'bob');
		const seen = () => clientRoster(b.platform.published).alice;
		// The second change waits for the same rows and keeps its place.
		await Promise.all([a.update(alice, { [name]: 'first' }), a.update(alice, { [name]: 'second' })]);
		await poll(() => seen()[name]).toBe('second');
		// Only a stored change writes the row back.
		const users = await a.tracker.list('room');
		expect(users.sort((x, y) => x.id < y.id ? -1 : 1)).toEqual([...(name === 'color' ? [{ id: 'alice', name: 'Alice', color: 'second' }] : []), { id: 'bob', name: 'Bob' }]);
	});

	it.each(['a room opened since', 'a room open before', 'a missed erasure'])('is not shown for an erased member whose server missed the erasure, by a server with %s', async role => {
		const { servers: [b, c, a], gaps } = start(3, { gap: true, transient: ['typing'] });
		if (role !== 'a room opened since') await c.watch();
		const alice = await a.join('Alice');
		await b.join('Bob', 'bob');
		if (role !== 'a room opened since') await poll(() => c.name()).toBe('Alice');
		if (role === 'a room open before') await c.close();
		c.platform.reset();
		const announcing = holdEvent(a);
		const updating = a.update(alice, { typing: true });
		await announcing.arrived;
		await gaps[2].reconnect(async () => {
			const erase = () => b.tracker.purgeUser(null, 'alice');
			if (role === 'a missed erasure') await gaps[1].reconnect(erase);
			else {
				await erase();
				await c.watch();
			}
			announcing.release();
			await updating;
		});
		await b.join('Carol', 'carol');
		await poll(() => c.name('carol')).toBe('Carol');
		expect(JSON.stringify(c.platform.published)).not.toContain('typing');
	});

	it('has the field value Redis holds when two servers change it at once', async () => {
		const { servers: [a, b, c] } = start(3);
		for (const server of [a, c]) await server.watch();
		const one = await a.join('Alice'), two = await b.join('Alice');
		const write = hold(a, UPDATE_SCRIPT, 'call');
		const updating = a.update(one, { color: 'red' });
		await write.arrived;
		await b.update(two, { color: 'blue' });
		const seen = server => clientRoster(server.platform.published).alice?.color;
		await poll(() => [a, c].map(seen)).toEqual(['blue', 'blue']);
		write.release();
		await updating;
		await poll(() => [a, c].map(seen)).toEqual(['red', 'red']);
	});

	it('shows a viewer the field value Redis holds, in 200 rounds of two servers changing it', async () => {
		const { servers: [a, b, c] } = start(3);
		await c.watch();
		const one = await a.join('Alice'), two = await b.join('Alice');
		let wrong = 0;
		for (let round = 0; round < 200; round++) {
			await Promise.all([a.update(one, { step: 'a' + round }), b.update(two, { step: 'b' + round })]);
			await a.update(one, { round });
			await poll(() => clientRoster(c.platform.published).alice?.round).toBe(round);
			const [{ step }] = await b.tracker.list('room');
			if (clientRoster(c.platform.published).alice.step !== step) wrong++;
			c.platform.reset();
			c.platform.published.push({ event: 'heartbeat', data: { alice: { id: 'alice' } } });
		}
		expect(wrong).toBe(0);
	});

	it('is gone everywhere when the tab that took a held member back closes before Redis answers', async () => {
		const { servers: [a, b] } = start(2, { grace: 60000, heartbeat: 40 });
		for (const server of [a, b]) await server.watch();
		const close = ws => a.tracker.hooks.close(ws, { platform: a.platform, code: 1006 });
		await close(await a.join('Alice'));
		expect(await a.beat()).toBeDefined();
		const reply = hold(a, RESUME_MEMBERSHIP_SCRIPT, 'reply');
		const second = mockWs({ id: 'alice', name: 'Alice' });
		const joining = a.tracker.join(second, 'room', a.platform);
		await reply.arrived;
		const closing = close(second);
		reply.release();
		await expect(joining).rejects.toMatchObject({ code: 'WS_CLOSED' });
		await closing;
		expect(await a.tracker.list('room')).toEqual([]);
		await poll(() => [a, b].map(server => server.name())).toEqual([undefined, undefined]);
	});

	describe('with a field change whose tab closes before Redis answers', () => {
		it.each([true, false])('has the stored field, and the other changes end with the tab (user still on another server: %s)', async stays => {
			const { servers: [a, b, c] } = start(3, { transient: ['typing'] });
			for (const server of [a, c]) await server.watch();
			if (stays) await b.join('Alice');
			const tab = await a.join('Alice');
			await poll(() => c.name()).toBe('Alice');
			const reply = hold(a, UPDATE_SCRIPT, 'reply');
			const updating = a.update(tab, { color: 'red', typing: true });
			await reply.arrived;
			await a.leave(tab);
			reply.release();
			await updating;
			// Behind the changes, on the same way to both.
			await b.join('Bob', 'bob');
			for (const server of [a, c]) await poll(() => server.name('bob')).toBe('Bob');
			expect(clientRoster(c.platform.published).alice).toEqual(stays ? { id: 'alice', name: 'Alice', color: 'red' } : undefined);
		});

		it('shows it nowhere when the member was erased meanwhile and the event comes late', async () => {
			const { servers: [a, b, c], held } = start(3, { holds: frame => frame.event === 'fields' });
			for (const server of [b, c]) await server.watch();
			const tab = await a.join('Alice');
			await a.watch();
			await poll(() => c.name()).toBe('Alice');
			const reply = hold(a, UPDATE_SCRIPT, 'reply');
			const updating = a.update(tab, { note: 'private' });
			await reply.arrived;
			expect(await b.tracker.purgeUser(null, 'alice')).toBe(1);
			await poll(() => [a, c].map(server => server.name())).toEqual([undefined, undefined]);
			reply.release();
			await updating;
			// It was sent in the step that stored it, before the erasure.
			await poll(() => held.frames.length).toBe(1);
			held.releaseAll();
			await a.join('Bob', 'bob');
			await poll(() => c.name('bob')).toBe('Bob');
			expect(JSON.stringify(c.platform.published)).not.toContain('private');
		});
	});

	it('is the same everywhere after concurrent joins', async () => {
		const { servers } = start(3);
		await Promise.all(servers.map(server => server.join('Guest', 'guest')));
		for (let round = 0; round < 200; round++) {
			// In every second round the data in place comes back with the new.
			const back = round % 2 === 0;
			const present = back ? [[servers[2], await servers[2].join('Old')]] : [];
			const joined = await Promise.all(servers.slice(0, back ? 2 : 3).map((server, i) => server.join(back && i ? 'Old' : round + '-' + i)));
			const latest = await servers[0].stored();
			await poll(() => servers.map(server => server.name())).toEqual(servers.map(() => latest));
			await Promise.all([...joined.map((ws, i) => servers[i].leave(ws)), ...present.map(([server, ws]) => server.leave(ws))]);
			await poll(() => servers.map(server => server.name())).toEqual(servers.map(() => undefined));
		}
	}, 60000);
});

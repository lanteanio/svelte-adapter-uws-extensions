import { afterEach, beforeEach, expect, it as test } from 'vitest';
import { createConnectionRegistry } from '../../../src/redis/registry.js';
import { createCircuitBreaker } from '../../../src/shared/breaker.js';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { serveRegistry } from '../helpers/registry-native.js';
import { nativeTestServer } from '../helpers/capabilities.js';
import { subscriberGap } from '../helpers/subscriber-gap.js';
import { parkFrame } from '../../helpers/park-frame.js';

const it = test.runIf(nativeTestServer);
const servers = [];
const clients = [];
const identify = ws => ws.getUserData().user;
const sessionIdentify = ws => ws.getUserData().sid;
const attributes = ws => ({ tab: ws.getUserData().tab });

beforeEach(async () => {
	for (let i = 0; i < 2; i++) clients.push(createBackendClient({ keyPrefix: 'registry-tabs:' }));
	await resetBackendKeys(clients[0]);
});

afterEach(async () => {
	for (const server of servers.splice(0)) {
		await server.close();
		await server.registry.destroy();
	}
	await resetBackendKeys(clients[0]);
	await Promise.all(clients.splice(0).map(client => client.quit()));
});

async function pair(options = {}, localOptions = {}) {
	for (const client of clients) {
		const registry = createConnectionRegistry(client, {
			identify, heartbeat: 60000, ...options, ...(client === clients[0] && localOptions)
		});
		servers.push(await serveRegistry(registry));
	}
	const [local, remote] = servers;
	// Start the peer's subscriber before the first registration.
	await remote.connect('observer', '');
	return { local, remote, owner: local.registry, peer: remote.registry };
}

// Hold only the local subscriber's registry events. Deliver the actual Redis
// messages in order, independently of replies on the command connection.
function holdEvents(client) {
	const duplicate = client.duplicate.bind(client);
	const queue = [];
	client.duplicate = (...args) => {
		const sub = duplicate(...args);
		const emit = sub.emit.bind(sub);
		sub.emit = (name, ...values) => {
			if (name !== 'message' || values[0] !== client.key('__registry-events')) return emit(name, ...values);
			const event = JSON.parse(values[1]);
			queue.push({ label: event.attrs?.tab ?? event.type, deliver: () => emit(name, ...values) });
			return true;
		};
		return sub;
	};
	return async (...labels) => {
		await expect.poll(() => queue.slice(0, labels.length).map(item => item.label)).toEqual(labels);
		for (const item of queue.splice(0, labels.length)) item.deliver();
	};
}

async function expectRoutes(registry, target, tab) {
	const data = registry.instanceId;
	expect(await registry.request(target, 'which')).toBe('first');
	await registry.send(target, 'updates', 'direct', data);
	await registry.sendCoalesced(target, { key: 'pos', topic: 'updates', event: 'position', data });
	await expect.poll(() => tab.frames.filter(frame => frame.data === data).map(frame => frame.event).sort())
		.toEqual(['direct', 'position']);
}

for (const indexed of [false, true]) {
	it('returns local and remote pushes to the first tab ' + (indexed ? 'with its attributes' : 'without an index'), async () => {
		const { local, owner, peer } = await pair(indexed ? { attributes } : {});
		const first = await local.connect('first');
		const original = await owner.lookup('user');
		expect(original.sessionId).toBeTruthy();
		const second = await local.connect('second');
		expect(owner.size()).toBe(1);
		expect((await peer.lookup('user')).sessionId).not.toBe(original.sessionId);
		expect(await peer.request('user', 'which')).toBe('second');
		if (indexed) await expect.poll(() => peer.sendTo({ tab: 'second' }, 'updates', 'current')).toBe(1);

		await second.close();
		for (const registry of [owner, peer]) {
			expect(await registry.lookup('user')).toEqual(original);
			await expectRoutes(registry, 'user', first);
			if (indexed) {
				await expect.poll(() => registry.sendTo({ tab: 'first' }, 'updates', 'restored')).toBe(1);
				expect(await registry.sendTo({ tab: 'second' }, 'updates', 'stale')).toBe(0);
			}
		}
		if (indexed) await expect.poll(() => first.frames.filter(f => f.event === 'restored').length).toBe(2);
		expect(owner.size()).toBe(1);
		await first.close();
		expect(owner.size()).toBe(0);
		expect(await peer.lookup('user')).toBeNull();
		await expect(peer.request('user', 'which')).rejects.toMatchObject({ code: 'REGISTRY_TARGET_OFFLINE' });
		if (indexed) await expect.poll(() => peer.sendTo({ tab: 'first' }, 'updates', 'gone')).toBe(0);
	});
}

it('keeps the session row until the last anonymous tab closes', async () => {
	const { local, owner, peer } = await pair({ sessionIdentify });
	const first = await local.connect('first', '', 'app');
	const second = await local.connect('second', '', 'app');
	const row = await peer.lookupSession('app');
	expect(await owner.requestSession('app', 'which')).toBe('second');
	await second.close();
	expect(owner.size()).toBe(0);
	expect(await peer.lookupSession('app')).toEqual(row);
	for (const registry of [owner, peer]) expect(await registry.requestSession('app', 'which')).toBe('first');
	await first.close();
	expect(await peer.lookupSession('app')).toBeNull();
	await expect(peer.requestSession('app', 'which')).rejects.toMatchObject({ code: 'REGISTRY_TARGET_OFFLINE' });
});

it('restores a tab during disconnect cleanup without settling the shared breaker', async ({ onTestFinished }) => {
	const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 60000 });
	onTestFinished(() => breaker.destroy());
	const { local, peer } = await pair({ attributes }, { breaker });
	const first = await local.connect('a');
	const second = await local.connect('b');
	breaker.failure(new Error('unavailable'));
	await second.close();
	expect(await peer.request('user', 'which')).toBe('a');
	await expect.poll(() => peer.sendTo({ tab: 'a' }, 'updates', 'back')).toBe(1);
	await expect.poll(() => first.frames.map(f => f.event)).toEqual(['back']);
	expect(breaker.state).toBe('broken');
});

it('skips a closed middle tab and restores users and sessions in their own order', async () => {
	const { local, owner, peer } = await pair({ sessionIdentify });
	const first = await local.connect('first', 'user', 'a');
	const middle = await local.connect('middle', 'user', 'a');
	const third = await local.connect('third', 'user', 'b');
	const last = await local.connect('last', 'user', 'a');
	await middle.close();
	expect(await peer.request('user', 'which')).toBe('last');
	expect(await peer.requestSession('a', 'which')).toBe('last');
	await last.close();
	expect(await peer.request('user', 'which')).toBe('third');
	expect(await peer.requestSession('a', 'which')).toBe('first');
	await third.close();
	expect(await peer.lookupSession('b')).toBeNull();
	expect(await peer.request('user', 'which')).toBe('first');
	await first.close();
	expect(owner.size()).toBe(0);
	expect(await peer.lookup('user')).toBeNull();
	expect(await peer.lookupSession('a')).toBeNull();
});

it('keeps a newer remote owner and delivers its cohort there while a local tab survives', async () => {
	const { local, remote, owner, peer } = await pair({ attributes, sessionIdentify });
	const first = await local.connect('first', 'user', 'app');
	const second = await local.connect('second', 'user', 'app');
	const newest = await remote.connect('newest', 'user', 'app');
	const row = await peer.lookup('user');
	expect(row.instanceId).toBe(peer.instanceId);
	await second.close();
	expect(await owner.lookup('user')).toEqual(row);
	expect(await owner.requestSession('app', 'which')).toBe('newest');
	await expect.poll(() => owner.sendTo({ tab: 'newest' }, 'updates', 'after')).toBe(1);
	await expect.poll(() => newest.frames.map(f => f.event)).toContain('after');
	expect(first.frames).toEqual([]);
	await newest.close();
	await expect.poll(async () => (await peer.lookup('user'))?.instanceId).toBe(owner.instanceId);
	expect(await peer.request('user', 'which')).toBe('first');
	await first.close();
});

for (const delayed of [false, true]) {
	it('routes a restored tab to the confirmed peer with ' + (delayed ? 'a delayed open' : 'a subsequent open'), async () => {
		const deliver = holdEvents(clients[0]);
		const { local, remote, owner, peer } = await pair({ attributes, sessionIdentify });
		const first = await local.connect('a', 'user', 'app');
		const second = await local.connect('b', 'user', 'app');
		await deliver('a', 'b');
		const third = await remote.connect('c', 'user', 'app');
		if (!delayed) await deliver('c');
		await second.close();
		if (delayed) await deliver('c');
		await deliver('close');
		const target = delayed ? 'c' : 'd';
		const newest = delayed ? third : await remote.connect('d', 'user', 'app');
		if (!delayed) {
			await third.close();
			await deliver('d');
		}
		const redis = clients[0].redis;
		const send = redis.sendCommand.bind(redis);
		const commands = [];
		redis.sendCommand = (command, ...args) => {
			commands.push(command.name);
			return send(command, ...args);
		};
		try {
			expect(await owner.sendTo({ tab: target }, 'updates', 'routed')).toBe(1);
			expect(commands).toEqual(['publish']);
		} finally {
			redis.sendCommand = send;
		}
		await expect.poll(() => newest.frames.length + first.frames.length).toBe(1);
		expect(first.frames).toEqual([]);
		expect(newest.frames[0].event).toBe('routed');
		expect(await owner.request('user', 'which')).toBe(target);
		expect(await owner.requestSession('app', 'which')).toBe(target);
		expect((await peer.lookup('user')).instanceId).toBe(peer.instanceId);
	});
}

it('only defers to the confirmed peer for the lifetime of the restored registration', async () => {
	const deliver = holdEvents(clients[0]);
	const { local, remote, owner, peer } = await pair({ attributes });
	const first = await local.connect('a');
	const second = await local.connect('b');
	await remote.connect('c');
	await deliver('a', 'b', 'c');
	await second.close();
	await deliver('close');

	async function announce(instanceId, tab) {
		await clients[1].redis.publish(clients[1].key('__registry-events'), JSON.stringify({
			type: 'open', userId: 'user', instanceId, attrs: { tab }
		}));
		await deliver(tab);
	}
	await announce('ffffffffffffffff', 'other');
	expect(await owner.sendTo({ tab: 'other' }, 'updates', 'local')).toBe(1);
	await expect.poll(() => first.frames.map(f => f.event)).toEqual(['local']);
	const fresh = await local.connect('fresh');
	await deliver('fresh');
	await announce(peer.instanceId, 'again');
	expect(await owner.sendTo({ tab: 'again' }, 'updates', 'fresh')).toBe(1);
	await expect.poll(() => fresh.frames.map(f => f.event)).toEqual(['fresh']);
});

it('skips the displaced tab when another recipient brings a broadcast to its instance', async () => {
	const { local, remote, peer } = await pair({
		attributes: ws => ({ ...attributes(ws), group: 'all' })
	});
	const first = await local.connect('a');
	const second = await local.connect('b');
	const third = await remote.connect('c');
	await second.close();
	const other = await local.connect('other', 'other');
	await expect.poll(() => peer.sendTo({ tab: 'other' }, 'updates', 'ready')).toBe(1);
	expect(await peer.sendTo({ group: 'all' }, 'updates', 'group')).toBe(2);
	await expect.poll(() => other.frames.map(f => f.event)).toContain('group');
	await expect.poll(() => third.frames.map(f => f.event)).toEqual(['group']);
	expect(first.frames).toEqual([]);
});

it('restores twice before the first restored open reaches the local index', async () => {
	const deliver = holdEvents(clients[0]);
	const { local, owner, peer } = await pair({ attributes, sessionIdentify });
	const first = await local.connect('a', 'user', 'app');
	const second = await local.connect('b', 'user', 'app');
	const third = await local.connect('c', 'user', 'app');
	await deliver('a', 'b', 'c');
	await third.close();
	await deliver('close');
	await second.close();
	expect(owner.size()).toBe(1);
	expect((await owner.lookup('user'))?.attrs).toEqual({ tab: 'a' });
	await deliver('b', 'close', 'a');
	expect(await peer.request('user', 'which')).toBe('a');
	expect(await peer.requestSession('app', 'which')).toBe('a');
	expect(await owner.sendTo({ tab: 'a' }, 'updates', 'remaining')).toBe(1);
	await expect.poll(() => first.frames.map(f => f.event)).toEqual(['remaining']);
});

it('sends the close and restore while the row deletion reply is still pending', async () => {
	const deliver = holdEvents(clients[0]);
	const { local, peer } = await pair({ attributes });
	await local.connect('a');
	const second = await local.connect('b');
	await deliver('a', 'b');
	// The close defines the compare-and-delete script on first use.
	const redis = clients[0].redis;
	const define = redis.defineCommand.bind(redis);
	const held = Promise.withResolvers();
	const resume = Promise.withResolvers();
	redis.defineCommand = (name, options) => {
		define(name, options);
		redis.defineCommand = define;
		const run = redis[name].bind(redis);
		redis[name] = async (...args) => {
			redis[name] = run;
			const reply = await run(...args);
			held.resolve();
			await resume.promise;
			return reply;
		};
	};
	const closing = second.close();
	try {
		await held.promise;
		await deliver('close', 'a');
		expect(await peer.request('user', 'which')).toBe('a');
	} finally {
		resume.resolve();
		await closing;
	}
});

it('restores despite an expired peer still in the index', async () => {
	const deliver = holdEvents(clients[0]);
	const { local, remote, owner, peer } = await pair({ attributes });
	const first = await local.connect('a');
	const second = await local.connect('b');
	await remote.connect('c');
	await deliver('a', 'b', 'c');
	await clients[1].redis.pexpire(clients[1].key('conns:user'), 1);
	await expect.poll(() => peer.lookup('user')).toBeNull();
	await second.close();
	expect((await peer.lookup('user'))?.instanceId).toBe(owner.instanceId);
	await deliver('close', 'a');
	expect(await peer.request('user', 'which')).toBe('a');
	expect(await owner.sendTo({ tab: 'a' }, 'updates', 'remaining')).toBe(1);
	await expect.poll(() => first.frames.map(f => f.event)).toEqual(['remaining']);
});

const largeAttributes = {
	heartbeat: 50,
	maxEnvelopeBytes: 192,
	attributes: ws => ({ ...attributes(ws), extra: attributes(ws).tab === 'a' ? 'x'.repeat(256) : '' })
};

it('keeps local attributes when a restored open exceeds the envelope limit', async () => {
	const deliver = holdEvents(clients[0]);
	const { local, owner } = await pair(largeAttributes);
	const first = await local.connect('a');
	expect(await owner.sendTo({ tab: 'a' }, 'updates', 'before')).toBe(1);
	const second = await local.connect('b');
	await second.close();
	await deliver('b', 'close');
	expect(await owner.request('user', 'which')).toBe('a');
	expect(await owner.sendTo({ tab: 'b' }, 'updates', 'gone')).toBe(0);
	expect(await owner.sendTo({ tab: 'a' }, 'updates', 'after')).toBe(1);
	const key = clients[0].key('conns:user');
	await clients[0].redis.pexpire(key, 5000);
	await expect.poll(() => clients[0].redis.pttl(key)).toBeGreaterThan(5000);
	expect(await owner.sendTo({ tab: 'a' }, 'updates', 'renewed')).toBe(1);
	await expect.poll(() => first.frames.map(f => f.event)).toEqual(['before', 'after', 'renewed']);
});

it('recovers unannounced attributes when the confirmed peer expires', async () => {
	const deliver = holdEvents(clients[0]);
	const { local, remote, owner, peer } = await pair(largeAttributes);
	const first = await local.connect('a');
	const second = await local.connect('b');
	await remote.connect('c');
	await deliver('b', 'c');
	await second.close();
	await deliver('close');
	expect((await owner.lookup('user')).instanceId).toBe(peer.instanceId);
	await peer.destroy();
	await clients[1].redis.pexpire(clients[1].key('conns:user'), 1);
	await expect.poll(async () => (await owner.lookup('user'))?.instanceId).toBe(owner.instanceId);
	// The lookup can see the write before the heartbeat processes its reply.
	await expect.poll(() => owner.sendTo({ tab: 'a' }, 'updates', 'back')).toBe(1);
	expect(await owner.sendTo({ tab: 'c' }, 'updates', 'gone')).toBe(0);
	await expect.poll(() => first.frames.map(f => f.event)).toEqual(['back']);
});

// Drop the row in the same turn as the close. A heartbeat in between would
// restore the closing tab and announce it.
function closeAfterRowLoss(owner, tab) {
	const { close } = owner.hooks;
	owner.hooks.close = (...args) => {
		const lost = clients[0].redis.del(clients[0].key('conns:user'));
		return Promise.all([lost, close(...args)]);
	};
	return tab.close();
}

it('repairs unannounced attributes after a late open from an expired owner', async () => {
	const deliver = holdEvents(clients[0]);
	const { local, remote, owner, peer } = await pair(largeAttributes);
	const first = await local.connect('a');
	const second = await local.connect('b');
	await deliver('b');
	await remote.connect('c');
	await peer.destroy();
	await closeAfterRowLoss(owner, second);
	expect(await owner.request('user', 'which')).toBe('a');
	await deliver('c', 'close');
	await expect.poll(() => owner.sendTo({ tab: 'a' }, 'updates', 'back')).toBe(1);
	expect(await owner.sendTo({ tab: 'c' }, 'updates', 'gone')).toBe(0);
	await expect.poll(() => first.frames.map(f => f.event)).toEqual(['back']);
});

function holdNextExec(redis) {
	// Hold only the next EXEC reply. All writes still run on Redis.
	const multi = redis.multi.bind(redis);
	const held = Promise.withResolvers();
	const resume = Promise.withResolvers();
	redis.multi = (...args) => {
		redis.multi = multi;
		const tx = multi(...args);
		const exec = tx.exec.bind(tx);
		tx.exec = async () => {
			const result = await exec();
			held.resolve();
			await resume.promise;
			return result;
		};
		return tx;
	};
	return { held: held.promise, resume: resume.resolve };
}

for (const sid of ['', 'other']) {
	it('uses socket order when a later tab opens ' + (sid ? 'with another session' : 'without a session'), async () => {
		const opened = [];
		const { local, owner, peer } = await pair({
			attributes,
			sessionIdentify(ws) {
				if (identify(ws)) opened.push(ws.getUserData().tab);
				return sessionIdentify(ws);
			}
		});
		const { held, resume } = holdNextExec(clients[0].redis);
		const opening = local.connect('a', 'user', 'app');
		await held;
		try {
			await local.connect('b', 'user', sid);
		} finally {
			resume();
		}
		await opening;
		expect(await peer.request('user', 'which')).toBe('b');
		const third = await local.connect('c', 'user', 'app');
		expect(opened).toEqual(['a', 'b', 'c']);
		await third.close();
		expect(await peer.request('user', 'which')).toBe('b');
		expect(await owner.requestSession('app', 'which')).toBe('a');
		if (sid) expect(await peer.requestSession(sid, 'which')).toBe('b');
	});
}

it('does not restore a socket closed during its session write', async () => {
	const { local, owner, peer } = await pair({ sessionIdentify });
	const { held, resume } = holdNextExec(clients[0].redis);
	const first = await local.connect('a', 'user', 'app', { waitForOpen: false });
	await held;
	try {
		const second = await local.connect('b', 'user', 'app');
		await first.close();
		expect(await peer.request('user', 'which')).toBe('b');
		expect(await peer.requestSession('app', 'which')).toBe('b');
		await second.close();
	} finally {
		resume();
		await first.opened;
	}
	expect(owner.size()).toBe(0);
	expect(await peer.lookup('user')).toBeNull();
	expect(await peer.lookupSession('app')).toBeNull();
});

it('releases the admitted session even when its identity changes before close', async () => {
	let signedOut = false;
	const { local, owner, peer } = await pair({
		sessionIdentify: ws => signedOut ? null : sessionIdentify(ws)
	});
	const first = await local.connect('a', 'user', 'app');
	const second = await local.connect('b', 'user', 'app');
	signedOut = true;
	await second.close();
	expect(await owner.requestSession('app', 'which', null, { timeoutMs: 500 })).toBe('a');
	expect(await peer.request('user', 'which')).toBe('a');
	await first.close();
	expect(await peer.lookupSession('app')).toBeNull();
});

it('drops all displaced registrations when a heartbeat discovers an erasure', async () => {
	// Withhold the forget so only the tombstone can retire the user.
	holdEvents(clients[0]);
	const { local, owner, peer } = await pair({ heartbeat: 50, sessionIdentify });
	const first = await local.connect('a', 'user', 'app');
	const second = await local.connect('b', 'user', 'app');
	expect(await peer.purgeUser(null, 'user')).toBe(1);
	await expect.poll(() => owner.size()).toBe(0);
	const fresh = await local.connect('fresh');
	await fresh.close();
	expect(owner.size()).toBe(0);
	expect(await peer.lookup('user')).toBeNull();
	expect(await peer.requestSession('app', 'which')).toBe('b');
	await second.close();
	expect(await peer.requestSession('app', 'which')).toBe('a');
	await first.close();
	expect(await peer.lookupSession('app')).toBeNull();
});

it.each([false, true])('rejects every displaced tab on a close during a missed purge (indexed: %s)', async indexed => {
	const gap = subscriberGap(clients[0]);
	const { local, owner, peer } = await pair({ sessionIdentify, attributes: indexed ? attributes : undefined });
	const first = await local.connect('a', 'user', 'app');
	const second = await local.connect('b', 'user', 'app');
	const third = await local.connect('c', 'user', 'app');
	const key = clients[0].key('conns:user');
	await gap.reconnect(async () => {
		expect(await peer.purgeUser(null, 'user')).toBe(1);
		expect(owner.size()).toBe(1);
		await third.close();
		expect(owner.size()).toBe(0);
		expect(await clients[0].redis.hgetall(key)).toEqual({ __erased__: expect.any(String) });
	});
	expect(await peer.requestSession('app', 'which')).toBe('b');
	const fresh = await local.connect('fresh');
	await fresh.close();
	await second.close();
	expect(owner.size()).toBe(0);
	expect(await peer.lookup('user')).toBeNull();
	expect(await peer.requestSession('app', 'which')).toBe('a');
	if (indexed) expect(await owner.sendTo({ tab: 'a' }, 'updates', 'gone')).toBe(0);
	await first.close();
	expect(await peer.lookupSession('app')).toBeNull();
});

it('does not deliver to an erased tab while its restore reply is in flight', async () => {
	const forgotten = parkFrame(clients[0], event => event.type === 'forget');
	const redis = clients[0].redis;
	const define = redis.defineCommand.bind(redis);
	const held = Promise.withResolvers(), resume = Promise.withResolvers();
	redis.defineCommand = (name, options) => {
		define(name, options);
		if (!options.lua.includes('REGISTRY_REFRESH')) return;
		redis.defineCommand = define;
		const run = redis[name].bind(redis);
		redis[name] = async (...args) => {
			const reply = await run(...args);
			held.resolve();
			await resume.promise;
			return reply;
		};
	};
	const { local, owner, peer } = await pair({ attributes });
	const first = await local.connect('a');
	const second = await local.connect('b');
	await peer.purgeUser(null, 'user');
	await forgotten;
	const closing = second.close();
	try {
		await held.promise;
		expect(await peer.lookup('user')).toBeNull();
		expect(await owner.sendTo({ tab: 'a' }, 'updates', 'stale')).toBe(0);
	} finally {
		resume.resolve();
		await closing;
	}
	expect(owner.size()).toBe(0);
	expect(first.frames).toEqual([]);
});

it('retires all local tabs on reconnect while keeping the new remote login', async () => {
	const gap = subscriberGap(clients[0]);
	const { local, remote, owner, peer } = await pair({ attributes });
	const first = await local.connect('old');
	const second = await local.connect('later');
	let newest;
	await gap.reconnect(async () => {
		expect(await peer.purgeUser(null, 'user')).toBe(1);
		newest = await remote.connect('new');
		expect(owner.size()).toBe(1);
	});
	await expect.poll(() => owner.size()).toBe(0);
	await expect.poll(() => owner.sendTo({ tab: 'new' }, 'updates', 'current')).toBe(1);
	await expect.poll(() => newest.frames.map(f => f.event)).toContain('current');
	expect(second.frames).toEqual([]);
	await second.close();
	expect(await owner.request('user', 'which')).toBe('new');
	await newest.close();
	expect(await owner.lookup('user')).toBeNull();
	expect(owner.size()).toBe(0);
	expect(await owner.sendTo({ tab: 'old' }, 'updates', 'gone')).toBe(0);
	expect(first.frames).toEqual([]);
});

it('keeps only tabs opened after a delayed forget, even with a pending user transaction', async () => {
	const forgotten = parkFrame(clients[0], event => event.type === 'forget');
	const { local, owner, peer } = await pair({ attributes });
	const old = await local.connect('old');
	await peer.purgeUser(null, 'user');
	const deliver = await forgotten;
	const { held, resume } = holdNextExec(clients[0].redis);
	const fresh = await local.connect('fresh', 'user', '', { waitForOpen: false });
	await held;
	try {
		deliver();
		expect(owner.size()).toBe(0);
		const newer = await local.connect('newer');
		const last = await local.connect('last');
		await last.close();
		expect(await peer.request('user', 'which')).toBe('newer');
		await newer.close();
		expect(await owner.sendTo({ tab: 'fresh' }, 'updates', 'early')).toBe(0);
	} finally {
		resume();
		await fresh.opened;
	}
	expect(await peer.request('user', 'which')).toBe('fresh');
	expect(await owner.sendTo({ tab: 'fresh' }, 'updates', 'back')).toBe(1);
	await expect.poll(() => fresh.frames.map(frame => frame.event)).toEqual(['back']);
	await fresh.close();
	expect(owner.size()).toBe(0);
	expect(await peer.lookup('user')).toBeNull();
	expect(old.frames).toEqual([]);
});

it('restores a pending tab after consecutive local and remote closes', async () => {
	const deliver = holdEvents(clients[0]);
	const { local, remote, owner, peer } = await pair({ attributes });
	const { held, resume } = holdNextExec(clients[0].redis);
	const first = await local.connect('a', 'user', '', { waitForOpen: false });
	await held;
	try {
		const second = await local.connect('b');
		const newest = await remote.connect('c');
		await deliver('a', 'b', 'c');
		await second.close();
		await deliver('close');
		expect(await owner.request('user', 'which')).toBe('c');
		await newest.close();
		await deliver('close');
	} finally {
		resume();
		await first.opened;
	}
	expect(await peer.request('user', 'which')).toBe('a');
	expect(await owner.sendTo({ tab: 'a' }, 'updates', 'back')).toBe(1);
	await expect.poll(() => first.frames.map(f => f.event)).toEqual(['back']);
});

it('routes to the fresh peer while a displaced local tab still awaits erasure proof', async () => {
	const gap = subscriberGap(clients[0]);
	const forgotten = parkFrame(clients[0], event => event.type === 'forget');
	const { local, remote, owner, peer } = await pair({ attributes });
	await local.connect('old');
	await peer.purgeUser(null, 'user');
	const deliver = await forgotten;
	const { held, resume } = holdNextExec(clients[0].redis);
	const first = await local.connect('first', 'user', '', { waitForOpen: false });
	await held;
	try {
		const second = await local.connect('second');
		deliver();
		const advertised = gap.message(event => event.attrs?.tab === 'peer');
		const newest = await remote.connect('peer');
		await advertised;
		await second.close();
		expect(owner.size()).toBe(0);
		expect(await owner.sendTo({ tab: 'peer' }, 'updates', 'before')).toBe(1);
		await expect.poll(() => newest.frames.map(f => f.event)).toEqual(['before']);
		expect(first.frames).toEqual([]);
	} finally {
		resume();
		await first.opened;
	}
	expect(await owner.request('user', 'which')).toBe('peer');
	expect(await owner.sendTo({ tab: 'peer' }, 'updates', 'after')).toBe(1);
	expect(first.frames).toEqual([]);
});

it.each([false, true])('rechecks a displaced open still waiting for EXEC after a missed forget (fresh: %s)', async fresh => {
	const gap = subscriberGap(clients[0]);
	const { local, owner, peer } = await pair({ attributes });
	await local.connect('old');
	await gap.reconnect(async () => {
		if (fresh) await peer.purgeUser(null, 'user');
		const { held, resume } = holdNextExec(clients[0].redis);
		const first = await local.connect('a', 'user', '', { waitForOpen: false });
		await held;
		try {
			const second = await local.connect('b');
			if (!fresh) await peer.purgeUser(null, 'user');
			await second.close();
			expect(owner.size()).toBe(0);
			expect(await peer.lookup('user')).toBeNull();
		} finally {
			resume();
			await first.opened;
		}
		expect(owner.size()).toBe(fresh ? 1 : 0);
		if (fresh) expect((await peer.lookup('user'))?.attrs).toEqual({ tab: 'a' });
		else expect(await owner.sendTo({ tab: 'a' }, 'updates', 'gone')).toBe(0);
		await first.close();
	});
	expect(owner.size()).toBe(0);
	expect(await peer.lookup('user')).toBeNull();
});

it('repairs local attributes when the erasure stamp alone pushes an open over the limit', async () => {
	const deliver = holdEvents(clients[0]);
	const { local, remote, owner, peer } = await pair({
		...largeAttributes,
		attributes: ws => ({ ...attributes(ws), extra: attributes(ws).tab === 'a' ? 'x'.repeat(90) : '' })
	});
	await local.connect('observer', '');
	await peer.purgeUser(null, 'user');
	const first = await local.connect('a');
	await deliver('forget');
	const second = await local.connect('b');
	await deliver('b');
	await remote.connect('c');
	await peer.destroy();
	await closeAfterRowLoss(owner, second);
	await deliver('c', 'close');
	await expect.poll(() => owner.sendTo({ tab: 'a' }, 'updates', 'back')).toBe(1);
	await expect.poll(() => first.frames.map(f => f.event)).toEqual(['back']);
});

for (const origin of ['owner', 'peer']) {
	it('discards every tab on erasure by the ' + origin, async () => {
		const { local, owner, peer } = await pair({ attributes });
		const first = await local.connect('first');
		const second = await local.connect('second');
		expect(await (origin === 'owner' ? owner : peer).purgeUser(null, 'user')).toBe(1);
		await expect.poll(() => owner.size()).toBe(0);
		// A fresh login clears the tombstone. Its close must not uncover a
		// registration that predates the erasure.
		const fresh = await local.connect('fresh');
		await fresh.close();
		expect(owner.size()).toBe(0);
		await second.close();
		expect(await peer.lookup('user')).toBeNull();
		expect(await owner.sendTo({ tab: 'first' }, 'updates', 'gone')).toBe(0);
		await first.close();
	});
}

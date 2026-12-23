import { afterEach, describe, expect, it, vi } from 'vitest';
import { once } from 'node:events';
import { randomBytes, randomUUID } from 'node:crypto';
import { setTimeout as wait } from 'node:timers/promises';
import { existsSync } from 'node:fs';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { createConnectionRegistry } from '../../../src/redis/registry.js';
import { createForgetStore } from '../../../src/shared/forget-store.js';
import { createBackendClient } from '../helpers/backend.js';
import { createRevocation, RevocationError } from '../../../src/redis/revocation.js';

import { setOperationalEventSink } from '../../../src/shared/diagnostic.js';
import { monotonicNow, resetRuntimeEnv, setRuntimeEnv } from '../../../src/shared/runtime.js';

// Adapters before upgradeStartedAt() leave the slot empty. These sockets fill it themselves.
const UPGRADE_STARTED = Symbol.for('adapter-uws.ws.upgrade-started');
vi.mock('svelte-adapter-uws/connection', async original => {
	const connection = await original();
	return { ...connection, upgradeStartedAt: connection.upgradeStartedAt ?? (ws => ws.getUserData()?.[Symbol.for('adapter-uws.ws.upgrade-started')]) };
});

const realtime = process.env.SVELTE_REALTIME_DIR
	? pathToFileURL(resolve(process.env.SVELTE_REALTIME_DIR, 'src/server.js'))
	: new URL('../../../../svelte-realtime/src/server.js', import.meta.url);
const clients = [], registries = [];
const secret = randomBytes(32);
function worker(workerId, namespace, options = {}, intercept) {
	const client = createBackendClient({ keyPrefix: 'rt2454:' });
	if (intercept) {
		const define = client.redis.defineCommand.bind(client.redis);
		client.redis.defineCommand = (name, spec) => {
			define(name, spec);
			const command = client.redis[name].bind(client.redis);
			client.redis[name] = (...args) => intercept(args[5], () => command(...args), client.redis);
		};
	}
	const registry = createRevocation(client, {
		key: data => data.identity, secret, workerId, namespace, pollIntervalMs: 60000, ...options
	});
	clients.push(client);
	registries.push(registry);
	return { client, ...registry };
}
function socket(identity, started) { return { getUserData: () => ({ identity, [UPGRADE_STARTED]: started }), end: vi.fn() }; }
// The clock of an upgrade that starts now, apart from every instant taken before.
async function upgrade(identity) {
	await wait(2);
	const ws = socket(identity, performance.now());
	await wait(2);
	return ws;
}
function gated(op) {
	const gate = { passed: 0 };
	gate.opened = new Promise(resolve => { gate.open = resolve; });
	gate.intercept = async (name, send) => {
		if (name === op) { gate.passed++; await gate.opened; }
		return send();
	};
	return gate;
}
const redisKeys = (client, namespace) => {
	const base = client.key('revocation:{' + Buffer.from(JSON.stringify(namespace)).toString('base64url') + '}');
	return ['events', 'readers', 'owners', 'configuration'].map(name => base + ':' + name);
};
// Take the namespace back to this moment, as a Redis that lost its later writes does.
async function savePoint(client, namespace) {
	const keys = redisKeys(client, namespace);
	const dumps = await Promise.all(keys.map(key => client.redis.dumpBuffer(key)));
	return async () => {
		for (const [i, key] of keys.entries()) {
			await client.redis.del(key);
			if (dumps[i]) await client.redis.restore(key, 0, dumps[i]);
		}
	};
}
function collectDiagnostics() {
	const records = [];
	setOperationalEventSink(record => { records.push(record); });
	return records;
}
afterEach(async () => {
	setOperationalEventSink(null);
	await Promise.allSettled(registries.splice(0).map(registry => registry.destroy()));
	await Promise.allSettled(clients.splice(0).map(client => client.quit()));
	resetRuntimeEnv();
});

describe('durable identity revocation', () => {
	it('catches up across a disconnected Redis reader, retains only the local keep socket and fences late opens', async () => {
		const namespace = randomUUID(), a = worker('a', namespace), b = worker('b', namespace);
		const first = socket('person'), keep = socket('person'), remote = socket('person'), other = socket('other');
		expect(b.hooks.open(socket('person'))).toBe(false);
		await Promise.all([a.ready(), b.ready()]);
		for (const ws of [first, keep]) expect(a.hooks.open(ws)).toBe(true);
		for (const ws of [remote, other]) expect(b.hooks.open(ws)).toBe(true);
		const ended = once(b.client.redis, 'end');
		b.client.redis.disconnect();
		await ended;
		const offline = socket('person');
		expect(b.hooks.open(offline)).toBe(false);
		expect(offline.end).toHaveBeenCalledExactlyOnceWith(1013, 'Revocation state unavailable');
		expect(b.hooks.open(socket(null))).toBe(true);
		await expect(a.revoke('person', { keep, reason: 'user_banned' })).resolves.toBe(1);
		expect(first.end).toHaveBeenCalledWith(4403, 'user_banned');
		expect(remote.end).not.toHaveBeenCalled();
		await b.client.redis.connect();
		await Promise.all([b.ready(), a.ready()]);
		expect(keep.end).not.toHaveBeenCalled();
		expect(remote.end).toHaveBeenCalledExactlyOnceWith(4403, 'user_banned');
		expect(other.end).not.toHaveBeenCalled();
		const late = socket('person');
		expect(b.hooks.open(late)).toBe(false);
		expect(late.end).toHaveBeenCalledWith(4403, 'user_banned');
	});

	it('refuses upgrades in flight on every worker and lets the user sign in again at once', async () => {
		const n = randomUUID(), a = worker('a', n), b = worker('b', n);
		await Promise.all([a.ready(), b.ready()]);
		const keep = await upgrade('person'), inFlight = [await upgrade('person'), await upgrade('person')];
		expect(a.hooks.open(keep)).toBe(true);
		await a.revoke('person', { keep, reason: 'user_banned' });
		// b still has to read the revocation, so this one is in flight there.
		const early = await upgrade('person');
		await b.ready();
		for (const [w, ws] of [[a, inFlight[0]], [b, inFlight[1]], [b, early]]) {
			expect(w.hooks.open(ws)).toBe(false);
			expect(ws.end).toHaveBeenCalledExactlyOnceWith(4403, 'user_banned');
		}
		for (const w of [a, b]) {
			const again = await upgrade('person');
			expect(w.hooks.open(again)).toBe(true);
			// The sign-in does not end the refusal of upgrades that are still in flight.
			expect(w.hooks.open(socket('person', inFlight[0].getUserData()[UPGRADE_STARTED]))).toBe(false);
			expect(w.hooks.open(socket('person'))).toBe(false);
			await w.ready();
			expect(again.end).not.toHaveBeenCalled();
		}
		expect(keep.end).not.toHaveBeenCalled();
	});

	it('counts from the call on the worker that revokes and from the latest of several revocations', async () => {
		const append = gated('append'), n = randomUUID(), a = worker('a', n, {}, append.intercept);
		await a.ready();
		const revoking = a.revoke('person');
		await vi.waitFor(() => expect(append.passed).toBe(1));
		const during = await upgrade('person'), later = await upgrade('person');
		expect(a.hooks.open(during)).toBe(true);
		append.open();
		await revoking;
		expect(a.hooks.open(later)).toBe(true);
		for (const ws of [during, later]) expect(ws.end).not.toHaveBeenCalled();
		const between = await upgrade('person');
		await a.revoke('person');
		expect(a.hooks.open(between)).toBe(false);
		expect(a.hooks.open(await upgrade('person'))).toBe(true);
	});

	it('keeps the newest instant when a shorter remaining window arrives for the same identity', async () => {
		let clock = monotonicNow();
		setRuntimeEnv({ clock: { monotonic: () => clock } });
		const n = randomUUID(), a = worker('a', n), b = worker('b', n);
		await Promise.all([a.ready(), b.ready()]);
		await a.revoke('person');
		clock += 1000;
		await b.revoke('person');
		clock -= 1000;
		const between = await upgrade('person');
		await a.revoke('person');
		await b.ready();
		expect(b.hooks.open(between)).toBe(false);
		expect(b.hooks.open(await upgrade('person'))).toBe(true);
	});

	it.each([['recorded', false], ['still being sent', true]])('refuses only upgrades in flight past maxRecent, revocations %s', async (_name, sending) => {
		const append = gated('append'), n = randomUUID(), a = worker('a', n, { maxRecent: 1 }, append.intercept);
		if (!sending) append.open();
		await a.ready();
		const inFlight = await upgrade('unrelated');
		const revoking = Promise.all([a.revoke('first'), a.revoke('second')]);
		if (sending) await vi.waitFor(() => expect(append.passed).toBe(2));
		else await revoking;
		expect(a.hooks.open(inFlight)).toBe(false);
		expect(inFlight.end).toHaveBeenCalledExactlyOnceWith(4403, 'policy');
		for (const identity of ['unrelated', 'first', 'second']) expect(a.hooks.open(await upgrade(identity))).toBe(true);
		append.open();
		await revoking;
	});

	it('polls every matching socket after reconnect without an explicit reader refresh', async () => {
		const n = randomUUID(), a = worker('a', n), b = worker('b', n, { pollIntervalMs: 20 });
		await Promise.all([a.ready(), b.ready()]);
		const keep = socket('person'), first = socket('person'), second = socket('person'), other = socket('other');
		expect(a.hooks.open(keep)).toBe(true);
		for (const ws of [first, second, other]) expect(b.hooks.open(ws)).toBe(true);
		const ended = once(b.client.redis, 'end');
		b.client.redis.disconnect();
		await ended;
		await a.revoke('person', { keep });
		expect(first.end).not.toHaveBeenCalled();
		await b.client.redis.connect();
		await vi.waitFor(() => {
			for (const ws of [first, second]) expect(ws.end).toHaveBeenCalledExactlyOnceWith(4403, 'session_revoked');
		}, { timeout: 5000 });
		expect(keep.end).not.toHaveBeenCalled();
		expect(other.end).not.toHaveBeenCalled();
	});

	it('retries release with the original identity after a synchronous close removes its last socket', async () => {
		const n = randomUUID(), release = vi.fn().mockImplementationOnce(() => { throw Error('busy'); });
		const a = worker('a', n), b = worker('b', n, { releaseHeld: release });
		await Promise.all([a.ready(), b.ready()]);
		const ws = socket('person');
		ws.end.mockImplementation(code => b.hooks.close(ws, { code }));
		expect(b.hooks.open(ws)).toBe(true);
		await a.revoke('person');
		await expect(b.ready()).rejects.toMatchObject({ code: 'release_failed' });
		await b.ready();
		expect(release.mock.calls).toEqual([['person'], ['person']]);
		expect(ws.end).toHaveBeenCalledExactlyOnceWith(4403, 'session_revoked');
	});

	it('keeps the worker slot until shutdown releases a failed delivery whose last socket is gone', async () => {
		const n = randomUUID(), release = vi.fn(() => { throw Error('busy'); });
		const a = worker('a', n), b = worker('b', n, { releaseHeld: release });
		await Promise.all([a.ready(), b.ready()]);
		const ws = socket('person');
		ws.end.mockImplementation(code => b.hooks.close(ws, { code }));
		expect(b.hooks.open(ws)).toBe(true);
		await a.revoke('person');
		await expect(b.ready()).rejects.toMatchObject({ code: 'release_failed' });
		await expect(b.destroy()).rejects.toMatchObject({ code: 'release_failed' });
		const [, readers] = redisKeys(a.client, n);
		expect(await a.client.redis.zcard(readers)).toBe(2);
		expect((await a.client.redis.zrange(readers, 0, 0, 'WITHSCORES'))[1]).toBe('0');
		release.mockImplementation(() => {});
		await b.destroy();
		expect(await a.client.redis.zcard(readers)).toBe(1);
		expect(release.mock.calls).toEqual([['person'], ['person'], ['person']]);
		expect(ws.end).toHaveBeenCalledExactlyOnceWith(4403, 'session_revoked');
	});

	it('keeps closing later identities across pages while an earlier close is retried', async () => {
		const n = randomUUID(), a = worker('a', n), b = worker('b', n);
		await Promise.all([a.ready(), b.ready()]);
		const stuck = socket('first'), next = socket('next'), last = socket('last');
		stuck.end.mockImplementationOnce(() => { throw Error('busy'); });
		for (const ws of [stuck, next, last]) expect(b.hooks.open(ws)).toBe(true);
		await a.revoke('first');
		await a.revoke('next');
		for (let i = 0; i < 63; i++) await a.revoke('gap-' + i);
		await a.revoke('last');
		await expect(b.ready()).rejects.toMatchObject({ code: 'close_failed' });
		for (const ws of [next, last]) expect(ws.end).toHaveBeenCalledExactlyOnceWith(4403, 'session_revoked');
		const [, readers] = redisKeys(a.client, n);
		expect((await a.client.redis.zrange(readers, 0, 0, 'WITHSCORES'))[1]).toBe('0');
		await b.ready();
		expect(stuck.end).toHaveBeenCalledTimes(2);
		expect((await a.client.redis.zrange(readers, 0, 0, 'WITHSCORES'))[1]).toBe('66');
	});

	it('erases registry state without closing sockets until explicitly revoked', async () => {
		const server = process.env.SVELTE_REALTIME_DIR || existsSync(realtime) ? await import(realtime.href) : null;
		const n = randomUUID(), a = worker('a', n), b = worker('b', n);
		await Promise.all([a.ready(), b.ready()]);
		const registry = createConnectionRegistry(b.client, { identify: ws => ws.getUserData().identity, keyPrefix: n });
		const ws = socket('person');
		ws.getUserData = () => ({ identity: 'person', sessionId: 'live' });
		try {
			expect(b.hooks.open(ws)).toBe(true);
			await registry.hooks.open(ws, {});
			expect(await registry.lookup('person')).not.toBeNull();
			const store = createForgetStore({ registry });
			if (server) {
				server.configureForget({ store });
				await server.live.forget('person', { tenantId: null });
			} else {
				await store.purgeUser(null, 'person');
			}
			expect(await registry.lookup('person')).toBeNull();
			await b.ready();
			expect(ws.end).not.toHaveBeenCalled();
			await a.revoke('person');
			await b.ready();
			expect(ws.end).toHaveBeenCalledExactlyOnceWith(4403, 'session_revoked');
		} finally {
			server?.configureForget(null);
			await registry.destroy();
		}
	});

	it('separates scopes and identities on the wire and rejects inconsistent secrets', async () => {
		const n = randomUUID(), a = worker('sensitive-worker-identifier', n), b = worker('other', n + 'x');
		await Promise.all([a.ready(), b.ready()]);
		for (const w of [a, b]) await w.revoke('sensitive-person@example.org');
		await a.revoke('\ud800');
		const late = socket('\ud801');
		expect(a.hooks.open(late)).toBe(true);
		const [ka, readers, owners, config] = redisKeys(a.client, n), [kb] = redisKeys(b.client, n + 'x');
		const records = await a.client.redis.xrange(ka, '-', '+'), others = await b.client.redis.xrange(kb, '-', '+');
		expect(records[0][1][3]).toMatch(/^[\w-]{43}$/);
		expect(others[0][1][3]).not.toBe(records[0][1][3]);
		const state = JSON.stringify([records, await a.client.redis.zrange(readers, 0, -1), await a.client.redis.hgetall(owners), await a.client.redis.get(config)]);
		expect(state).not.toMatch(/sensitive-worker|sensitive-person/);
		const wrong = worker('new', n, { secret: randomBytes(32) });
		await expect(wrong.ready()).rejects.toMatchObject({ code: 'configuration_mismatch' });
	});

	it('releases pre-existing and disconnected holds with local identities, including the keep socket on a later close', async () => {
		const n = randomUUID(), holds = new Set(['offline']), releases = [];
		const a = worker('origin', n), b = worker('peer', n, {
			heldIdentities: () => holds, releaseHeld: identity => { releases.push(identity); holds.delete(identity); }
		});
		await Promise.all([a.ready(), b.ready()]);
		const ws = socket('recent'), keep = socket('keeper');
		expect(b.hooks.open(ws)).toBe(true);
		b.hooks.close(ws, { code: 1006 });
		await a.revoke('offline');
		await a.revoke('recent');
		await b.ready();
		expect(releases).toEqual(['offline', 'recent']);
		expect(holds.size).toBe(0);
		expect(b.hooks.open(keep)).toBe(true);
		await b.revoke('keeper', { keep });
		b.hooks.close(keep, { code: 1006 });
		expect(releases.slice(-2)).toEqual(['keeper', 'keeper']);
	});

	it('does not acknowledge until local release succeeds and retries after a failure', async () => {
		const n = randomUUID(), release = vi.fn().mockImplementationOnce(() => { throw Error('private data'); });
		const a = worker('a', n), b = worker('b', n, { releaseHeld: release });
		await Promise.all([a.ready(), b.ready()]);
		const peer = socket('p');
		b.hooks.open(peer);
		await a.revoke('p');
		await expect(b.ready()).rejects.toMatchObject({ code: 'release_failed' });
		await b.ready();
		expect(release).toHaveBeenCalledTimes(2);
		expect(peer.end).toHaveBeenCalledTimes(1);
	});

	it('preserves unread events under stream pressure until both acknowledgement and late-open window allow trimming', async () => {
		const n = randomUUID(), options = { maxEvents: 1, windowMs: 200 };
		const a = worker('a', n, options), b = worker('b', n, options);
		await Promise.all([a.ready(), b.ready()]);
		const peer = socket('first');
		b.hooks.open(peer);
		await a.revoke('first');
		await expect(a.revoke('second')).rejects.toMatchObject({ code: 'stream_capacity' });
		await wait(220);
		await expect(a.revoke('second')).rejects.toMatchObject({ code: 'stream_capacity' });
		await b.ready();
		expect(peer.end).toHaveBeenCalledWith(4403, 'session_revoked');
		await a.revoke('second');
		expect(await a.client.redis.xlen(redisKeys(a.client, n)[0])).toBe(1);
	});

	it('protects the durable slot and handles a replacement owner without admitting through a stale worker', async () => {
		const n = randomUUID(), old = worker('slot', n, { maxWorkers: 1 });
		await old.ready();
		const live = socket('live');
		old.hooks.open(live);
		await old.revoke('fenced');
		const extra = worker('extra', n, { maxWorkers: 1 });
		await expect(extra.ready()).rejects.toMatchObject({ code: 'worker_capacity' });
		const replacement = worker('slot', n, { maxWorkers: 1 });
		await replacement.ready();
		expect(replacement.hooks.open(socket('fenced'))).toBe(false);
		await expect(old.ready()).rejects.toMatchObject({ code: 'worker_replaced' });
		expect(live.end).toHaveBeenCalledExactlyOnceWith(1012, 'Worker replaced');
		await replacement.destroy();
		await extra.ready();
	});

	it('distinguishes expired pending revocations from already released holds when a worker restarts', async () => {
		const n = randomUUID(), options = { windowMs: 40 };
		const a = worker('a', n, options), old = worker('b', n, options);
		await Promise.all([a.ready(), old.ready()]);
		await a.revoke('completed');
		await old.ready();
		await a.revoke('unread');
		await wait(60);
		const held = new Set(['completed', 'unread']), releaseHeld = vi.fn(id => held.delete(id));
		const replacement = worker('b', n, { ...options, heldIdentities: () => held, releaseHeld });
		await replacement.ready();
		expect(releaseHeld.mock.calls).toEqual([['unread']]);
		expect(replacement.hooks.open(socket('unread'))).toBe(true);
	});

	it('continues across stream pages and sends a local failure to the peer', async () => {
		const n = randomUUID(), a = worker('a', n, { releaseHeld: vi.fn().mockImplementationOnce(() => { throw Error('private'); }) });
		const b = worker('b', n);
		await Promise.all([a.ready(), b.ready()]);
		const peer = socket('first');
		b.hooks.open(peer);
		await expect(a.revoke('first')).rejects.toMatchObject({ code: 'release_failed' });
		for (let i = 0; i < 68; i++) await a.revoke('page' + i);
		await b.ready();
		expect(peer.end).toHaveBeenCalledWith(4403, 'session_revoked');
		expect(b.hooks.open(socket('page67'))).toBe(false);
	});

	it.each([false, true])('retires safely after a registration error, persisted=%s', async persist => {
		const n = randomUUID();
		const w = worker('old', n, { maxWorkers: 1 }, async (op, send) => {
			if (op !== 'register') return send();
			if (persist) await send();
			throw new Error('registration response lost');
		});
		await expect(w.ready()).rejects.toMatchObject({ code: 'transport_unavailable' });
		await w.destroy();
		const other = worker('other', n, { maxWorkers: 1 });
		await expect(other.ready()).resolves.toBeUndefined();
	});

	it.each([false, true])('an ambiguous registration retry cannot replace a successor, persisted=%s', async persist => {
		const n = randomUUID();
		let first = true;
		const old = worker('slot', n, {}, async (op, send) => {
			if (op !== 'register' || !first) return send();
			first = false;
			if (persist) await send();
			throw new Error('registration response lost');
		});
		await expect(old.ready()).rejects.toMatchObject({ code: 'transport_unavailable' });
		const successor = worker('slot', n), bystander = worker('bystander', n);
		await successor.ready();
		await bystander.ready();
		const live = await upgrade('person');
		expect(bystander.hooks.open(live)).toBe(true);
		await expect(old.ready()).rejects.toMatchObject({ code: 'worker_replaced' });
		await bystander.ready();
		expect(live.end).not.toHaveBeenCalled();
		await old.destroy();
		await expect(successor.revoke('user')).resolves.toBe(0);
	});

	it('acknowledges an ambiguous registration without taking over or rewinding again', async () => {
		const n = randomUUID();
		let first = true;
		const old = worker('slot', n, {}, async (op, send) => {
			const reply = await send();
			if (op === 'register' && first) { first = false; throw new Error('lost reply'); }
			return reply;
		});
		await expect(old.ready()).rejects.toMatchObject({ code: 'transport_unavailable' });
		await expect(old.ready()).resolves.toBeUndefined();
		expect(old.hooks.open(socket('user'))).toBe(true);
	});

	it('closes existing sockets when a delayed record expires and admits fresh authenticated opens', async () => {
		const n = randomUUID(), a = worker('a', n, { windowMs: 30 }), b = worker('b', n, { windowMs: 30 });
		await Promise.all([a.ready(), b.ready()]);
		const previous = socket('user');
		b.hooks.open(previous);
		await a.revoke('user');
		await wait(60);
		await b.ready();
		expect(previous.end).toHaveBeenCalledWith(4403, 'session_revoked');
		expect(b.hooks.open(socket('user'))).toBe(true);
	});

	it('fences a restarting worker only for the remaining Redis lifetime', async () => {
		const n = randomUUID(), windowMs = 60000, a = worker('a', n, { windowMs });
		await a.ready();
		await a.revoke('user', { reason: 'user_banned' });
		await wait(30);
		let clock = monotonicNow(), remaining;
		setRuntimeEnv({ clock: { monotonic: () => clock } });
		const b = worker('restart', n, { windowMs }, async (op, send) => {
			const reply = await send();
			if (op === 'read' && reply[4].length) remaining = Number(reply[4][0][1][1]) + windowMs - Number(reply[3]);
			return reply;
		});
		await b.ready();
		expect(remaining).toBeGreaterThan(0);
		expect(remaining).toBeLessThan(windowMs);
		const denied = socket('user');
		expect(b.hooks.open(denied)).toBe(false);
		expect(denied.end).toHaveBeenCalledWith(4403, 'user_banned');
		clock += remaining;
		expect(b.hooks.open(socket('user'))).toBe(true);
	});

	it('holds admission closed if the connection drops between a successful read and its observation', async () => {
		let armed = false;
		const n = randomUUID(), w = worker('one', n, {}, async (op, send, redis) => {
			const reply = await send();
			if (op === 'read' && armed) {
				armed = false;
				const end = once(redis, 'end');
				redis.disconnect();
				await end;
			}
			return reply;
		});
		await w.ready();
		armed = true;
		await expect(w.ready()).rejects.toMatchObject({ code: 'transport_unavailable' });
		expect(w.hooks.open(socket('one'))).toBe(false);
		await w.client.redis.connect();
		await w.ready();
		expect(w.hooks.open(socket('one'))).toBe(true);
	});

	it('holds the origin fence through a delayed append and revokes across the kept and newly admitted socket generations', async () => {
		let resume, waiting;
		const paused = new Promise(resolve => { waiting = resolve; });
		const gate = new Promise(resolve => { resume = resolve; });
		let clock = monotonicNow();
		setRuntimeEnv({ clock: { monotonic: () => clock } });
		const w = worker('origin', randomUUID(), { windowMs: 100 }, async (op, send) => {
			if (op === 'append') { waiting(); await gate; }
			return send();
		});
		await w.ready();
		const keep = socket('p');
		w.hooks.open(keep);
		const operation = w.revoke('p', { keep });
		await paused;
		clock += 101;
		expect(w.hooks.open(socket('p'))).toBe(false);
		resume();
		await operation;
		expect(keep.end).not.toHaveBeenCalled();
		clock += 101;
		const fresh = socket('p');
		expect(w.hooks.open(fresh)).toBe(true);
		await expect(w.revoke('p', { reason: 'user_banned' })).resolves.toBe(2);
		for (const ws of [keep, fresh]) expect(ws.end).toHaveBeenCalledExactlyOnceWith(4403, 'user_banned');
	});

	it('fences the losing owner immediately if a replacement lands between read and append', async () => {
		const n = randomUUID();
		let successor;
		const old = worker('slot', n, {}, async (op, send) => {
			if (op === 'append') {
				successor = worker('slot', n);
				await successor.ready();
			}
			return send();
		});
		await old.ready();
		const live = socket('somebody');
		old.hooks.open(live);
		await expect(old.revoke('user')).rejects.toMatchObject({ code: 'worker_replaced' });
		expect(live.end).toHaveBeenCalledExactlyOnceWith(1012, 'Worker replaced');
		expect(old.hooks.open(socket('another'))).toBe(false);
		expect(successor.hooks.open(socket('another'))).toBe(true);
	});

	it('refuses invalid identities and reasons with redacted errors', async () => {
		const w = worker('one', randomUUID());
		await w.ready();
		await expect(w.revoke('')).rejects.toBeInstanceOf(RevocationError);
		await expect(w.revoke('private', { reason: 'user-private-value' })).rejects.toMatchObject({ code: 'invalid_reason' });
	});
});

describe('identity revocation when Redis loses its history', () => {
	const LOST = [1013, 'Revocation history lost'];

	it.each([
		['the last revocation, which both workers had read', async ({ back }) => back()],
		['everything', async ({ keys, redis }) => { for (const key of keys) await redis.del(key); }],
		['the stream', async ({ keys, redis }) => redis.del(keys[0])],
		['the positions', async ({ keys, redis }) => redis.del(keys[1])],
		['the owners', async ({ keys, redis }) => redis.del(keys[2])],
		['the configuration', async ({ keys, redis }) => redis.del(keys[3])],
		['everything since the last deploy', async ({ deploy }) => deploy()]
	])('starts anew when Redis lost %s', async (_name, lose) => {
		const n = randomUUID(), previous = [worker('a', n), worker('b', n)];
		await Promise.all(previous.map(w => w.ready()));
		await previous[0].revoke('earlier');
		const deploy = await savePoint(previous[0].client, n);
		const releases = [], options = { heldIdentities: () => ['held'], releaseHeld: id => { releases.push(id); } };
		const workers = [worker('a', n, options), worker('b', n, options)];
		await Promise.all(workers.map(w => w.ready()));
		const redis = workers[0].client.redis, keys = redisKeys(workers[0].client, n), back = await savePoint(workers[0].client, n);
		await workers[0].revoke('gone');
		await workers[1].ready();
		releases.length = 0;
		const live = [];
		for (const w of workers) live.push(await upgrade('person'), await upgrade(null));
		for (const [i, ws] of live.entries()) expect(workers[i >> 1].hooks.open(ws)).toBe(true);
		const records = collectDiagnostics();
		await lose({ keys, redis, back, deploy });

		// Several rounds: nobody ends anybody again.
		for (let i = 0; i < 3; i++) for (const w of workers) await w.ready();
		for (const [i, ws] of live.entries()) {
			if (i % 2) expect(ws.end).not.toHaveBeenCalled();
			else expect(ws.end).toHaveBeenCalledExactlyOnceWith(...LOST);
		}
		expect(releases.sort()).toEqual(['held', 'held', 'person', 'person']);
		expect(records.map(({ event, attributes }) => [event, typeof attributes.reason])).toEqual(Array(2).fill(['redis.revocation.history.lost', 'string']));

		const again = [await upgrade('person'), await upgrade('person')];
		for (const [i, w] of workers.entries()) expect(w.hooks.open(again[i])).toBe(true);
		await expect(workers[1].revoke('person')).resolves.toBe(1);
		await workers[0].ready();
		for (const ws of again) expect(ws.end).toHaveBeenCalledExactlyOnceWith(4403, 'session_revoked');
	});

	it.each([['', false], [' and its number was used again', true]])('ends a revoked person where the lost revocation was never read%s', async (_name, reused) => {
		const n = randomUUID(), [a, b, c] = ['a', 'b', 'c'].map(id => worker(id, n));
		await Promise.all([a, b, c].map(w => w.ready()));
		const live = [await upgrade('person'), await upgrade('person')], inFlight = [await upgrade('person'), await upgrade('person')];
		expect(b.hooks.open(live[0])).toBe(true);
		expect(c.hooks.open(live[1])).toBe(true);
		const back = await savePoint(a.client, n);
		await a.revoke('person');
		await back();
		if (reused) {
			await b.revoke('other');
			await c.ready();
			expect(await a.client.redis.xlen(redisKeys(a.client, n)[0])).toBe(1);
		}
		// Neither has a way to notice.
		await b.ready();
		await c.ready();
		for (const ws of live) expect(ws.end).not.toHaveBeenCalled();

		await a.ready();
		await b.ready();
		await c.ready();
		for (const ws of live) expect(ws.end).toHaveBeenCalledExactlyOnceWith(...LOST);
		for (const [i, w] of [b, c].entries()) {
			expect(w.hooks.open(inFlight[i])).toBe(false);
			expect(inFlight[i].end).toHaveBeenCalledExactlyOnceWith(1013, 'Revocation state unavailable');
			expect(w.hooks.open(await upgrade('person'))).toBe(true);
		}
		const late = socket('person', live[0].getUserData()[UPGRADE_STARTED]);
		expect(a.hooks.open(late)).toBe(false);
		expect(late.end).toHaveBeenCalledExactlyOnceWith(4403, 'session_revoked');
	});

	it('refuses connections without an upgrade time for the whole window after a loss', async () => {
		let clock = monotonicNow();
		setRuntimeEnv({ clock: { monotonic: () => clock } });
		const n = randomUUID(), w = worker('a', n);
		await w.ready();
		expect(w.hooks.open(socket('person'))).toBe(true);
		await w.client.redis.del(redisKeys(w.client, n)[2]);
		await w.ready();
		const early = socket('person');
		expect(w.hooks.open(early)).toBe(false);
		expect(early.end).toHaveBeenCalledExactlyOnceWith(1013, 'Revocation state unavailable');
		clock += 60000;
		expect(w.hooks.open(socket('person'))).toBe(true);
	});

	it.each([['before', true], ['after', false]])('writes a revocation again when history is lost right %s it', async (_name, before) => {
		const n = randomUUID();
		let back, lose = false;
		const a = worker('a', n, {}, async (op, send) => {
			if (op !== 'append' || !lose) return send();
			lose = false;
			if (before) await back();
			const reply = await send();
			if (!before) await back();
			return reply;
		});
		const b = worker('b', n);
		await Promise.all([a.ready(), b.ready()]);
		if (before) back = await savePoint(a.client, n);
		await a.revoke('first');
		await b.ready();
		if (!before) back = await savePoint(a.client, n);
		const remote = await upgrade('person');
		expect(b.hooks.open(remote)).toBe(true);
		lose = true;
		await expect(a.revoke('person')).resolves.toBe(0);
		await b.ready();
		expect(remote.end).toHaveBeenCalledExactlyOnceWith(...LOST);
		const entries = await a.client.redis.xrange(redisKeys(a.client, n)[0], '-', '+');
		expect(entries.map(([id]) => id)).toEqual(before ? ['1-0'] : ['1-0', '2-0']);
		const inFlight = socket('person', remote.getUserData()[UPGRADE_STARTED]);
		expect(b.hooks.open(inFlight)).toBe(false);
		expect(inFlight.end).toHaveBeenCalledExactlyOnceWith(4403, 'session_revoked');
	});

	it('notices a loss from an entry it has only read, when the worker that wrote it has stopped', async () => {
		const n = randomUUID(), [a, b, c] = ['a', 'b', 'c'].map(id => worker(id, n));
		await Promise.all([a, b, c].map(w => w.ready()));
		const live = await upgrade('person'), back = await savePoint(b.client, n);
		expect(c.hooks.open(live)).toBe(true);
		await a.revoke('person');
		await b.ready();
		await a.destroy();
		await back();
		await b.ready();
		await c.ready();
		expect(live.end).toHaveBeenCalledExactlyOnceWith(...LOST);
	});

	it.each([['old', [0, 1]], ['new', [1, 0]]])('keeps only the later process of a slot after a loss, the %s one asking first', async (_name, order) => {
		const n = randomUUID(), processes = [worker('slot', n)], other = worker('other', n);
		await Promise.all([processes[0].ready(), other.ready()]);
		processes.push(worker('slot', n));
		await processes[1].ready();
		await other.client.redis.del(...redisKeys(other.client, n));
		for (let i = 0; i < 4; i++) for (const at of order) await processes[at].ready().catch(() => {});
		await expect(processes[0].ready()).rejects.toMatchObject({ code: 'closed' });
		await other.ready();
		await expect(processes[1].revoke('person')).resolves.toBe(0);
		expect(processes[1].hooks.open(await upgrade('somebody'))).toBe(true);
	});

	it.each([['stream', 0], ['positions', 1], ['owners', 2], ['configuration', 3]])('lets a new process register without the %s and tells the others', async (_name, missing) => {
		const n = randomUUID(), other = worker('other', n), crashed = worker('slot', n);
		await Promise.all([other.ready(), crashed.ready()]);
		await other.revoke('person');
		await crashed.ready();
		const live = await upgrade('somebody');
		expect(other.hooks.open(live)).toBe(true);
		await other.client.redis.del(redisKeys(other.client, n)[missing]);
		const next = worker('slot', n);
		await next.ready();
		await other.ready();
		expect(live.end).toHaveBeenCalledExactlyOnceWith(...LOST);
		await next.ready();
		expect(next.hooks.open(await upgrade('somebody'))).toBe(true);
		await expect(next.revoke('somebody')).resolves.toBe(1);
	});

	it('settles when two slots have an old and a new process after a loss', async () => {
		const n = randomUUID(), olds = ['a', 'b'].map(id => worker(id, n));
		for (const w of olds) await w.ready();
		const news = ['a', 'b'].map(id => worker(id, n));
		for (const w of news) await w.ready();
		await news[0].client.redis.del(...redisKeys(news[0].client, n));
		const all = [...olds, ...news];
		for (let i = 0; i < 3; i++) for (const w of all) await w.ready().catch(() => {});
		const live = await Promise.all(news.map(() => upgrade('person')));
		for (const [i, w] of news.entries()) expect(w.hooks.open(live[i])).toBe(true);
		for (const w of all) await w.ready().catch(() => {});
		for (const w of olds) await expect(w.ready()).rejects.toMatchObject({ code: 'closed' });
		for (const ws of live) expect(ws.end).not.toHaveBeenCalled();
	});

	it.each([
		['the registration of the worker that knows it', async ({ early }) => early()],
		['the removal of all registrations', async ({ b, back }) => { await back(); await b.ready(); await back(); }],
		['the removal before the worker was back', async ({ b, back, before }) => { await back(); before.register = back; await b.ready(); }]
	])('tells every worker of a lost revocation when Redis also lost %s', async (_name, lose) => {
		const n = randomUUID(), c = worker('c', n);
		await c.ready();
		const early = await savePoint(c.client, n), before = {};
		const b = worker('b', n, {}, async (op, send) => {
			const first = before[op];
			delete before[op];
			await first?.();
			return send();
		});
		await b.ready();
		const back = await savePoint(c.client, n), live = await upgrade('person');
		expect(c.hooks.open(live)).toBe(true);
		await b.revoke('person');
		await lose({ early, back, b, before });
		await b.ready();
		await c.ready();
		expect(live.end).toHaveBeenCalledExactlyOnceWith(...LOST);
		const again = await upgrade('person');
		expect(c.hooks.open(again)).toBe(true);
		for (const w of [b, c, b, c]) await w.ready();
		expect(again.end).not.toHaveBeenCalled();
	});

	it('tells the other workers of a loss that only a replaced process knows', async () => {
		const n = randomUUID(), old = worker('slot', n), b = worker('b', n);
		await Promise.all([old.ready(), b.ready()]);
		const live = await upgrade('person');
		expect(b.hooks.open(live)).toBe(true);
		const back = await savePoint(b.client, n);
		await old.revoke('person');
		await back();
		const next = worker('slot', n);
		await next.ready();
		await expect(old.ready()).rejects.toMatchObject({ code: 'worker_replaced' });
		await b.ready();
		expect(live.end).toHaveBeenCalledExactlyOnceWith(...LOST);
		await next.ready();
		await expect(next.revoke('person')).resolves.toBe(0);
	});

	it('tells them also when Redis lost the removal of the registrations before the process was replaced', async () => {
		const n = randomUUID(), old = worker('slot', n), b = worker('b', n);
		await Promise.all([old.ready(), b.ready()]);
		const live = await upgrade('person'), back = await savePoint(b.client, n);
		expect(b.hooks.open(live)).toBe(true);
		await old.revoke('person');
		await back();
		await old.ready();
		await back();
		await worker('slot', n).ready();
		await expect(old.ready()).rejects.toMatchObject({ code: 'worker_replaced' });
		await b.ready();
		expect(live.end).toHaveBeenCalledExactlyOnceWith(...LOST);
	});

	it('leaves the other workers alone when a process is replaced', async () => {
		const n = randomUUID(), old = worker('slot', n), b = worker('b', n), records = collectDiagnostics();
		await Promise.all([old.ready(), b.ready()]);
		await old.revoke('somebody');
		const live = await upgrade('person'), next = worker('slot', n);
		await next.ready();
		await expect(old.ready()).rejects.toMatchObject({ code: 'worker_replaced' });
		expect(b.hooks.open(live)).toBe(true);
		for (const w of [b, next, b]) await w.ready();
		expect(live.end).not.toHaveBeenCalled();
		expect(records).toEqual([]);
	});

	it('ends nobody again who came back while the worker that found the loss still registered', async () => {
		const n = randomUUID(), b = worker('b', n);
		let back, again, found = false;
		const a = worker('a', n, {}, async (op, send) => {
			if (op === 'append' && back) { await back(); back = undefined; found = true; }
			else if (found) {
				found = false;
				await b.ready();
				again = await upgrade('person');
				expect(b.hooks.open(again)).toBe(true);
			}
			return send();
		});
		await Promise.all([a.ready(), b.ready()]);
		const before = await savePoint(a.client, n);
		await a.revoke('first');
		back = before;
		await a.revoke('second');
		await b.ready();
		expect(again.end).not.toHaveBeenCalled();
	});

	it.each([[false], [true]])('notices a lost entry whose acknowledgement was lost too, its author running: %s', async running => {
		const n = randomUUID();
		let back;
		const a = worker('a', n, {}, async (op, send) => {
			if (op !== 'ack' || !back) return send();
			await back();
			back = undefined;
			throw new Error('connection lost');
		});
		const author = worker('author', n), b = worker('b', n), c = worker('c', n), others = [b, c, ...running ? [author] : []];
		await Promise.all([a, author, b, c].map(w => w.ready()));
		const first = await upgrade('first'), second = await upgrade('second');
		expect(b.hooks.open(first)).toBe(true);
		expect(a.hooks.open(second)).toBe(true);
		const before = await savePoint(a.client, n);
		await author.revoke('first');
		if (!running) await author.destroy();
		back = before;
		await expect(a.ready()).rejects.toMatchObject({ code: 'transport_unavailable' });
		// Takes the number of the lost entry.
		await c.revoke('second');
		for (let i = 0; i < 2; i++) for (const w of [a, ...others]) await w.ready();
		expect(first.end).toHaveBeenCalledExactlyOnceWith(...LOST);
		expect(second.end).toHaveBeenCalledTimes(1);
	});

	it('notices that its own entry was lost before a read that was sent earlier', async () => {
		const n = randomUUID(), written = Promise.withResolvers(), b = worker('b', n), c = worker('c', n);
		let before;
		const a = worker('a', n, {}, async (op, send) => {
			if (!before) return send();
			if (op === 'read') await written.promise;
			if (op !== 'append') return send();
			const reply = await send(), back = before;
			// This read still names what the worker knew before its own entry.
			a.ready().catch(() => {});
			before = undefined;
			await back();
			await c.revoke('other');
			await c.revoke('another');
			written.resolve();
			return reply;
		});
		await Promise.all([a, b, c].map(w => w.ready()));
		const live = await upgrade('person');
		expect(b.hooks.open(live)).toBe(true);
		const point = await savePoint(a.client, n);
		const revoking = a.revoke('person');
		before = point;
		await revoking;
		await b.ready();
		expect(live.end).toHaveBeenCalledExactlyOnceWith(...LOST);
	});

	it('tells the others of an earlier loss when its slot was taken before it registered again', async () => {
		const n = randomUUID();
		let meanwhile;
		const old = worker('slot', n, {}, async (op, send) => {
			if (op === 'register' && meanwhile) await meanwhile();
			return send();
		});
		const b = worker('b', n);
		await Promise.all([old.ready(), b.ready()]);
		const live = await upgrade('person'), back = await savePoint(b.client, n);
		expect(b.hooks.open(live)).toBe(true);
		await old.revoke('person');
		await back();
		meanwhile = async () => { await back(); await worker('slot', n).ready(); };
		await expect(old.ready()).rejects.toMatchObject({ code: 'worker_replaced' });
		await b.ready();
		expect(live.end).toHaveBeenCalledExactlyOnceWith(...LOST);
	});

	it('takes a trimmed entry for no loss', async () => {
		const n = randomUUID(), options = { maxEvents: 1, windowMs: 30 }, a = worker('a', n, options), b = worker('b', n, options);
		await Promise.all([a.ready(), b.ready()]);
		const live = await upgrade('person'), records = collectDiagnostics();
		expect(b.hooks.open(live)).toBe(true);
		await a.revoke('first');
		await b.ready();
		await wait(50);
		await a.revoke('second');
		await b.ready();
		expect(live.end).not.toHaveBeenCalled();
		expect(records).toEqual([]);
	});

	it.each([
		['a running worker', 0], ['a running worker, the time of the last loss is gone too', 2], ['a new process', 0]
	])('starts anew once when the clock of Redis went back, found by %s', async (name, missing) => {
		const n = randomUUID(), workers = ['a', 'b', 'c'].map(id => worker(id, n));
		await Promise.all(workers.map(w => w.ready()));
		const { redis } = workers[0].client, keys = redisKeys(workers[0].client, n);
		// The last loss, noted by a clock that was an hour ahead.
		await redis.hset(keys[2], ':lost', String((Date.now() + 3600000) * 1000));
		for (const w of [...workers, ...workers]) await w.ready();
		await workers[0].revoke('somebody');
		for (const w of workers) await w.ready();
		await redis.del(keys[missing]);
		if (name === 'a new process') workers[0] = worker('a', n);
		await workers[0].ready();
		const live = await upgrade('person');
		expect(workers[0].hooks.open(live)).toBe(true);
		for (const w of [...workers, ...workers]) await w.ready();
		expect(live.end).not.toHaveBeenCalled();
	});

	it('gives the slot to the new process when the clock of Redis went back', async () => {
		const n = randomUUID(), old = worker('slot', n, {}, async (op, send) => {
			const reply = await send();
			if (op === 'observe') reply[1] = String(Number(reply[1]) + 3600000000);
			return reply;
		});
		await old.ready();
		const next = worker('slot', n);
		await next.ready();
		await expect(old.ready()).rejects.toMatchObject({ code: 'worker_replaced' });
		await expect(next.revoke('person')).resolves.toBe(0);
	});

	it('notices that the stream is gone before its first read', async () => {
		const n = randomUUID(), options = { maxEvents: 1, windowMs: 30 }, a = worker('a', n, options);
		await a.revoke('first');
		await wait(50);
		await a.revoke('second');
		await a.destroy();
		let lose = true;
		const w = worker('w', n, options, async (op, send) => {
			if (op === 'read' && lose) { lose = false; await a.client.redis.del(redisKeys(a.client, n)[0]); }
			return send();
		});
		await w.ready();
		const live = await upgrade('person');
		expect(w.hooks.open(live)).toBe(true);
		await worker('author', n, options).revoke('person');
		await w.ready();
		expect(live.end).toHaveBeenCalledExactlyOnceWith(4403, 'session_revoked');
	});

	it('tells the others of a loss that a new process sees in the position of a crashed one', async () => {
		const n = randomUUID(), b = worker('b', n);
		await b.ready();
		const live = await upgrade('person'), crashed = worker('slot', n);
		expect(b.hooks.open(live)).toBe(true);
		await crashed.revoke('person');
		await b.client.redis.del(redisKeys(b.client, n)[0]);
		await worker('slot', n).ready();
		await b.ready();
		expect(live.end).toHaveBeenCalledExactlyOnceWith(...LOST);
	});

	it('does not release a hold for an old revocation when a process crashed before its first read', async () => {
		const n = randomUUID(), options = { windowMs: 40 }, a = worker('a', n, options), old = worker('b', n, options);
		await Promise.all([a.ready(), old.ready()]);
		await a.revoke('completed');
		await old.ready();
		await wait(60);
		await expect(worker('b', n, options, async (op, send) => {
			if (op === 'read') throw new Error('crashed');
			return send();
		}).ready()).rejects.toMatchObject({ code: 'transport_unavailable' });
		const releaseHeld = vi.fn();
		await worker('b', n, { ...options, heldIdentities: () => ['completed'], releaseHeld }).ready();
		expect(releaseHeld).not.toHaveBeenCalled();
	});

	it('reports each loss', async () => {
		const n = randomUUID(), w = worker('a', n), records = collectDiagnostics();
		await w.ready();
		for (let i = 0; i < 2; i++) {
			await w.client.redis.del(...redisKeys(w.client, n));
			await w.ready();
		}
		expect(records.map(({ event }) => event)).toEqual(Array(2).fill('redis.revocation.history.lost'));
	});

	it.each([['before', 'register', false], ['after', 'read', true]])('does not end a new session for good whose upgrade started right %s the worker registered again', async (_name, during, admitted) => {
		const n = randomUUID(), other = worker('other', n);
		let armed = false, registered = false, crossing, second;
		const w = worker('a', n, {}, async (op, send) => {
			if (op === 'register' && armed) registered = true;
			if (op !== during || !registered) return send();
			armed = registered = false;
			const reply = op === 'register' ? await send() : undefined;
			crossing = await upgrade('person');
			second = await upgrade('second');
			await other.revoke('second');
			return reply ?? send();
		});
		await Promise.all([w.ready(), other.ready()]);
		await w.revoke('person');
		await other.ready();
		const inFlight = await upgrade('person');
		await w.client.redis.del(redisKeys(w.client, n)[2]);
		await other.ready();
		armed = true;
		await w.ready();
		expect(w.hooks.open(inFlight)).toBe(false);
		expect(inFlight.end).toHaveBeenCalledExactlyOnceWith(1013, 'Revocation state unavailable');
		expect(w.hooks.open(crossing)).toBe(admitted);
		expect(w.hooks.open(second)).toBe(false);
		expect(second.end).toHaveBeenCalledExactlyOnceWith(4403, 'session_revoked');
	});

	it('admits a new session at a new process that is still reading an old revocation', async () => {
		const n = randomUUID(), a = worker('a', n);
		await a.revoke('person');
		let crossing;
		const next = worker('next', n, {}, async (op, send) => {
			if (op === 'read') crossing ??= await upgrade('person');
			return send();
		});
		await next.ready();
		expect(next.hooks.open(crossing)).toBe(true);
	});

	it('refuses an upgrade in flight at a revocation that follows a loss under a number seen before', async () => {
		const n = randomUUID(), other = worker('other', n);
		for (const identity of ['first', 'second']) await other.revoke(identity);
		let armed = false, crossing;
		const w = worker('w', n, {}, async (op, send) => {
			if (op === 'register' && armed) armed = 'registered';
			else if (op === 'read' && armed === 'registered') {
				armed = false;
				crossing = await upgrade('person');
				await other.revoke('person');
			}
			return send();
		});
		await w.ready();
		await w.client.redis.del(...redisKeys(w.client, n));
		await other.ready();
		armed = true;
		await w.ready();
		expect(w.hooks.open(crossing)).toBe(false);
		expect(crossing.end).toHaveBeenCalledExactlyOnceWith(4403, 'session_revoked');
	});

	it('reports a loss that follows directly on the return of a process whose successor has retired', async () => {
		const n = randomUUID(), records = collectDiagnostics();
		let armed = false;
		const old = worker('slot', n, {}, async (op, send) => {
			if (op === 'register' && armed) armed = 'registered';
			else if (op === 'read' && armed === 'registered') {
				armed = false;
				await old.client.redis.del(...redisKeys(old.client, n));
			}
			return send();
		});
		await old.ready();
		const next = worker('slot', n);
		await next.ready();
		await next.destroy();
		armed = true;
		await expect(old.ready()).rejects.toMatchObject({ code: 'history_gap' });
		await old.ready();
		expect(records).toMatchObject([{ event: 'redis.revocation.history.lost', attributes: { reason: 'registration_missing' } }]);
	});

	it.each([['another slot', 'other'], ['an earlier process of the slot', 'slot']])('takes a missing registration for a loss when %s has retired before', async (_name, id) => {
		const n = randomUUID(), b = worker('b', n), retired = worker(id, n);
		await Promise.all([b.ready(), retired.ready()]);
		await retired.destroy();
		const early = await savePoint(b.client, n), w = worker('slot', n), live = await upgrade('person');
		await w.ready();
		expect(b.hooks.open(live)).toBe(true);
		await early();
		await w.ready();
		await b.ready();
		expect(live.end).toHaveBeenCalledExactlyOnceWith(...LOST);
	});

	it('leaves the other workers alone when a process slept through the life of its successor', async () => {
		const n = randomUUID(), old = worker('slot', n), b = worker('b', n), records = collectDiagnostics();
		await Promise.all([old.ready(), b.ready()]);
		const live = await upgrade('person'), slept = await upgrade('person'), next = worker('slot', n);
		expect(b.hooks.open(live)).toBe(true);
		expect(old.hooks.open(slept)).toBe(true);
		await next.ready();
		await next.destroy();
		await old.ready();
		await b.ready();
		expect(slept.end).toHaveBeenCalledExactlyOnceWith(...LOST);
		expect(live.end).not.toHaveBeenCalled();
		expect(records).toEqual([]);
		expect(old.hooks.open(await upgrade('person'))).toBe(true);
	});

	it('tells the others also when the successor of the process that knows the loss has retired', async () => {
		const n = randomUUID(), old = worker('slot', n), b = worker('b', n);
		await Promise.all([old.ready(), b.ready()]);
		const live = await upgrade('person'), back = await savePoint(b.client, n);
		expect(b.hooks.open(live)).toBe(true);
		await old.revoke('person');
		await back();
		const next = worker('slot', n), records = collectDiagnostics();
		await next.ready();
		await next.destroy();
		await old.ready();
		await b.ready();
		expect(live.end).toHaveBeenCalledExactlyOnceWith(...LOST);
		expect(records).toHaveLength(2);
	});

	it('stays closed while an entry cannot be read, reports it once and recovers when the keys are gone', async () => {
		const n = randomUUID(), w = worker('a', n), records = collectDiagnostics();
		await w.ready();
		const live = await upgrade('person'), keys = redisKeys(w.client, n);
		expect(w.hooks.open(live)).toBe(true);
		await w.client.redis.xadd(keys[0], '1-0', 'something', 'else');
		for (let i = 0; i < 3; i++) await expect(w.ready()).rejects.toMatchObject({ code: 'history_gap' });
		expect(live.end).toHaveBeenCalledExactlyOnceWith(...LOST);
		expect(w.hooks.open(await upgrade('person'))).toBe(false);
		await w.client.redis.del(...keys);
		await w.ready();
		expect(w.hooks.open(await upgrade('person'))).toBe(true);
		expect(records.map(({ event }) => event)).toEqual(['redis.revocation.history.lost']);
	});

	it('does not admit anybody until every close and release after a loss has worked', async () => {
		const n = randomUUID(), releaseHeld = vi.fn(), w = worker('a', n, { releaseHeld });
		await w.ready();
		const stuck = await upgrade('stuck'), other = await upgrade('other');
		stuck.end.mockImplementationOnce(() => { throw Error('busy'); });
		for (const ws of [stuck, other]) expect(w.hooks.open(ws)).toBe(true);
		await w.client.redis.del(...redisKeys(w.client, n));
		await expect(w.ready()).rejects.toMatchObject({ code: 'close_failed' });
		expect(w.hooks.open(await upgrade('somebody'))).toBe(false);
		await w.ready();
		expect(stuck.end.mock.calls).toEqual([LOST, LOST]);
		expect(other.end).toHaveBeenCalledExactlyOnceWith(...LOST);
		expect(w.hooks.open(await upgrade('somebody'))).toBe(true);
		// The peer vanished before the close handshake, so presence holds it now.
		releaseHeld.mockClear();
		w.hooks.close(other, { code: 1006 });
		w.hooks.close(stuck, { code: 1013 });
		expect(releaseHeld.mock.calls).toEqual([['other']]);
	});
});

describe('identity revocation closes that are no revocation', () => {
	it('refuses identities past maxTracked with a code to retry and reports it once', async () => {
		const w = worker('a', randomUUID(), { maxTracked: 2 }), records = collectDiagnostics();
		await w.ready();
		const people = [await upgrade('first'), await upgrade('second')];
		for (const ws of people) expect(w.hooks.open(ws)).toBe(true);
		for (let i = 0; i < 2; i++) {
			const third = await upgrade('third');
			expect(w.hooks.open(third)).toBe(false);
			expect(third.end).toHaveBeenCalledExactlyOnceWith(1013, 'Too many identities');
		}
		expect(w.hooks.open(await upgrade('first'))).toBe(true);
		expect(w.hooks.open(await upgrade(null))).toBe(true);
		w.hooks.close(people[1], { code: 1001 });
		expect(w.hooks.open(await upgrade('third'))).toBe(true);
		expect(records).toMatchObject([{ event: 'redis.revocation.tracked.full', attributes: { maxTracked: 2 } }]);
		expect(records[0].message).toContain('maxTracked');
	});

	it('ends connections with a restart code on destroy, but whoever was revoked with the revocation', async () => {
		const n = randomUUID(), a = worker('a', n), b = worker('b', n);
		await Promise.all([a.ready(), b.ready()]);
		const revoked = await upgrade('person'), other = await upgrade('other'), visitor = await upgrade(null);
		for (const ws of [revoked, other, visitor]) expect(b.hooks.open(ws)).toBe(true);
		for (let i = 0; i < 2; i++) revoked.end.mockImplementationOnce(() => { throw Error('busy'); });
		await a.revoke('person', { reason: 'user_banned' });
		await expect(b.ready()).rejects.toMatchObject({ code: 'close_failed' });
		await expect(b.destroy()).rejects.toMatchObject({ code: 'close_failed' });
		await b.destroy();
		expect(revoked.end.mock.calls).toEqual(Array(3).fill([4403, 'user_banned']));
		expect(other.end).toHaveBeenCalledExactlyOnceWith(1012, 'Server restarting');
		expect(visitor.end).not.toHaveBeenCalled();
		const late = await upgrade('other');
		expect(b.hooks.open(late)).toBe(false);
		expect(late.end).toHaveBeenCalledExactlyOnceWith(1013, 'Revocation state unavailable');
	});

	it('gives a person who was revoked the revocation also while Redis is away', async () => {
		const w = worker('a', randomUUID());
		await w.ready();
		const inFlight = await upgrade('person');
		await w.revoke('person');
		const ended = once(w.client.redis, 'end');
		w.client.redis.disconnect();
		await ended;
		expect(w.hooks.open(inFlight)).toBe(false);
		expect(inFlight.end).toHaveBeenCalledExactlyOnceWith(4403, 'session_revoked');
	});
});

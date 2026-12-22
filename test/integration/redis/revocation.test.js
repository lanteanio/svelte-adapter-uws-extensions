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
afterEach(async () => {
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
		expect(offline.end).toHaveBeenCalledWith(4403, 'policy');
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
		expect(live.end).toHaveBeenCalledWith(4403, 'policy');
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
		const successor = worker('slot', n);
		await successor.ready();
		await expect(old.ready()).rejects.toMatchObject({ code: 'worker_replaced' });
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
		expect(live.end).toHaveBeenCalledWith(4403, 'policy');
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

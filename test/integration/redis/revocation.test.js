import { afterEach, describe, expect, it, vi } from 'vitest';
import { once } from 'node:events';
import { randomBytes, randomUUID } from 'node:crypto';
import { setTimeout as wait } from 'node:timers/promises';
import { createBackendClient } from '../helpers/backend.js';
import { createRevocation, RevocationError } from '../../../src/redis/revocation.js';

const clients = [], registries = [];
const secret = randomBytes(32);
function worker(workerId, namespace, options = {}) {
	const client = createBackendClient({ keyPrefix: 'rt2454:' });
	const registry = createRevocation(client, {
		key: data => data.identity, secret, workerId, namespace, pollIntervalMs: 60000, ...options
	});
	clients.push(client);
	registries.push(registry);
	return { client, ...registry };
}
function socket(identity) { return { getUserData: () => ({ identity }), end: vi.fn() }; }
const redisKeys = (client, namespace) => {
	const base = client.key('revocation:{' + Buffer.from(JSON.stringify(namespace)).toString('base64url') + '}');
	return ['events', 'readers', 'owners', 'configuration'].map(name => base + ':' + name);
};
afterEach(async () => {
	await Promise.allSettled(registries.splice(0).map(registry => registry.destroy()));
	await Promise.allSettled(clients.splice(0).map(client => client.quit()));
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

	it('refuses invalid identities and reasons with redacted errors', async () => {
		const w = worker('one', randomUUID());
		await w.ready();
		await expect(w.revoke('')).rejects.toBeInstanceOf(RevocationError);
		await expect(w.revoke('private', { reason: 'user-private-value' })).rejects.toMatchObject({ code: 'invalid_reason' });
	});
});

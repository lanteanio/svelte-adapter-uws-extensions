/**
 * A Redis Cluster the application built, whose nodes start refusing its
 * login while it is connected, against a real Redis Cluster.
 *
 * ioredis attaches the refused command to its error, arguments included, and
 * fails every command queued behind a refused AUTH with that one error, whose
 * arguments are the user name and the password. The Cluster opens its node
 * connections itself, so the package cleans each of them once a store has
 * the client. Here an ACL user is created on every node, the Cluster logs in
 * with it, and then every node changes the user's password and drops its
 * connections: the next commands of the stores meet the refusal. Whatever
 * they reject with must hold neither the password nor a key.
 */
import { describe, it, expect, beforeAll, afterAll, vi } from 'vitest';
import { inspect } from 'node:util';
import { randomBytes } from 'node:crypto';
import { clusterClient } from '../helpers/cluster-client.js';
import { createRateLimit, createCompositeRateLimit } from '../../../src/redis/ratelimit.js';
import { createDistributedLock } from '../../../src/redis/lock.js';
import { createAggregateGenerationStore } from '../../../src/redis/aggregate-generations.js';

const PREFIX = 'inttest-cmderr-cluster:';
const USER = 'inttest-cmderr-cluster';
const PASSWORD = 'canary-cluster-pw-3391';
const ROTATED = 'canary-rotated-pw-6604';

/** Every error reachable from `error`, itself included. */
function reachable(error, seen = new Set()) {
	if (!(error instanceof Error) || seen.has(error)) return seen;
	seen.add(error);
	for (const key of Reflect.ownKeys(error)) {
		const value = error[key];
		if (Array.isArray(value)) for (const item of value) reachable(item, seen);
		else reachable(value, seen);
	}
	return seen;
}

describe('a Cluster the application built, after its nodes refuse its login (cluster)', () => {
	/** @type {import('ioredis').Cluster} */
	let admin;
	/** @type {any[]} */
	let nodes = [];

	beforeAll(async () => {
		admin = clusterClient();
		await admin.cluster('INFO');
		nodes = admin.nodes('all');
		expect(nodes.length).toBeGreaterThan(1);
		for (const node of nodes) await node.acl('SETUSER', USER, 'reset', 'on', '>' + PASSWORD, '~*', '&*', '+@all');
	});

	afterAll(async () => {
		vi.restoreAllMocks();
		for (const node of nodes) await node.acl('DELUSER', USER).catch(() => {});
		await admin.quit().catch(() => admin.disconnect());
	});

	it('limiter, composite limiter, lock and aggregate generation store calls reject without the password', async () => {
		for (const method of ['error', 'warn']) vi.spyOn(console, method).mockImplementation(() => {});
		const cluster = clusterClient({ redisOptions: { username: USER, password: PASSWORD } });
		cluster.on('error', () => {});
		const client = { redis: cluster, keyPrefix: PREFIX, key: (k) => PREFIX + k, duplicate: () => cluster.duplicate() };
		const token = randomBytes(16).toString('hex');
		const limiter = createRateLimit(client, { points: 1000, interval: 60000, keyBy: () => token });
		const composite = createCompositeRateLimit(client, { dimensions: {
			account: { points: 1000, interval: 60000, keyBy: () => token },
			device: { points: 1000, interval: 60000, keyBy: () => 'device-' + token }
		} });
		const lock = createDistributedLock(client, {});
		const generations = createAggregateGenerationStore(client, { namespace: 'cmderr' });
		try {
			// Logged in on every master it uses.
			expect((await limiter.consume({ getUserData: () => ({}) })).allowed).toBe(true);
			await limiter.reset(token);

			const master = cluster.nodes('master')[0];
			for (const node of nodes) {
				await node.acl('SETUSER', USER, 'resetpass', '>' + ROTATED);
				await node.client('KILL', 'USER', USER);
			}

			// A Cluster may collapse node AUTH failures into "Connection is
			// closed" when routing store commands. Check an actual queued
			// command on a duplicate of its protected master connection too.
			const copy = master.duplicate({ lazyConnect: true, retryStrategy: () => null });
			copy.on('error', () => {});
			let refused;
			try { refused = await copy.get(token).then(() => null, error => error); }
			finally { copy.disconnect(); }
			expect(refused?.message).toMatch(/WRONGPASS|NOAUTH/);
			const errors = [refused];
			const operations = [
				() => limiter.reset(token),
				() => limiter.ban(token, 1000),
				() => limiter.unban(token),
				() => composite.reset('account', token),
				() => lock.withLock('job:' + token, async () => 'ran'),
				() => generations.readGeneration('topic-' + token)
			];
			for (const call of operations) {
				const error = await call().then(() => null, e => e);
				expect(error).toBeInstanceOf(Error);
				errors.push(error);
			}
			for (const error of errors) {
				const text = inspect(error, { depth: 4 });
				expect(text).not.toContain(PASSWORD);
				expect(text).not.toContain(ROTATED);
				expect(text).not.toContain(token);
				for (const member of reachable(error)) {
					expect(member.command === undefined || !('args' in member.command)).toBe(true);
				}
			}
		} finally {
			cluster.disconnect();
		}
	});
});

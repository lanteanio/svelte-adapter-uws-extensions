import { afterEach, describe, expect, it, vi } from 'vitest';
import { WS_SESSION_ID } from 'svelte-adapter-uws/testing';
import { createCursor } from '../../src/redis/cursor.js';
import { createDeadLetter as createRedisDeadLetter } from '../../src/redis/dead-letter.js';
import { createIdempotencyStore as createRedisIdempotency } from '../../src/redis/idempotency.js';
import { createPresence } from '../../src/redis/presence.js';
import { createRateLimit } from '../../src/redis/ratelimit.js';
import { createConnectionRegistry } from '../../src/redis/registry.js';
import { createStreamReplay } from '../../src/redis/replay-stream.js';
import { createReplay as createRedisReplay } from '../../src/redis/replay.js';
import { createDistributedSession } from '../../src/redis/session.js';
import { createDeadLetter as createPgDeadLetter } from '../../src/postgres/dead-letter.js';
import { createIdempotencyStore as createPgIdempotency } from '../../src/postgres/idempotency.js';
import { createReplay as createPgReplay } from '../../src/postgres/replay.js';
import { createTaskRunner } from '../../src/postgres/tasks.js';
import { mockPlatform } from './mock-platform.js';
import { mockWs } from './mock-ws.js';

// Every tenant value an erasure must refuse instead of guessing a scope.
const REFUSED = [undefined, '', 5, { id: 'acme' }, false, 'a/b', 'acme corp', 'a'.repeat(65)];
const TENANTS = ['acme', 'acme.com', 'acme:eu'];
const SPECIAL = 'a"b\'*c?d[e]\\f:g/h%_';
// What a glob, a LIKE pattern or a prefix match would take for SPECIAL.
const NEAR = ['a"b\'XcYde\\f:g/h%_', 'a"b\'*c?d[e]\\f:g/hXY', SPECIAL + ':x', 'a"b\'*c?d[e]\\f'];

const topicOf = tenant => tenant === null ? 'lobby' : `@t/${tenant}/room`;
// JSON has no bigint, so an extractor builds it from this form.
const pack = user => typeof user === 'bigint' ? { bigint: String(user) } : user;
const unpack = user => user?.bigint === undefined ? user : BigInt(user.bigint);
// The topic of an application event names its tenant, a shared one does not.
const extractors = {
	forgetUserId({ data }) {
		if (!Object.hasOwn(data, 'user')) throw new TypeError('not an event of the application');
		return unpack(data.user);
	},
	forgetTenantId: ({ data }) => data.tenant
};
const strict = { tenants: { refused: REFUSED } };
// These refuse the tenant before they look at the user id or their options.
const topicScoped = { ...strict, validatesFirst: true };

/**
 * One entry per store: `module` below src, `open(client, options)` returning
 * `store` and `write(tenant, user)`, which stores one record and returns a
 * function telling whether that record is still there.
 *
 * A store that differs on purpose says so with a `reason`:
 * `tenants` lists the refused values, those it matches exactly and those it
 * reads as the untenanted scope, `noBigint` that it cannot hold a bigint id, and
 * `ignoresTenant` the option without which it does not look at the tenant.
 * `bare` are the options of the same store without an extractor.
 * `asks` names further questions, which need `write(tenant, user, topic)` or
 * `announce(topic, key)` for the entry of a room owner.
 */
function topicStore(store, add, list) {
	let next = 0;
	return {
		store,
		async write(tenant, user, topic = topicOf(tenant)) {
			const id = ++next;
			await add(topic, 'saved', { id, tenant, user: pack(user) });
			return async () => (await list(topic)).some(record => record.data.id === id);
		},
		async announce(topic, key) {
			await add(topic + ':owner', 'set', { key, reason: 'claimed' });
			return async () => (await list(topic + ':owner')).some(record => record.data.key === key);
		}
	};
}
const replay = create => (client, options) => {
	const store = create(client, { ...extractors, ...options });
	return topicStore(store, (topic, event, data) => store.publish(mockPlatform(), topic, event, data), topic => store.since(topic, 0));
};
const deadLetter = create => (client, options) => {
	const store = create(client, { ...extractors, ...options });
	return topicStore(store,
		(topic, event, data) => store.add({ webhookId: 'hook', topic, event, data, attempts: 1, error: 'refused', failedAt: 0 }),
		topic => store.list({ topic, limit: 100 }));
};
const idempotency = create => (client, options) => {
	const store = create(client, options);
	let next = 0;
	return {
		store,
		async write(tenant, user) {
			const key = 'result-' + ++next;
			const slot = await store.acquire(key, 60, { user, tenant });
			await slot.commit(key);
			return async () => {
				const slot = await store.acquire(key, 60);
				if (slot.acquired) await slot.abort();
				return !slot.acquired;
			};
		}
	};
};
const exactTenants = {
	refused: [undefined, ''], exact: REFUSED.slice(2),
	reason: 'the whole tenant is part of the stored key, so no value can reach another tenant'
};
const qualifiedOnly = option => ({ option, reason: `without ${option} the records carry no tenant and the user id alone names the user` });

function openRegistry(client, identity) {
	const platform = mockPlatform();
	const store = createConnectionRegistry(client, { ...identity, heartbeat: 60000, attributes: ws => ({ socket: ws.getUserData().socket }) });
	const qualified = identity.identifyIdentity !== undefined;
	let next = 0;
	return {
		store,
		async write(tenant, user) {
			const socket = 'socket-' + ++next;
			const ws = mockWs({ tenant, user, socket });
			ws.getUserData()[WS_SESSION_ID] = socket;
			await store.hooks.open(ws, { platform });
			// The instance holding the socket has its own index, which routes to
			// the user even when Redis no longer knows them.
			return async () => {
				const stored = await store.lookup(qualified ? { tenantId: tenant, userId: String(user) } : String(user)) !== null;
				const reached = await store.sendTo({ socket }, 'news', 'changed', {}) === 1;
				expect({ reached, stored }).toEqual({ reached: stored, stored });
				return stored;
			};
		}
	};
}

function openSession(client, extractor) {
	const store = createDistributedSession(client, { refreshOnGet: false, ...extractor });
	let next = 0;
	return {
		store,
		async write(tenant, user) {
			const token = 'token-' + ++next;
			await store.set(token, { tenant, user: pack(user) });
			return async () => await store.get(token) !== null;
		}
	};
}

function openTasks(client, options, extractor) {
	const store = createTaskRunner(client, { recoveryInterval: 0, cleanupInterval: 0, dispatchInterval: 0, ...options, ...extractor });
	return {
		store,
		async write(tenant, user) {
			const id = await store.enqueue('job', { input: { tenant, user: pack(user) } });
			return async () => (await store.list({ limit: 1000 })).some(row => row.id === id);
		}
	};
}
const identityOf = data => ({ tenantId: data.tenant, userId: unpack(data.user) });

export const REDIS_STORES = [
	{
		module: 'redis/presence.js',
		...topicScoped,
		noBigint: 'an identity is sent to clients as JSON',
		open(client) {
			const store = createPresence(client, { heartbeat: 60000, topicThrottle: 0, consistencyAuditIntervalMs: 60000 });
			return {
				store,
				async write(tenant, user) {
					await store.join(mockWs({ id: user }), topicOf(tenant), mockPlatform());
					return async () => (await store.list(topicOf(tenant))).some(member => member.id === user);
				}
			};
		}
	},
	{
		module: 'redis/cursor.js',
		...topicScoped,
		noBigint: 'an identity is sent to clients as JSON',
		open(client) {
			const store = createCursor(client, { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0, binary: false });
			const platform = mockPlatform();
			return {
				store,
				async write(tenant, user) {
					const ws = mockWs({ id: user }), topic = topicOf(tenant);
					await store.attach(ws, topic, platform);
					store.update(ws, topic, { x: 1, y: 2 }, platform);
					const alive = async () => (await store.list(topic)).some(entry => entry.user?.id === user);
					// The position is written after update() has returned.
					await vi.waitFor(async () => expect(await alive()).toBe(true), { timeout: 5000, interval: 5 });
					return alive;
				}
			};
		}
	},
	{
		module: 'redis/registry.js',
		...strict,
		ignoresTenant: qualifiedOnly('identifyIdentity'),
		open: client => openRegistry(client, { identifyIdentity: ws => ({ tenantId: ws.getUserData().tenant, userId: ws.getUserData().user }) }),
		openPlain: client => openRegistry(client, { identify: ws => ws.getUserData().user })
	},
	{
		module: 'redis/ratelimit.js',
		tenants: {
			refused: [5, { id: 'acme' }, false], exact: ['a/b', 'acme corp', 'a'.repeat(65)], untenanted: [undefined, ''],
			reason: 'a connection without a tenant has no attribution at all, and the bucket key holds the whole tenant'
		},
		open(client) {
			const store = createRateLimit(client, { points: 2, interval: 60000, keyBy: ws => ws.user, tenant: ws => ws.tenant });
			return {
				store,
				async write(tenant, user) {
					await store.consume({ tenant, user }, 2);
					return async () => !(await store.peek({ tenant, user })).allowed;
				}
			};
		}
	},
	{ module: 'redis/idempotency.js', tenants: exactTenants, open: idempotency(createRedisIdempotency) },
	{ module: 'redis/dead-letter.js', ...topicScoped, bare: { ttlMs: 60000 }, asks: ['shared'], open: deadLetter(createRedisDeadLetter) },
	{ module: 'redis/replay.js', ...topicScoped, bare: { ttlSeconds: 60 }, asks: ['shared', 'owners'], open: replay(createRedisReplay) },
	{ module: 'redis/replay-stream.js', ...topicScoped, bare: { ttlSeconds: 60 }, asks: ['shared', 'owners'], open: replay(createStreamReplay) },
	{
		module: 'redis/session.js',
		...strict,
		ignoresTenant: qualifiedOnly('forgetIdentity'),
		open: client => openSession(client, { forgetIdentity: identityOf }),
		openPlain: client => openSession(client, { forgetUserId: data => unpack(data.user) })
	}
];

export const POSTGRES_STORES = [
	{ module: 'postgres/idempotency.js', tenants: exactTenants, open: idempotency(createPgIdempotency) },
	{ module: 'postgres/dead-letter.js', ...topicScoped, bare: { ttlMs: 60000 }, asks: ['shared'], open: deadLetter(createPgDeadLetter) },
	{ module: 'postgres/replay.js', ...topicScoped, bare: { ttlSeconds: 60 }, asks: ['shared', 'owners'], open: replay(createPgReplay) },
	{
		module: 'postgres/tasks.js',
		...strict,
		ignoresTenant: qualifiedOnly('forgetIdentity'),
		open: (client, options) => openTasks(client, options, { forgetIdentity: identityOf }),
		openPlain: (client, options) => openTasks(client, options, { forgetUserId: input => unpack(input.user) })
	}
];

/** Write the records and return a function listing the labels of those left. */
async function seed(harness, records) {
	const written = [];
	for (const [label, tenant, user] of records) written.push([label, await harness.write(tenant, user)]);
	const left = async () => {
		const there = await Promise.all(written.map(([, alive]) => alive()));
		return written.filter((_, i) => there[i]).map(([label]) => label);
	};
	expect(await left()).toEqual(records.map(([label]) => label));
	return left;
}

const show = value => typeof value === 'string' ? `'${value.slice(0, 12)}'` : JSON.stringify(value) ?? 'undefined';

// Each question uses users of its own, so all of them can run on one store.
const questions = {
	async 'erases the user in the given tenant or the untenanted scope only'({ store, ...harness }) {
		const left = await seed(harness, [
			['none', null, 'ann'], ...TENANTS.map(tenant => [tenant, tenant, 'ann']),
			['none bob', null, 'bob'], ['acme bob', 'acme', 'bob']
		]);
		expect(await store.purgeUser('acme', 'ann')).toBe(1);
		expect(await left()).toEqual(['none', 'acme.com', 'acme:eu', 'none bob', 'acme bob']);
		expect(await store.purgeUser(null, 'ann')).toBe(1);
		expect(await left()).toEqual(['acme.com', 'acme:eu', 'none bob', 'acme bob']);
		for (const tenant of ['acme.com', 'acme:eu']) expect(await store.purgeUser(tenant, 'ann')).toBe(1);
		expect(await store.purgeUser('other', 'bob')).toBe(0);
		expect(await left()).toEqual(['none bob', 'acme bob']);
	},

	async 'refuses a tenant it cannot match and removes nothing'({ store, ...harness }, { tenants, validatesFirst }) {
		const left = await seed(harness, [['none', null, 'cid'], ['acme', 'acme', 'cid']]);
		for (const tenant of tenants.refused) {
			const error = await store.purgeUser(tenant, 'cid').then(() => null, reason => reason);
			expect(error, show(tenant)).toBeInstanceOf(TypeError);
			expect(error.message).not.toContain('cid');
			if (validatesFirst) await expect(store.purgeUser(tenant, ''), show(tenant)).rejects.toThrow(TypeError);
		}
		expect(await left()).toEqual(['none', 'acme']);
		// The values a store accepts instead reach exactly their own records.
		for (const tenant of tenants.exact ?? []) {
			const own = await seed(harness, [[show(tenant), tenant, 'cid']]);
			expect(await store.purgeUser(tenant, 'cid'), show(tenant)).toBe(1);
			expect(await own()).toEqual([]);
			expect(await left()).toEqual(['none', 'acme']);
		}
		for (const tenant of tenants.untenanted ?? []) {
			const own = await seed(harness, [[show(tenant), null, 'dora']]);
			expect(await store.purgeUser(tenant, 'dora'), show(tenant)).toBe(1);
			expect(await own()).toEqual([]);
		}
	},

	async 'finds a number and a bigint by their text'({ store, ...harness }, { noBigint }) {
		const left = await seed(harness, [
			['42', 'acme', 42], ['7', 'acme', 7], ['none 42', null, 42],
			...(noBigint ? [] : [['42n', 'acme.com', 42n], ['7n', 'acme.com', 7n]])
		]);
		const others = noBigint ? [] : ['42n', '7n'];
		expect(await store.purgeUser('acme', '42')).toBe(1);
		expect(await left()).toEqual(['7', 'none 42', ...others]);
		expect(await store.purgeUser(null, '42')).toBe(1);
		expect(await left()).toEqual(['7', ...others]);
		if (noBigint) return;
		expect(await store.purgeUser('acme.com', '42')).toBe(1);
		expect(await left()).toEqual(['7', '7n']);
	},

	async 'takes special characters in a user id literally'({ store, ...harness }) {
		const left = await seed(harness, [
			['special', 'acme', SPECIAL], ['none special', null, SPECIAL], ...NEAR.map(user => [user, 'acme', user])
		]);
		expect(await store.purgeUser('acme', SPECIAL)).toBe(1);
		expect(await left()).toEqual(['none special', ...NEAR]);
		expect(await store.purgeUser(null, SPECIAL)).toBe(1);
		expect(await left()).toEqual(NEAR);
	},

	async 'erases a user whose id is a name of every object'({ store, ...harness }) {
		const names = ['__proto__', 'constructor', 'prototype', 'toString', '__conn:user:constructor'];
		const left = await seed(harness, names.flatMap(name => [[name, null, name], ['acme ' + name, 'acme', name]]));
		for (const name of names) expect(await store.purgeUser('acme', name), name).toBe(1);
		expect(await left()).toEqual(names);
		for (const name of names) expect(await store.purgeUser(null, name), name).toBe(1);
		expect(await left()).toEqual([]);
	}
};

const furtherQuestions = {
	shared: ['tells tenants apart on a shared topic', async ({ store, write }) => {
		const topic = '@s/gallery';
		const left = await seed({ write: (tenant, user) => write(tenant, user, topic) }, [
			['none', null, 'gus'], ['acme', 'acme', 'gus'], ['globex', 'globex', 'gus'],
			['acme 42', 'acme', 42], ['acme special', 'acme', SPECIAL], ['pair', null, '["acme","gus"]']
		]);
		expect(store.sharedParticipantKeys).toBe(true);
		expect(await store.purgeUser('acme', 'gus')).toBe(1);
		expect(await left()).toEqual(['none', 'globex', 'acme 42', 'acme special', 'pair']);
		expect(await store.purgeUser(null, 'gus')).toBe(1);
		expect(await store.purgeUser('acme', '42')).toBe(1);
		expect(await store.purgeUser('acme', SPECIAL)).toBe(1);
		expect(await left()).toEqual(['globex', 'pair']);
	}],
	owners: ['erases the room owner entries of the user', async ({ store, announce }) => {
		const left = await seed({ write: announce }, [
			['room', 'room', 'hal'], ['room of ida', 'room', 'ida'], ['left without an owner', 'room', null],
			['acme', '@t/acme/room', 'hal'], ['acme.com', '@t/acme.com/room', 'hal'],
			['shared', '@s/hall', 'hal'], ['shared acme', '@s/hall', '@t/acme/hal'], ['shared acme.com', '@s/hall', '@t/acme.com/hal'],
			['shared lookalike', '@s/hall', '__auth_@t/acme/hal']
		]);
		expect(await store.purgeUser('acme', 'hal')).toBe(2);
		expect(await left()).toEqual(['room', 'room of ida', 'left without an owner', 'acme.com', 'shared', 'shared acme.com', 'shared lookalike']);
		expect(await store.purgeUser(null, 'hal')).toBe(2);
		expect(await store.purgeUser(null, '@t/acme/hal')).toBe(1);
		expect(await left()).toEqual(['room of ida', 'left without an owner', 'acme.com', 'shared acme.com']);
	}]
};
const questionsFor = ({ asks = [] }) => [...Object.entries(questions), ...asks.map(name => furtherQuestions[name])];

async function plainQuestion({ store, ...harness }) {
	const left = await seed(harness, [['eve', null, 'eve'], ['43', null, 43], ['44n', null, 44n], ['finn', null, 'finn']]);
	expect(await store.purgeUser('acme', 'eve')).toBe(1);
	expect(await store.purgeUser(null, '43')).toBe(1);
	expect(await store.purgeUser(null, '44')).toBe(1);
	expect(await left()).toEqual(['finn']);
}

/** Every question as a test of its own, for the in-memory stand-ins. */
export function purgeUserContract(entry, createClient, options) {
	describe(`purgeUser: ${entry.module}`, () => {
		let harness;
		afterEach(() => harness.store.destroy?.());
		for (const [name, ask] of questionsFor(entry)) {
			it(name, async () => {
				harness = entry.open(createClient(), options);
				await ask(harness, entry);
			});
		}
		if (entry.bare) {
			it('refuses the same tenants without an extractor', async () => {
				harness = entry.open(createClient(), { ...options, ...entry.bare, forgetUserId: undefined, forgetTenantId: undefined });
				for (const tenant of entry.tenants.refused) await expect(harness.store.purgeUser(tenant, 'ann'), show(tenant)).rejects.toThrow(TypeError);
				if (entry.asks.includes('owners')) await furtherQuestions.owners[1](harness);
			});
		}
		if (entry.openPlain) {
			it(`ignores the tenant without ${entry.ignoresTenant.option}`, async () => {
				harness = entry.openPlain(createClient(), options);
				await plainQuestion(harness);
			});
		}
	});
}

/** All questions in one test, for a real server. */
export function purgeUserLiveContract(entry, createClient, options) {
	it(`purgeUser: ${entry.module}`, async () => {
		const client = createClient();
		const run = async (harness, ask) => {
			try { await ask(harness); } finally { await harness.store.destroy?.(); }
		};
		await run(entry.open(client, options), async harness => {
			for (const [, ask] of questionsFor(entry)) await ask(harness, entry);
		});
		if (entry.openPlain) await run(entry.openPlain(client, options), plainQuestion);
	});
}

import { randomUUID } from 'node:crypto';
import { afterAll, beforeAll, beforeEach, expect, it } from 'vitest';
import { createPgClient, postgresMigrations, validateSchema } from 'svelte-adapter-uws-extensions/postgres';
import { createForgetClusterStore } from 'svelte-adapter-uws-extensions/postgres/forget-jobs';
import { forgetFixtureMigrations } from '../helpers/postgres-schema.js';

const table = 'svti_test_cluster', requests = table + '_requests', documents = table + '_documents';
const namespace = 'primary', workers = ['bravo', 'alpha'];
const a = randomUUID(), b = randomUUID();
const complete = { status: 'completed', rowsAffected: 3, surfaces: { presence: 3 } };
const failed = { status: 'failed', rowsAffected: 0, surfaces: {} };
const intent = (origin = 'alpha') => ({
	id: randomUUID(), origin, shared: ['store'],
	run: { userId: 'private-user\0\ud800', tenantId: 'tenant', cascade: { crdt: ['document'] },
		aggregateErasure: { namespace: 'main', sequence: '9007199254740993' } }
});
const connect = () => createPgClient({ connectionString: process.env.INTEGRATION_POSTGRES_URL, autoShutdown: false });
const make = (client, options) => createForgetClusterStore(client, { namespace, workers, table, autoMigrate: false, ...options });
let first, second;
const row = async id => (await first.query(`SELECT * FROM ${requests} WHERE namespace=$1 AND id=$2`, [namespace, id])).rows[0];

beforeAll(async () => {
	if (!process.env.INTEGRATION_POSTGRES_URL) throw new Error('INTEGRATION_POSTGRES_URL is required');
	first = connect();
	second = connect();
	await make(first, { autoMigrate: true }).ready();
});
beforeEach(() => first.query(`TRUNCATE ${requests}, ${table}, ${documents}`));
afterAll(async () => {
	try {
		await first.query(`DROP TABLE IF EXISTS ${requests}, ${table}, ${documents}`);
		await forgetFixtureMigrations(first, [table]);
	} finally { await Promise.all([first.end(), second.end()]); }
});

it('validates every table and observes a changed companion schema without running DDL', async () => {
	const scope = { store: 'forget-cluster', table };
	expect(postgresMigrations(scope).map(v => v.version)).toEqual([1, 2, 3]);
	await validateSchema(second, scope);
	const store = make(second);
	await store.ready();
	await first.query(`ALTER TABLE ${requests} RENAME COLUMN owed TO missing`);
	try {
		expect((await store.recheck()).state).toBe('failed');
		await expect(make(first).join('alpha', a)).rejects.toThrow(/owed/);
	} finally { await first.query(`ALTER TABLE ${requests} RENAME COLUMN missing TO owed`); }
	expect(await store.recheck()).toEqual({ state: 'ready', error: null });
});

it('rejects crash-volatile ownership and inbox tables and out-of-order serial allocation', async () => {
	const scope = { store: 'forget-cluster', table };
	for (const relation of [table, requests, documents]) {
		await first.query(`ALTER TABLE ${relation} SET UNLOGGED`);
		try {
			await expect(validateSchema(second, scope)).rejects.toThrow(/permanent logged table/);
		} finally { await first.query(`ALTER TABLE ${relation} SET LOGGED`); }
	}
	const sequence = requests + '_sequence_seq';
	for (const change of ['CACHE 10', 'CYCLE']) {
		await first.query(`ALTER SEQUENCE ${sequence} ${change}`);
		try {
			await expect(make(second).ready()).rejects.toThrow(/NO CYCLE and CACHE 1/);
		} finally { await first.query(`ALTER SEQUENCE ${sequence} NO CYCLE CACHE 1`); }
	}
	await validateSchema(second, scope);
});

it('fences concurrent claimants and stale operations and isolates namespace rosters', async () => {
	const left = make(first), right = make(second, { workers: ['alpha', 'bravo'] });
	const results = await Promise.allSettled([left.join('alpha', a), right.join('alpha', b)]);
	expect(results.filter(r => r.status === 'fulfilled')).toHaveLength(1);
	const owner = await left.owner('alpha'), next = owner === a ? b : a;
	expect(owner).toBe(results[0].status === 'fulfilled' ? a : b);
	await expect(right.join('alpha', next, randomUUID())).rejects.toThrow(`worker slot alpha is still held by ${owner}`);
	await expect(right.join('alpha', next, null)).rejects.toThrow("replace: await store.owner('alpha')");
	expect(await right.join('alpha', next, owner)).toBe(true);
	expect(await left.leave('alpha', owner)).toBe(false);
	const request = intent();
	for (const op of [() => left.begin('alpha', owner, request), () => left.pending('alpha', owner, 1),
		() => left.record('alpha', owner, request.id, complete)]) await expect(op()).rejects.toThrow(/ownership/);
	await expect(make(second, { workers: ['alpha'] }).get(request.id)).rejects.toThrow(/roster/);
	expect(await make(second, { namespace: 'other', workers: ['alpha'] }).owner('alpha')).toBeNull();
	expect(await left.leave('alpha', next)).toBe(true);
	expect(await right.owner('alpha')).toBeNull();
});

it('joins the same open erasure across workers before checking capacity', async () => {
	const left = make(first, { maxPending: 1 }), right = make(second, { maxPending: 1 });
	await left.join('alpha', a);
	await right.join('bravo', b);
	const firstRequest = intent(), other = intent('bravo');
	firstRequest.run.cascade.sharedCrdt = ['shared'];
	other.run.cascade = { sharedCrdt: ['shared'], crdt: firstRequest.run.cascade.crdt };
	other.run.at = 42;
	other.run.aggregateErasure.sequence = '9007199254740994';
	const [id, joined] = await Promise.all([
		left.beginOrJoin('alpha', a, firstRequest), right.beginOrJoin('bravo', b, other)
	]);
	expect(joined).toBe(id);
	const original = id === firstRequest.id ? firstRequest : other;
	expect(await left.pending('alpha', a, 2)).toStrictEqual([original]);
	await left.record('alpha', a, id, complete);
	await right.record('bravo', b, id, failed);
	expect(await left.pending('alpha', a, 2)).toEqual([]);
	const repeat = () => ({ ...firstRequest, id: randomUUID() });
	expect(await left.beginOrJoin('alpha', a, repeat())).toBe(id);
	expect(await right.pending('bravo', b, 2)).toStrictEqual([original]);
	await expect(left.beginOrJoin('alpha', b, repeat())).rejects.toThrow(/ownership/);
	for (const change of [{ userId: 'other' }, { tenantId: null }, { cascade: true },
		{ cascade: { ...firstRequest.run.cascade, sharedCrdt: ['other'] } }]) {
		await expect(left.beginOrJoin('alpha', a, { ...repeat(), run: { ...firstRequest.run, ...change } })).rejects.toThrow(/capacity/);
	}
	await right.record('bravo', b, id, complete);
	const next = repeat();
	expect(await left.beginOrJoin('alpha', a, next)).toBe(next.id);
});

it('retires only an open job with every worker stopped and never confirms it', async () => {
	const left = make(first, { maxPending: 1 }), right = make(second, { maxPending: 1 });
	await left.join('alpha', a);
	await right.join('bravo', b);
	const request = intent(), { id } = request;
	await left.beginOrJoin('alpha', a, request);
	await left.record('alpha', a, id, complete);
	await right.record('bravo', b, id, failed);
	await left.leave('alpha', a);
	await expect(left.abandon(id)).rejects.toThrow(/held/);
	expect(await right.pending('bravo', b, 1)).toEqual([request]);
	await right.leave('bravo', b);
	expect(await left.abandon(id)).toBe(true);
	expect(await right.abandon(id)).toBe(false);
	expect(await right.get(id)).toBeNull();
	expect(await row(id)).toMatchObject({ intent: null, receipts: null, origin: null, owed: null });
	await right.join('bravo', b);
	expect(await right.pending('bravo', b, 1)).toEqual([]);
	await expect(right.record('bravo', b, id, complete)).rejects.toThrow(/unknown/);
	await left.join('alpha', a);
	await expect(left.beginOrJoin('alpha', a, request)).rejects.toThrow(/duplicate/);
	const fresh = intent();
	expect(await left.beginOrJoin('alpha', a, fresh)).toBe(fresh.id);
	await left.record('alpha', a, fresh.id, complete);
	await right.record('bravo', b, fresh.id, complete);
	await left.leave('alpha', a);
	await right.leave('bravo', b);
	expect(await left.abandon(fresh.id)).toBe(false);
	expect(await right.get(fresh.id)).toMatchObject({ id: fresh.id });
});

it('bounds concurrent admissions and returns per-worker outstanding work in admission order', async () => {
	const left = make(first, { maxPending: 2 }), right = make(second, { maxPending: 2 });
	await left.join('alpha', a);
	await right.join('bravo', b);
	const one = intent(), two = intent(), three = intent('bravo');
	await left.begin('alpha', a, one);
	const race = await Promise.allSettled([left.begin('alpha', a, two), right.begin('bravo', b, three)]);
	expect(race.filter(r => r.status === 'fulfilled')).toHaveLength(1);
	expect(race.find(r => r.status === 'rejected').reason.message).toMatch(/capacity/);
	const winner = race[0].status === 'fulfilled' ? two : three;
	expect(await left.pending('alpha', a, 2)).toStrictEqual([one, winner]);
	await left.record('alpha', a, one.id, complete);
	await right.record('bravo', b, one.id, failed);
	expect(await left.pending('alpha', a, 2)).toEqual([winner]);
	expect(await right.pending('bravo', b, 1)).toEqual([one]);
	await expect(left.begin('alpha', a, intent())).rejects.toThrow(/capacity/);
	await right.record('bravo', b, one.id, complete);
	const last = intent();
	await left.begin('alpha', a, last);
	expect(await right.pending('bravo', b, 2147483647)).toEqual([winner, last]);
});

it('keeps offline work and failed receipts through restart and retires only fully acknowledged IDs', async () => {
	const left = make(first, { receiptTtlSeconds: 1 });
	await left.join('alpha', a);
	const request = intent(), original = structuredClone(request);
	const begun = left.begin('alpha', a, request);
	request.run.userId = 'changed';
	expect(await begun).toBe(true);
	await left.record('alpha', a, request.id, { ...complete, message: 'do not retain' });
	await left.record('alpha', a, request.id, failed);
	expect((await left.get(request.id)).workers.alpha).toEqual({ ...complete, incarnation: a });
	expect((await row(request.id)).expires_at).toBeNull();
	const right = make(second, { receiptTtlSeconds: 1 });
	await right.join('bravo', b);
	expect(await right.pending('bravo', b, 10)).toStrictEqual([original]);
	await right.record('bravo', b, request.id, failed);
	expect(JSON.stringify(await left.get(request.id))).not.toMatch(/private|tenant|document/);
	const replacement = randomUUID();
	await right.join('bravo', replacement, b);
	expect(await right.pending('bravo', replacement, 1)).toStrictEqual([original]);
	await right.record('bravo', replacement, request.id, complete);
	const done = await row(request.id);
	expect(done.intent).toBeNull();
	expect(done.receipts).not.toContain('do not retain');
	expect((await left.get(request.id)).workers.bravo.incarnation).toBe(replacement);
	await expect.poll(() => left.get(request.id), { timeout: 5000 }).toBeNull();
	expect(await left.pending('alpha', a, 1)).toEqual([]);
	expect(await row(request.id)).toMatchObject({ intent: null, receipts: null, origin: null });
	await expect(left.begin('alpha', a, original)).rejects.toThrow(/duplicate/);
	await expect(left.record('alpha', a, request.id, complete)).rejects.toThrow(/unknown/);
	expect(await left.owner('alpha')).toBe(a);
});

it('preserves prototype-like slots, large tokens and lossless text while serializing final receipts', async () => {
	const slots = ['__proto__', 'constructor', '10', '2'];
	const store = make(first, { workers: slots });
	for (const key of slots) await store.join(key, a);
	const request = intent('__proto__');
	await store.begin('__proto__', a, request);
	const surfaces = Object.fromEntries([['__proto__', 2], ['constructor', 1], ['0', 0]]);
	for (const key of slots) expect(await store.pending(key, a, 1)).toStrictEqual([request]);
	await Promise.all(slots.map(key => store.record(key, a, request.id, { ...complete, surfaces })));
	const result = await store.get(request.id);
	for (const key of slots) expect(result.workers[key]).toStrictEqual({ ...complete, incarnation: a, surfaces });
	expect((await row(request.id)).intent).toBeNull();
});

it('refuses to discharge the final copy when a previous acknowledgment has disappeared', async () => {
	const store = make(first);
	await store.join('alpha', a);
	await store.join('bravo', b);
	const request = intent();
	await store.begin('alpha', a, request);
	await store.record('alpha', a, request.id, complete);
	await first.query(`UPDATE ${requests} SET receipts='{}'`);
	await expect(store.record('bravo', b, request.id, complete)).rejects.toThrow(/inconsistent/);
	await expect(store.get(request.id)).rejects.toThrow(/inconsistent/);
	expect(JSON.parse((await row(request.id)).intent)).toStrictEqual(request);
});

it('survives lost commit replies without admitting a duplicate or replacing a final receipt', async () => {
	let drop = false;
	const faulty = {
		...first,
		async connect(options) {
			const conn = await first.connect(options);
			return {
				async query(config, values) {
					const result = await conn.query(config, values);
					if (drop && config.text === 'COMMIT') {
						drop = false;
						throw new Error('lost commit response');
					}
					return result;
				},
				on: conn.on.bind(conn), removeListener: conn.removeListener.bind(conn), release: conn.release.bind(conn)
			};
		}
	};
	const writer = make(faulty), observer = make(second);
	await writer.join('alpha', a);
	await observer.join('bravo', b);
	const request = intent();
	drop = true;
	await expect(writer.begin('alpha', a, request)).rejects.toThrow('lost commit response');
	await expect(writer.begin('alpha', a, request)).rejects.toThrow(/duplicate/);
	expect(await observer.pending('bravo', b, 2)).toStrictEqual([request]);
	await observer.record('bravo', b, request.id, complete);
	drop = true;
	await expect(writer.record('alpha', a, request.id, complete)).rejects.toThrow('lost commit response');
	expect(await writer.record('alpha', a, request.id, failed)).toBe(true);
	expect((await observer.get(request.id)).workers.alpha).toEqual({ ...complete, incarnation: a });
	expect((await row(request.id)).intent).toBeNull();
});

it('keeps the latest erasure of each document, also from two workers at once', async () => {
	const store = make(first), other = make(second);
	const [one, two, never] = [...'abc'].map(letter => letter.repeat(43));
	expect(await store.markErased([one, two, one], { at: 5, until: 1_800_000_060_000 })).toBe(true);
	await Promise.all([store.markErased([one], { at: 9, until: 10 }), other.markErased([one], { at: 7, until: 1_800_000_060_001 })]);
	expect(await other.erasure(one)).toEqual({ at: 9, until: 1_800_000_060_001 });
	expect(await other.erasure(two)).toEqual({ at: 5, until: 1_800_000_060_000 });
	expect(await other.erasure(never)).toBeNull();
	expect(await make(second, { namespace: 'other' }).erasure(one)).toBeNull();
	expect(await store.markErased([], { at: 1, until: 2 })).toBe(true);
	// Every worker of an erasure stores the same times. Only the first one writes.
	const version = async () => (await first.query(`SELECT ctid::text FROM ${documents} WHERE digest=$1`, [two])).rows[0].ctid;
	const before = await version();
	expect(await other.markErased([two], { at: 5, until: 1_800_000_060_000 })).toBe(true);
	expect(await version()).toBe(before);
});

it('takes thousands of documents in opposite orders from several workers', async () => {
	const many = Array.from({ length: 5001 }, (_, i) => String(i).padStart(43, '0'));
	const stores = [make(first), make(second), make(first), make(second)];
	await Promise.all(stores.map((store, i) => store.markErased(i % 2 ? many : [...many].reverse(), { at: 10 + i, until: 20 - i })));
	// An erasure asks for all of its documents at once. The client admits 100 queries.
	const reader = make(second), found = await Promise.all(many.map(key => reader.erasure(key)));
	expect(new Set(found.map(value => JSON.stringify(value)))).toEqual(new Set(['{"at":13,"until":20}']));
});

it('completes a call that stopped halfway when it is repeated', async () => {
	const many = Array.from({ length: 2500 }, (_, i) => String(i).padStart(43, '0'));
	const store = make(first), found = async () => (await Promise.all(many.map(key => store.erasure(key)))).filter(Boolean).length;
	await store.ready();
	await first.query(`ALTER TABLE ${documents} ADD CONSTRAINT refused CHECK (digest <> '${many[1400]}')`);
	try {
		await expect(store.markErased(many, { at: 1, until: 2 })).rejects.toMatchObject({ code: '23514' });
	} finally { await first.query(`ALTER TABLE ${documents} DROP CONSTRAINT refused`); }
	expect(await found()).toBe(1000);
	expect(await store.markErased(many, { at: 1, until: 2 })).toBe(true);
	expect(await found()).toBe(2500);
});

it('answers other documents while a read hangs, with a limit on reads at once', async () => {
	let hold = false;
	const hung = [], key = i => String(i).padStart(43, '0');
	const store = make({ ...second, query: (...args) => {
		if (!hold || hung.length === 4) return second.query(...args);
		const held = Promise.withResolvers();
		hung.push(() => second.query(...args).then(held.resolve, held.reject));
		return held.promise;
	} });
	await make(first).markErased([key(0), key(5)], { at: 1, until: 2 });
	await store.ready();
	hold = true;
	const slow = [];
	for (let i = 0; i < 4; i++) {
		slow.push(store.erasure(key(i)));
		await expect.poll(() => hung.length, { timeout: 5000 }).toBe(i + 1);
	}
	let answer;
	const fifth = store.erasure(key(5)).then(value => { answer = value; });
	await new Promise(resolve => setTimeout(resolve, 1000));
	expect(answer).toBeUndefined();
	hung[0]();
	await fifth;
	expect(answer).toEqual({ at: 1, until: 2 });
	expect(await slow[0]).toEqual({ at: 1, until: 2 });
	for (const go of hung.slice(1)) go();
	expect(await Promise.all(slow.slice(1))).toEqual([null, null, null]);
});

it('reads an erasure while another session holds the worker roster', async () => {
	const store = make(first), key = 'd'.repeat(43);
	await store.join('alpha', a);
	const holder = await second.connect();
	try {
		await holder.query('BEGIN');
		await holder.query(`SELECT 1 FROM ${table} FOR UPDATE`);
		await store.markErased([key], { at: 1, until: 2 });
		expect(await store.erasure(key)).toEqual({ at: 1, until: 2 });
	} finally {
		await holder.query('ROLLBACK');
		holder.release();
	}
});

it('answers whoever asks after a write with that write, and goes on after a failed read', async () => {
	const store = make(first), key = 'e'.repeat(43);
	const early = store.erasure(key);
	await store.markErased([key], { at: 1, until: 2 });
	expect(await store.erasure(key)).toEqual({ at: 1, until: 2 });
	await early;
	await first.query(`ALTER TABLE ${documents} RENAME COLUMN digest TO missing`);
	try {
		const failures = await Promise.allSettled([store.erasure(key), store.erasure('f'.repeat(43))]);
		expect(failures.map(({ reason }) => reason?.code)).toEqual(['42703', '42703']);
	} finally { await first.query(`ALTER TABLE ${documents} RENAME COLUMN missing TO digest`); }
	expect(await store.erasure(key)).toEqual({ at: 1, until: 2 });
});

it('adds the table of erased documents to an installation without it, and keeps the requests', async () => {
	const store = make(first), request = intent();
	await store.join('alpha', a);
	await store.begin('alpha', a, request);
	await first.query(`DROP TABLE ${documents}`);
	await first.query('DELETE FROM svti_schema_migrations WHERE table_name=$1 AND version=3', [table]);
	await expect(make(second).ready()).rejects.toThrow('incomplete ledger');
	const upgraded = make(second, { autoMigrate: true }), key = 'g'.repeat(43);
	expect(await upgraded.markErased([key], { at: 1, until: 2 })).toBe(true);
	expect(await make(second).pending('alpha', a, 1)).toStrictEqual([request]);
});

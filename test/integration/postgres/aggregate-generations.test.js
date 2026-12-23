import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { createPgClient, migrate, validateSchema } from 'svelte-adapter-uws-extensions/postgres';
import { createAggregateGenerationStore } from 'svelte-adapter-uws-extensions/postgres/aggregate-generations';
import { forgetFixtureMigrations } from '../helpers/postgres-schema.js';

const table = 'svti_gen_contract';
const max = 340282366920938463463374607431768211455n;
const connect = () => createPgClient({ connectionString: process.env.INTEGRATION_POSTGRES_URL, autoShutdown: false });
const scope = { store: 'aggregate-generations', table };
let a, b;
const make = (client = a, options = {}) => createAggregateGenerationStore(client, { namespace: 'main', table, autoMigrate: false, ...options });
beforeAll(async () => {
	if (!process.env.INTEGRATION_POSTGRES_URL) throw new Error('INTEGRATION_POSTGRES_URL is required');
	a = connect(); b = connect();
	await migrate(a, scope);
	await migrate(b, scope);
	await validateSchema(a, scope);
});
beforeEach(() => a.query(`TRUNCATE ${table}_marks, ${table}`));
afterAll(async () => {
	try {
		await a.query(`DROP TABLE IF EXISTS ${table}_marks, ${table}`);
		await forgetFixtureMigrations(a, [table]);
	} finally { await Promise.all([a.end(), b.end()]); }
});

describe('PostgreSQL aggregate reset generations', () => {
	it('observes changes to its companion schema after startup and reports repair', async () => {
		const store = make(b);
		await store.ready();
		await a.query(`ALTER TABLE ${table}_marks RENAME COLUMN mark TO hidden_mark`);
		try {
			const comparison = await store.recheck();
			expect(comparison.state).toBe('failed');
			expect(comparison.error.message).toContain(`unexpected required column ${table}_marks.hidden_mark`);
			expect(store.status()).toEqual(comparison);
		} finally { await a.query(`ALTER TABLE ${table}_marks RENAME COLUMN hidden_mark TO mark`); }
		expect(await store.recheck()).toEqual({ state: 'ready', error: null });
	});

	it('commits unique concurrent issuance and monotonically advances across independent pools and restarts', async () => {
		const stores = [make(a), make(b)];
		const issued = await Promise.all(Array.from({ length: 32 }, (_, i) => stores[i % 2].issueErasure()));
		expect(issued.map(t => Number(t.sequence)).sort((x, y) => x - y)).toEqual(Array.from({ length: 32 }, (_, i) => i + 1));
		expect(await stores[0].readGeneration('same')).toEqual({ namespace: 'main', sequence: '0' });
		const current = await Promise.all(issued.map((t, i) => stores[i % 2].advanceGeneration('same', t)));
		for (const [i, t] of current.entries()) expect(BigInt(t.sequence)).toBeGreaterThanOrEqual(BigInt(issued[i].sequence));
		const head = { namespace: 'main', sequence: '32' };
		const restarted = connect();
		try {
			const store = make(restarted);
			await store.ready();
			expect(store.status().state).toBe('ready');
			expect(await store.readGeneration('same')).toEqual(head);
			for (const sequence of ['32', '1', '9']) expect(await store.advanceGeneration('same', { namespace: 'main', sequence })).toEqual(head);
			expect(await store.issueErasure()).toEqual({ namespace: 'main', sequence: '33' });
		} finally { await restarted.end(); }
	});

	it('refuses the third new topic atomically and continues to advance the retained topics', async () => {
		const left = make(a, { maxTopics: 2 }), right = make(b, { maxTopics: 2 });
		const initial = await left.issueErasure();
		const names = ['one', 'two', 'three', 'four', 'five'];
		const results = await Promise.allSettled(names.map((name, i) => (i % 2 ? left : right).advanceGeneration(name, initial)));
		expect(results.filter(r => r.status === 'fulfilled')).toHaveLength(2);
		expect(results.filter(r => r.status === 'rejected').map(r => r.reason.code)).toEqual(['CAPACITY', 'CAPACITY', 'CAPACITY']);
		const next = await right.issueErasure();
		for (const [i, name] of names.entries()) {
			if (results[i].status === 'fulfilled') expect(await right.advanceGeneration(name, next)).toEqual(next);
			else expect((await left.readGeneration(name)).sequence).toBe('0');
		}
		expect((await a.query(`SELECT topic_count::text AS count FROM ${table}`)).rows).toEqual([{ count: '2' }]);
	});

	it('preserves namespace and token validity without creating any state on refusal', async () => {
		const store = make(), other = make(b, { namespace: 'other' });
		const first = await other.issueErasure();
		await expect(store.advanceGeneration('topic', first)).rejects.toMatchObject({ code: 'NAMESPACE' });
		await expect(store.advanceGeneration('topic', { namespace: 'main', sequence: '1' })).rejects.toMatchObject({ code: 'UNISSUED' });
		for (const sequence of ['0', '01', 1, '-1', (max + 1n).toString()]) {
			await expect(store.advanceGeneration('topic', { namespace: 'main', sequence })).rejects.toMatchObject({ code: 'INVALID' });
		}
		expect((await a.query(`SELECT namespace FROM ${table}`)).rows).toEqual([{ namespace: 'other' }]);
		expect((await a.query(`SELECT * FROM ${table}_marks`)).rowCount).toBe(0);
		expect(await other.advanceGeneration('topic', first)).toEqual(first);
		expect((await store.readGeneration('topic')).sequence).toBe('0');
	});

	it('keeps exact 128-bit issuance and refuses every call after the last allocation', async () => {
		const left = make(), right = make(b);
		await left.issueErasure();
		await a.query(`UPDATE ${table} SET issued = $1 WHERE namespace = 'main'`, [(max - 1n).toString()]);
		const results = await Promise.allSettled([left.issueErasure(), right.issueErasure(), left.issueErasure()]);
		const last = { namespace: 'main', sequence: max.toString() };
		expect(results.filter(r => r.status === 'fulfilled').map(r => r.value)).toEqual([last]);
		expect(results.filter(r => r.status === 'rejected').map(r => r.reason.code)).toEqual(['EXHAUSTED', 'EXHAUSTED']);
		expect(await right.advanceGeneration('topic', last)).toEqual(last);
		expect(await left.advanceGeneration('topic', { ...last, sequence: (max - 1n).toString() })).toEqual(last);
		expect(await right.readGeneration('topic')).toEqual(last);
	});

	it('rolls back a newly inserted mark when confirmation of its namespace count fails', async () => {
		const store = make(), next = await store.issueErasure();
		await a.query(`CREATE FUNCTION svti_gen_test_abort() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN RAISE EXCEPTION 'count write refused'; END; $$`);
		try {
			await a.query(`CREATE TRIGGER gen_test_abort BEFORE UPDATE OF topic_count ON ${table} FOR EACH ROW EXECUTE FUNCTION svti_gen_test_abort()`);
			await expect(store.advanceGeneration('retry', next)).rejects.toThrow('count write refused');
			expect((await make(b).readGeneration('retry')).sequence).toBe('0');
			expect((await b.query(`SELECT topic_count::text AS count FROM ${table}`)).rows).toEqual([{ count: '0' }]);
		} finally { await a.query('DROP FUNCTION svti_gen_test_abort() CASCADE'); }
		expect(await make(b).advanceGeneration('retry', next)).toEqual(next);
	});

	it('preserves all 1024 UTF-16 code units, including NUL and distinct lone surrogates', async () => {
		const namespace = 'S'.repeat(128), store = make(a, { namespace });
		const topics = ['a\0b', '\ud800', '\ufffd', Array.from({ length: 1024 }, (_, i) => String.fromCharCode((i * 197 + 333) % 65536)).join('')];
		for (const topic of topics) await store.advanceGeneration(topic, await store.issueErasure());
		for (const [i, topic] of topics.entries()) expect((await store.readGeneration(topic)).sequence).toBe(String(i + 1));
		await expect(store.readGeneration('a'.repeat(1025))).rejects.toThrow('1024');
	});

	it('rejects a locally committed write when PostgreSQL cancels synchronous replication', async () => {
		const notices = [];
		let writerPid;
		const writer = {
			...b,
			async connect(options) {
				const conn = await b.connect(options);
				await conn.query("SET client_min_messages = 'error'");
				writerPid = conn.processID;
				const onNotice = notice => { notices.push(notice); };
				conn.on('notice', onNotice);
				return {
					query(input, values) {
						if (typeof input === 'object' && input.text.startsWith('BEGIN ')) {
							input = { ...input, text: input.text.replace("statement_timeout = '5s'", "statement_timeout = '100ms'") };
						}
						return conn.query(input, values);
					},
					on: (...args) => conn.on(...args),
					removeListener: (...args) => conn.removeListener(...args),
					release(error) { conn.removeListener('notice', onNotice); conn.release(error); }
				};
			}
		};
		const store = make(writer);
		await store.ready();
		await a.query("ALTER SYSTEM SET synchronous_standby_names = 'svti_test_absent'");
		const waitEventOf = async pid => (await a.query('SELECT wait_event FROM pg_stat_activity WHERE pid = $1', [pid])).rows[0]?.wait_event;
		// Commits wait only once the checkpointer has read the setting too, which
		// can be later than this session. No view shows it, so commit until one waits.
		async function commitsWait() {
			const conn = await b.connect();
			const end = performance.now() + 10_000;
			try {
				await conn.query("SET client_min_messages = 'error'");
				for (let waiting = false; !waiting;) {
					if (performance.now() > end) throw new Error('no commit waits for the standby');
					let settled = false;
					const commit = conn.query("SELECT pg_logical_emit_message(true, 'svti_test', '')").finally(() => { settled = true; });
					while (!settled && !(waiting = await waitEventOf(conn.processID) === 'SyncRep'));
					if (waiting) await a.query('SELECT pg_cancel_backend($1)', [conn.processID]);
					await commit;
				}
			} finally { conn.release(); }
		}
		const configured = async () => (await a.query('SHOW synchronous_standby_names')).rows[0].synchronous_standby_names;
		try {
			await a.query('SELECT pg_reload_conf()');
			await expect.poll(configured).toBe('svti_test_absent');
			await commitsWait();
			const outcome = store.issueErasure().then(() => null, error => error);
			const waitEvent = () => waitEventOf(writerPid);
			await expect.poll(waitEvent).toBe('SyncRep');
			const started = performance.now();
			// The server disarms statement_timeout before this part of COMMIT.
			await expect.poll(async () => performance.now() - started > 150 && await waitEvent() === 'SyncRep').toBe(true);
			expect((await a.query('SELECT pg_cancel_backend($1) AS cancelled', [writerPid])).rows).toEqual([{ cancelled: true }]);
			expect(await outcome).toMatchObject({ message: 'postgres aggregate generations: synchronous commit was not confirmed' });
			expect(notices).toContainEqual(expect.objectContaining({ routine: 'SyncRepWaitForLSN' }));
			expect((await a.query(`SELECT issued::text FROM ${table}`)).rows).toEqual([{ issued: '1' }]);
		} finally {
			await a.query('ALTER SYSTEM RESET synchronous_standby_names');
			await a.query('SELECT pg_reload_conf()');
			await expect.poll(configured).toBe('');
		}
		expect(await store.issueErasure()).toEqual({ namespace: 'main', sequence: '2' });
	});
});

import { afterAll, afterEach, beforeAll, describe, expect, it } from 'vitest';
import { createPgClient, migrate, postgresMigrations, validateSchema } from '../../../src/postgres/index.js';
import { createJobQueue } from '../../../src/postgres/jobs.js';
import { forgetFixtureMigrations } from '../helpers/postgres-schema.js';

const TABLE = 'svti_claim_owner_jobs';
describe('PostgreSQL job claim fencing', () => {
	let client, queue;
	beforeAll(() => {
		if (!process.env.INTEGRATION_POSTGRES_URL) throw new Error('INTEGRATION_POSTGRES_URL is required');
		client = createPgClient({ connectionString: process.env.INTEGRATION_POSTGRES_URL, autoShutdown: false });
	});
	afterEach(async () => {
		queue?.destroy();
		await client.query(`DROP TABLE IF EXISTS ${TABLE}`);
		await forgetFixtureMigrations(client, [TABLE]);
	});
	afterAll(async () => { await client.end(); });
	function create() { queue = createJobQueue(client, { table: TABLE }); return queue; }
	async function expire(id) {
		await client.query(`UPDATE ${TABLE} SET claimed_at = now() - interval '2 seconds', claimed_until = now() - interval '1 second' WHERE svti_jobs_id = $1`, [id]);
	}
	async function readOn(connection, id) {
		return (await connection.query(`SELECT payload, attempts, claim_token, claimed_at::text, claimed_until::text FROM ${TABLE} WHERE svti_jobs_id = $1`, [id])).rows[0];
	}
	async function read(id) { return readOn(client, id); }

	it('keeps an expired last attempt for inspection and lets another worker pass it', async () => {
		const producer = createJobQueue(client, { table: TABLE, maxAttempts: 1 });
		const consumer = create();
		try {
			const id = await producer.enqueue('work', 'exhausted');
			const [last] = await consumer.claim('work');
			await expire(last.id);
			await consumer.enqueue('work', 'next');
			expect((await consumer.claim('work')).map(job => job.payload)).toEqual(['next']);
			expect(await read(id)).toMatchObject({ payload: 'exhausted', attempts: 1 });
		} finally { producer.destroy(); }
	});
	it.each(['complete', 'fail', 'extend'])('changes zero current-owner rows for stale %s', async method => {
		const jobs = create();
		await jobs.enqueue('work', { kept: true });
		const [old] = await jobs.claim('work');
		await expire(old.id);
		const [current] = await jobs.claim('work');
		expect(current.claimToken).not.toBe(old.claimToken);
		const before = await read(current.id);
		expect(await jobs[method](old, 1000)).toBe(0);
		expect(await read(current.id)).toEqual(before);
		expect(await jobs[method](current, 1000)).toBe(1);
	});

	it('changes matching claims once in a bulk call with stale and duplicate handles', async () => {
		const jobs = create();
		for (let i = 0; i < 3; i++) await jobs.enqueue('work', i);
		const old = await jobs.claim('work', { batchSize: 3 });
		expect(new Set(old.map(job => job.claimToken)).size).toBe(3);
		expect(await jobs.complete([{ id: old[0].id, claimToken: old[1].claimToken }])).toBe(0);
		await expire(old[0].id);
		const [replacement] = await jobs.claim('work');
		const before = await read(replacement.id);
		expect(await jobs.fail([old[0], old[1], old[1]])).toBe(1);
		expect(await read(replacement.id)).toEqual(before);
		expect(await jobs.extend([old[0], old[2]], 1000)).toBe(1);
		expect(await jobs.complete([old[0], replacement, old[2]])).toBe(2);
		expect(await jobs.pending('work')).toBe(1);
	});

	it.each(['complete', 'fail', 'extend'])('matches each bulk %s handle by both id and token', async method => {
		const jobs = create();
		await jobs.ready();
		await client.query("SELECT setval(pg_get_serial_sequence($1, 'svti_jobs_id'), 9999999999999999, false)", [TABLE]);
		for (let i = 0; i < 3; i++) await jobs.enqueue('work', i);
		const [a, b, c] = await jobs.claim('work', { batchSize: 3 });
		const before = await Promise.all([read(a.id), read(b.id)]);
		const mismatches = [{ id: a.id, claimToken: b.claimToken }, { id: b.id, claimToken: a.claimToken }];
		expect(await jobs[method](mismatches, 1000)).toBe(0);
		const valid = { id: '00' + c.id, claimToken: c.claimToken.toUpperCase() };
		const mixed = [...mismatches, { id: c.id, claimToken: a.claimToken }, valid, valid,
			{ id: c.id, claimToken: b.claimToken }];
		expect(await jobs[method](mixed, 1000)).toBe(1);
		expect(await Promise.all([read(a.id), read(b.id)])).toEqual(before);
		expect(await jobs.complete([b, a])).toBe(2);
	});

	it('serializes concurrent acknowledgements so one mutation owns the outcome', async () => {
		const jobs = create();
		await jobs.enqueue('work', 1);
		const [job] = await jobs.claim('work');
		const results = await Promise.all([jobs.complete(job), jobs.fail(job)]);
		expect(results[0] + results[1]).toBe(1);
	});

	it('shares one client across scalar/bulk count-only and metrics statement shapes', async () => {
		const { createMetrics } = await import('../../../src/prometheus/index.js');
		const metrics = createMetrics();
		const plain = create();
		const measured = createJobQueue(client, { table: TABLE, metrics });
		try {
			for (const jobs of [plain, measured]) for (const method of ['complete', 'fail', 'extend']) for (const size of [1, 2]) {
				await jobs.clear();
				for (let i = 0; i < size; i++) await jobs.enqueue('work', i);
				const claims = await jobs.claim('work', { batchSize: size });
				expect(await jobs[method](size === 1 ? claims[0] : claims, 1000)).toBe(size);
			}
			expect(metrics.serialize()).toMatch(/jobs_completed_total\{queue="work"\} 3/);
			expect(metrics.serialize()).toMatch(/jobs_failed_total\{queue="work"\} 3/);
		} finally { measured.destroy(); }
	});

	async function waitForBlockedAcknowledgement(holderPid) {
		await expect.poll(async () => (await client.query(
			"SELECT count(*)::int AS n FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock' AND $1::int = ANY(pg_blocking_pids(pid))",
			[holderPid]
		)).rows[0].n, { timeout: 10_000 }).toBe(1);
	}

	it.each(['complete', 'fail', 'extend'].flatMap(method => ['single', 'bulk'].map(shape => [method, shape])))('keeps the unreplaced token authoritative after a lock-only wait for %s with %s input', async (method, shape) => {
		const jobs = create();
		await jobs.enqueue('work', { unchanged: true });
		await jobs.enqueue('work', { live: true });
		const claims = await jobs.claim('work', { batchSize: 2 });
		// Expiry permits redelivery but does not rotate the token. No other
		// worker replaces this generation while the acknowledgement waits.
		await client.query(`UPDATE ${TABLE} SET claimed_until = clock_timestamp() + interval '1500 milliseconds' WHERE svti_jobs_id = $1`, [claims[0].id]);
		const before = await read(claims[0].id);
		const holder = await client.connect();
		let pending;
		try {
			await holder.query('BEGIN');
			const holderPid = (await holder.query('SELECT pg_backend_pid() AS pid')).rows[0].pid;
			await holder.query(`SELECT svti_jobs_id FROM ${TABLE} WHERE svti_jobs_id = $1 FOR UPDATE`, [claims[0].id]);
			pending = Promise.allSettled([jobs[method](shape === 'bulk' ? claims : claims[0], 1000)]);
			await waitForBlockedAcknowledgement(holderPid);
			// The operation reached its lock wait while the handle was live.
			expect((await client.query(`SELECT claimed_until > clock_timestamp() AS live FROM ${TABLE} WHERE svti_jobs_id = $1`, [claims[0].id])).rows[0].live).toBe(true);
			await expect.poll(async () => (await client.query(`SELECT claimed_until <= clock_timestamp() AS expired FROM ${TABLE} WHERE svti_jobs_id = $1`, [claims[0].id])).rows[0].expired, { timeout: 10_000 }).toBe(true);
			await holder.query('COMMIT');
			expect(await pending).toEqual([{ status: 'fulfilled', value: shape === 'bulk' ? 2 : 1 }]);
			if (method === 'complete') expect(await read(claims[0].id)).toBeUndefined();
			else if (method === 'fail') expect(await read(claims[0].id)).toMatchObject({ claim_token: null, claimed_at: null, claimed_until: null });
			else {
				// The statement computed the new deadline when it read the row, before
				// the lock wait and while the lease was live. The holder only locked
				// the row, so Postgres does not recompute it after the wait: the
				// deadline is the old one plus 1000 ms although the lease ran out
				// while the statement waited.
				expect((await client.query(`SELECT claimed_until = $2::timestamptz + interval '1000 milliseconds' AS extended, claim_token FROM ${TABLE} WHERE svti_jobs_id = $1`, [claims[0].id, before.claimed_until])).rows[0]).toEqual({ extended: true, claim_token: claims[0].claimToken });
			}
		} finally {
			await holder.query('ROLLBACK');
			holder.release();
			if (pending) await pending;
		}
	});

	it.each(['complete', 'fail', 'extend'].flatMap(method => ['single', 'bulk'].map(shape => [method, shape])))('rechecks replacement-first ownership while %s with %s input waits', async (method, shape) => {
		const jobs = create();
		for (let i = 0; i < 2; i++) await jobs.enqueue('work', { kept: i });
		const old = await jobs.claim('work', { batchSize: 2 });
		await expire(old[0].id);
		const holder = await client.connect();
		const claimant = createJobQueue({ ...client, query: (text, values) => holder.query(text, values) }, { table: TABLE, autoMigrate: false });
		let pending;
		try {
			await claimant.ready();
			await holder.query('BEGIN');
			const holderPid = (await holder.query('SELECT pg_backend_pid() AS pid')).rows[0].pid;
			const [current] = await claimant.claim('work');
			expect(current.id).toBe(old[0].id);
			expect(current.claimToken).not.toBe(old[0].claimToken);
			const replacement = await readOn(holder, current.id);
			pending = Promise.allSettled([jobs[method](shape === 'bulk' ? old : old[0], 1000)]);
			await waitForBlockedAcknowledgement(holderPid);
			await holder.query('COMMIT');
			expect(await pending).toEqual([{ status: 'fulfilled', value: shape === 'bulk' ? 1 : 0 }]);
			expect(await read(current.id)).toEqual(replacement);
			expect(await jobs[method](current, 1000)).toBe(1);
		} finally {
			await holder.query('ROLLBACK'); holder.release(); claimant.destroy();
			if (pending) await pending;
		}
	});

	it.each(['complete', 'fail', 'extend'].flatMap(method => ['single', 'bulk'].map(shape => [method, shape])))('preserves a same-token extension committed while %s with %s input waits', async (method, shape) => {
		const jobs = create();
		await jobs.enqueue('work', { kept: true });
		await jobs.enqueue('work', { other: true });
		const claims = await jobs.claim('work', { batchSize: 2 });
		const holder = await client.connect();
		let pending;
		try {
			await holder.query('BEGIN');
			const holderPid = (await holder.query('SELECT pg_backend_pid() AS pid')).rows[0].pid;
			const before = (await holder.query(`SELECT claimed_until::text AS deadline FROM ${TABLE} WHERE svti_jobs_id = $1 FOR UPDATE`, [claims[0].id])).rows[0];
			pending = Promise.allSettled([jobs[method](shape === 'bulk' ? claims : claims[0], 1000)]);
			await waitForBlockedAcknowledgement(holderPid);
			await holder.query(`UPDATE ${TABLE} SET claimed_until = claimed_until + interval '1000 milliseconds' WHERE svti_jobs_id = $1 AND claim_token = $2`, [claims[0].id, claims[0].claimToken]);
			await holder.query('COMMIT');
			expect(await pending).toEqual([{ status: 'fulfilled', value: shape === 'bulk' ? 2 : 1 }]);
			if (method === 'complete') expect(await read(claims[0].id)).toBeUndefined();
			else if (method === 'fail') expect(await read(claims[0].id)).toMatchObject({ claim_token: null, claimed_at: null, claimed_until: null });
			else {
				const current = (await client.query(`SELECT claimed_until = $2::timestamptz + interval '2000 milliseconds' AS kept_both_extensions, claim_token FROM ${TABLE} WHERE svti_jobs_id = $1`, [claims[0].id, before.deadline])).rows[0];
				expect(current).toEqual({ kept_both_extensions: true, claim_token: claims[0].claimToken });
			}
		} finally {
			await holder.query('ROLLBACK');
			holder.release();
			if (pending) await pending;
		}
	});

	it('adds ownership to the previous schema without changing payloads or claim deadlines', async () => {
		const versions = postgresMigrations({ store: 'jobs', table: TABLE });
		for (const version of versions.slice(0, 2)) for (const sql of version.statements) await client.query(sql);
		await client.query(`INSERT INTO ${TABLE} (queue, payload, claimed_at, claimed_until, attempts)
			VALUES ('work', '{"kept":true}', now(), now() + interval '10 seconds', 2)`);
		const before = (await client.query(`SELECT payload, claimed_at::text, claimed_until::text, attempts FROM ${TABLE}`)).rows[0];
		await migrate(client, { store: 'jobs', table: TABLE });
		await migrate(client, { store: 'jobs', table: TABLE });
		await validateSchema(client, { store: 'jobs', table: TABLE });
		const after = (await client.query(`SELECT payload, claimed_at::text, claimed_until::text, attempts, claim_token FROM ${TABLE}`)).rows[0];
		expect(after.claim_token).toMatch(/^[0-9a-f-]{36}$/);
		const { claim_token, ...retained } = after;
		expect(retained).toEqual(before);
		queue = createJobQueue(client, { table: TABLE, autoMigrate: false });
		await queue.ready();
		await expect(client.query(`INSERT INTO ${TABLE} (queue, claimed_at, claimed_until) VALUES ('invalid', now(), now() + interval '1 minute')`)).rejects.toMatchObject({ code: '23514' });
	});

	it.each(['complete', 'fail', 'extend'].flatMap(method => ['single', 'bulk'].map(shape => [method, shape])))('serializes mutation-first %s with %s input against actual reclaim', async (method, shape) => {
		const jobs = create();
		const size = shape === 'bulk' ? 2 : 1;
		for (let i = 0; i < size; i++) await jobs.enqueue('work', i);
		const claims = await jobs.claim('work', { batchSize: size });
		for (const claim of claims) await expire(claim.id);
		const holder = await client.connect();
		const owner = createJobQueue({ ...client, query: (text, values) => holder.query(text, values) }, { table: TABLE, autoMigrate: false });
		try {
			await owner.ready();
			await holder.query('BEGIN');
			expect(await owner[method](size === 1 ? claims[0] : claims, 300000)).toBe(size);
			// The competing public claim skips the current mutation's row locks.
			expect(await jobs.claim('work', { batchSize: size })).toEqual([]);
			await holder.query('COMMIT');
			if (method === 'complete') {
				expect(await jobs.claim('work', { batchSize: size })).toEqual([]);
				expect(await jobs.complete(claims)).toBe(0);
			} else {
				if (method === 'extend') {
					expect(await jobs.claim('work', { batchSize: size })).toEqual([]);
					for (const claim of claims) await expire(claim.id);
				}
				const replacements = await jobs.claim('work', { batchSize: size });
				expect(replacements).toHaveLength(size);
				const oldTokens = new Set(claims.map(claim => claim.claimToken));
				expect(replacements.every(claim => !oldTokens.has(claim.claimToken))).toBe(true);
				expect(await jobs[method](size === 1 ? claims[0] : claims, 1000)).toBe(0);
			}
		} finally { await holder.query('ROLLBACK'); holder.release(); owner.destroy(); }
	});
});

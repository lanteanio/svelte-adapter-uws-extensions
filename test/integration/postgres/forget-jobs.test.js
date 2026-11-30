import { afterAll, afterEach, beforeAll, describe, expect, it } from 'vitest';
import { createPgClient, postgresMigrations, validateSchema } from '../../../src/postgres/index.js';
import { createForgetJobStore } from '../../../src/postgres/forget-jobs.js';
import { setOperationalEventSink } from '../../../src/shared/diagnostic.js';
import { setRuntimeEnv, resetRuntimeEnv } from '../../../src/shared/runtime.js';
import { forgetFixtureMigrations } from '../helpers/postgres-schema.js';

const table = 'svti_erasure_intents';
const intent = (id = 'job', over = {}) => ({ id, runId: 'owner', leaseMs: 60000, userId: 'private-user', userIdHash: 'private-hash', tenantId: null, cascade: { crdt: ['document'] }, shared: ['store', 'deadLetter'], ...over });
const failure = (over = {}) => ({ id: 'job', runId: 'owner', code: 'STEP_FAILED', failedSurfaces: ['store'], sharedDone: ['deadLetter'], rowsAffected: 2, retryAfterMs: 60000, exhausted: false, ...over });
let client;
const stores = [];
const create = (options = {}, connection = client) => { const store = createForgetJobStore(connection, { table, ...options }); stores.push(store); return store; };
const raw = async id => (await client.query(`SELECT * FROM ${table} WHERE id=$1`, [JSON.stringify(id)])).rows[0];
async function expire(id) { await client.query(`UPDATE ${table} SET lease_until=0 WHERE id=$1`, [JSON.stringify(id)]); }
function privateFieldsGone(row) { expect(row).toMatchObject({ user_id: null, user_id_hash: null, cascade: null }); }
beforeAll(() => {
	if (!process.env.INTEGRATION_POSTGRES_URL) throw new Error('INTEGRATION_POSTGRES_URL is required');
	client = createPgClient({ connectionString: process.env.INTEGRATION_POSTGRES_URL, autoShutdown: false });
});
afterEach(async () => {
	for (const store of stores.splice(0)) store.destroy();
	resetRuntimeEnv();
	await client.query(`DROP TABLE IF EXISTS ${table}`);
	await forgetFixtureMigrations(client, [table]);
});
afterAll(async () => { await client.end(); });

describe('PostgreSQL durable erasure jobs', () => {
	it('persists a private intent before returning and validates its versioned schema', async () => {
		const store = create();
		await store.begin(intent());
		await validateSchema(client, { store: 'forget-jobs', table });
		expect(postgresMigrations({ store: 'forget-jobs', table }).map(v => v.version)).toEqual([1, 2]);
		const row = await raw('job'), now = Number((await client.query('SELECT floor(extract(epoch from clock_timestamp())*1000)::bigint AS now')).rows[0].now);
		expect(JSON.parse(row.user_id)).toBe('private-user');
		expect(Number(row.created_at)).toBeGreaterThan(now - 10000);
		expect(Number(row.lease_until) - Number(row.created_at)).toBe(60000);
		expect(await create({ autoMigrate: false }).get({ id: 'job' })).toEqual({ id: 'job', userIdHash: 'private-hash', tenantId: null, status: 'pending', attempts: 1, createdAt: Number(row.created_at), updatedAt: Number(row.updated_at), completedAt: null, retryAt: null, rowsAffected: 0, error: null });
		expect(JSON.stringify(await store.list())).not.toMatch(/private-user|document|deadLetter/);
	});
	it('copies input and preserves arbitrary JS strings without digest or UTF-8 aliases', async () => {
		const store = create();
		const ids = ['nul\0id', '\ud800', '\ufffd', 'long'.repeat(2000), 'one/two'];
		for (const id of ids) {
			const value = intent(id, { runId: '\ud800', userId: '\ud800\0', userIdHash: '\udfff', tenantId: '\ud800', shared: ['\udfff'], cascade: { crdt: ['\ud800'] } });
			await store.begin(value); value.shared.push('changed'); value.cascade.crdt.push('changed');
			await expire(id);
			expect(await store.claim({ id, runId: 'new', leaseMs: 60000 })).toMatchObject({ userId: '\ud800\0', userIdHash: '\udfff', tenantId: '\ud800', shared: ['\udfff'], cascade: { crdt: ['\ud800'] } });
		}
		expect((await store.list()).map(j => j.id)).toEqual(ids);
	});
	it.each(['renew','complete','fail'])('keeps an expired unreplaced owner authoritative for %s and rejects a replaced owner', async method => {
		const store = create(); await store.begin(intent()); await expire('job');
		const request = method === 'fail' ? failure() : { id: 'job', runId: 'owner', leaseMs: 60000, rowsAffected: 3 };
		expect(await store[method](request)).toBe(true);
		await store.clear(); await store.begin(intent()); await expire('job');
		expect(await create().claim({ id: 'job', runId: 'replacement', leaseMs: 60000 })).toMatchObject({ attempts: 2 });
		const before = await raw('job'); expect(await store[method](request)).toBe(false); expect(await raw('job')).toEqual(before);
	});
	it('allows only one simultaneous claimant and preserves shared progress across an explicit early retry', async () => {
		const store = create(); await store.begin(intent());
		expect(await store.fail(failure())).toBe(true);
		expect(await store.due({ limit: 10 })).toEqual([]);
		const claims = await Promise.all(['one','two','three'].map(runId => create().claim({ id: 'job', runId, leaseMs: 60000 })));
		expect(claims.filter(Boolean)).toEqual([{ userId: 'private-user', userIdHash: 'private-hash', tenantId: null, cascade: { crdt: ['document'] }, attempts: 2, shared: ['store'] }]);
		const runId = JSON.parse((await raw('job')).lease_run_id);
		expect(await store.complete({ id: 'job', runId, rowsAffected: 3 })).toBe(true);
		expect(await store.get({ id: 'job' })).toMatchObject({ status: 'completed', rowsAffected: 5, error: null, userIdHash: null });
		privateFieldsGone(await raw('job'));
	});
	it.each(['fail','claim','due','holder-abandon'])('retains the cancelled run fence through %s and repeated abandon', async method => {
		const store = create(); await store.begin(intent()); await expire('job');
		expect(await store.abandon({ id: 'job' })).toBe('cancelled'); privateFieldsGone(await raw('job'));
		expect(await store.renew({ id: 'job', runId: 'owner', leaseMs: 60000 })).toBe('cancelled');
		if (method === 'fail') expect(await store.fail(failure())).toBe('cancelled');
		if (method === 'claim') expect(await store.claim({ id: 'job', runId: 'new', leaseMs: 60000 })).toBeNull();
		if (method === 'due') expect(await store.due({ limit: 0, exhausted: true })).toEqual([]);
		if (method === 'holder-abandon') expect(await store.abandon({ id: 'job', runId: 'owner' })).toBe(true);
		expect(await store.abandon({ id: 'job', runId: 'owner' })).toBe(false);
		for (const operation of ['renew','complete','fail']) expect(await store[operation]({ ...failure(), leaseMs: 60000 })).toBe('cancelled');
		expect(await store.renew({ id: 'job', runId: 'new', leaseMs: 60000 })).toBe(false);
		expect(await raw('job')).toMatchObject({ status: 'abandoned', cancelled_run_id: JSON.stringify('owner'), shared: null, lease_run_id: null, lease_until: 0 });
	});
	it('sweeps every expired cancellation on claim and due regardless of result limit or status filter', async () => {
		const store = create();
		for (const id of ['one','two','three']) { await store.begin(intent(id)); await store.abandon({ id }); await expire(id); }
		await store.claim({ id: 'absent', runId: 'new', leaseMs: 60000 });
		expect((await store.list({ status: 'abandoned' })).map(j => j.id)).toEqual(['one','two','three']);
		await store.begin(intent('four')); await store.abandon({ id: 'four' }); await expire('four');
		expect(await store.due({ limit: 0, exhausted: true })).toEqual([]);
		expect(await store.get({ id: 'four' })).toMatchObject({ status: 'abandoned' });
	});
	it('settles more than one cleanup page of cancellations even with a zero result limit', async () => {
		const store = create(); await store.ready();
		await client.query(`INSERT INTO ${table} (job_key,id,created_order,shared,status,created_at,updated_at,cancel_requested,lease_run_id,lease_until)
			SELECT encode(sha256(convert_to(to_json('cancelled-' || n)::text,'UTF8')),'hex'),to_json('cancelled-' || n)::text,n,'["step"]','pending',1,1,true,'"old-run"',0 FROM generate_series(1,1001) n`);
		expect(await store.due({ limit: 0 })).toEqual([]);
		expect((await client.query(`SELECT count(*)::int AS n FROM ${table} WHERE status='abandoned' AND shared IS NULL AND cancelled_run_id='"old-run"'`)).rows[0].n).toBe(1001);
		expect(await store.renew({ id: 'cancelled-1001', runId: 'old-run', leaseMs: 60000 })).toBe('cancelled');
	});

	it('lets a cancelled current run complete when its work had already finished', async () => {
		const store = create(); await store.begin(intent()); await store.abandon({ id: 'job' });
		expect(await store.complete({ id: 'job', runId: 'owner', rowsAffected: 4 })).toBe(true);
		privateFieldsGone(await raw('job')); expect((await raw('job')).shared).toBeNull();
	});
	it('refuses open-job overflow atomically and evicts terminal jobs before exhausted ones', async () => {
		const store = create({ max: 2 }); await store.begin(intent('exhausted')); await store.fail(failure({ id: 'exhausted', exhausted: true }));
		await store.begin(intent('open')); const before = await raw('open');
		await expect(store.begin(intent('extra'))).resolves.toBeUndefined();
		expect(await store.get({ id: 'exhausted' })).toBeNull(); expect(await raw('open')).toEqual(before);
		await expect(store.begin(intent('refused'))).rejects.toThrow('full of open jobs'); expect(await store.get({ id: 'refused' })).toBeNull();
		await store.complete({ id: 'extra', runId: 'owner', rowsAffected: 0 });
		await store.begin(intent('next')); expect(await store.get({ id: 'extra' })).toBeNull();
	});
	it('does not evict an exhausted job after it has been claimed again', async () => {
		const store = create({ max: 1 }); await store.begin(intent()); await store.fail(failure({ exhausted: true }));
		expect(await store.due({ exhausted: true, limit: 1 })).toHaveLength(1);
		await store.claim({ id: 'job', runId: 'new', leaseMs: 60000, exhausted: true });
		await expect(store.begin(intent('refused'))).rejects.toThrow('full of open jobs');
	});
	it('expires terminal records after thirty days without expiring open records or their cancellation fence early', async () => {
		const store = create(); await store.begin(intent('terminal')); await store.complete({ id: 'terminal', runId: 'owner', rowsAffected: 0 });
		await store.begin(intent('open')); await store.begin(intent('cancelled')); await store.abandon({ id: 'cancelled' }); await store.fail(failure({ id: 'cancelled' }));
		await client.query(`UPDATE ${table} SET updated_at=floor(extract(epoch from clock_timestamp())*1000)::bigint-$1`, [30*86400000-60000]);
		expect(await store.renew({ id: 'cancelled', runId: 'owner', leaseMs: 60000 })).toBe('cancelled');
		await client.query(`UPDATE ${table} SET updated_at=updated_at-120000`);
		expect(await store.get({ id: 'terminal' })).toBeNull(); expect(await store.get({ id: 'cancelled' })).toBeNull();
		expect(await store.get({ id: 'open' })).toMatchObject({ status: 'pending' });
	});
	it('samples cancellation expiry only after acquiring the entire ordered lock set', async () => {
		const store = create();
		for (const id of ['one','two']) { await store.begin(intent(id)); await store.abandon({ id }); }
		await client.query(`UPDATE ${table} SET lease_until=floor(extract(epoch from clock_timestamp())*1000)+1000`);
		const held = (await client.query(`SELECT job_key FROM ${table} ORDER BY job_key DESC LIMIT 1`)).rows[0].job_key;
		const holder = await client.connect(); let pending;
		try {
			await holder.query('BEGIN'); await holder.query(`SELECT job_key FROM ${table} WHERE job_key=$1 FOR UPDATE`, [held]);
			const pid = (await holder.query('SELECT pg_backend_pid() AS pid')).rows[0].pid;
			pending = store.due({ limit: 0 });
			await expect.poll(async () => (await client.query("SELECT count(*)::int AS n FROM pg_stat_activity WHERE wait_event_type='Lock' AND $1::int=ANY(pg_blocking_pids(pid))", [pid])).rows[0].n).toBe(1);
			await expect.poll(async () => (await client.query(`SELECT bool_and(lease_until <= floor(extract(epoch from clock_timestamp())*1000)) AS expired FROM ${table}`)).rows[0].expired).toBe(true);
			await holder.query('COMMIT'); expect(await pending).toEqual([]);
			expect((await store.list({ status: 'abandoned' })).map(job => job.id)).toEqual(['one','two']);
		} finally { await holder.query('ROLLBACK'); holder.release(); await pending?.catch(() => {}); }
	});

	it('reads replacement ownership after waiting for the row lock', async () => {
		const store = create(); await store.begin(intent());
		const holder = await client.connect(); let pending;
		try {
			await holder.query('BEGIN');
			await holder.query(`UPDATE ${table} SET lease_run_id=$1 WHERE id=$2`, [JSON.stringify('replacement'), JSON.stringify('job')]);
			const pid = (await holder.query('SELECT pg_backend_pid() AS pid')).rows[0].pid;
			pending = store.complete({ id: 'job', runId: 'owner', rowsAffected: 9 });
			await expect.poll(async () => (await client.query("SELECT count(*)::int AS n FROM pg_stat_activity WHERE wait_event_type='Lock' AND $1::int=ANY(pg_blocking_pids(pid))", [pid])).rows[0].n).toBe(1);
			await holder.query('COMMIT'); expect(await pending).toBe(false);
			expect(await raw('job')).toMatchObject({ rows_affected: 0, status: 'pending', lease_run_id: JSON.stringify('replacement') });
		} finally { await holder.query('ROLLBACK'); holder.release(); await pending?.catch(() => {}); }
	});
});


it('emits only opaque exhausted victims after committed capacity eviction', async () => {
	const records = [], dispose = setOperationalEventSink(record => records.push(record));
	try {
		const store = create({ max: 1 }); await store.begin(intent('opaque-victim')); await store.fail(failure({ id: 'opaque-victim', exhausted: true }));
		await store.begin(intent('opaque-next'));
		const evicted = records.filter(record => record.event === 'forget.job-evicted');
		expect(evicted).toHaveLength(1); expect(evicted[0]).toMatchObject({ component: 'runtime.forget-jobs', dataClass: 'operational', attributes: { job: 'opaque-victim' } });
		expect(Object.keys(evicted[0].attributes)).toEqual(['job']);
		expect(JSON.stringify(evicted)).not.toMatch(/private-user|private-hash|document|SELECT|DELETE/);
	} finally { dispose(); }
});
it('emits no eviction event when insufficient capacity rolls the deletion back', async () => {
	const records = [], dispose = setOperationalEventSink(record => records.push(record));
	try {
		const store = create({ max: 2 }); await store.begin(intent('open')); await store.begin(intent('exhausted')); await store.fail(failure({ id: 'exhausted', exhausted: true }));
		await expect(create({ max: 1 }).begin(intent('refused'))).rejects.toThrow('full of open jobs');
		expect(await store.get({ id: 'exhausted' })).toMatchObject({ status: 'exhausted', userIdHash: 'private-hash' });
		expect(records.filter(record => record.event === 'forget.job-evicted')).toHaveLength(0);
	} finally { dispose(); }
});
it('holds one maintenance checkout across repeated ticks after its caller deadline', async () => {
	let tick, deadline;
	setRuntimeEnv({ timers: {
		setInterval(cb) { tick = cb; return { unref() {} }; }, clearInterval() {},
		set(cb, ms) { if (ms === 10000) deadline = cb; return {}; }, clear() {}
	} });
	const releaseCheckout = Promise.withResolvers();
	const entered = Promise.withResolvers();
	let checkouts = 0, releases = 0;
	const externalPool = { on() {}, removeListener() {}, query: (...args) => client.query(...args), async connect() {
		checkouts++;
		entered.resolve();
		await releaseCheckout.promise;
		return { query: async () => ({ rows: [] }), on() {}, removeListener() {}, release() { releases++; } };
	} };
	const wrapped = createPgClient({ pool: externalPool, autoShutdown: false });
	create({ autoMigrate: false }, wrapped);
	tick();
	await entered.promise;
	deadline();
	await new Promise(resolve => setImmediate(resolve));
	for (let n = 0; n < 3; n++) tick();
	await new Promise(resolve => setImmediate(resolve));
	expect(checkouts).toBe(1);
	releaseCheckout.resolve();
	await expect.poll(() => releases).toBe(1);
	tick();
	await expect.poll(() => checkouts).toBe(2);
});

it('reports idle maintenance failure without backend details and retries the next pass', async () => {
	const records = [], dispose = setOperationalEventSink(record => records.push(record)); let tick, fail = true, passes = 0;
	setRuntimeEnv({ timers: { setInterval(callback) { tick = callback; return { unref() {} }; }, clearInterval() {} } });
	const wrapped = { ...client, async connect(options) {
		const connection = await client.connect(options);
		return { query(input, values) {
			if ((input.text ?? input).startsWith('WITH expired AS')) { passes++; if (fail) { fail = false; return Promise.reject(new Error('SELECT private-user connection credentials')); } }
			return connection.query(input, values);
		}, on: (...args) => connection.on(...args), removeListener: (...args) => connection.removeListener(...args), release: error => connection.release(error) };
	} };
	try {
		const store = create({}, wrapped); await store.ready();
		await tick(); await expect.poll(() => records.filter(record => record.event === 'forget.job-maintenance-failed').length).toBe(1);
		const event = records.find(record => record.event === 'forget.job-maintenance-failed');
		expect(event).toMatchObject({ component: 'runtime.forget-jobs', dataClass: 'operational' });
		expect(JSON.stringify(event)).not.toMatch(/private-user|credentials|SELECT/);
		await tick(); await expect.poll(() => passes).toBe(2);
		expect(records.filter(record => record.event === 'forget.job-maintenance-failed')).toHaveLength(1);
	} finally { dispose(); }
});

// `localFanoutOnStorageFailure` promises the live event while PostgreSQL is
// unavailable, and no second copy of an event it may hold. Single publishes
// and batches follow the same rule.

import { afterAll, afterEach, beforeAll, beforeEach, expect, it, vi } from 'vitest';
import { createPgClient } from '../../../src/postgres/index.js';
import { createReplay } from '../../../src/postgres/replay.js';
import { createCircuitBreaker } from '../../../src/shared/breaker.js';
import { forgetFixtureMigrations } from '../helpers/postgres-schema.js';
import { outageProxy } from '../helpers/outage-proxy.js';

const table = 'svti_replay_outage';
const role = 'svti_replay_outage_role';
const real = new URL(process.env.INTEGRATION_POSTGRES_URL);
const closers = [];
let admin, reader;

beforeAll(async () => {
	admin = createPgClient({ connectionString: real.href, autoShutdown: false });
	await admin.query(`DROP TABLE IF EXISTS ${table}, ${table}_seq`);
	await admin.query(`DROP ROLE IF EXISTS ${role}`);
	await admin.query(`CREATE ROLE ${role} LOGIN SUPERUSER PASSWORD 'isolated-test'`);
	await forgetFixtureMigrations(admin, [table]);
	reader = createReplay(admin, { table, cleanupInterval: 0 });
	await reader.ready();
});
afterAll(async () => {
	reader?.destroy();
	await admin.query(`DROP TABLE IF EXISTS ${table}, ${table}_seq`);
	await admin.query(`DROP ROLE IF EXISTS ${role}`);
	await forgetFixtureMigrations(admin, [table]);
	await admin.end();
});
beforeEach(async () => {
	await reader.clear();
	for (const method of ['warn', 'error']) vi.spyOn(console, method).mockImplementation(() => {});
});
afterEach(async () => {
	for (const close of closers.splice(0).reverse()) await close();
	vi.restoreAllMocks();
});

async function buffer(url, options = {}, replayOptions = {}) {
	const client = createPgClient({ connectionString: url.href, autoShutdown: false, ...options });
	const store = createReplay(client, { table, cleanupInterval: 0, localFanoutOnStorageFailure: true, ...replayOptions });
	closers.push(() => client.end().catch(() => {}), () => store.destroy());
	await store.ready();
	const live = [];
	const platform = {
		publish(topic, event, data, sent) { live.push({ topic, data, options: sent }); return true; },
		publishBatched(messages) { for (const message of messages) this.publish(message.topic, message.event, message.data, message.options); }
	};
	const single = data => store.publish(platform, 'room', 'msg', data);
	const batch = data => store.publishBatch(platform, ['room', 'hall'].map(topic => ({ topic, event: 'msg', data })));
	await single('warm');
	live.length = 0;
	return { client, live, single, batch };
}

async function proxied() {
	const proxy = await outageProxy({ host: real.hostname, port: Number(real.port || 5432), postgres: true });
	closers.push(proxy.down);
	const url = new URL(real);
	url.hostname = proxy.host;
	url.port = String(proxy.port);
	return { proxy, url };
}

const stored = async topic => (await reader.read(topic, 0)).events.map(entry => entry.data);
const fallback = (topic, data) => ({ topic, data, options: { seq: false } });

it.each([
	['prepared statements', {}, false],
	['unprepared statements', { preparedStatements: false }, false],
	['a breaker', {}, true]
])('delivers each event and batch once while PostgreSQL is unreachable, with %s', async (label, options, guarded) => {
	const { proxy, url } = await proxied();
	const breaker = guarded ? createCircuitBreaker({ failureThreshold: 3, resetTimeout: 60000 }) : undefined;
	if (breaker) closers.push(() => breaker.destroy());
	const { client, live, single, batch } = await buffer(url, options, { breaker });
	await proxy.down();
	await vi.waitFor(() => expect(client.pool.totalCount).toBe(0), { timeout: 5000 });
	const outcomes = [];
	for (let i = 0; i < 5; i++) outcomes.push((await single(i)).outcome);
	expect(outcomes).toEqual(Array(5).fill('degraded'));
	for (let i = 5; i < 8; i++) await expect(batch(i)).resolves.toBe(true);
	expect(live).toEqual([
		...[0, 1, 2, 3, 4].map(data => fallback('room', data)),
		...[5, 6, 7].flatMap(data => [fallback('room', data), fallback('hall', data)])
	]);
	expect(await stored('room')).toEqual(['warm']);
	expect(await stored('hall')).toEqual([]);
});

it('does not deliver an event or a batch whose reply was lost', async () => {
	const { proxy, url } = await proxied();
	const { live, single, batch } = await buffer(url);
	proxy.loseRepliesTo('unanswered');
	await expect(single('unanswered event')).resolves.toMatchObject({ outcome: 'indeterminate', persisted: null, broadcasted: false });
	await expect(batch('unanswered batch')).rejects.toMatchObject({ code: 'REPLAY_STORAGE_FAILED', op: 'publishBatch' });
	expect(proxy.lost).toBe(2);
	expect(live).toEqual([]);
	expect(await stored('room')).toEqual(['warm', 'unanswered event', 'unanswered batch']);
	expect(await stored('hall')).toEqual(['unanswered batch']);
});

it.each([
	['too many connections', '53300', 'NOSUPERUSER CONNECTION LIMIT 0', 'SUPERUSER CONNECTION LIMIT -1'],
	['a read-only server', '25006', 'SET default_transaction_read_only = on', 'RESET default_transaction_read_only'],
	['a missing privilege', '42501', 'NOSUPERUSER', 'SUPERUSER']
])('delivers an event and a batch PostgreSQL refuses for %s', async (label, code, refuse, restore) => {
	const url = new URL(real);
	url.username = role;
	url.password = 'isolated-test';
	const { client, live, single, batch } = await buffer(url, { options: { idleTimeoutMillis: 20 } });
	closers.push(() => admin.query(`ALTER ROLE ${role} ${restore}`));
	await admin.query(`ALTER ROLE ${role} ${refuse}`);
	// The role's settings apply to connections opened from here on.
	await vi.waitFor(() => expect(client.pool.totalCount).toBe(0), { timeout: 5000 });
	await expect(single('event')).resolves.toMatchObject({ outcome: 'degraded', persisted: false, broadcasted: true, error: { code } });
	await expect(batch('batch')).resolves.toBe(true);
	expect(live).toEqual([fallback('room', 'event'), fallback('room', 'batch'), fallback('hall', 'batch')]);
	expect(await stored('room')).toEqual(['warm']);
	expect(await stored('hall')).toEqual([]);
});

it('delivers an event and a batch PostgreSQL cancels on statement timeout', async () => {
	const { live, single, batch } = await buffer(real, { options: { statement_timeout: 250 } });
	const blocker = await admin.connect();
	try {
		await blocker.query('BEGIN');
		await blocker.query(`LOCK TABLE ${table} IN SHARE MODE`);
		await expect(single('event')).resolves.toMatchObject({
			outcome: 'degraded', persisted: false, broadcasted: true, error: { code: 'OPERATION_TIMEOUT', cause: { code: '57014' } }
		});
		await expect(batch('batch')).resolves.toBe(true);
		expect(live).toEqual([fallback('room', 'event'), fallback('room', 'batch'), fallback('hall', 'batch')]);
	} finally {
		await blocker.query('ROLLBACK');
		blocker.release();
	}
	expect(await stored('room')).toEqual(['warm']);
	expect(await stored('hall')).toEqual([]);
});

it.each(['single', 'batch'])('treats a %s write whose backend was terminated as possibly stored', async mode => {
	const url = new URL(real);
	url.username = role;
	url.password = 'isolated-test';
	const { live, ...publish } = await buffer(url);
	const blocker = await admin.connect();
	try {
		await blocker.query('BEGIN');
		await blocker.query(`LOCK TABLE ${table} IN SHARE MODE`);
		const pending = publish[mode]('terminated');
		// Attach a handler before awaiting the lock query so a fast rejection cannot go unhandled.
		if (mode === 'batch') pending.catch(() => {});
		await vi.waitFor(async () => {
			const { rows } = await admin.query("SELECT pg_terminate_backend(pid) AS done FROM pg_stat_activity WHERE usename = $1 AND wait_event_type = 'Lock'", [role]);
			expect(rows).toEqual([{ done: true }]);
		}, { timeout: 5000 });
		if (mode === 'single') {
			await expect(pending).resolves.toMatchObject({ outcome: 'indeterminate', persisted: null, broadcasted: false });
		} else {
			await expect(pending).rejects.toMatchObject({ code: 'REPLAY_STORAGE_FAILED', op: 'publishBatch' });
		}
		expect(live).toEqual([]);
	} finally { await blocker.query('ROLLBACK'); blocker.release(); }
});

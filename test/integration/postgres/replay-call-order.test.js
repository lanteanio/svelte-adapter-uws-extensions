import { AsyncLocalStorage } from 'node:async_hooks';
import { setTimeout as delay } from 'node:timers/promises';
import { afterAll, afterEach, beforeEach, expect, it, vi } from 'vitest';
import { createPgClient } from '../../../src/postgres/index.js';
import { createReplay } from '../../../src/postgres/replay.js';
import pg from 'pg';
import { createCircuitBreaker } from '../../../src/shared/breaker.js';
import { createMetrics } from '../../../src/prometheus/index.js';
import { resetRuntimeEnv, setRuntimeEnv } from '../../../src/shared/runtime.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { checkReplayOrder } from '../helpers/replay-call-order.js';
import { forgetFixtureMigrations } from '../helpers/postgres-schema.js';

const table = 'svti_replay_order';
const single = 'replay_publish_' + table;
// The first publishes of a store with a number the caller gives.
const given = 'replay_publishgiven_' + table;
const batch = 'replay_publishbatch_' + table;
const options = { table, size: 1000, maxTopics: 100, cleanupInterval: 0 };
// A text parameter cannot hold NUL. PostgreSQL refuses the write of this event only.
const refused = 'refused';
const step = data => data === refused ? 'step\0' : 'step';
let client, store, platform;

beforeEach(async () => {
	client = createPgClient({ connectionString: process.env.INTEGRATION_POSTGRES_URL, autoShutdown: false });
	store = createReplay(client, options);
	platform = mockPlatform();
	await store.ready();
	await store.clear();
});

afterEach(async () => {
	resetRuntimeEnv();
	vi.restoreAllMocks();
	store.destroy();
	await client.end();
});

afterAll(async () => {
	const db = createPgClient({ connectionString: process.env.INTEGRATION_POSTGRES_URL, autoShutdown: false });
	try {
		await db.query(`DROP TABLE IF EXISTS ${table}, ${table}_seq`);
		await forgetFixtureMigrations(db, [table]);
	} finally { await db.end(); }
});

function intercept(db, run) {
	const query = db.pool.query.bind(db.pool);
	vi.spyOn(db.pool, 'query').mockImplementation((statement, values) => {
		const send = () => query(statement, values);
		return [single, given, batch].includes(statement?.name) ? run(statement, send) : send();
	});
}

const message = (topic, data) => ({ topic, event: step(data), data });

it.each([false, true])('keeps the first call first when its checkout is delayed (batch %s)', async batched => {
	let writes = 0;
	intercept(client, async (_, send) => {
		if (++writes === 1) await delay(50);
		return send();
	});
	const write = data => batched
		? store.publishBatch(platform, [message('status', data)])
		: store.publish(platform, 'status', 'step', data);
	await Promise.all([write('paying'), write('paid')]);
	expect(writes).toBe(2);
	expect((await client.query(`SELECT data FROM ${table} ORDER BY seq`)).rows.map(r => r.data)).toEqual(['paying', 'paid']);
	expect(platform.published.map(r => r.data)).toEqual(['paying', 'paid']);
});

it.each([false, true])('keeps each topic in call order across concurrent writers (mixed %s)', async mixed => {
	await checkReplayOrder(store, platform, { mixed });
	const rows = (await client.query(`SELECT topic, seq, data FROM ${table} ORDER BY topic, seq`)).rows;
	expect(rows).toHaveLength(500);
	expect(rows.map(r => [Number(r.seq), r.data])).toEqual(Array.from({ length: 500 }, (_, i) => [i % 5 + 1, i % 5]));
});

function captureWrites(db = client) {
	const writes = [];
	intercept(db, (statement, send) => {
		writes.push({ name: statement.name, text: statement.text, values: statement.values });
		return send();
	});
	return writes;
}

function burst(n, replay = store) {
	return Array.from({ length: n }, (_, i) => replay.publish(platform, 'room', 'step', i));
}

it('bounds each statement but accepts 1000 calls on an external pool of one', async () => {
	const pool = new pg.Pool({ connectionString: process.env.INTEGRATION_POSTGRES_URL, max: 1 });
	const db = createPgClient({ pool });
	const replay = createReplay(db, options);
	try {
		const writes = captureWrites(db);
		const results = await Promise.all(burst(1000, replay));
		expect(results.every((r, i) => r.outcome === 'committed' && r.seq === i + 1)).toBe(true);
		expect(writes[0].name).toBe(single);
		expect(writes.slice(1).map(w => w.values[0].length)).toEqual([...Array(9).fill(100), 99]);
		expect(new Set(writes.slice(1).map(w => w.text)).size).toBe(1);
		expect(platform.published.every((r, i) => r.options.seq === i + 1 && r.data === i)).toBe(true);
		const stored = await replay.since('room', 0);
		expect(stored).toHaveLength(1000);
		expect(stored.every((r, i) => r.seq === i + 1 && r.data === i)).toBe(true);
	} finally { replay.destroy(); await db.end(); await pool.end(); }
});

it('bounds groups by UTF-8 bytes including event names and continues with the next group', async () => {
	const writes = captureWrites();
	const payload = '\u20ac'.repeat(87379);
	const results = await Promise.all([store.publish(platform, 'room', 'start', 0),
		...Array.from({ length: 5 }, () => store.publish(platform, 'room', 'large-event', payload))]);
	expect(results.map(r => r.seq)).toEqual([1, 2, 3, 4, 5, 6]);
	expect(writes.map(w => w.name)).toEqual([single, batch, batch]);
	expect(writes.slice(1).map(w => w.values[0].length)).toEqual([3, 2]);
});

it('isolates a PostgreSQL data exception without splitting explicit batches', async () => {
	const replay = createReplay(client, options);
	const writes = captureWrites();
	try {
		const results = await Promise.all([0, 1, refused, 3].map(data => replay.publish(platform, 'room', step(data), data)));
		expect(results.map(r => r.seq)).toEqual([1, 2, undefined, 3]);
		expect(results[2]).toMatchObject({ persisted: false, outcome: 'storage-rejected', error: { code: '22021' } });
		expect(writes.map(w => w.name)).toEqual([single, batch, single, single, single]);
		expect(platform.published.map(r => r.data)).toEqual([0, 1, 3]);
		await expect(replay.publishBatch(platform, [message('room', 4), message('other', refused)]))
			.rejects.toMatchObject({ code: 'REPLAY_STORAGE_FAILED', cause: { code: '22021' } });
		expect(writes).toHaveLength(6);
		expect((await store.since('room', 0)).map(r => r.data)).toEqual([0, 1, 3]);
		expect(await store.seq('other')).toBe(0);
	} finally { replay.destroy(); }
});

it('keeps NUL and unpaired surrogates in grouped and batched events', async () => {
	const writes = captureWrites();
	const values = [0, 'a\0b', { ['key\0']: '\ud800' }, { 'svti:json': 'v1:"\\u0000"' }, 4];
	const pending = values.map(data => store.publish(platform, 'room', 'step', data));
	await Promise.all([...pending, store.publishBatch(platform, values.map(data => message('batch', data)))]);
	expect(writes.map(w => w.name).sort()).toEqual([single, batch, batch].sort());
	for (const topic of ['room', 'batch']) {
		expect((await store.since(topic, 0)).map(r => r.data)).toEqual(values);
		expect((await store.read(topic, 0)).events.map(r => r.data)).toEqual(values);
	}
	expect(platform.published.filter(r => r.topic === 'room').map(r => r.data)).toEqual(values);
});

it('leaves the breaker closed when PostgreSQL refuses values in groups', async () => {
	const breaker = createCircuitBreaker({ failureThreshold: 2, resetTimeout: 60000 });
	const replay = createReplay(client, { ...options, breaker });
	try {
		for (let i = 0; i < 3; i++) {
			const results = await Promise.all([1, refused, refused, refused, 2].map(data => replay.publish(platform, 'room', step(data), data)));
			expect(results.map(r => r.outcome)).toEqual(['committed', ...Array(3).fill('storage-rejected'), 'committed']);
		}
		expect([breaker.state, breaker.failures]).toEqual(['healthy', 0]);
	} finally { replay.destroy(); breaker.destroy(); }
});

it.each([
	[false, 'ECONNRESET'], [true, 'ECONNRESET'], [true, '22P05']
])('does not resend or broadcast a group after losing the reply (fallback %s, code %s)', async (fallback, code) => {
	const replay = createReplay(client, { ...options, localFanoutOnStorageFailure: fallback });
	let calls = 0;
	intercept(client, async (statement, send) => {
		calls++;
		const result = await send();
		// Even a class 22 code alone is no PostgreSQL rollback acknowledgement.
		if (statement.name === batch) throw Object.assign(new Error('reply lost'), { code });
		return result;
	});
	try {
		const results = await Promise.all(burst(5, replay));
		expect(calls).toBe(2);
		expect(results.slice(1).map(r => [r.outcome, r.persisted])).toEqual(Array(4).fill(['indeterminate', null]));
		expect(platform.published.map(r => r.data)).toEqual([0]);
		expect((await store.since('room', 0)).map(r => r.data)).toEqual([0, 1, 2, 3, 4]);
		await expect(replay.publish(platform, 'room', 'step', 5)).resolves.toMatchObject({ seq: 6 });
	} finally { replay.destroy(); }
});

it('counts a timed-out group per event and checks the breaker again before the next write', async () => {
	const breaker = createCircuitBreaker({ failureThreshold: 3, resetTimeout: 60000 });
	const replay = createReplay(client, { ...options, breaker });
	const lock = await client.connect();
	let calls = 0;
	intercept(client, async (statement, send) => {
		calls++;
		if (statement.name === single) return send();
		await lock.query('BEGIN');
		await lock.query(`LOCK TABLE ${table} IN SHARE MODE`);
		const tx = await client.connect();
		try {
			await tx.query("SET statement_timeout = '100ms'");
			return await tx.query(statement);
		} finally {
			tx.release(true);
			await lock.query('ROLLBACK');
		}
	});
	try {
		const results = await Promise.allSettled([...burst(4, replay), replay.publishBatch(platform, [message('room', 4)])]);
		expect(results[0].value.outcome).toBe('committed');
		for (const r of results.slice(1, 4)) {
			expect(r.value).toMatchObject({ outcome: 'storage-rejected', persisted: false, error: { cause: { code: '57014' } } });
		}
		expect(breaker.state).toBe('broken');
		expect(breaker.failures).toBe(3);
		expect(results[4].reason).toMatchObject({ code: 'REPLAY_STORAGE_FAILED' });
		expect(calls).toBe(2);
		expect(platform.published.map(r => r.data)).toEqual([0]);
		expect(await store.seq('room')).toBe(1);
	} finally { lock.release(true); replay.destroy(); breaker.destroy(); }
});

it('waits for all touched topics without blocking unrelated topics or merging batches', async () => {
	const gate = Promise.withResolvers();
	const calls = [];
	intercept(client, async (statement, send) => {
		const topics = statement.values[0];
		calls.push(topics);
		if (topics === 'a') await gate.promise;
		return send();
	});
	const pending = [
		store.publish(platform, 'a', 'step', 0),
		store.publish(platform, 'a', 'step', 1),
		store.publish(platform, 'a', 'step', 2),
		store.publishBatch(platform, [message('b', 0), message('a', 3), message('b', 1)]),
		store.publishBatch(platform, [message('a', 4), message('b', 2)]),
		store.publish(platform, 'b', 'step', 3),
		store.publish(platform, 'b', 'step', 4)
	];
	try {
		await expect(store.publish(platform, 'free', 'step', 0)).resolves.toMatchObject({ seq: 1 });
		expect(calls).toEqual(['a', 'free']);
	} finally { gate.resolve(); await Promise.all(pending); }
	expect(calls).toEqual(['a', 'free', ['a', 'a'], ['b', 'a', 'b'], ['a', 'b'], ['b', 'b']]);
	for (const topic of ['a', 'b']) {
		expect((await store.since(topic, 0)).map(r => r.data)).toEqual([0, 1, 2, 3, 4]);
		expect(platform.published.filter(r => r.topic === topic).map(r => r.data)).toEqual([0, 1, 2, 3, 4]);
	}
});

it('runs caller sequences alone and resumes after order and mode refusals', async () => {
	const writes = captureWrites();
	const results = await Promise.allSettled([10, 8, 15, undefined, undefined, 17].map(seq =>
		store.publish(platform, 'room', 'step', seq ?? 0, { seq })));
	expect(results.map(r => r.value?.seq ?? r.reason.code)).toEqual([
		10, 'REPLAY_SEQ_NOT_INCREASING', 15, 'REPLAY_SEQ_MODE', 'REPLAY_SEQ_MODE', 17
	]);
	expect(writes.map(r => r.name)).toEqual([given, given, given, batch, single]);
	expect(platform.published.map(r => r.data)).toEqual([10, 15, 17]);
	expect((await store.since('room', 0)).map(r => r.seq)).toEqual([10, 15, 17]);
});

it('preserves each platform, author, metric and result through grouped and reentrant delivery', async () => {
	const metrics = createMetrics();
	const replay = createReplay(client, { ...options, metrics, forgetUserId: ({ data }) => 'user' + data });
	const live = [];
	const targets = [0, 1, 2, 3].map(id => ({
		id,
		publish(topic, event, data, { seq, epoch }) {
			live.push([this.id, data, seq, epoch]);
			if (id === 1) return replay.publish(targets[3], topic, event, 3).then(r => r.seq === 4);
			if (id === 2) throw new Error('fan-out failed');
			return false;
		}
	}));
	try {
		const results = await Promise.all([0, 1, 2].map(n => replay.publish(targets[n], 'room', 'step', n)));
		expect(results.map(r => [r.seq, r.broadcasted, r.outcome])).toEqual([
			[1, false, 'committed'], [2, true, 'committed'], [3, null, 'fanout-failed']
		]);
		const epoch = await replay.currentEpoch('room');
		expect(live).toEqual([0, 1, 2, 3].map(i => [i, i, i + 1, epoch]));
		expect(metrics.serialize()).toContain('replay_publishes_total{topic="all"} 4');
		const rows = await client.query(`SELECT user_id FROM ${table} ORDER BY seq`);
		expect(rows.rows.map(r => r.user_id)).toEqual(['user0', 'user1', 'user2', 'user3']);
	} finally { replay.destroy(); }
});

it('recovers after an external pool never answers and ignores a very late acknowledgement', async () => {
	const pool = new pg.Pool({ connectionString: process.env.INTEGRATION_POSTGRES_URL, max: 1 });
	const db = createPgClient({ pool });
	const replay = createReplay(db, { ...options, localFanoutOnStorageFailure: true });
	const stored = Promise.withResolvers();
	const reply = Promise.withResolvers();
	const timers = new Set();
	try {
		await replay.ready();
		await replay.seq('room');
		setRuntimeEnv({ timers: {
			// Without the one that looks after the lost event later.
			set(cb, ms) { const handle = { cb, ms }; if (ms !== 250) timers.add(handle); return handle; },
			clear(handle) { timers.delete(handle); }
		} });
		let calls = 0, limit;
		intercept(db, async (statement, send) => {
			limit = statement.query_timeout;
			if (++calls > 1) return send();
			stored.resolve(await send());
			return reply.promise;
		});
		const pending = burst(4, replay);
		const ack = await stored.promise;
		expect(calls).toBe(1);
		// The pool has no query timeout. Without one on the statement the
		// driver would never give the connection back.
		expect(limit).toBe(30000);
		const [timer] = timers;
		expect(timer.ms).toBe(30000);
		timer.cb();
		const results = await Promise.all(pending);
		expect(results[0]).toMatchObject({ outcome: 'indeterminate', persisted: null, error: { code: 'OPERATION_TIMEOUT' } });
		expect(results.slice(1).map(r => r.seq)).toEqual([2, 3, 4]);
		expect(timers.size).toBe(0);
		reply.resolve(ack);
		expect((await replay.since('room', 0)).map(r => r.data)).toEqual([0, 1, 2, 3]);
		expect(platform.published.map(r => r.data)).toEqual([1, 2, 3]);
		expect(calls).toBe(2);
	} finally {
		resetRuntimeEnv();
		reply.resolve();
		replay.destroy();
		await db.end();
		await pool.end();
	}
});

it('drains queued writes and batches on an owned pool of one before closing it', async () => {
	const db = createPgClient({ connectionString: process.env.INTEGRATION_POSTGRES_URL, options: { max: 1 }, autoShutdown: false });
	const replay = createReplay(db, options);
	const gate = Promise.withResolvers();
	const entered = Promise.withResolvers();
	try {
		await replay.ready();
		intercept(db, async (_, send) => {
			entered.resolve();
			await gate.promise;
			return send();
		});
		const pending = [...burst(6, replay), replay.publishBatch(platform, [message('room', 6)]),
			replay.publish(platform, 'room', 'step', 7)];
		await entered.promise;
		replay.destroy();
		const closing = db.end();
		await delay(25);
		expect(db.pool.ending).toBe(false);
		gate.resolve();
		await closing;
		await Promise.all(pending);
		expect(db.pool.ended).toBe(true);
		expect((await store.since('room', 0)).map(r => r.data)).toEqual([0, 1, 2, 3, 4, 5, 6, 7]);
	} finally { gate.resolve(); replay.destroy(); await db.end(); }
});

it('waits for a slot another store holds, which is free again before the platform is called', async () => {
	const metrics = createMetrics();
	const db = createPgClient({ pool: client.pool, maxInFlight: 1, metrics });
	const first = createReplay(db, options);
	const other = createReplay(db, options);
	try {
		await first.ready();
		await other.ready();
		const live = [];
		const target = {
			publish(topic, event, data) {
				live.push(data);
				if (!data) return first.publish(this, topic, event, 1).then(result => result.seq === 2);
				return true;
			}
		};
		const pending = first.publish(target, 'room', 'step', 0);
		await expect(other.publishBatch(platform, [message('other', 0)])).resolves.toBe(true);
		await expect(pending).resolves.toMatchObject({ outcome: 'committed', seq: 1, broadcasted: true });
		expect(live).toEqual([0, 1]);
		expect(metrics.serialize()).not.toContain('reason="capacity"');
		await expect(other.publish(platform, 'other', 'step', 1)).resolves.toMatchObject({ seq: 2 });
	} finally { first.destroy(); other.destroy(); await db.end(); }
});

it('bounds a backlog of separate writes even if the driver stays silent', async () => {
	const pool = new pg.Pool({ connectionString: process.env.INTEGRATION_POSTGRES_URL, max: 1 });
	const db = createPgClient({ pool });
	const replay = createReplay(db, options);
	const stalled = Promise.withResolvers();
	let now = 0;
	const timeouts = [];
	try {
		await replay.ready();
		await replay.seq('room');
		let calls = 0;
		const attempts = [Promise.withResolvers(), Promise.withResolvers()];
		let fire;
		setRuntimeEnv({
			clock: { monotonic: () => now },
			timers: {
				set(cb, ms) {
					// The one that looks after the lost events later.
					if (ms === 250) return { cb };
					timeouts.push(ms);
					fire = () => { now += ms; cb(); };
					return { cb };
				},
				clear() {}
			}
		});
		intercept(db, statement => {
			// Once the driver has read the parameters it may have sent them.
			expect(statement.values).toHaveLength(6);
			attempts[calls++].resolve();
			return stalled.promise;
		});
		const results = Promise.all([1, 2, 3, 4].map(seq => replay.publish(platform, 'room', 'step', seq, { seq })));
		for (const attempt of attempts) {
			await attempt.promise;
			fire();
		}
		const outcomes = await results;
		expect(outcomes.map(r => r.outcome)).toEqual(['indeterminate', 'indeterminate', 'storage-rejected', 'storage-rejected']);
		expect(outcomes.every(r => r.error.code === 'OPERATION_TIMEOUT')).toBe(true);
		expect(timeouts).toEqual([30000, 30000]);
		expect(calls).toBe(2);
		expect(platform.published).toHaveLength(0);
	} finally {
		resetRuntimeEnv();
		stalled.reject(new Error('closed'));
		replay.destroy();
		await db.end();
		await pool.end();
	}
});

it('reports a shared trim failure only to events over size, with their own delivery errors', async () => {
	const replay = createReplay(client, { ...options, size: 2 });
	const query = client.pool.query.bind(client.pool);
	const trims = [];
	vi.spyOn(client.pool, 'query').mockImplementation(async (statement, values) => {
		if (statement?.name === 'replay_trim_set_' + table) {
			trims.push(statement.values);
			throw new Error('trim failed');
		}
		return query(statement, values);
	});
	const target = { publish(topic, event, data) { if (data === 2) throw new Error('offline'); return true; } };
	try {
		const results = await Promise.all([0, 1, 2, 3].map(n => replay.publish(target, 'room', 'step', n)));
		expect(results.map(r => r.outcome)).toEqual(['committed', 'committed', 'retention-failed', 'retention-failed']);
		expect(results[2].error.errors.map(e => e.message)).toEqual(['offline', 'trim failed']);
		expect(results[3]).toMatchObject({ broadcasted: true, seq: 4, error: { message: 'trim failed' } });
		expect(trims).toEqual([[['room'], [2], [String(await replay.currentEpoch('room'))]]]);
	} finally { replay.destroy(); }
});

it('gives each refused event its own unsequenced fallback and counts each delivery', async () => {
	const metrics = createMetrics();
	const replay = createReplay(client, { ...options, metrics, localFanoutOnStorageFailure: true });
	await replay.ready();
	await client.query(`ALTER TABLE ${table} ADD CONSTRAINT event_check CHECK (data <> '2'::jsonb)`);
	try {
		const writes = captureWrites();
		const results = await Promise.all(burst(4, replay));
		expect(writes.map(r => r.name)).toEqual([single, batch]);
		expect(results.map(r => r.outcome)).toEqual(['committed', 'degraded', 'degraded', 'degraded']);
		expect(results.slice(1).every(r => r.error.code === '23514')).toBe(true);
		expect(platform.published.map(r => [r.data, r.options.seq])).toEqual([[0, 1], [1, false], [2, false], [3, false]]);
		expect(metrics.serialize()).toContain('replay_storage_fallbacks_total{topic="all"} 3');
		expect(metrics.serialize()).toContain('replay_publishes_total{topic="all"} 1');
		expect(await store.seq('room')).toBe(1);
	} finally {
		replay.destroy();
		await client.query(`ALTER TABLE ${table} DROP CONSTRAINT event_check`);
	}
});

it('releases every batch topic before the delivery promise settles', async () => {
	const target = {
		async publishBatched(frames) {
			expect(frames.map(f => f.options.seq)).toEqual([1, 1]);
			const result = await store.publish(platform, 'a', 'step', 1);
			expect(result.seq).toBe(2);
			return false;
		}
	};
	await expect(store.publishBatch(target, [message('a', 0), message('b', 0)])).resolves.toBe(false);
	expect((await store.since('a', 0)).map(r => r.data)).toEqual([0, 1]);
});

it('starts the next group without waiting for a previous trim', async () => {
	const replay = createReplay(client, { ...options, size: 1 });
	const started = Promise.withResolvers();
	const resume = Promise.withResolvers();
	const query = client.pool.query.bind(client.pool);
	vi.spyOn(client.pool, 'query').mockImplementation(async (stmt, values) => {
		if (stmt?.name === 'replay_trim_set_' + table && stmt.values[1][0] === 1) {
			started.resolve();
			await resume.promise;
		}
		return query(stmt, values);
	});
	await replay.publish(platform, 'room', 'step', 0);
	const second = replay.publish(platform, 'room', 'step', 1);
	try {
		await started.promise;
		const later = await Promise.all([2, 3, 4].map(n => replay.publish(platform, 'room', 'step', n)));
		expect(later.map(r => r.seq)).toEqual([3, 4, 5]);
	} finally {
		resume.resolve();
		await second;
		replay.destroy();
	}
	expect((await store.since('room', 0)).map(r => r.data)).toEqual([4]);
});

it('drains a wrapper on shutdown without ending its external pool', async () => {
	const db = createPgClient({ pool: client.pool });
	const replay = createReplay(db, options);
	try {
		await replay.ready();
		const pending = burst(10, replay);
		await db.end();
		expect(client.pool.ending).toBe(false);
		expect(await store.seq('room')).toBe(10);
		expect((await Promise.all(pending)).every(r => r.outcome === 'committed')).toBe(true);
	} finally { replay.destroy(); await db.end(); }
});

const connectionString = process.env.INTEGRATION_POSTGRES_URL;

it('keeps the first read and topic count within one slot while checkout is blocked', async () => {
	const db = createPgClient({ connectionString, autoShutdown: false, maxInFlight: 2, options: { max: 1 } });
	const replay = createReplay(db, options);
	try {
		await replay.ready();
		const lease = await db.connect();
		const read = replay.seq('other');
		let write;
		try {
			await expect.poll(() => db.pool.waitingCount).toBeGreaterThan(0);
			write = replay.publish(platform, 'room', 'step', 0);
		} finally { lease.release(); }
		const [, result] = await Promise.all([read, write]);
		expect(result).toMatchObject({ persisted: true, seq: 1 });
	} finally { replay.destroy(); await db.end(); }
});

it('keeps the first topic count inside the reservation while checkout is blocked', async () => {
	const db = createPgClient({ connectionString, autoShutdown: false, maxInFlight: 3, options: { max: 1 } });
	const replay = createReplay(db, options);
	try {
		await replay.ready();
		const lease = await db.connect();
		const first = replay.publish(platform, 'room', 'step', 0);
		let next;
		try {
			// The cold count has reached the real pool, but cannot yet run.
			await expect.poll(() => db.pool.waitingCount).toBeGreaterThan(0);
			next = [1, 2, 3].map(n => replay.publish(platform, 'room', 'step', n));
		} finally { lease.release(); }
		const results = await Promise.all([first, ...next]);
		expect(results.map(r => r.seq)).toEqual([1, 2, 3, 4]);
	} finally { replay.destroy(); await db.end(); }
});

it('leaves the slots a burst does not need to competing reads', async () => {
	const db = createPgClient({ connectionString, autoShutdown: false, options: { max: 1 } });
	const replay = createReplay(db, options);
	try {
		await replay.ready();
		await replay.seq('room');
		const lease = await db.connect();
		const writes = [...burst(100, replay), ...Array.from({ length: 100 }, (_, i) => replay.publish(platform, 'pending:' + i, 'step', 0))];
		const reads = Promise.allSettled(Array.from({ length: 50 }, () => replay.seq('other')));
		await delay(25);
		lease.release();
		const results = await Promise.all(writes);
		expect(results.every(r => r.outcome === 'committed')).toBe(true);
		expect((await reads).every(r => r.status === 'fulfilled')).toBe(true);
		expect(await replay.seq('room')).toBe(100);
	} finally { replay.destroy(); await db.end(); }
});

it.each([false, true])('orders live capacity fallback behind accepted writes (batch %s)', async batched => {
	const replay = createReplay(client, { ...options, maxPending: 2, localFanoutOnStorageFailure: true });
	try {
		await replay.ready();
		await replay.seq('room');
		const writes = burst(2, replay);
		const overflow = batched
			? replay.publishBatch(platform, [message('room', 2), message('other', 0)])
			: replay.publish(platform, 'room', 'step', 2);
		await Promise.all([...writes, overflow]);
		expect(platform.published.filter(r => r.topic === 'room').map(r => [r.data, r.options.seq]))
			.toEqual([[0, 1], [1, 2], [2, false]]);
		expect(await replay.seq('room')).toBe(2);
	} finally { replay.destroy(); }
});

it.each([[1, 5000], [8, 5000], [480, 480]])('stores a burst over %i topic(s) that is larger than the limit of the client (%i publishes)', async (count, total) => {
	const db = createPgClient({ connectionString, autoShutdown: false });
	const replay = createReplay(db, { ...options, size: total, maxTopics: 1000 });
	try {
		const names = Array.from({ length: count }, (_, i) => 'burst:' + i);
		const results = Promise.all(Array.from({ length: total }, (_, i) => replay.publish(platform, names[i % count], 'step', i)));
		// Everybody else on the client still gets a slot.
		await expect(Promise.all(Array.from({ length: 50 }, () => db.query('SELECT 1')))).resolves.toHaveLength(50);
		expect((await results).filter(r => r.outcome !== 'committed')).toEqual([]);
		const wanted = names.map((_, topic) => Array.from({ length: total / count }, (_, i) => topic + i * count));
		const live = names.map(() => []), stored = names.map(() => []);
		for (const { topic, data } of platform.published) live[topic.slice(6)].push(data);
		for (const { topic, data } of (await client.query(`SELECT topic, data FROM ${table} ORDER BY seq`)).rows) stored[topic.slice(6)].push(data);
		expect(live).toEqual(wanted);
		expect(stored).toEqual(wanted);
	} finally { replay.destroy(); await db.end(); }
});

it('waits for the slots of a client from another copy of the package', async () => {
	const db = createPgClient({ connectionString, autoShutdown: false, maxInFlight: 10 });
	vi.resetModules();
	const { createReplay: createCopy } = await import('../../../src/postgres/replay.js');
	expect(createCopy).not.toBe(createReplay);
	const replay = createCopy(db, options);
	try {
		const results = await Promise.all(Array.from({ length: 100 }, (_, i) => replay.publish(platform, 'copy:' + i, 'step', i)));
		expect(results.filter(r => r.outcome !== 'committed')).toEqual([]);
	} finally { replay.destroy(); await db.end(); }
});

it('trims and evicts in a burst without a refused statement', async () => {
	const db = createPgClient({ connectionString, autoShutdown: false, maxInFlight: 10 });
	const replay = createReplay(db, { ...options, size: 5, maxTopics: 5 });
	try {
		const results = await Promise.all([
			...Array.from({ length: 200 }, (_, i) => replay.publish(platform, 'counted', 'step', i, { seq: i + 1 })),
			...Array.from({ length: 200 }, (_, i) => replay.publish(platform, 'topic:' + i, 'step', i))
		]);
		expect(results.filter(r => r.outcome !== 'committed')).toEqual([]);
	} finally { replay.destroy(); await db.end(); }
});

it.each([['maxPending', { maxPending: 3 }], ['maxPendingBytes', { maxPendingBytes: 20 }]])('refuses what exceeds %s and takes publishes again afterwards', async (_, limit) => {
	const replay = createReplay(client, { ...options, ...limit });
	try {
		// Ten bytes each: "room", "step" and two digits. The first one does not wait and is not counted.
		const results = await Promise.all([10, 11, 12, 13, 14].map(data => replay.publish(platform, 'room', 'step', data)));
		expect(results.map(r => r.outcome)).toEqual(['committed', 'committed', 'committed', 'storage-rejected', 'storage-rejected']);
		expect(results[3]).toMatchObject({ persisted: false, broadcasted: false, error: { code: 'PG_CAPACITY_EXCEEDED' } });
		await expect(replay.publishBatch(platform, [message('room', 15), message('other', 16)])).resolves.toBe(true);
		// One that finds the store idle goes through whatever its size.
		await expect(replay.publish(platform, 'room', 'step', 'x'.repeat(100))).resolves.toMatchObject({ outcome: 'committed', seq: 5 });
		expect(platform.published.map(r => r.data)).toEqual([10, 11, 12, 15, 16, 'x'.repeat(100)]);
	} finally { replay.destroy(); }
});

it('gives up waiting for a slot after its deadline', async () => {
	const db = createPgClient({ connectionString, autoShutdown: false, maxInFlight: 1, options: { connectionTimeoutMillis: 200, query_timeout: 200 } });
	const replay = createReplay(db, options);
	try {
		await replay.ready();
		await replay.seq('room');
		const held = db.query({ text: 'SELECT pg_sleep(1.5)', query_timeout: 5000 });
		await expect(replay.publish(platform, 'room', 'step', 0)).resolves.toMatchObject({ outcome: 'storage-rejected', error: { code: 'OPERATION_TIMEOUT' } });
		await held;
		await expect(replay.publish(platform, 'room', 'step', 1)).resolves.toMatchObject({ outcome: 'committed', seq: 1 });
	} finally { replay.destroy(); await db.end(); }
});

it.each(['purgeUser', 'clear', 'clearTopic'])('finishes prior writes before %s and keeps later ones', async operation => {
	const db = createPgClient({ connectionString, autoShutdown: false, options: { max: 1 } });
	const replay = createReplay(db, { ...options, forgetUserId: ({ data }) => data === 5 ? 'other' : 'user' });
	try {
		await replay.ready();
		await replay.seq('room');
		const lease = await db.connect();
		const writes = burst(5, replay);
		const cleared = operation === 'purgeUser' ? replay.purgeUser(null, 'user')
			: operation === 'clear' ? replay.clear() : replay.clearTopic('room');
		const last = replay.publish(platform, 'room', 'step', 5);
		lease.release();
		await Promise.all([...writes, cleared, last]);
		expect((await replay.since('room', 0)).map(r => r.data)).toEqual([5]);
		if (operation === 'purgeUser') expect(await cleared).toBe(5);
	} finally { replay.destroy(); await db.end(); }
});

it('lets other topics pass a user erasure that waits for an earlier write', async () => {
	const replay = createReplay(client, { ...options, forgetUserId: ({ data }) => data });
	const lock = await client.connect();
	let pending;
	try {
		await replay.publish(platform, 'locked', 'step', 'ann');
		await lock.query('BEGIN');
		await lock.query(`SELECT 1 FROM ${table}_seq WHERE topic = 'locked' FOR UPDATE`);
		const waiting = replay.publish(platform, 'locked', 'step', 'ann');
		let erased = false;
		const purge = replay.purgeUser(null, 'ann').then(count => { erased = true; return count; });
		pending = [waiting, purge];
		await expect(replay.publish(platform, 'free', 'step', 'ben')).resolves.toMatchObject({ outcome: 'committed', seq: 1 });
		await expect(replay.publishBatch(platform, [message('free', 'ben'), message('new', 'ben')])).resolves.toBe(true);
		expect(erased).toBe(false);
		await lock.query('ROLLBACK');
		expect((await waiting).seq).toBe(2);
		expect(await purge).toBe(2);
		expect((await replay.since('free', 0)).map(r => r.data)).toEqual(['ben', 'ben']);
		expect(await replay.since('locked', 0)).toEqual([]);
	} finally {
		lock.release(true);
		await Promise.allSettled(pending ?? []);
		replay.destroy();
	}
});

it('runs a pending user erasure before closing an owned pool', async () => {
	const db = createPgClient({ connectionString, autoShutdown: false, options: { max: 1 } });
	const replay = createReplay(db, { ...options, forgetUserId: () => 'ann' });
	try {
		await replay.ready();
		await replay.seq('room');
		const lease = await db.connect();
		const writes = burst(3, replay);
		const purge = replay.purgeUser(null, 'ann');
		const closing = db.end();
		lease.release();
		expect((await Promise.all(writes)).every(r => r.outcome === 'committed')).toBe(true);
		expect(await purge).toBe(3);
		await closing;
		expect(await store.since('room', 0)).toEqual([]);
	} finally { replay.destroy(); await db.end(); }
});

it('calls each platform in the originating request context', async () => {
	const local = new AsyncLocalStorage();
	const live = [];
	const record = data => live.push([data, local.getStore()]);
	const target = {
		publish(topic, event, data) { record(data); return true; },
		publishBatched(frames) { for (const frame of frames) record(frame.data); return true; }
	};
	const requests = ['a', 'b', 'c', 'd'];
	await Promise.all(requests.map(id => local.run(id, () => id === 'd'
		? store.publishBatch(target, [message('room', id)])
		: store.publish(target, 'room', 'step', id))));
	expect(live).toEqual(requests.map(id => [id, id]));
});

it('prevents a late external checkout from inserting an expired write', async () => {
	const resume = Promise.withResolvers();
	const entered = Promise.withResolvers();
	let stall = false;
	const pool = new pg.Pool({ connectionString, max: 2, connectionTimeoutMillis: 250, query_timeout: 350, onConnect() {
		if (!stall) return;
		stall = false;
		entered.resolve();
		return resume.promise;
	} });
	const db = createPgClient({ pool });
	const replay = createReplay(db, { ...options, localFanoutOnStorageFailure: true });
	try {
		await replay.ready();
		await replay.seq('room');
		const idle = await pool.connect();
		let first;
		try {
			(await pool.connect()).release(true);
			stall = true;
			first = replay.publish(platform, 'room', 'step', 'paying');
			await entered.promise;
		} finally { idle.release(); }
		const second = replay.publish(platform, 'room', 'step', 'paid');
		const result = await first;
		expect((await second).seq).toBe(1);
		const released = new Promise(resolve => pool.once('release', resolve));
		resume.resolve();
		await released;
		expect((await store.since('room', 0)).map(r => r.data)).toEqual(['paid']);
		expect(result).toMatchObject({ outcome: 'degraded', persisted: false, error: { code: 'OPERATION_TIMEOUT' } });
		expect(platform.published.map(r => r.data)).toEqual(['paying', 'paid']);
	} finally { resume.resolve(); replay.destroy(); await db.end(); await pool.end(); }
});

it('waits longer than the query timeout for a busy pool without a checkout limit', async () => {
	const pool = new pg.Pool({ connectionString, max: 1, query_timeout: 350 });
	const db = createPgClient({ pool });
	const replay = createReplay(db, options);
	try {
		await replay.ready();
		await replay.seq('room');
		const app = await pool.connect();
		const writes = burst(2, replay);
		await delay(800);
		app.release();
		expect((await Promise.all(writes)).map(r => [r.outcome, r.seq])).toEqual([['committed', 1], ['committed', 2]]);
		expect(platform.published.map(r => r.data)).toEqual([0, 1]);
	} finally { replay.destroy(); await db.end(); await pool.end(); }
});

it('bounds shutdown even if an owned connection hook never settles', async () => {
	const resume = Promise.withResolvers();
	const entered = Promise.withResolvers();
	let stall = false;
	const db = createPgClient({ connectionString, autoShutdown: false, options: {
		max: 1, connectionTimeoutMillis: 250, query_timeout: 350,
		onConnect() {
			if (!stall) return;
			entered.resolve();
			return resume.promise;
		}
	} });
	const replay = createReplay(db, options);
	try {
		await replay.ready();
		await replay.seq('room');
		(await db.pool.connect()).release(true);
		stall = true;
		const pending = burst(2, replay);
		await entered.promise;
		const finished = Promise.all([...pending, db.end()]);
		const result = await Promise.race([finished, delay(1800, null)]);
		expect(db.pool.ended).toBe(true);
		expect(result.slice(0, 2).every(r => r.error?.code === 'OPERATION_TIMEOUT')).toBe(true);
		expect(await store.seq('room')).toBe(0);
	} finally { resume.resolve(); replay.destroy(); await db.end(); }
});

// The writes behind the first one wait out its query timeout as well. They
// count then, which opens the breaker before they are sent, and only once.
it.each([[3, 'broken', 1], [10, 'healthy', 4]])('counts writes stalled behind a table lock once each (threshold %i)', async (failureThreshold, state, sent) => {
	const pool = new pg.Pool({ connectionString, query_timeout: 350 });
	const db = createPgClient({ pool });
	const breaker = createCircuitBreaker({ failureThreshold, resetTimeout: 60000 });
	const replay = createReplay(db, { ...options, breaker });
	const lock = await client.connect();
	try {
		await replay.ready();
		await replay.seq('room');
		await lock.query('BEGIN');
		await lock.query(`LOCK TABLE ${table} IN SHARE MODE`);
		let calls = 0;
		intercept(db, (statement, send) => { if (/^replay_publish/.test(statement.name)) calls++; return send(); });
		const writes = [1, 2, 3, 4].map(seq => replay.publish(platform, 'room', 'step', seq, { seq }));
		await Promise.all(writes);
		expect(breaker.failures).toBe(Math.min(failureThreshold, 4));
		expect(breaker.state).toBe(state);
		expect(calls).toBe(sent);
		// The pages can be told already, a new epoch needs only the counters.
		expect(platform.published.filter(({ event }) => event !== '__realtime.gap')).toEqual([]);
	} finally {
		await lock.query('ROLLBACK');
		lock.release();
		replay.destroy();
		breaker.destroy();
		await db.end();
		await pool.end();
	}
});

it('keeps a fresh publish eligible when an older waiting group expires', async () => {
	const pool = new pg.Pool({ connectionString, connectionTimeoutMillis: 250, query_timeout: 350 });
	const db = createPgClient({ pool });
	const replay = createReplay(db, options);
	const lock = await client.connect();
	try {
		await replay.ready();
		await replay.seq('room');
		await lock.query('BEGIN');
		await lock.query(`LOCK TABLE ${table} IN SHARE MODE`);
		// Four stalled writes use up the 1200 ms of the group behind them.
		const blocked = Promise.allSettled([0, 1, 2, 3].map(n => replay.publishBatch(platform, [message('room', n)])));
		const waiting = burst(2, replay);
		await delay(540);
		const fresh = replay.publish(platform, 'room', 'step', 2);
		await blocked;
		await lock.query('ROLLBACK');
		await Promise.all(waiting);
		expect(await fresh).toMatchObject({ outcome: 'committed' });
		expect(platform.published.at(-1)?.data).toBe(2);
	} finally {
		lock.release(true);
		replay.destroy();
		await db.end();
		await pool.end();
	}
});

it.each([false, true])('uses one slot across cold startup, count, erasure and publication (ready %s)', async start => {
	const db = createPgClient({ connectionString, autoShutdown: false, maxInFlight: 1, options: { max: 1 } });
	const replay = createReplay(db, { ...options, maxTopics: 1 });
	try {
		const ready = start && replay.ready();
		const [, result] = await Promise.all([ready, replay.publish(platform, 'a', 'step', 1)]);
		expect(result).toMatchObject({ outcome: 'committed', seq: 1 });
		await replay.clearTopic('b');
		await expect(replay.since('a', 0)).resolves.toEqual([]);
		await expect(replay.publish(platform, 'b', 'step', 2)).resolves.toMatchObject({ outcome: 'committed', seq: 1 });
	} finally { replay.destroy(); await db.end(); }
});

it('releases its slot after a grouped rollback', async () => {
	const db = createPgClient({ pool: client.pool, maxInFlight: 1, metrics: createMetrics() });
	const replay = createReplay(db, options);
	try {
		const pending = [0, 1, refused, 3].map(data => replay.publish(platform, 'room', step(data), data));
		const results = await Promise.all(pending);
		expect(results.map(r => r.seq)).toEqual([1, 2, undefined, 3]);
		expect(results[2].error.code).toBe('22021');
		expect((await Promise.all(burst(4, replay))).map(r => r.seq)).toEqual([4, 5, 6, 7]);
		await expect(db.query('SELECT 1')).resolves.toMatchObject({ rowCount: 1 });
	} finally { replay.destroy(); await db.end(); }
});

it.each([false, true])('admits all 100 topics at once on an external pool (overlapping batches %s)', async mixed => {
	const db = createPgClient({ pool: client.pool });
	const replay = createReplay(db, options);
	const topics = Array.from({ length: 100 }, (_, i) => 'pending:' + i);
	const expected = Array.from({ length: 5 }, (_, i) => [i + 1, i]);
	try {
		await replay.ready();
		const pending = [];
		for (let step = 0; step < 5; step++) {
			if (mixed && (step === 1 || step === 3)) {
				// Shift the pairs so that each second batch depends on two
				// different first batches. The last pair wraps around.
				const offset = step === 1 ? 0 : 1;
				for (let i = offset; i < topics.length; i += 2) {
					pending.push(replay.publishBatch(platform, [
						message(topics[(i + 1) % topics.length], step), message(topics[i], step)
					]));
				}
			} else {
				for (const topic of topics) pending.push(replay.publish(platform, topic, 'step', step));
			}
		}
		await Promise.all(pending);
		const rows = (await client.query(`SELECT topic, seq, data FROM ${table} ORDER BY topic, seq`)).rows;
		expect(rows).toHaveLength(500);
		await Promise.all(topics.map(async topic => {
			expect(rows.filter(r => r.topic === topic).map(r => [Number(r.seq), r.data])).toEqual(expected);
			expect((await replay.since(topic, 0)).map(r => [r.seq, r.data])).toEqual(expected);
			expect(platform.published.filter(r => r.topic === topic).map(r => [r.options.seq, r.data])).toEqual(expected);
		}));
	} finally { replay.destroy(); await db.end(); }
});

it('releases waiting topics after PostgreSQL rejects an erasure', async () => {
	await store.publish(platform, 'a', 'step', 0);
	await client.query(`CREATE OR REPLACE FUNCTION ${table}_deny() RETURNS trigger LANGUAGE plpgsql
		AS $$ BEGIN RAISE EXCEPTION 'cannot delete'; END; $$`);
	try {
		await client.query(`CREATE TRIGGER deny_clear BEFORE DELETE ON ${table}
			FOR EACH ROW EXECUTE FUNCTION ${table}_deny()`);
		const cleared = store.clear();
		const after = store.publishBatch(platform, [message('a', 1), message('b', 0)]);
		await expect(cleared).rejects.toMatchObject({ code: 'P0001' });
		await expect(after).resolves.toBe(true);
		expect((await store.since('a', 0)).map(r => r.data)).toEqual([0, 1]);
		expect(await store.seq('b')).toBe(1);
	} finally { await client.query(`DROP FUNCTION ${table}_deny() CASCADE`); }
});

import { mockWs, subscribedWs } from '../../helpers/mock-ws.js';
import { replayGenerationCases } from '../../helpers/replay-generations.js';
import { replayReconnectIntegrationCases } from '../helpers/replay-reconnect.js';
import { nativeTestServer } from '../helpers/capabilities.js';
import { checkBundledReplay } from '../helpers/replay-bundle.js';
import { resumeExampleCase } from '../helpers/resume-example.js';
import { forgetFixtureMigrations } from '../helpers/postgres-schema.js';
/**
 * Integration tests for postgres/replay against a real Postgres 16 server.
 *
 * Exercises the actual CTE atomicity (INSERT INTO svti_replay_seq ON CONFLICT
 * DO UPDATE chained to INSERT INTO svti_replay) that the in-memory mock can
 * only approximate. Concurrent publishes must produce a contiguous,
 * gap-free sequence per topic. The mock-based suite stays at
 * test/postgres/replay.test.js; this file is additive and uses a unique
 * table prefix per test so files do not collide with each other.
 */
import { describe, it, expect, beforeAll, beforeEach, afterEach, afterAll } from 'vitest';
import { createPgClient } from '../../../src/postgres/index.js';
import { createReplay } from '../../../src/postgres/replay.js';
import { createJobQueue } from '../../../src/postgres/jobs.js';
import { createCircuitBreaker } from '../../../src/shared/breaker.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { setRuntimeEnv, resetRuntimeEnv } from '../../../src/shared/runtime.js';

describe('postgres replay (integration)', () => {
	let client;
	let platform;
	let replay;
	replayGenerationCases(() => ({ replay, platform }));
	replayReconnectIntegrationCases(() => ({
		replay,
		postgres: client,
		peer: createReplay(client, { table: TABLE, size: 5, cleanupInterval: 0 }),
		createWithBreaker: (breaker) => createReplay(client, { table: TABLE, size: 5, cleanupInterval: 0, breaker, localFanoutOnStorageFailure: true })
	}));

	resumeExampleCase('docs/extensions/postgres-replay.md', () => replay);

	it('raises the floor when caller-numbered history is erased', async () => {
		const store = createReplay(client, { size: 5, table: TABLE, cleanupInterval: 0, forgetUserId: ({ data }) => data.user });
		try {
			for (const [seq, user] of [[4, 'one'], [18, 'two'], [25, 'one']]) {
				await store.publish(platform, 'source', 'change', { user }, { seq });
			}
			await expect(store.publishBatch(platform, [
				{ topic: 'unaffected', event: 'new', data: null }, { topic: 'source', event: 'new', data: null }
			])).rejects.toMatchObject({ code: 'REPLAY_SEQ_MODE' });
			expect(await store.seq('unaffected')).toBe(0);
			expect(await store.seq('source')).toBe(25);
			expect(await store.purgeUser(null, 'two')).toBe(1);
			expect(await store.read('source', 17)).toMatchObject({ complete: false });
			expect(await store.read('source', 18)).toMatchObject({ complete: true, events: [{ seq: 25 }] });
		} finally { store.destroy(); }
	});
	const TABLE = 'svti_replay_inttest';

	beforeAll(() => {
		const url = process.env.INTEGRATION_POSTGRES_URL;
		if (!url) {
			throw new Error('INTEGRATION_POSTGRES_URL not set; global-setup did not run');
		}
		client = createPgClient({
			connectionString: url,
			autoShutdown: false
		});
	});

	beforeEach(async () => {
		// Drop and recreate per test so DDL stays the source of truth and
		// no row from a previous test can leak in.
		await client.query(`DROP TABLE IF EXISTS ${TABLE}`); await forgetFixtureMigrations(client, [TABLE]);
		await client.query(`DROP TABLE IF EXISTS ${TABLE}_seq`);
		platform = mockPlatform();
		replay = createReplay(client, { table: TABLE, size: 5, cleanupInterval: 0 });
	});

	afterEach(() => {
		if (replay) replay.destroy();
	});

	afterAll(async () => {
		await client.query(`DROP TABLE IF EXISTS ${TABLE}`); await forgetFixtureMigrations(client, [TABLE]);
		await client.query(`DROP TABLE IF EXISTS ${TABLE}_seq`);
		await client.end();
	});

	it('keeps jobs available and returns the shared probe after PostgreSQL rejects replay data', async () => {
		const breaker = createCircuitBreaker({ failureThreshold: 5, resetTimeout: 100 });
		const jobsTable = TABLE + '_jobs';
		const jobs = createJobQueue(client, { table: jobsTable, breaker });
		const store = createReplay(client, { table: TABLE, size: 5, cleanupInterval: 0, breaker });
		const refused = () => expect(store.publish(platform, 'chat', 'bad\0event', 'hello')).resolves.toMatchObject({
			outcome: 'storage-rejected', persisted: false, error: { severity: 'ERROR', code: '22021' }
		});
		try {
			for (let i = 0; i < 20; i++) await refused();
			expect(breaker.state).toBe('healthy');
			await expect(jobs.enqueue('mail', { id: 1 })).resolves.toBeTruthy();
			await expect(jobs.enqueue('bad\0queue', null)).rejects.toMatchObject({ code: '22021' });
			expect(breaker.failures).toBe(0);
			for (let i = 0; i < 5; i++) breaker.failure(new Error('connection lost'));
			await expect.poll(() => breaker.state).toBe('probing');
			await refused();
			expect(breaker.state).toBe('probing');
			await expect(jobs.enqueue('mail', { id: 2 })).resolves.toBeTruthy();
			expect(breaker.state).toBe('healthy');
		} finally {
			store.destroy();
			breaker.destroy();
			await client.query(`DROP TABLE IF EXISTS ${jobsTable}`);
			await forgetFixtureMigrations(client, [jobsTable]);
		}
	});

	it('raises the floor in the same PostgreSQL TTL cleanup that deletes a caller event', async () => {
		const handles = [];
		setRuntimeEnv({ timers: {
			set(cb, ms) { const handle = { cb, ms }; handles.push(handle); return handle; },
			clear() {}
		} });
		const store = createReplay(client, { table: TABLE, size: 5, ttlSeconds: 60, cleanupInterval: 1000 });
		try {
			const tick = handles[0];
			for (const seq of [4, 18, 25]) await store.publish(platform, 'source', 'change', seq, { seq });
			await client.query(`UPDATE ${TABLE} SET created_at = now() - interval '1 hour' WHERE topic = 'source' AND seq = 18`);
			await tick.cb();
			expect((await store.since('source', 0)).map(event => event.seq)).toEqual([4, 25]);
			expect(await store.read('source', 17)).toMatchObject({ complete: false });
			expect(await store.read('source', 18)).toMatchObject({ complete: true, events: [{ seq: 25 }] });
		} finally { store.destroy(); resetRuntimeEnv(); }
	});

	it.runIf(nativeTestServer)('checks admission and delivers stored events from a CommonJS bundle', async () => {
		await checkBundledReplay('postgres', client, { table: TABLE, size: 5, cleanupInterval: 0 });
	});

	it('correlates real stored history and an empty truncated end', async () => {
		for (let n = 1; n <= 3; n++) await replay.publish(platform, 'wire', 'change', { n });
		await replay.replay(subscribedWs('wire'), 'wire', 0, platform, 'history');
		const messages = platform.sent.filter((frame) => frame.event === 'msg');
		expect(messages.map((frame) => frame.data.seq)).toEqual([1, 2, 3]);
		for (const frame of messages) expect(frame.data.reqId).toBe('history');
		expect(platform.sent.at(-1).data).toEqual({ reqId: 'history' });
		await client.query(`DELETE FROM ${TABLE} WHERE topic = $1`, ['wire']);
		platform.reset();
		await replay.replay(subscribedWs('wire'), 'wire', 1, platform, 'expired');
		expect(platform.sent.at(-1).data).toEqual({ reqId: 'expired', truncated: true });
	});

	describe('right-to-erasure tenant scope (real SQL)', () => {
		// The scope predicate is `left(topic, char_length($2)) = $2`, chosen over
		// `LIKE $2 || '%'` because a validated tenant id may contain `_`, which
		// LIKE treats as a single-character wildcard. Only real Postgres can
		// confirm the predicate behaves as intended - a mock that models it is
		// modelling this assertion, not testing it.
		it('erases only the named tenant, and treats `_` as a literal', async () => {
			const r = createReplay(client, {
				table: TABLE,
				cleanupInterval: 0,
				forgetUserId: ({ data }) => data?.author
			});
			try {
				for (const topic of ['@t/acme/chat', '@t/acmecorp/chat', '@t/a_c/chat', '@t/abc/chat', 'chat']) {
					await r.publish(platform, topic, 'created', { author: 'u1' });
				}

				expect(await r.purgeUser('acme', 'u1')).toBe(1);
				expect(await r.since('@t/acme/chat', 0)).toHaveLength(0);
				// A tenant must not reach a LONGER tenant sharing its prefix.
				expect(await r.since('@t/acmecorp/chat', 0)).toHaveLength(1);

				// `_` is a LIKE wildcard; under LIKE, `a_c` would also match `abc`.
				expect(await r.purgeUser('a_c', 'u1')).toBe(1);
				expect(await r.since('@t/abc/chat', 0)).toHaveLength(1);

				// The untenanted scope reaches the untenanted topic only.
				expect(await r.purgeUser(null, 'u1')).toBe(1);
				expect(await r.since('chat', 0)).toHaveLength(0);
				expect(await r.since('@t/abc/chat', 0)).toHaveLength(1);
			} finally {
				r.destroy();
			}
		});
	});

	describe('concurrent first-use (CREATE TABLE race-safety)', () => {
		it('two fresh instances racing their first publish both succeed', async () => {
			// Concurrent cold starts serialize migration under the schema advisory lock,
			// then validate the same completed schema and ledger before writing.
			await client.query(`DROP TABLE IF EXISTS ${TABLE}`); await forgetFixtureMigrations(client, [TABLE]);
			await client.query(`DROP TABLE IF EXISTS ${TABLE}_seq`);

			const a = createReplay(client, { table: TABLE, size: 5, cleanupInterval: 0 });
			const b = createReplay(client, { table: TABLE, size: 5, cleanupInterval: 0 });

			await Promise.all([
				a.publish(platform, 'race', 'first', { id: 1 }),
				b.publish(platform, 'race', 'first', { id: 2 })
			]);

			expect(await a.seq('race')).toBe(2);
			expect((await a.since('race', 0)).map((m) => m.data.id).sort()).toEqual([1, 2]);

			a.destroy();
			b.destroy();
		});
	});

	describe('publish + CTE envelope', () => {
		it('increments seq independently per topic and broadcasts', async () => {
			await replay.publish(platform, 'chat', 'created', { id: 1 });
			await replay.publish(platform, 'chat', 'created', { id: 2 });
			await replay.publish(platform, 'todos', 'created', { id: 1 });

			expect(await replay.seq('chat')).toBe(2);
			expect(await replay.seq('todos')).toBe(1);
			expect(platform.published).toHaveLength(3);
			// The authoritative CTE seq is threaded onto the LIVE frame (not just
			// stored), so a resuming client dedups against the same seq space the
			// buffer replays - the whole point of the cross-instance seq authority.
			expect(platform.published[0].options?.seq).toBe(1); // chat #1
			expect(platform.published[1].options?.seq).toBe(2); // chat #2
			expect(platform.published[2].options?.seq).toBe(1); // todos #1
		});

		it('round-trips jsonb data through since() with the right shape', async () => {
			const payload = { id: 42, body: 'hi', nested: { tags: ['a', 'b'] } };
			await replay.publish(platform, 'chat', 'created', payload);
			const all = await replay.since('chat', 0);
			expect(all).toEqual([
				{ seq: 1, topic: 'chat', event: 'created', data: payload }
			]);
		});

		it('persists null data as JSON null (not SQL NULL)', async () => {
			await replay.publish(platform, 'chat', 'ping', null);
			const all = await replay.since('chat', 0);
			expect(all[0]).toEqual({ seq: 1, topic: 'chat', event: 'ping', data: null });
		});

		it('round-trips arrays, booleans, numbers, and unicode strings', async () => {
			const payload = {
				bools: [true, false],
				nums: [0, -1, 1.5, 1e10],
				str: 'hello \u00e9 \u4e2d\u6587',
				nested: { a: { b: { c: null } } }
			};
			await replay.publish(platform, 't', 'msg', payload);
			const all = await replay.since('t', 0);
			expect(all[0].data).toEqual(payload);
		});
	});

	describe('BIGINT sequence boundary (no INTEGER narrowing on reads)', () => {
		// seq is stored BIGINT; a sustained hot topic crosses 2^31 in ~24.9 days
		// at 1k events/s. Reading it back through an ::int cast raised 22003
		// server-side before the row reached the client. Seed the counter past
		// the INTEGER ceiling and prove the read paths return the true value.
		const BEYOND_INT32 = 3_000_000_000; // > 2^31-1 (2147483647), < 2^53

		it('seq() reads a value past the INTEGER ceiling', async () => {
			// Migration is lazy (first store call), so trigger it before seeding the
			// counter directly - otherwise the ${TABLE}_seq table does not exist yet.
			await replay.seq('big');
			await client.query(
				`INSERT INTO ${TABLE}_seq (topic, seq) VALUES ($1, $2)
				 ON CONFLICT (topic) DO UPDATE SET seq = EXCLUDED.seq`,
				['big', BEYOND_INT32]
			);
			expect(await replay.seq('big')).toBe(BEYOND_INT32);
		});

		it('gap() probes the counter past the INTEGER ceiling without overflow', async () => {
			// Trigger the lazy migration before seeding the counter directly.
			await replay.seq('big');
			await client.query(
				`INSERT INTO ${TABLE}_seq (topic, seq) VALUES ($1, $2)
				 ON CONFLICT (topic) DO UPDATE SET seq = EXCLUDED.seq`,
				['big', BEYOND_INT32]
			);
			// No buffered rows at/after the client's cursor, so gap() falls through
			// to the counter probe (the ::bigint-cast query). A client one behind
			// the counter must be told it was truncated, not crash with 22003.
			const behind = BEYOND_INT32 - 1;
			expect(await replay.gap('big', behind)).toEqual({ truncated: true, missingFrom: behind + 1 });
		});
	});

	describe('atomic CTE under concurrent publishes', () => {
		it('20 concurrent publishes to one topic produce contiguous seqs 1..20', async () => {
			const r = createReplay(client, { table: TABLE, size: 100, cleanupInterval: 0 });
			try {
				await Promise.all(
					Array.from({ length: 20 }, (_, i) =>
						r.publish(platform, 'chat', 'msg', { i })
					)
				);

				const all = await r.since('chat', 0);
				expect(all.map(m => [m.seq, m.data.i])).toEqual(Array.from({ length: 20 }, (_, i) => [i + 1, i]));
				expect(await r.seq('chat')).toBe(20);
			} finally {
				r.destroy();
			}
		});

		it('two replay instances racing on one topic still produce unique strictly-monotonic seqs', async () => {
			const r1 = createReplay(client, { table: TABLE, size: 100, cleanupInterval: 0 });
			const r2 = createReplay(client, { table: TABLE, size: 100, cleanupInterval: 0 });
			try {
				const ops = [];
				for (let i = 0; i < 10; i++) {
					ops.push(r1.publish(platform, 'chat', 'msg', { from: 'r1', i }));
					ops.push(r2.publish(platform, 'chat', 'msg', { from: 'r2', i }));
				}
				await Promise.all(ops);

				const all = await r1.since('chat', 0);
				const seqs = all.map((m) => m.seq).sort((a, b) => a - b);
				expect(seqs).toEqual(Array.from({ length: 20 }, (_, i) => i + 1));
				expect(new Set(seqs).size).toBe(20);
			} finally {
				r1.destroy();
				r2.destroy();
			}
		});

		it('concurrent publishes to disjoint topics keep their seqs isolated', async () => {
			const r = createReplay(client, { table: TABLE, size: 100, cleanupInterval: 0 });
			try {
				const ops = [];
				for (let i = 0; i < 10; i++) {
					ops.push(r.publish(platform, 'a', 'msg', { i }));
					ops.push(r.publish(platform, 'b', 'msg', { i }));
					ops.push(r.publish(platform, 'c', 'msg', { i }));
				}
				await Promise.all(ops);

				expect(await r.seq('a')).toBe(10);
				expect(await r.seq('b')).toBe(10);
				expect(await r.seq('c')).toBe(10);

				for (const topic of ['a', 'b', 'c']) {
					const seqs = (await r.since(topic, 0)).map((m) => m.seq).sort((x, y) => x - y);
					expect(seqs).toEqual(Array.from({ length: 10 }, (_, i) => i + 1));
				}
			} finally {
				r.destroy();
			}
		});
	});

	describe('seq-based trim', () => {
		it('uses the committed count when the driver normalizes a batch topic', async () => {
			const batch = Array.from({ length: 4 }, (_, data) => ({ topic: 'name\uD800', event: 'msg', data }));
			// The transport rejects the ill-formed name after the database
			// committed it. Retention must still follow the committed range.
			for (let n = 0; n < 10; n++) {
				await expect(replay.publishBatch(platform, batch)).rejects.toThrow(/unpaired surrogate/);
			}
			const result = await client.query(`SELECT count(*)::int AS n FROM ${TABLE} WHERE topic = $1`, ['name\uFFFD']);
			expect(result.rows[0].n).toBe(9); // Last trim ran at 36.
		});

		it('keeps a strict window across deferred single and mixed batch trims', async () => {
			const stored = async topic => (await client.query(
				`SELECT seq::int AS seq FROM ${TABLE} WHERE topic = $1 ORDER BY seq`, [topic]
			)).rows.map(row => row.seq);
			const add = (topic, data) => ({ topic, event: 'msg', data });
			for (let n = 1; n <= 7; n++) await replay.publish(platform, 'chat', 'msg', n);
			expect(await stored('chat')).toEqual([2, 3, 4, 5, 6, 7]);
			await replay.publishBatch(platform, [add('chat', 8), add('news', 1), add('chat', 9)]);
			expect(await stored('chat')).toEqual([2, 3, 4, 5, 6, 7, 8, 9]);
			const epoch = await replay.currentEpoch('chat');
			for (const [cursor, version] of [[0], [4, epoch]]) {
				expect((await replay.since('chat', cursor, version)).map(r => r.seq)).toEqual([5, 6, 7, 8, 9]);
			}
			expect(await replay.since('chat', 0, epoch)).toBeNull();
			for (const position of [3, 4]) {
				const truncated = position === 3;
				const read = await replay.read('chat', position, epoch);
				expect(read.complete).toBe(!truncated);
				expect(read.events.map(r => r.seq)).toEqual([5, 6, 7, 8, 9]);
				expect(await replay.gap('chat', position)).toEqual({ truncated, missingFrom: truncated ? 4 : null });
				platform.reset();
				await replay.replay(subscribedWs('chat'), 'chat', position, platform);
				expect(platform.sent.some(s => s.event === 'truncated')).toBe(truncated);
				expect(platform.sent.filter(s => s.event === 'msg').map(s => s.data.seq)).toEqual([5, 6, 7, 8, 9]);
			}
			// Cross the next boundary (11) without landing on it.
			await replay.publishBatch(platform, [add('chat', 10), add('chat', 11), add('news', 2), add('chat', 12)]);
			expect(await stored('chat')).toEqual([8, 9, 10, 11, 12]);
			expect(await stored('news')).toEqual([1, 2]);
			await replay.publish(platform, 'chat', 'msg', 13);
			expect(await stored('chat')).toEqual([8, 9, 10, 11, 12, 13]);
			await client.query(`DELETE FROM ${TABLE} r USING ${TABLE}_seq s
				WHERE r.topic = s.topic AND s.caller_floor IS NULL AND r.seq <= s.seq - 5`);
			const wider = createReplay(client, { table: TABLE, size: 10, cleanupInterval: 0 });
			try {
				expect((await wider.read('chat', 7, epoch)).complete).toBe(false);
				expect((await wider.read('chat', 8, epoch)).complete).toBe(true);
			} finally { wider.destroy(); }
		});

		it('uses the old event snapshot when the replacement commits during the trim statement', async () => {
			const gate = await client.connect();
			const lock = 91827360;
			const delayed = {
				...client,
				query(statement, ...args) {
					if (statement?.name === 'replay_trim_set_' + TABLE) {
						const text = statement.text.replace('WITH stale AS (', `WITH paused AS MATERIALIZED (
							SELECT pg_advisory_xact_lock(${lock}::bigint)
						), stale AS (`).replace('ORDER BY r.topic, r.seq', 'WHERE EXISTS (SELECT 1 FROM paused) ORDER BY r.topic, r.seq');
						return client.query({ ...statement, name: statement.name + '_held', text }, ...args);
					}
					return client.query(statement, ...args);
				}
			};
			const original = createReplay(delayed, { table: TABLE, size: 2, cleanupInterval: 0 });
			let publish, locked = false;
			try {
				for (let i = 0; i < 2; i++) await original.publish(platform, 'chat', 'old', i);
				const previous = await original.currentEpoch('chat');
				await gate.query('SELECT pg_advisory_lock($1::bigint)', [lock]);
				locked = true;
				publish = original.publish(platform, 'chat', 'old', 2);
				await expect.poll(async () => (await client.query(`SELECT EXISTS (
					SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND classid = 0 AND objid = $1::oid AND NOT granted
				) AS waiting`, [lock])).rows[0].waiting, { timeout: 5000 }).toBe(true);
				await replay.clear();
				await replay.publish(platform, 'chat', 'new', 10);
				const current = await replay.currentEpoch('chat');
				expect(current).not.toBe(previous);
				await gate.query('SELECT pg_advisory_unlock($1::bigint)', [lock]);
				locked = false;
				await publish;
				expect(await replay.read('chat', 0, current)).toEqual({
					seq: 1, epoch: current, complete: true, events: [{ topic: 'chat', event: 'new', data: 10, seq: 1 }]
				});
			} finally {
				if (locked) await gate.query('SELECT pg_advisory_unlock($1::bigint)', [lock]);
				gate.release();
				await publish;
				original.destroy();
			}
		});

		it.each(['single', 'batch'])('does not let a delayed %s trim delete a replacement generation', async kind => {
			const reachedTrim = Promise.withResolvers();
			const resume = Promise.withResolvers();
			const delayed = {
				...client,
				async query(statement, ...args) {
					if (statement?.name === 'replay_trim_set_' + TABLE) {
						reachedTrim.resolve();
						await resume.promise;
					}
					return client.query(statement, ...args);
				}
			};
			const original = createReplay(delayed, { table: TABLE, size: 2, cleanupInterval: 0 });
			let publish;
			try {
				for (let i = 0; i < 2; i++) await original.publish(platform, 'chat', 'old', i);
				const previous = await original.currentEpoch('chat');
				publish = kind === 'single'
					? original.publish(platform, 'chat', 'old', 2)
					: original.publishBatch(platform, [{ topic: 'chat', event: 'old', data: 2 }, { topic: 'chat', event: 'old', data: 3 }]);
				await Promise.race([reachedTrim.promise, publish.then(() => { throw new Error('publish did not issue a trim'); })]);
				expect(platform.published.some(message => message.event === 'old' && message.data === 2)).toBe(true);
				await replay.clearTopic('chat');
				await replay.publish(platform, 'chat', 'new', 10);
				await replay.publish(platform, 'chat', 'new', 20);
				const current = await replay.currentEpoch('chat');
				expect(current).not.toBe(previous);
				resume.resolve();
				await publish;
				expect(await replay.read('chat', 0, current)).toEqual({
					seq: 2, epoch: current, complete: true,
					events: [{ topic: 'chat', event: 'new', data: 10, seq: 1 }, { topic: 'chat', event: 'new', data: 20, seq: 2 }]
				});
			} finally {
				resume.resolve();
				await publish;
				original.destroy();
			}
		});

		it('caps buffer at maxSize after sequential publishes', async () => {
			for (let i = 1; i <= 7; i++) {
				await replay.publish(platform, 'chat', 'created', { id: i });
			}

			expect(await replay.seq('chat')).toBe(7);

			const all = await replay.since('chat', 0);
			expect(all).toHaveLength(5);
			expect(all[0].seq).toBe(3);
			expect(all[4].seq).toBe(7);
		});

		it('trim is per-topic; other topics are untouched', async () => {
			for (let i = 1; i <= 7; i++) {
				await replay.publish(platform, 'chat', 'created', { id: i });
			}
			await replay.publish(platform, 'todos', 'created', { id: 1 });

			expect((await replay.since('chat', 0)).length).toBe(5);
			expect((await replay.since('todos', 0)).length).toBe(1);
		});
	});

	describe('OFFSET-based periodic cleanup', () => {
		it('cleanupInterval trim trims every topic to maxSize', async () => {
			// Stand up an instance that does NOT trim on publish (size huge)
			// but a second that runs the OFFSET cleanup with a small maxSize.
			const r = createReplay(client, { table: TABLE, size: 1000, cleanupInterval: 0 });
			try {
				for (let i = 1; i <= 8; i++) {
					await r.publish(platform, 'chat', 'msg', { i });
					await r.publish(platform, 'todos', 'msg', { i });
				}
				expect((await r.since('chat', 0)).length).toBe(8);
				expect((await r.since('todos', 0)).length).toBe(8);
			} finally {
				r.destroy();
			}

			// Now manually invoke the cleanup query the periodic timer runs.
			// The OFFSET clause keeps newest `size` and deletes the rest.
			await client.query(`
				DELETE FROM ${TABLE} r
				 USING (
				   SELECT sub.topic,
				          (SELECT seq FROM ${TABLE}
				            WHERE topic = sub.topic
				            ORDER BY seq DESC
				            OFFSET $1
				            LIMIT 1) AS cutoff_seq
				     FROM (SELECT DISTINCT topic FROM ${TABLE}) sub
				 ) cutoffs
				 WHERE r.topic = cutoffs.topic
				   AND cutoffs.cutoff_seq IS NOT NULL
				   AND r.seq <= cutoffs.cutoff_seq
			`, [3]);

			const r2 = createReplay(client, { table: TABLE, size: 1000, cleanupInterval: 0 });
			try {
				const chat = await r2.since('chat', 0);
				const todos = await r2.since('todos', 0);
				expect(chat.map((m) => m.seq)).toEqual([6, 7, 8]);
				expect(todos.map((m) => m.seq)).toEqual([6, 7, 8]);
				// Seq counter must NOT have been reset by cleanup
				expect(await r2.seq('chat')).toBe(8);
				expect(await r2.seq('todos')).toBe(8);
			} finally {
				r2.destroy();
			}
		});

		it('TTL cleanup deletes rows older than ttl seconds based on created_at', async () => {
			await replay.publish(platform, 'chat', 'msg', { id: 1 });
			await replay.publish(platform, 'chat', 'msg', { id: 2 });

			// Push the rows back in time so the TTL filter catches them.
			await client.query(`UPDATE ${TABLE} SET created_at = now() - interval '10 seconds'`);

			await client.query(
				`DELETE FROM ${TABLE} WHERE created_at < now() - interval '1 second' * $1`,
				[5]
			);

			const all = await replay.since('chat', 0);
			expect(all).toHaveLength(0);
		});
	});

	describe('gap probe via index seek', () => {
		it('returns clean when buffer still has the next entry', async () => {
			for (let i = 1; i <= 3; i++) {
				await replay.publish(platform, 'chat', 'created', { id: i });
			}
			expect(await replay.gap('chat', 1)).toEqual({ truncated: false, missingFrom: null });
			expect(await replay.gap('chat', 2)).toEqual({ truncated: false, missingFrom: null });
		});

		it('reports truncated when buffer rolled past lastSeenSeq', async () => {
			for (let i = 1; i <= 7; i++) {
				await replay.publish(platform, 'chat', 'created', { id: i });
			}
			expect(await replay.gap('chat', 1)).toEqual({ truncated: true, missingFrom: 2 });
		});

		it('detects truncation when buffer is empty but seq has advanced', async () => {
			for (let i = 1; i <= 3; i++) {
				await replay.publish(platform, 'chat', 'created', { id: i });
			}
			await client.query(`DELETE FROM ${TABLE} WHERE topic = $1`, ['chat']);

			expect(await replay.gap('chat', 1)).toEqual({ truncated: true, missingFrom: 2 });
		});

		it('gap() at lastSeenSeq 0 stays clean, replay() from 0 reports a trimmed head', async () => {
			await replay.publish(platform, 'chat', 'created', { id: 1 });
			expect(await replay.gap('chat', 0)).toEqual({ truncated: false, missingFrom: null });
			platform.reset();
			await replay.replay(subscribedWs('chat'), 'chat', 0, platform);
			expect(platform.sent.some((s) => s.event === 'truncated')).toBe(false);

			for (let i = 2; i <= 7; i++) {
				await replay.publish(platform, 'chat', 'created', { id: i });
			}
			expect(await replay.gap('chat', 0)).toEqual({ truncated: false, missingFrom: null });
			platform.reset();
			await replay.replay(subscribedWs('chat'), 'chat', 0, platform);
			const events = platform.sent.map((s) => s.event);
			expect(events[0]).toBe('truncated');
			expect(platform.sent.at(-1)).toMatchObject({ event: 'end', data: { truncated: true } });
		});

		it('returns clean for an unknown topic at position 0, truncated past it', async () => {
			expect(await replay.gap('nonexistent', 0)).toEqual({ truncated: false, missingFrom: null });
			expect(await replay.gap('nonexistent', 5)).toEqual({ truncated: true, missingFrom: 6 });
		});
	});

	describe('replay flow', () => {
		it('streams missed messages on __replay:{topic} then end marker', async () => {
			for (let i = 1; i <= 3; i++) {
				await replay.publish(platform, 'chat', 'created', { id: i });
			}
			const fakeWs = subscribedWs('chat');
			platform.reset();
			await replay.replay(fakeWs, 'chat', 1, platform);

			expect(platform.sent).toHaveLength(3);
			expect(platform.sent[0]).toMatchObject({
				topic: '__replay:chat', event: 'msg', data: { seq: 2 }
			});
			expect(platform.sent[1]).toMatchObject({
				topic: '__replay:chat', event: 'msg', data: { seq: 3 }
			});
			expect(platform.sent[2]).toMatchObject({
				topic: '__replay:chat', event: 'end'
			});
		});

		it('sends truncated marker when buffer was trimmed past sinceSeq', async () => {
			for (let i = 1; i <= 7; i++) {
				await replay.publish(platform, 'chat', 'created', { id: i });
			}
			const fakeWs = subscribedWs('chat');
			platform.reset();
			await replay.replay(fakeWs, 'chat', 1, platform);

			const truncated = platform.sent.filter((s) => s.event === 'truncated');
			expect(truncated).toHaveLength(1);
		});
	});

	describe('resumeHook against real Postgres', () => {
		it('delivers every topic when a resume exceeds the default client admission limit', async () => {
			const topics = Array.from({ length: 128 }, (_, i) => 'channel-' + i);
			// Retain the full set while the database admission bound stays at 100.
			replay.destroy();
			replay = createReplay(client, { table: TABLE, size: 5, maxTopics: topics.length, cleanupInterval: 0 });
			await replay.publishBatch(platform, topics.map(topic => ({ topic, event: 'changed', data: { topic } })));
			platform.reset();
			const covered = await replay.resumeHook()(mockWs(), {
				lastSeenSeqs: Object.fromEntries(topics.map(topic => [topic, 0])), platform
			});
			expect(covered).toEqual(Object.fromEntries(topics.map(topic => [topic, 1])));
			const delivered = platform.sent.filter(frame => frame.event === 'msg');
			expect(delivered).toHaveLength(topics.length);
			expect(new Set(delivered.map(frame => frame.topic))).toEqual(new Set(topics.map(topic => '__replay:' + topic)));
			expect(platform.sent.filter(frame => frame.event === 'end' && !frame.data.truncated)).toHaveLength(topics.length);
		});

		it('drives multi-topic gap-fill via the existing replay() pipeline', async () => {
			await replay.publish(platform, 'chat', 'msg', { id: 'c1' });
			await replay.publish(platform, 'chat', 'msg', { id: 'c2' });
			await replay.publish(platform, 'todos', 'msg', { id: 't1' });
			await replay.publish(platform, 'todos', 'msg', { id: 't2' });
			await replay.publish(platform, 'todos', 'msg', { id: 't3' });

			const fakeWs = mockWs();
			platform.reset();
			const hook = replay.resumeHook();
			await hook(fakeWs, {
				lastSeenSeqs: { chat: 1, todos: 2 },
				platform
			});

			const chat = platform.sent.filter((s) => s.topic === '__replay:chat');
			const todos = platform.sent.filter((s) => s.topic === '__replay:todos');
			expect(chat.filter((s) => s.event === 'msg').map((s) => s.data.seq)).toEqual([2]);
			expect(todos.filter((s) => s.event === 'msg').map((s) => s.data.seq)).toEqual([3]);
			expect(chat.find((s) => s.event === 'end')).toBeDefined();
			expect(todos.find((s) => s.event === 'end')).toBeDefined();
		});

		it('emits truncated for trimmed topics via the indexed seq lookup', async () => {
			// size: 5 by default in this suite; publish 8 to evict seqs 1-3.
			for (let i = 1; i <= 8; i++) {
				await replay.publish(platform, 'chat', 'msg', { id: i });
			}

			const fakeWs = mockWs();
			platform.reset();
			const hook = replay.resumeHook();
			await hook(fakeWs, { lastSeenSeqs: { chat: 1 }, platform });

			expect(platform.sent.find((s) => s.event === 'truncated')).toBeDefined();
		});
	});

	describe('per-topic epoch against real Postgres', () => {
		it('starts at baseline 0 and draws a random epoch on the first publish of a topic', async () => {
			expect(await replay.currentEpoch('chat')).toBeGreaterThan(0);
			await replay.publish(platform, 'chat', 'msg', { id: 1 });
			const epoch = await replay.currentEpoch('chat');
			expect(Number.isInteger(epoch) && epoch >= 1 && epoch <= 4294967295).toBe(true);
			await replay.publish(platform, 'chat', 'msg', { id: 2 });
			expect(await replay.currentEpoch('chat')).toBe(epoch);
		});

		it('draws a new epoch and restarts seq at 1 after clearTopic', async () => {
			await replay.publish(platform, 'chat', 'msg', { id: 1 });
			const before = await replay.currentEpoch('chat');
			await replay.clearTopic('chat');
			const after = await replay.currentEpoch('chat');
			expect(after).not.toBe(before);
			await replay.publish(platform, 'chat', 'msg', { id: 2 });
			expect(await replay.seq('chat')).toBe(1);
			// clearTopic keeps the seq-table row (seq reset to 0) with its new
			// epoch, so the republish takes the UPDATE branch and carries it.
			expect(await replay.currentEpoch('chat')).toBe(after);
		});

		it('a clear never keeps the stored epoch, even when the draw repeats it', async () => {
			setRuntimeEnv({ rng: { u32: () => 41 } });
			try {
				await replay.publish(platform, 'chat', 'msg', { id: 1 });
				expect(await replay.currentEpoch('chat')).toBe(42);
				await replay.clearTopic('chat');
				expect(await replay.currentEpoch('chat')).toBe(43);
				await replay.publish(platform, 'chat', 'msg', { id: 2 });
				await replay.clearTopic('chat');
				expect(await replay.currentEpoch('chat')).toBe(42);
			} finally {
				resetRuntimeEnv();
			}
		});

		it('gap-fills on a matching epoch and cold-rehydrates on a stale one', async () => {
			await replay.publish(platform, 'chat', 'msg', { id: 1 });
			await replay.publish(platform, 'chat', 'msg', { id: 2 });
			const matchEpoch = await replay.currentEpoch('chat');

			// Matching epoch: ordinary gap-fill, no rehydrate.
			platform.reset();
			let hook = replay.resumeHook();
			await hook({}, { lastSeenSeqs: { chat: 1 }, lastSeenEpochs: { chat: matchEpoch }, platform });
			expect(platform.sent.filter((s) => s.topic === '__replay:chat' && s.event === 'msg').map((s) => s.data.seq))
				.toEqual([2]);
			expect(platform.sent.find((s) => s.event === 'rehydrate')).toBeUndefined();

			// Reset the seq space, then resume holding the now-stale epoch.
			await replay.clearTopic('chat');
			await replay.publish(platform, 'chat', 'msg', { id: 3 });
			platform.reset();
			hook = replay.resumeHook();
			await hook({}, { lastSeenSeqs: { chat: 9 }, lastSeenEpochs: { chat: matchEpoch }, platform });
			expect(platform.sent.find((s) => s.topic === '__replay:chat' && s.event === 'rehydrate')).toBeDefined();
			expect(platform.sent.filter((s) => s.topic === '__replay:chat' && s.event === 'msg')).toHaveLength(0);
		});

		it('treats an absent presented epoch as a match (old client gap-fills)', async () => {
			await replay.publish(platform, 'chat', 'msg', { id: 1 });
			await replay.publish(platform, 'chat', 'msg', { id: 2 });
			platform.reset();
			const hook = replay.resumeHook();
			await hook({}, { lastSeenSeqs: { chat: 1 }, platform });
			expect(platform.sent.filter((s) => s.topic === '__replay:chat' && s.event === 'msg')).toHaveLength(1);
			expect(platform.sent.find((s) => s.event === 'rehydrate')).toBeUndefined();
		});

		it('decides each topic independently when one epoch is stale and one matches', async () => {
			await replay.publish(platform, 'fresh', 'msg', { id: 1 });
			await replay.publish(platform, 'fresh', 'msg', { id: 2 });
			const freshEpoch = await replay.currentEpoch('fresh');

			await replay.publish(platform, 'stale', 'msg', { id: 1 });
			const staleEpoch = await replay.currentEpoch('stale');
			await replay.clearTopic('stale');
			await replay.publish(platform, 'stale', 'msg', { id: 2 });
			platform.reset();

			const hook = replay.resumeHook();
			await hook({}, {
				lastSeenSeqs: { fresh: 1, stale: 9 },
				lastSeenEpochs: { fresh: freshEpoch, stale: staleEpoch },
				platform
			});

			expect(platform.sent.filter((s) => s.topic === '__replay:fresh' && s.event === 'msg')).toHaveLength(1);
			expect(platform.sent.find((s) => s.topic === '__replay:fresh' && s.event === 'rehydrate')).toBeUndefined();
			expect(platform.sent.filter((s) => s.topic === '__replay:stale' && s.event === 'msg')).toHaveLength(0);
			expect(platform.sent.find((s) => s.topic === '__replay:stale' && s.event === 'rehydrate')).toBeDefined();
		});

		it('keeps the epoch across a data-only reap then republish', async () => {
			// Size/TTL cleanup of data rows leaves the seq-table row of a topic in
			// use, so a reaped-then-republished topic takes the UPDATE branch and
			// keeps its epoch. A resuming client holding that epoch must MATCH.
			await replay.publish(platform, 'chat', 'msg', { id: 1 });
			await replay.publish(platform, 'chat', 'msg', { id: 2 });
			const epoch = await replay.currentEpoch('chat');

			// Reap data rows only (the periodic-cleanup shape), leaving the seq row.
			await client.query(`DELETE FROM ${TABLE} WHERE topic = $1`, ['chat']);

			await replay.publish(platform, 'chat', 'msg', { id: 3 });
			// Epoch is unchanged (UPDATE branch, not a fresh INSERT), so a client
			// holding the pre-reap epoch gap-fills rather than cold-rehydrating.
			expect(await replay.currentEpoch('chat')).toBe(epoch);

			platform.reset();
			const hook = replay.resumeHook();
			await hook({}, { lastSeenSeqs: { chat: 2 }, lastSeenEpochs: { chat: epoch }, platform });
			expect(platform.sent.find((s) => s.event === 'rehydrate')).toBeUndefined();
			expect(platform.sent.find((s) => s.event === 'end')).toBeDefined();
		});
	});

	describe('maxTopics and generations against real Postgres', () => {
		it('a publish creating a topic past maxTopics evicts the least recently published with its rows', async () => {
			const r = createReplay(client, { table: TABLE, size: 5, cleanupInterval: 0, maxTopics: 2 });
			try {
				await r.publish(platform, 'a', 'msg', { id: 1 });
				await r.publish(platform, 'b', 'msg', { id: 1 });
				await r.publish(platform, 'a', 'msg', { id: 2 });
				const bEpoch = await r.currentEpoch('b');
				await r.publish(platform, 'c', 'msg', { id: 1 });
				expect(await r.seq('a')).toBe(2);
				expect(await r.seq('b')).toBe(1);
				expect((await client.query(`SELECT count(*)::int AS n FROM ${TABLE} WHERE topic = 'b'`)).rows[0].n).toBe(0);
				expect((await client.query(`SELECT count(*)::int AS n FROM ${TABLE}_seq WHERE vacant_until IS NULL`)).rows[0].n).toBe(2);

				await r.publishBatch(platform, [{ topic: 'b', event: 'msg', data: 2 }]);
				expect(await r.currentEpoch('b')).toBe(bEpoch);
				platform.reset();
				await r.resumeHook()({}, { lastSeenSeqs: { b: 1 }, lastSeenEpochs: { b: bEpoch }, platform });
				expect(platform.sent.map(({ event, data }) => [event, data?.seq ?? data?.truncated])).toEqual([['msg', 2], ['end', undefined]]);
			} finally {
				r.destroy();
			}
		});

		it('version 3 applies over version 2 rows, which count toward the cap', async () => {
			await replay.ready();
			// Return the table to its version 2 shape with a legacy topic at epoch 41.
			await client.query(`ALTER TABLE ${TABLE}_seq DROP COLUMN last_used_at, DROP COLUMN vacant_until, DROP COLUMN caller_floor`);
			await client.query('DELETE FROM svti_schema_migrations WHERE table_name = $1 AND version >= 3', [TABLE]);
			await client.query(`INSERT INTO ${TABLE}_seq (topic, seq, epoch) VALUES ('room', 50, 41)`);

			const r = createReplay(client, { table: TABLE, size: 5, cleanupInterval: 0, maxTopics: 1 });
			try {
				await r.ready();
				await r.publish(platform, 'fresh', 'msg', { id: 1 });
				// The legacy row counted toward the cap and was the least recently used.
				expect((await client.query(`SELECT topic FROM ${TABLE}_seq WHERE vacant_until IS NULL`)).rows).toEqual([{ topic: 'fresh' }]);
				await r.publish(platform, 'room', 'msg', { id: 1 });
				expect(await r.currentEpoch('room')).toBe(41);
				expect(await r.seq('room')).toBe(51);
			} finally {
				r.destroy();
			}
		});

		it('a read stamps last_used_at in its own statement once the interval has passed', async () => {
			await replay.publish(platform, 'chat', 'msg', { id: 1 });
			await client.query(`UPDATE ${TABLE}_seq SET last_used_at = now() - interval '2 minutes' WHERE topic = 'chat'`);
			const old = (await client.query(`SELECT last_used_at FROM ${TABLE}_seq WHERE topic = 'chat'`)).rows[0].last_used_at;
			expect(await replay.seq('chat')).toBe(1);
			const stamped = (await client.query(`SELECT last_used_at FROM ${TABLE}_seq WHERE topic = 'chat'`)).rows[0].last_used_at;
			expect(stamped.getTime()).toBeGreaterThan(old.getTime());
			// The other reads return their results through the stamping statement.
			const r = createReplay(client, { table: TABLE, size: 5, cleanupInterval: 0 });
			try {
				await client.query(`UPDATE ${TABLE}_seq SET last_used_at = now() - interval '2 minutes' WHERE topic = 'chat'`);
				expect((await r.since('chat', 0)).map((m) => m.seq)).toEqual([1]);
				expect(await r.gap('chat', 0)).toEqual({ truncated: false, missingFrom: null });
				platform.reset();
				expect(await r.replay(subscribedWs('chat'), 'chat', 0, platform)).toBe(1);
			} finally {
				r.destroy();
			}
		});

		it('creates no index on last_used_at', async () => {
			await replay.ready();
			const { rows } = await client.query(`SELECT i.indexrelid::regclass::text AS name FROM pg_index i
				JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey)
				WHERE i.indrelid = to_regclass($1) AND a.attname = 'last_used_at'`, [TABLE + '_seq']);
			expect(rows).toEqual([]);
		});

		it.each(['publish', 'publishBatch'])('%s keeps the counter update of an existing topic heap-only', async (method) => {
			// A connection reports only its own row counts, so everything runs on one.
			const solo = createPgClient({ connectionString: process.env.INTEGRATION_POSTGRES_URL, autoShutdown: false, options: { max: 1 } });
			const store = createReplay(solo, { table: TABLE, size: 5, cleanupInterval: 0 });
			const topics = Array.from({ length: 10 }, (_, i) => 'topic-' + i);
			const updates = async () => {
				await solo.query('SELECT pg_stat_force_next_flush()');
				return (await solo.query('SELECT n_tup_upd::int AS total, n_tup_hot_upd::int AS hot FROM pg_stat_user_tables WHERE relid = to_regclass($1)', [TABLE + '_seq'])).rows[0];
			};
			try {
				for (const topic of topics) await store.publish(platform, topic, 'msg', 0);
				const before = await updates();
				for (let round = 1; round <= 100; round++) {
					if (method === 'publish') for (const topic of topics) await store.publish(platform, topic, 'msg', round);
					else await store.publishBatch(platform, topics.map((topic) => ({ topic, event: 'msg', data: round })));
				}
				const after = await updates();
				expect(await store.seq(topics[0])).toBe(101);
				expect(after.total - before.total).toBe(1000);
				expect(after.hot - before.hot).toBeGreaterThanOrEqual(900);
			} finally {
				store.destroy();
				await solo.end();
			}
		});

		it('a publish to a hot topic is not blocked by an eviction in flight', async () => {
			const r = createReplay(client, { table: TABLE, size: 5, cleanupInterval: 0, maxTopics: 2 });
			const texts = [];
			const query = client.query;
			client.query = (q, values) => { texts.push(typeof q === 'object' ? q.text : q); return query.call(client, q, values); };
			let evictText;
			try {
				await r.publish(platform, 'cold', 'msg', { id: 1 });
				await r.publish(platform, 'hot', 'msg', { id: 1 });
				await r.publish(platform, 'warm', 'msg', { id: 1 });
				evictText = texts.find((text) => text.startsWith('WITH cutoff AS'));
			} finally {
				client.query = query;
				r.destroy();
			}
			expect(evictText).toBeDefined();
			await client.query(`INSERT INTO ${TABLE}_seq (topic, seq, last_used_at) VALUES ('stale', 1, now() - interval '1 hour')`);
			const holder = await client.connect();
			const impatient = createPgClient({ connectionString: process.env.INTEGRATION_POSTGRES_URL, autoShutdown: false, options: { options: '-c lock_timeout=500' } });
			const fast = createReplay(impatient, { table: TABLE, size: 5, cleanupInterval: 0, maxTopics: 100 });
			try {
				await holder.query('BEGIN');
				// The eviction locks only its victim and holds that lock.
				const evicted = await holder.query(evictText, [2, 4]);
				expect(evicted.rows.map((row) => row.topic)).toEqual(['stale']);
				await fast.publish(platform, 'hot', 'msg', { id: 2 });
				await fast.publish(platform, 'warm', 'msg', { id: 2 });
				expect(await fast.seq('hot')).toBe(2);
			} finally {
				await holder.query('ROLLBACK').catch(() => {});
				holder.release();
				fast.destroy();
				await impatient.end();
			}
		});

		it('version 3 starts each existing topic at its newest event', async () => {
			await replay.ready();
			await client.query(`ALTER TABLE ${TABLE}_seq DROP COLUMN last_used_at, DROP COLUMN vacant_until, DROP COLUMN caller_floor`);
			await client.query('DELETE FROM svti_schema_migrations WHERE table_name = $1 AND version >= 3', [TABLE]);
			for (const [topic, age] of [['alpha', '3 hours'], ['beta', '1 hour'], ['gamma', '2 hours']]) {
				await client.query(`INSERT INTO ${TABLE}_seq (topic, seq, epoch) VALUES ($1, 1, 1)`, [topic]);
				await client.query(`INSERT INTO ${TABLE} (topic, seq, event, created_at) VALUES ($1, 1, 'e', now() - $2::interval)`, [topic, age]);
			}
			await client.query(`INSERT INTO ${TABLE}_seq (topic, seq, epoch) VALUES ('empty', 9, 1)`);
			const r = createReplay(client, { table: TABLE, size: 5, cleanupInterval: 0, maxTopics: 2 });
			try {
				await r.ready();
				const order = (await client.query(`SELECT topic FROM ${TABLE}_seq ORDER BY last_used_at DESC`)).rows.map((row) => row.topic);
				expect(order).toEqual(['beta', 'gamma', 'alpha', 'empty']);
				// A new topic keeps the two most recently published existing ones.
				await r.publish(platform, 'fresh', 'msg', { id: 1 });
				const left = (await client.query(`SELECT topic FROM ${TABLE}_seq WHERE vacant_until IS NULL ORDER BY topic`)).rows.map((row) => row.topic);
				expect(left).toEqual(['beta', 'fresh']);
			} finally {
				r.destroy();
			}
		});

		it('clear deletes both tables and a republished topic takes a new epoch', async () => {
			await replay.publish(platform, 'chat', 'msg', { id: 1 });
			const before = await replay.currentEpoch('chat');
			await replay.clear();
			expect((await client.query(`SELECT count(*)::int AS n FROM ${TABLE}_seq`)).rows[0].n).toBe(0);
			expect(await replay.currentEpoch('chat')).toBeGreaterThan(0);
			await replay.publish(platform, 'chat', 'msg', { id: 2 });
			expect(await replay.currentEpoch('chat')).not.toBe(before);
		});
	});

	describe('clearTopic / clear', () => {
		it('clearTopic removes only that topic', async () => {
			await replay.publish(platform, 'chat', 'created', { id: 1 });
			await replay.publish(platform, 'todos', 'created', { id: 1 });

			await replay.clearTopic('chat');

			expect(await replay.seq('chat')).toBe(0);
			expect(await replay.seq('todos')).toBe(1);
		});

		it('clear wipes everything in both tables', async () => {
			await replay.publish(platform, 'chat', 'created', { id: 1 });
			await replay.publish(platform, 'todos', 'created', { id: 1 });

			await replay.clear();

			expect(await replay.seq('chat')).toBe(0);
			expect(await replay.seq('todos')).toBe(0);
			expect(await replay.since('chat', 0)).toEqual([]);
		});
	});

	describe('publishBatch (UNNEST CTE against real Postgres)', () => {
		it('a 50-message single-topic batch produces gap-free seqs 1..50', async () => {
			const messages = [];
			for (let i = 1; i <= 50; i++) messages.push({ topic: 'chat', event: 'created', data: { id: i } });
			const big = createReplay(client, { table: TABLE, size: 100, cleanupInterval: 0 });
			try {
				await big.publishBatch(platform, messages);
				const stored = await big.since('chat', 0);
				expect(stored.map((m) => m.seq)).toEqual(Array.from({ length: 50 }, (_, i) => i + 1));
				expect(stored.map((m) => m.data.id)).toEqual(Array.from({ length: 50 }, (_, i) => i + 1));
			} finally {
				big.destroy();
			}
		});

		it('multi-topic ordinality: interleaved topics stay contiguous per topic in caller order', async () => {
			// Only real Postgres validates the WITH ORDINALITY + row_number()
			// window arithmetic; the mock reimplements it.
			await replay.publishBatch(platform, [
				{ topic: 'a', event: 'e', data: { v: 'a1' } },
				{ topic: 'b', event: 'e', data: { v: 'b1' } },
				{ topic: 'a', event: 'e', data: { v: 'a2' } },
				{ topic: 'c', event: 'e', data: { v: 'c1' } },
				{ topic: 'b', event: 'e', data: { v: 'b2' } },
				{ topic: 'a', event: 'e', data: { v: 'a3' } }
			]);

			expect((await replay.since('a', 0)).map((m) => [m.seq, m.data.v])).toEqual([[1, 'a1'], [2, 'a2'], [3, 'a3']]);
			expect((await replay.since('b', 0)).map((m) => [m.seq, m.data.v])).toEqual([[1, 'b1'], [2, 'b2']]);
			expect((await replay.since('c', 0)).map((m) => [m.seq, m.data.v])).toEqual([[1, 'c1']]);

			// The broadcast batch carries each message's authoritative seq.
			expect(platform.publishedBatches).toHaveLength(1);
			const committed = platform.publishedBatches[0].messages;
			for (const { topic, options } of committed) {
				expect(options.epoch).toBe(await replay.currentEpoch(topic));
			}
			expect(committed.map((m) => [m.topic, m.options.seq]))
				.toEqual([['a', 1], ['b', 1], ['a', 2], ['c', 1], ['b', 2], ['a', 3]]);
		});

		it('concurrent batches from two instances on one topic produce a contiguous union', async () => {
			// Proves the single-statement atomicity under real row locks: the
			// seq-table bump serializes the batches, so each gets its own
			// contiguous run and the union is gap-free.
			const other = createReplay(client, { table: TABLE, size: 100, cleanupInterval: 0 });
			const big = createReplay(client, { table: TABLE, size: 100, cleanupInterval: 0 });
			try {
				const mk = (tag) => Array.from({ length: 10 }, (_, i) => ({ topic: 'chat', event: 'e', data: { tag, i } }));
				await Promise.all([
					big.publishBatch(platform, mk('x')),
					other.publishBatch(platform, mk('y')),
					big.publishBatch(platform, mk('z'))
				]);

				const stored = await big.since('chat', 0);
				expect(stored.map((m) => m.seq)).toEqual(Array.from({ length: 30 }, (_, i) => i + 1));
				// Each batch's run is internally caller-ordered and contiguous.
				for (const tag of ['x', 'y', 'z']) {
					const run = stored.filter((m) => m.data.tag === tag);
					expect(run.map((m) => m.data.i)).toEqual(Array.from({ length: 10 }, (_, i) => i));
					expect(run[9].seq - run[0].seq).toBe(9);
				}
			} finally {
				other.destroy();
				big.destroy();
			}
		});

		it('mixed batch and single publish share one contiguous seq space', async () => {
			await replay.publishBatch(platform, [
				{ topic: 'chat', event: 'e', data: { id: 1 } },
				{ topic: 'chat', event: 'e', data: { id: 2 } }
			]);
			await replay.publish(platform, 'chat', 'e', { id: 3 });
			await replay.publishBatch(platform, [{ topic: 'chat', event: 'e', data: { id: 4 } }]);

			const stored = await replay.since('chat', 0);
			expect(stored.map((m) => [m.seq, m.data.id])).toEqual([[1, 1], [2, 2], [3, 3], [4, 4]]);
		});

		it('epoch edges match the single path: a fresh topic draws, the clearTopic epoch is carried', async () => {
			await replay.publishBatch(platform, [{ topic: 'chat', event: 'e', data: { id: 1 } }]);
			const first = await replay.currentEpoch('chat');
			expect(first).toBeGreaterThan(0);

			await replay.clearTopic('chat');
			const cleared = await replay.currentEpoch('chat');
			expect(cleared).not.toBe(first);
			await replay.publishBatch(platform, [
				{ topic: 'chat', event: 'e', data: { id: 2 } },
				{ topic: 'chat', event: 'e', data: { id: 3 } }
			]);
			expect(await replay.currentEpoch('chat')).toBe(cleared);
			expect((await replay.since('chat', 0)).map((m) => m.seq)).toEqual([1, 2]);
		});

		it('round-trips jsonb through the text[]::jsonb cast (unicode, arrays, null)', async () => {
			await replay.publishBatch(platform, [
				{ topic: 'chat', event: 'e', data: { text: 'Grüße aus Köln', arr: [1, true, null], nested: { a: 'ß' } } },
				{ topic: 'chat', event: 'e' }
			]);
			const stored = await replay.since('chat', 0);
			expect(stored[0].data).toEqual({ text: 'Grüße aus Köln', arr: [1, true, null], nested: { a: 'ß' } });
			expect(stored[1].data).toBeNull();
		});

		it('trims each over-cap topic on the real table after a batch', async () => {
			// size is 5 (beforeEach): an 8-message burst leaves the newest 5.
			const messages = [];
			for (let i = 1; i <= 8; i++) messages.push({ topic: 'chat', event: 'e', data: { id: i } });
			messages.push({ topic: 'todos', event: 'e', data: { id: 1 } });
			await replay.publishBatch(platform, messages);

			expect((await replay.since('chat', 0)).map((m) => m.seq)).toEqual([4, 5, 6, 7, 8]);
			expect((await replay.since('todos', 0)).map((m) => m.seq)).toEqual([1]);
		});

		it('purges batch-written rows by user_id via forgetUserId', async () => {
			const r = createReplay(client, {
				table: TABLE, size: 100, cleanupInterval: 0,
				forgetUserId: ({ data }) => data?.author
			});
			try {
				await r.publishBatch(platform, [
					{ topic: 'chat', event: 'e', data: { id: 1, author: 'u1' } },
					{ topic: 'chat', event: 'e', data: { id: 2, author: 'u2' } },
					{ topic: 'chat', event: 'e', data: { id: 3, author: 'u1' } }
				]);
				expect(await r.purgeUser(null, 'u1')).toBe(2);
				expect((await r.since('chat', 0)).map((m) => m.data.id)).toEqual([2]);
			} finally {
				r.destroy();
			}
		});
	});

	describe('caller-numbered concurrency and lock ordering', () => {
		it('keeps new-generation rows when periodic size cleanup held an older cutoff', async () => {
			const readCutoff = Promise.withResolvers();
			const resumeCleanup = Promise.withResolvers();
			const handles = [];
			let attemptedDelete = false;
			let committed = false;
			const pausedClient = {
				...client,
				async connect() {
					const tx = await client.connect();
					return {
						async query(statement) {
							const result = await tx.query(statement);
							if (statement.text.includes('JOIN LATERAL (SELECT seq') && result.rowCount) {
								readCutoff.resolve();
								await resumeCleanup.promise;
							}
							if (statement.text.includes('SELECT 1 FROM removed_replay')) attemptedDelete = true;
							if (statement.text === 'COMMIT') committed = true;
							return result;
						},
						on: tx.on.bind(tx),
						removeListener: tx.removeListener.bind(tx),
						release: tx.release.bind(tx)
					};
				}
			};
			let retaining, pass;
			try {
				for (let i = 0; i < 4; i++) await replay.publish(platform, 'chat', 'old', i);
				const oldEpoch = await replay.currentEpoch('chat');
				setRuntimeEnv({
					clock: { monotonic: () => 0 },
					timers: {
						set(cb) { const handle = { cb }; handles.push(handle); return handle; },
						clear() {}
					}
				});
				retaining = createReplay(pausedClient, { table: TABLE, size: 2, ttlSeconds: 0, cleanupInterval: 1000 });
				await retaining.ready();
				pass = handles[0].cb();
				await Promise.race([readCutoff.promise, pass.then(() => { throw new Error('size cleanup did not find a cutoff'); })]);

				await replay.clearTopic('chat');
				await replay.publish(platform, 'chat', 'new', 10);
				await replay.publish(platform, 'chat', 'new', 20);
				const epoch = await replay.currentEpoch('chat');
				expect(epoch).not.toBe(oldEpoch);

				resumeCleanup.resolve();
				await pass;
				expect(attemptedDelete).toBe(true);
				expect(committed).toBe(true);
				await expect(replay.read('chat', 0, epoch)).resolves.toMatchObject({
					seq: 2,
					epoch,
					complete: true,
					events: [{ seq: 1, data: 10 }, { seq: 2, data: 20 }]
				});
			} finally {
				resumeCleanup.resolve();
				try { await pass; } finally {
					retaining?.destroy();
					resetRuntimeEnv();
				}
			}
		});

		it.each(['ttl', 'size'])('allows counter publishing while %s retention holds its transaction', async policy => {
			const reachedDelete = Promise.withResolvers();
			const resume = Promise.withResolvers();
			const handles = [];
			const pausedClient = {
				...client,
				async connect() {
					const tx = await client.connect();
					return {
						query: async (...args) => {
							const result = await tx.query(...args);
							if (result.rowCount && args[0]?.text?.includes('SELECT 1 FROM removed_replay')) {
								reachedDelete.resolve();
								await resume.promise;
							}
							return result;
						},
						on: tx.on?.bind(tx),
						removeListener: tx.removeListener?.bind(tx),
						release: tx.release.bind(tx)
					};
				}
			};
			let retaining, pass;
			try {
				for (let i = 0; i < 3; i++) await replay.publish(platform, 'chat', 'change', i);
				if (policy === 'ttl') {
					await client.query(`UPDATE ${TABLE} SET created_at = now() - interval '1 hour' WHERE seq = 1`);
				}
				setRuntimeEnv({ timers: {
					set(cb) { const handle = { cb }; handles.push(handle); return handle; },
					clear() {}
				} });
				retaining = createReplay(pausedClient, { table: TABLE, size: policy === 'size' ? 2 : 5, ttlSeconds: policy === 'ttl' ? 60 : 0, cleanupInterval: 1000 });
				await retaining.ready();
				pass = handles[0].cb();
				await Promise.race([reachedDelete.promise, pass.then(() => { throw new Error('retention did not delete a row'); })]);
				// The publish updates only non-key columns. Its row lock must be
				// available while the retention transaction still holds its locks.
				await expect(client.query(`SELECT topic FROM ${TABLE}_seq WHERE topic = 'chat' FOR NO KEY UPDATE NOWAIT`)).resolves.toMatchObject({ rows: [{ topic: 'chat' }] });
				await replay.publish(platform, 'chat', 'change', 3);
				expect(platform.published.at(-1)).toMatchObject({ topic: 'chat', event: 'change', data: 3 });
			} finally {
				resume.resolve();
				await pass;
				retaining?.destroy();
				resetRuntimeEnv();
			}
			expect(await replay.seq('chat')).toBe(4);
			expect((await replay.since('chat', 0)).map(event => event.seq)).toEqual([2, 3, 4]);
		});

		it('cleans up expired idle counter-numbered topics without self-deadlocking between trimExpired and trimTopics', async () => {
			const { createCircuitBreaker } = await import('../../../src/shared/breaker.js');
			const breaker = createCircuitBreaker({ failureThreshold: 10 });
			// Seed and backdate with a cleanupInterval: 0 store BEFORE creating the
			// scheduled store so Pass 0 deterministically runs trimExpired before trimTopics.
			const seeder = createReplay(client, { table: TABLE, size: 10, cleanupInterval: 0 });
			const handles = [];
			let r;
			try {
				await seeder.ready();
				for (const topic of ['idle-a', 'idle-b']) {
					for (let i = 0; i < 3; i++) await seeder.publish(platform, topic, 'e', { i });
				}
				seeder.destroy();
				await client.query(`UPDATE ${TABLE} SET created_at = now() - interval '10 seconds'`);
				await client.query(`UPDATE ${TABLE}_seq SET last_used_at = now() - interval '10 seconds'`);

				setRuntimeEnv({ timers: {
					set(cb, ms) { const handle = { cb, ms }; handles.push(handle); return handle; },
					clear() {}
				} });
				r = createReplay(client, {
					table: TABLE,
					size: 10,
					ttlSeconds: 1,
					cleanupInterval: 1000,
					breaker
				});
				await r.ready();
				// Pass 0 runs policies in order: trimExpired -> trimSizes -> trimTopics -> trimVacancies.
				// trimExpired deletes the expired rows while holding seqTable locks so trimTopics
				// (on a separate connection with FOR UPDATE SKIP LOCKED) skips both topics instead
				// of self-deadlocking on the uncommitted DELETE.
				await handles[0].cb();
				expect(Number((await client.query(`SELECT count(*)::int AS n FROM ${TABLE}`)).rows[0].n)).toBe(0);
				expect(Number((await client.query(`SELECT count(*)::int AS n FROM ${TABLE}_seq`)).rows[0].n)).toBe(2);
				expect(breaker.failures).toBe(0);

				// Pass 1 runs trimTopics against the now-committed sequence rows and removes both idle topics.
				await handles[handles.length - 1].cb();
				expect(Number((await client.query(`SELECT count(*)::int AS n FROM ${TABLE}_seq WHERE vacant_until IS NULL`)).rows[0].n)).toBe(0);
				expect(breaker.failures).toBe(0);
			} finally {
				seeder.destroy();
				r?.destroy();
				resetRuntimeEnv();
				breaker.destroy();
			}
		});

		it('runs concurrent caller-numbered publishes, publishBatch, trimSizes, trimExpired and purgeUser without deadlocks', async () => {
			const { createCircuitBreaker } = await import('../../../src/shared/breaker.js');
			const breaker = createCircuitBreaker({ failureThreshold: 10 });
			// Seed all initial state with a cleanupInterval: 0 store BEFORE creating the
			// scheduled store so trimSizes and trimExpired contend directly with live writers.
			const seeder = createReplay(client, {
				table: TABLE,
				size: 20,
				cleanupInterval: 0,
				forgetUserId: ({ data }) => data?.author
			});
			let r;
			const errors = [];
			try {
				await seeder.ready();
				for (let s = 10; s <= 100; s += 10) {
					await seeder.publish(platform, 'gamma', 'e', { author: 'u2', s }, { seq: s });
				}
				for (const topic of ['alpha', 'beta']) {
					for (let s = 10; s <= 40; s += 10) {
						await seeder.publish(platform, topic, 'e', { author: s % 20 === 0 ? 'u1' : 'u2', s }, { seq: s });
					}
				}
				for (const s of [10, 20, 30]) {
					await seeder.publish(platform, 'delta', 'e', { author: 'u2', s }, { seq: s });
				}
				await seeder.publishBatch(platform, [
					{ topic: 'z-counter', event: 'e', data: { author: 'u1', n: 1 } },
					{ topic: 'a-counter', event: 'e', data: { author: 'u1', n: 1 } }
				]);
				seeder.destroy();
				await client.query(`UPDATE ${TABLE} SET created_at = now() - interval '120 seconds' WHERE topic IN ('alpha', 'beta', 'delta') AND seq <= 20`);

				r = createReplay(client, {
					table: TABLE,
					size: 5,
					ttlSeconds: 60,
					cleanupInterval: 40,
					breaker,
					forgetUserId: ({ data }) => data?.author
				});
				await r.ready();

				let writing = true;
				const publishers = ['alpha', 'beta'].map(async (topic) => {
					for (let s = 50; s <= 150; s += 10) {
						try {
							await r.publish(platform, topic, 'e', { author: s % 20 === 0 ? 'u1' : 'u2', s }, { seq: s });
						} catch (err) {
							errors.push(err);
						}
						await new Promise((resolve) => setTimeout(resolve, 15));
					}
				});
				const batcher = (async () => {
					for (let i = 2; i <= 12; i++) {
						try {
							// Mix a brand-new topic with existing topics in unsorted order
							// to exercise publishBatch's single ordered upsert under contention.
							await r.publishBatch(platform, [
								{ topic: 'z-counter', event: 'e', data: { author: i % 2 === 0 ? 'u1' : 'u2', i } },
								{ topic: 'b-new-' + i, event: 'e', data: { author: 'u1', i } },
								{ topic: 'a-counter', event: 'e', data: { author: i % 2 === 0 ? 'u1' : 'u2', i } }
							]);
						} catch (err) {
							errors.push(err);
						}
						await new Promise((resolve) => setTimeout(resolve, 15));
					}
				})();
				const purgers = Array.from({ length: 4 }, async () => {
					while (writing) {
						try {
							await r.purgeUser(null, 'u1');
						} catch (err) {
							errors.push(err);
						}
					}
				});

				await Promise.all([...publishers, batcher]);
				writing = false;
				await Promise.all(purgers);
				await r.purgeUser(null, 'u1');

				// Wait for background cleanup to finish trimming the over-size caller topic 'gamma'
				// and expiring the backdated rows on 'delta'.
				const deadline = Date.now() + 5000;
				let gammaCount = 10;
				let deltaCount = 3;
				while (Date.now() < deadline && (gammaCount > 5 || deltaCount > 1)) {
					await new Promise((resolve) => setTimeout(resolve, 40));
					gammaCount = Number((await client.query(`SELECT count(*)::int AS n FROM ${TABLE} WHERE topic = 'gamma'`)).rows[0].n);
					deltaCount = Number((await client.query(`SELECT count(*)::int AS n FROM ${TABLE} WHERE topic = 'delta'`)).rows[0].n);
				}

				expect(errors).toEqual([]);
				expect(breaker.failures).toBe(0);
				expect(gammaCount).toBeLessThanOrEqual(5);
				expect(deltaCount).toBe(1);
				const gammaSeqRow = (await client.query(`SELECT caller_floor::int AS floor FROM ${TABLE}_seq WHERE topic = 'gamma'`)).rows[0];
				const deltaSeqRow = (await client.query(`SELECT caller_floor::int AS floor FROM ${TABLE}_seq WHERE topic = 'delta'`)).rows[0];
				expect(gammaSeqRow.floor).toBeGreaterThanOrEqual(50);
				expect(deltaSeqRow.floor).toBeGreaterThanOrEqual(20);

				for (const topic of ['alpha', 'beta']) {
					const snap = await r.read(topic, 0);
					expect(snap.seq).toBe(150);
					expect(snap.complete).toBe(false);
					expect(snap.events.every((e) => e.data?.author !== 'u1')).toBe(true);
				}
				for (const topic of ['a-counter', 'z-counter']) {
					const snap = await r.read(topic, 0);
					expect(snap.seq).toBe(12);
					expect(snap.events.every((e) => e.data?.author !== 'u1')).toBe(true);
				}
			} finally {
				seeder.destroy();
				r?.destroy();
				breaker.destroy();
			}
		});
	});
});

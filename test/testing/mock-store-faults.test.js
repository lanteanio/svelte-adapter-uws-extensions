import { describe, it, expect, afterEach } from 'vitest';
import { mockRedisClient } from '../../src/testing/mock-redis.js';
import { mockPgClient } from '../../src/testing/mock-pg.js';
import { createReplay as createPgReplay } from '../../src/postgres/replay.js';
import { createReplay as createRedisReplay } from '../../src/redis/replay.js';
import { mockPlatform } from '../../src/testing/mock-platform.js';
import { runRedisSim, replayRedisSim, runPgSim, replayPgSim } from '../../src/sim.js';
import { setRuntimeEnv, resetRuntimeEnv } from '../../src/shared/runtime.js';
import { ScriptWrite } from '../../src/shared/script-write.js';

function makeSeededFloatRng(seed) {
	let s = seed >>> 0;
	return {
		u32() {
			s = (Math.imul(s, 1664525) + 1013904223) >>> 0;
			return s;
		},
		float() {
			return this.u32() / 0x100000000;
		}
	};
}

afterEach(() => {
	resetRuntimeEnv();
});

describe('mockRedisClient command fault injection', () => {
	it('injects one-shot READONLY on write commands while allowing reads and read-only subcommands to pass', async () => {
		const client = mockRedisClient();
		await client.redis.set('k', 'initial');
		client._injectFault('READONLY');

		// Reads and read-only subcommands do not trigger or consume READONLY.
		expect(await client.redis.get('k')).toBe('initial');
		expect(await client.redis.function('LIST')).toEqual([]);
		expect(await client.redis.script('EXISTS', 'deadbeef')).toEqual([0]);
		expect(client._faultStats().injected).toBe(0);

		// First write fails with a ReplyError carrying READONLY, leaving the store untouched.
		await expect(client.redis.set('k', 'next')).rejects.toMatchObject({
			name: 'ReplyError',
			message: expect.stringMatching(/^READONLY /)
		});
		expect(await client.redis.get('k')).toBe('initial');

		// One-shot fault is consumed: next write succeeds.
		expect(await client.redis.set('k', 'next')).toBe('OK');
		expect(await client.redis.get('k')).toBe('next');
		expect(client._faultStats()).toEqual({ injected: 1, byKind: { READONLY: 1 } });
	});

	it('injects OOM on memory-allocating writes while allowing DEL/EXPIRE and explicit filters', async () => {
		const client = mockRedisClient();
		await client.redis.set('reclaim', '1');
		client._injectFault('OOM');

		// Reclaiming/expiring commands are OOM-exempt in Redis.
		expect(await client.redis.expire('reclaim', 60)).toBe(1);
		expect(await client.redis.del('reclaim')).toBe(1);
		expect(client._faultStats().injected).toBe(0);

		// Memory-allocating write hits OOM.
		await expect(client.redis.set('alloc', '1')).rejects.toThrow(/^OOM /);
		expect(await client.redis.get('alloc')).toBeNull();

		// Explicit command filter + after + count.
		client._injectFault({ kind: 'OOM', after: 1, count: 2, commands: ['hset'] });
		expect(await client.redis.set('a', '1')).toBe('OK');
		expect(await client.redis.hset('h', 'f1', 'v1')).toBe(1);
		await expect(client.redis.hset('h', 'f2', 'v2')).rejects.toThrow(/^OOM /);
		await expect(client.redis.hset('h', 'f3', 'v3')).rejects.toThrow(/^OOM /);
		expect(await client.redis.hset('h', 'f4', 'v4')).toBe(1);
		expect(await client.redis.hget('h', 'f2')).toBeNull();
		expect(await client.redis.hget('h', 'f4')).toBe('v4');
		expect(client._faultStats()).toEqual({ injected: 3, byKind: { OOM: 3 } });
	});

	it('injects NOSCRIPT on evalsha and defined scripts without double-faulting or bypassing r.eval wrappers', async () => {
		const client = mockRedisClient();
		const r = client.redis;
		const sha = await r.script('LOAD', 'return redis.call("SET", KEYS[1], ARGV[1])');

		// Wrap r.eval to verify evalsha/defineCommand still delegate through it.
		let evalCalls = 0;
		const origEval = r.eval.bind(r);
		r.eval = (...args) => {
			evalCalls++;
			return origEval(...args);
		};

		client._injectFault('NOSCRIPT');
		expect(await r.set('other', 'ok')).toBe('OK');
		await expect(r.evalsha(sha, 1, 'k1', 'v1')).rejects.toThrow(/^NOSCRIPT /);
		expect(evalCalls).toBe(0);
		expect(await r.get('k1')).toBeNull();

		// Queue a single READONLY rule: evalsha must consume it once, not twice via internal r.eval.
		client._injectFault('READONLY');
		await expect(r.evalsha(sha, 1, 'k1', 'v1')).rejects.toThrow(/^READONLY /);
		expect(client._faultStats().byKind.READONLY).toBe(1);

		// Next evalsha runs through wrapped r.eval.
		expect(await r.evalsha(sha, 1, 'k1', 'v1')).toBe('OK');
		expect(evalCalls).toBe(1);
		expect(await r.get('k1')).toBe('v1');

		// defineCommand triggers NOSCRIPT before eval executes, so ScriptWrite stays unapplied.
		r.defineCommand('writeKey', { lua: 'return redis.call("SET", KEYS[1], ARGV[1])' });
		const tracker = new ScriptWrite();
		client._injectFault('NOSCRIPT');
		let caught;
		try {
			await r.writeKey(1, 'k2', 'v2', tracker);
		} catch (err) {
			caught = err;
		}
		expect(caught).toBeInstanceOf(Error);
		expect(caught.message).toMatch(/^NOSCRIPT /);
		expect(tracker.failedUnapplied(caught)).toBe(true);
		expect(await r.get('k2')).toBeNull();
	});

	it('surfaces READONLY, OOM, and NOSCRIPT as per-command pipeline tuples while DISCONNECT rejects the batch', async () => {
		const client = mockRedisClient();
		const r = client.redis;
		const sha = await r.script('LOAD', 'return "ran"');

		// Per-command server errors stay inside the [err, value] tuple array.
		client._injectFault({ kind: 'READONLY', commands: ['set'] });
		client._injectFault({ kind: 'OOM', commands: ['hset'] });
		client._injectFault({ kind: 'NOSCRIPT', commands: ['evalsha'] });
		const p1 = r.pipeline();
		p1.set('p1', 'fail-ro');
		p1.hset('h1', 'f', 'fail-oom');
		p1.evalsha(sha, 0);
		p1.set('p2', 'ok');
		const res = await p1.exec();
		expect(res[0][0]?.message).toMatch(/^READONLY /);
		expect(res[1][0]?.message).toMatch(/^OOM /);
		expect(res[2][0]?.message).toMatch(/^NOSCRIPT /);
		expect(res[3]).toEqual([null, 'OK']);
		expect(await r.get('p1')).toBeNull();
		expect(await r.get('p2')).toBe('ok');

		// Built-in DISCONNECT rejects exec() directly and halts later commands.
		client._injectFault({ kind: 'DISCONNECT', after: 1 });
		const p2 = r.pipeline();
		p2.set('d1', 'ran');
		p2.set('d2', 'dropped');
		p2.set('d3', 'never-ran');
		await expect(p2.exec()).rejects.toMatchObject({
			code: 'ECONNRESET',
			message: 'Connection is closed.'
		});
		expect(await r.get('d1')).toBe('ran');
		expect(await r.get('d2')).toBeNull();
		expect(await r.get('d3')).toBeNull();

		// Custom ECONNRESET error via _injectFault AND via commandFaults.inject also rejects exec().
		const customReset = Object.assign(new Error('socket reset'), { code: 'ECONNRESET' });
		client._injectFault(customReset);
		const p3 = r.pipeline();
		p3.set('c1', 'dropped');
		p3.set('c2', 'never-ran');
		await expect(p3.exec()).rejects.toBe(customReset);
		expect(await r.get('c2')).toBeNull();

		client._setCommandFaults((cmd) => (cmd === 'set' ? customReset : null));
		const p4 = r.pipeline();
		p4.get('d1');
		p4.set('c3', 'dropped');
		p4.set('c4', 'never-ran');
		await expect(p4.exec()).rejects.toBe(customReset);
		expect(await r.get('c4')).toBeNull();
		client._setCommandFaults(null);
	});

	it('does not clobber pipeline disconnect state from re-entrant pub/sub message listeners', async () => {
		const client = mockRedisClient();
		const sub = client.duplicate();
		await sub.subscribe('ch');
		let listenerRejected = false;
		sub.on('message', () => {
			client._injectFault('DISCONNECT');
			client.redis.get('reentrant').catch(() => { listenerRejected = true; });
		});

		const p = client.redis.pipeline();
		p.publish('ch', 'hello');
		p.set('after-pub', 'ok');
		const res = await p.exec();
		await Promise.resolve();
		expect(listenerRejected).toBe(true);
		expect(res[0]).toEqual([null, 1]);
		expect(res[1]).toEqual([null, 'OK']);
		expect(await client.redis.get('after-pub')).toBe('ok');
	});

	it('does not block later queued rules or activeConfig while an earlier rule counts down after', async () => {
		const client = mockRedisClient();
		client._injectFault({ kind: 'OOM', after: 2 });
		client._injectFault({ kind: 'READONLY', after: 0 });

		// Write 1 decrements OOM after (2 -> 1) and hits READONLY immediately.
		await expect(client.redis.set('k1', '1')).rejects.toThrow(/^READONLY /);
		// Write 2 decrements OOM after (1 -> 0) and succeeds.
		expect(await client.redis.set('k2', '2')).toBe('OK');
		// Write 3 fires OOM.
		await expect(client.redis.set('k3', '3')).rejects.toThrow(/^OOM /);
	});

	it('exempts unsubscribe cleanup from probabilistic DISCONNECT and respects cluster MOVED off-node commands', async () => {
		const client = mockRedisClient('', { cluster: true, nodeCount: 3 });
		const sub = client.duplicate();
		await sub.subscribe('room');
		client._setCommandFaults({ disconnect: 1 });
		await expect(sub.unsubscribe('room')).resolves.toBe(0);
		client._clearFaults();

		// Off-node commands in a cluster pipeline fail with MOVED and do not consume queued faults.
		const onNode = '{same}a';
		const baseNode = client._nodeOf(onNode);
		let offNode = null;
		for (let i = 0; i < 1000; i++) {
			const k = 'off:' + i;
			if (client._nodeOf(k) !== baseNode) { offNode = k; break; }
		}
		expect(offNode).toBeTruthy();

		client._injectFault({ kind: 'READONLY', after: 1 });
		const p = client.redis.pipeline();
		p.set(onNode, '1');     // on-node #1 -> allowed (after: 1 -> 0)
		p.set(offNode, '2');    // off-node -> MOVED (must NOT consume READONLY)
		p.set('{same}b', '3');  // on-node #2 -> hits READONLY
		const res = await p.exec();
		expect(res[0]).toEqual([null, 'OK']);
		expect(res[1][0]?.message).toMatch(/^MOVED /);
		expect(res[2][0]?.message).toMatch(/^READONLY /);
		expect(client._faultStats()).toEqual({ injected: 1, byKind: { READONLY: 1 } });
	});

	it('applies faults across duplicate() connections and supports function shorthand, match filters, and probabilistic NOSCRIPT', async () => {
		const client = mockRedisClient();
		const dup = client.duplicate();
		client._injectFault({ kind: 'DISCONNECT', count: Infinity });

		await expect(client.redis.get('x')).rejects.toMatchObject({ code: 'ECONNRESET' });
		await expect(dup.get('x')).rejects.toMatchObject({ code: 'ECONNRESET' });

		client._clearFaults();
		expect(await dup.set('x', '1')).toBe('OK');
		expect(await client.redis.get('x')).toBe('1');

		// Match predicate inspects (command, args) and probabilistic noscript faults evalsha.
		const sha = await client.redis.script('LOAD', 'return 42');
		client._setCommandFaults({
			noscript: 1,
			match: (cmd, args) => cmd === 'evalsha' && args[0] === sha
		});
		await expect(client.redis.evalsha(sha, 0)).rejects.toThrow(/^NOSCRIPT /);
		expect(await client.redis.get('x')).toBe('1');
		client._setCommandFaults(null);
		expect(await client.redis.evalsha(sha, 0)).toBe(42);
	});

	it('drives probabilistic commandFaults deterministically via faultRng and runtime seam', async () => {
		async function runWithSeed(seed) {
			const client = mockRedisClient('', {
				commandFaults: { readonly: 0.35, oom: 0.2, disconnect: 0.15 },
				faultRng: makeSeededFloatRng(seed)
			});
			const outcomes = [];
			for (let i = 0; i < 20; i++) {
				try {
					await client.redis.set('k:' + i, String(i));
					outcomes.push('OK');
				} catch (err) {
					outcomes.push(err.code || err.message.split(' ')[0]);
				}
			}
			return { outcomes, stats: client._faultStats() };
		}

		const a = await runWithSeed(42);
		const b = await runWithSeed(42);
		const c = await runWithSeed(99);
		expect(b).toEqual(a);
		expect(a.stats.injected).toBeGreaterThan(0);
		expect(c.outcomes).not.toEqual(a.outcomes);

		const seamRng = makeSeededFloatRng(777);
		setRuntimeEnv({ rng: { u32: () => seamRng.u32() } }, { force: true });
		const c1 = mockRedisClient('', { commandFaults: { readonly: 0.5 } });
		const r1 = [];
		for (let i = 0; i < 10; i++) {
			try { await c1.redis.set('s:' + i, '1'); r1.push('OK'); }
			catch (err) { r1.push(err.message.split(' ')[0]); }
		}
		const seamRng2 = makeSeededFloatRng(777);
		setRuntimeEnv({ rng: { u32: () => seamRng2.u32() } }, { force: true });
		const c2 = mockRedisClient('', { commandFaults: { readonly: 0.5 } });
		const r2 = [];
		for (let i = 0; i < 10; i++) {
			try { await c2.redis.set('s:' + i, '1'); r2.push('OK'); }
			catch (err) { r2.push(err.message.split(' ')[0]); }
		}
		expect(r2).toEqual(r1);
		expect(r1).toContain('READONLY');
	});

	it('rejects invalid fault configuration loudly instead of silently ignoring typos', () => {
		expect(() => mockRedisClient('', { commandFaults: { readonly: 1.5 } })).toThrow(RangeError);
		expect(() => mockRedisClient('', { commandFaults: { oom: -0.1 } })).toThrow(RangeError);
		expect(() => mockRedisClient('', { commandFaults: { readonly: Number.NaN } })).toThrow(RangeError);
		expect(() => mockRedisClient('', { faultRng: /** @type {any} */ ({}) })).toThrow(TypeError);
		const client = mockRedisClient();
		expect(() => client._injectFault('BOGUS')).toThrow(RangeError);
		expect(() => client._injectFault({ kind: 'READONLY', count: 0 })).toThrow(RangeError);
		expect(() => client._injectFault({ kind: 'READONLY', after: -1 })).toThrow(RangeError);
	});
});

describe('mockPgClient query fault injection', () => {
	it('models 40001/40P01 transaction aborts (25P02), savepoint/ROLLBACK/COMMIT recovery, and COMMIT-time rollback', async () => {
		const client = mockPgClient();
		const conn = await client.pool.connect();

		// 40001 inside a transaction marks it aborted until ROLLBACK (case/semicolon tolerant).
		await conn.query('begin isolation level serializable;');
		client._injectFault('SERIALIZATION');
		await expect(conn.query('SELECT 1')).rejects.toMatchObject({ code: '40001', severity: 'ERROR' });
		await expect(conn.query('SELECT 2')).rejects.toMatchObject({ code: '25P02' });
		await expect(conn.query('rollback;')).resolves.toEqual({ rows: [], rowCount: 0 });
		await expect(conn.query('SELECT 3')).resolves.toEqual({ rows: [], rowCount: 0 });

		// 40P01 inside a transaction aborts it; ROLLBACK TO SAVEPOINT clears aborted state while staying in tx.
		await conn.query('BEGIN');
		client._injectFault('DEADLOCK');
		await expect(conn.query('SELECT pg_advisory_xact_lock_shared($1)', [9])).rejects.toMatchObject({ code: '40P01' });
		await expect(conn.query('SELECT 1')).rejects.toMatchObject({ code: '25P02' });
		await expect(conn.query('ROLLBACK TO SAVEPOINT sp1;')).resolves.toEqual({ rows: [], rowCount: 0 });
		await expect(conn.query('SELECT 1')).resolves.toEqual({ rows: [], rowCount: 0 });

		// COMMIT on an already-aborted tx finishes cleanly without 25P02 or double-fault.
		client._injectFault('40001');
		await expect(conn.query('SELECT 1')).rejects.toMatchObject({ code: '40001' });
		await expect(conn.query('COMMIT;')).resolves.toEqual({ rows: [], rowCount: 0 });

		// 40001 on COMMIT itself ends the transaction and releases transaction locks so an immediate retry BEGIN succeeds.
		await conn.query('BEGIN');
		expect((await conn.query('SELECT pg_try_advisory_xact_lock($1) AS acquired', [88])).rows[0].acquired).toBe(true);
		client._injectFault({ kind: '40001', match: /^COMMIT/i });
		await expect(conn.query('COMMIT')).rejects.toMatchObject({ code: '40001' });

		// Lock was released on failed COMMIT and immediate retry BEGIN does not fail with 25P02.
		const other = await client.pool.connect();
		await other.query('BEGIN');
		expect((await other.query('SELECT pg_try_advisory_xact_lock($1) AS acquired', [88])).rows[0].acquired).toBe(true);
		await other.query('ROLLBACK');
		other.release();

		await expect(conn.query('BEGIN')).resolves.toEqual({ rows: [], rowCount: 0 });
		await conn.query('ROLLBACK');
		conn.release();
	});

	it('injects 40P01 deadlock on mutating or locking queries without consuming on plain reads', async () => {
		const client = mockPgClient();
		client._injectFault('40P01');

		await expect(client.query('SELECT 1')).resolves.toEqual({ rows: [], rowCount: 0 });
		expect(client._faultStats().injected).toBe(0);

		await expect(client.query('SELECT pg_try_advisory_lock($1) AS acquired', [10])).rejects.toMatchObject({
			code: '40P01',
			message: 'deadlock detected'
		});
		expect(client._getAdvisoryLocks().size).toBe(0);
		expect(client._faultStats()).toEqual({ injected: 1, byKind: { '40P01': 1 } });
	});

	it('releases locks, closes dedicated clients, and rejects asynchronously on DISCONNECT, 57P01, and 57P03 across pool and dedicated connections', async () => {
		const client = mockPgClient();
		const a = client.createClient();
		const b = client.createClient();
		await a.connect();
		await b.connect();

		expect((await a.query('SELECT pg_try_advisory_lock($1) AS acquired', [55])).rows[0].acquired).toBe(true);
		await a.query('LISTEN "room"');
		expect(a._isOpen()).toBe(true);
		expect(client._getChannelListeners().get('room')?.has(a)).toBe(true);

		// Dedicated client DISCONNECT returns a rejected Promise, marks closed, and drops locks + listeners.
		client._injectFault('DISCONNECT');
		const dedicatedPromise = a.query('SELECT 1');
		expect(typeof dedicatedPromise.then).toBe('function');
		await expect(dedicatedPromise).rejects.toMatchObject({
			code: 'ECONNRESET',
			message: 'Connection terminated unexpectedly'
		});
		expect(a._isOpen()).toBe(false);
		expect(client._getAdvisoryLocks().has(55)).toBe(false);
		expect(client._getChannelListeners().get('room')?.has(a)).toBe(false);
		expect((await b.query('SELECT pg_try_advisory_lock($1) AS acquired', [55])).rows[0].acquired).toBe(true);

		// Pool connection 57P01 and 57P03 reject asynchronously as Promises and release row + transaction locks.
		await client.query({
			text: 'INSERT INTO svti_jobs (queue, payload, request_id) VALUES ($1, $2, $3) RETURNING svti_jobs_id AS id',
			values: ['q', '{}', null]
		});
		const poolConn = await client.pool.connect();
		await poolConn.query('BEGIN');
		expect((await poolConn.query('SELECT pg_try_advisory_xact_lock($1) AS acquired', [77])).rows[0].acquired).toBe(true);
		client._injectFault('57P01');
		const poolPromise = poolConn.query('SELECT 1');
		expect(typeof poolPromise.then).toBe('function');
		await expect(poolPromise).rejects.toMatchObject({ code: '57P01', severity: 'FATAL' });

		// Transaction lock was released and connection is no longer stuck in aborted tx.
		const poolConn2 = await client.pool.connect();
		await poolConn2.query('BEGIN');
		expect((await poolConn2.query('SELECT pg_try_advisory_xact_lock($1) AS acquired', [77])).rows[0].acquired).toBe(true);
		client._injectFault('57P03');
		await expect(poolConn2.query('SELECT 1')).rejects.toMatchObject({ code: '57P03', severity: 'FATAL' });
		poolConn.release();
		poolConn2.release();
		await a.end();
		await b.end();
	});

	it('exercises real Postgres replay error propagation and clean recovery after both 40001 and DISCONNECT', async () => {
		const client = mockPgClient();
		const platform = mockPlatform();
		const replay = createPgReplay(client, { size: 100, cleanupInterval: 0 });
		try {
			const first = await replay.publish(platform, 'room:pg', 'tick', { n: 1 });
			expect(first.persisted).toBe(true);
			expect(first.seq).toBe(1);

			// 40001 failure then recovery.
			client._injectFault('40001');
			const failed40001 = await replay.publish(platform, 'room:pg', 'tick', { n: 2 });
			expect(failed40001.persisted).toBe(false);
			expect(failed40001.error?.code).toBe('40001');

			// DISCONNECT failure: outcome is uncertain (persisted === null) because the connection dropped.
			client._injectFault('DISCONNECT');
			const failedDisc = await replay.publish(platform, 'room:pg', 'tick', { n: 2 });
			expect(failedDisc.persisted).toBeNull();
			expect(failedDisc.error?.code).toBe('ECONNRESET');
			expect(client._faultStats()).toEqual({ injected: 2, byKind: { '40001': 1, DISCONNECT: 1 } });

			const recovered = await replay.publish(platform, 'room:pg', 'tick', { n: 2 });
			expect(recovered.persisted).toBe(true);
			expect(recovered.seq).toBe(2);
		} finally {
			replay.destroy();
		}
	});

	it('supports function shorthand, context matchers, parameterized notify probe exemption, prototype-safe stats, RegExp /g, and _reset()', async () => {
		const client = mockPgClient({
			queryFaults: (sql, values, ctx) => {
				if (ctx.inTx && values[0] === 'boom') return Object.assign(new Error('proto'), { code: 'toString' });
				return null;
			}
		});
		const conn = await client.pool.connect();
		await conn.query('BEGIN');
		await expect(conn.query('SELECT $1', ['ok'])).resolves.toEqual({ rows: [], rowCount: 0 });
		await expect(conn.query('SELECT $1', ['boom'])).rejects.toMatchObject({ code: 'toString' });
		expect(client._faultStats().byKind.toString).toBe(1);
		await conn.query('ROLLBACK');
		conn.release();

		// Parameterized svti_notify_probe_ is exempted from probabilistic faults.
		client._setQueryFaults({ disconnect: 1 });
		await expect(client.query('SELECT pg_notify($1, $2)', ['svti_notify_probe_1', 'ping'])).resolves.toEqual({ rows: [], rowCount: 0 });
		client._setQueryFaults(null);

		// Stateful RegExp (/g) and string matchers + non-blocking after rules.
		client._injectFault({ kind: '40001', count: 2, match: /svti_replay/g });
		await expect(client.query('SELECT * FROM svti_replay')).rejects.toMatchObject({ code: '40001' });
		await expect(client.query('SELECT * FROM svti_replay')).rejects.toMatchObject({ code: '40001' });
		await expect(client.query('SELECT * FROM svti_replay')).resolves.toEqual({ rows: [], rowCount: 0 });

		client._injectFault({ kind: '40001', after: 1, match: 'SELECT' });
		client._injectFault({ kind: 'DISCONNECT', match: 'SELECT' });
		await expect(client.query('SELECT 1')).rejects.toMatchObject({ code: 'ECONNRESET' });
		await expect(client.query('SELECT 2')).rejects.toMatchObject({ code: '40001' });

		// _reset clears locks, faults, and stats.
		client._injectFault({ kind: 'DISCONNECT', count: Infinity });
		client._reset();
		expect(client._faultStats()).toEqual({ injected: 0, byKind: {} });
		await expect(client.query('SELECT 1')).resolves.toEqual({ rows: [], rowCount: 0 });
	});

	it('drives probabilistic queryFaults deterministically and rejects invalid PG fault options', async () => {
		expect(() => mockPgClient({ queryFaults: { serialization: 2 } })).toThrow(RangeError);
		expect(() => mockPgClient({ queryFaults: { deadlock: -0.5 } })).toThrow(RangeError);
		expect(() => mockPgClient({ queryFaults: { disconnect: Number.NaN } })).toThrow(RangeError);
		expect(() => mockPgClient({ queryFaults: /** @type {any} */ (42) })).toThrow(TypeError);
		expect(() => mockPgClient({ faultRng: /** @type {any} */ ({}) })).toThrow(TypeError);
		const invalid = mockPgClient();
		expect(() => invalid._injectFault('NOPE')).toThrow(RangeError);
		expect(() => invalid._injectFault({ kind: '40001', count: 0 })).toThrow(RangeError);
		expect(() => invalid._injectFault({ kind: '40001', after: -1 })).toThrow(RangeError);

		async function runWithSeed(seed) {
			const client = mockPgClient({
				queryFaults: { serialization: 0.3, deadlock: 0.25, disconnect: 0.1 },
				faultRng: makeSeededFloatRng(seed)
			});
			const outcomes = [];
			for (let i = 0; i < 20; i++) {
				try {
					await client.query('INSERT INTO svti_jobs (queue, payload, request_id) VALUES ($1, $2, $3) RETURNING svti_jobs_id AS id', ['q', '{}', null]);
					outcomes.push('OK');
				} catch (err) {
					outcomes.push(err.code);
				}
			}
			return { outcomes, stats: client._faultStats() };
		}

		const a = await runWithSeed(123);
		const b = await runWithSeed(123);
		const c = await runWithSeed(456);
		expect(b).toEqual(a);
		expect(a.stats.injected).toBeGreaterThan(0);
		expect(c.outcomes).not.toEqual(a.outcomes);
	});
});

describe('runRedisSim and runPgSim store command/query fault integration', () => {
	it('reproduces seeded commandFaults in runRedisSim bit-for-bit and disarms faults before oracle/teardown', async () => {
		const seenOutcomes = [];
		const scenario = async (api) => {
			const outcomes = [];
			const replay = createRedisReplay(api.client, { size: 100 });
			try {
				for (let n = 0; n < 8; n++) {
					const out = await replay.publish(api.instance(0).platform, 'room', 'tick', { n });
					outcomes.push(out.persisted ? 'persisted' : 'failed:' + (out.error?.code || out.error?.message?.split(' ')[0] || out.outcome));
				}
				seenOutcomes.push({ outcomes, stats: api.client._faultStats() });
			} finally {
				replay.destroy();
			}
		};

		const orig = await runRedisSim({
			instances: 2,
			clients: 1,
			topics: ['room'],
			seed: 'redis-cmdfaults-1',
			commandFaults: { readonly: 0.4, oom: 0.2, disconnect: 0.1 },
			scenario
		});
		const replayed = await replayRedisSim(orig);
		expect(replayed.reproduced).toBe(true);
		expect(orig.invariantViolations).toEqual([]);
		expect(seenOutcomes).toHaveLength(2);
		expect(seenOutcomes[0].stats.injected).toBeGreaterThan(0);
		expect(seenOutcomes[0].outcomes.some((o) => o.startsWith('failed:'))).toBe(true);
		expect(seenOutcomes[1]).toEqual(seenOutcomes[0]);

		// Even with disconnect: 1.0 and plugins: ['replay'], teardown and oracle reads complete cleanly.
		const fullOutage = await runRedisSim({
			instances: 2,
			clients: 1,
			topics: ['room'],
			plugins: ['replay'],
			seed: 'redis-full-outage',
			commandFaults: { disconnect: 1 },
			scenario: async (api) => {
				await expect(api.client.redis.get('x')).rejects.toMatchObject({ code: 'ECONNRESET' });
			}
		});
		expect(fullOutage.invariantViolations).toEqual([]);
	});

	it('reproduces seeded queryFaults in runPgSim bit-for-bit and disarms faults before oracle/teardown', async () => {
		const seenOutcomes = [];
		const scenario = async (api) => {
			const outcomes = [];
			for (let n = 0; n < 10; n++) {
				try {
					await api.notify('room', 'tick', { n });
					outcomes.push('ok');
				} catch (err) {
					outcomes.push('err:' + err.code);
				}
			}
			await api.advance();
			seenOutcomes.push({ outcomes, stats: api.client._faultStats() });
		};

		const orig = await runPgSim({
			instances: 2,
			clients: 1,
			topics: ['room'],
			seed: 'pg-queryfaults-1',
			queryFaults: { serialization: 0.4, disconnect: 0.2 },
			scenario
		});
		const replayed = await replayPgSim(orig);
		expect(replayed.reproduced).toBe(true);
		expect(seenOutcomes).toHaveLength(2);
		expect(seenOutcomes[0].stats.injected).toBeGreaterThan(0);
		expect(seenOutcomes[0].outcomes.some((o) => o.startsWith('err:'))).toBe(true);
		expect(seenOutcomes[1]).toEqual(seenOutcomes[0]);

		// Even with disconnect: 1.0 and plugins: ['replay'], teardown and oracle reads complete cleanly.
		const fullOutage = await runPgSim({
			instances: 2,
			clients: 1,
			topics: ['room'],
			plugins: ['replay'],
			seed: 'pg-full-outage',
			queryFaults: { disconnect: 1 },
			scenario: async (api) => {
				await expect(api.client.query('SELECT 1')).rejects.toMatchObject({ code: 'ECONNRESET' });
			}
		});
		expect(fullOutage.invariantViolations).toEqual([]);
	});
});

import { setTimeout as delay } from 'node:timers/promises';
import { afterAll, afterEach, beforeEach, describe, expect, it } from 'vitest';
import { createPgClient } from '../../../src/postgres/index.js';
import { createReplay } from '../../../src/postgres/replay.js';
import { createCircuitBreaker } from '../../../src/shared/breaker.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { forgetFixtureMigrations } from '../helpers/postgres-schema.js';

const connectionString = process.env.INTEGRATION_POSTGRES_URL;
const table = 'svti_replay_crowd';
const options = { table, size: 100, maxTopics: 2000, cleanupInterval: 0 };
const CLIENTS = 1000;
const open = settings => createPgClient({ connectionString, autoShutdown: false, ...settings });
let client, store, platform;

beforeEach(async () => {
	client = open();
	store = createReplay(client, options);
	platform = mockPlatform();
	await store.ready();
	await store.clear();
});

afterEach(async () => {
	store.destroy();
	await client.end();
});

afterAll(async () => {
	const db = open();
	try {
		await db.query(`DROP TABLE IF EXISTS ${table}, ${table}_seq`);
		await forgetFixtureMigrations(db, [table]);
	} finally { await db.end(); }
});

/** Statements that reach the pool of `db`, with the most that were out at the same time. */
function count(db) {
	const seen = { sent: 0, open: 0, most: 0 };
	const { query } = db.pool;
	db.pool.query = function (...args) {
		seen.sent++;
		seen.most = Math.max(seen.most, ++seen.open);
		const result = query.apply(this, args);
		const done = () => { seen.open--; };
		result.then(done, done);
		return result;
	};
	return seen;
}

const everybody = run => Promise.all(Array.from({ length: CLIENTS }, (_, i) => run(i)));

describe('a thousand clients that come back at once', () => {
	it('are all served from a few shared reads when they ask for one topic', async () => {
		for (let i = 1; i <= 20; i++) await store.publish(platform, 'room', 'msg', { i });
		const epoch = await store.currentEpoch('room');
		const hook = store.resumeHook();
		platform.reset();
		const seen = count(client);
		const covered = await everybody(i => hook({ i }, { lastSeenSeqs: { room: i % 21 }, lastSeenEpochs: { room: epoch }, platform }));
		expect(covered.every(topics => topics.room === 20)).toBe(true);
		const got = new Array(CLIENTS).fill(0);
		for (const frame of platform.sent) if (frame.event === 'msg') got[frame.ws.i]++;
		expect(got).toEqual(got.map((_, i) => 20 - i % 21));
		expect(seen.sent).toBeLessThanOrEqual(3);
	});

	it('are all served when each asks for a topic of its own', async () => {
		await store.publishBatch(platform, Array.from({ length: CLIENTS }, (_, i) => ({ topic: 'own:' + i, event: 'msg', data: i })));
		const hook = store.resumeHook();
		platform.reset();
		const seen = count(client);
		const others = [];
		const crowd = everybody(i => hook({ i }, { lastSeenSeqs: { ['own:' + i]: 0 }, lastSeenEpochs: {}, platform }));
		// The line takes half of the slots, so a query of the application finds one.
		for (let i = 0; i < 20; i++) { others.push(client.query('SELECT 1')); await delay(1); }
		const covered = await crowd;
		await expect(Promise.all(others)).resolves.toHaveLength(20);
		expect(covered.filter((topics, i) => topics['own:' + i] !== 1)).toEqual([]);
		expect(platform.sent.filter(frame => frame.event === 'msg')).toHaveLength(CLIENTS);
		expect(seen.most).toBeLessThanOrEqual(100);
	});

	it('are all served by a store that they wake up', async () => {
		for (let i = 1; i <= 3; i++) await store.publish(platform, 'room', 'msg', { i });
		const db = open(), started = createReplay(db, options);
		try {
			const covered = await everybody(i => started.resumeHook()({ i }, { lastSeenSeqs: { room: 1, ['none:' + i]: 0 }, platform }));
			expect(covered.every(topics => topics.room === 3)).toBe(true);
		} finally { started.destroy(); await db.end(); }
	});

	it.each([
		['read', (i, epoch) => store.read('room', 1, epoch).then(read => read.complete && read.events.length)],
		['since with an epoch', (i, epoch) => store.since('room', 1, epoch).then(events => events.length)],
		['since', () => store.since('room', 1).then(events => events.length)],
		['seq', () => store.seq('room').then(seq => seq - 1)],
		['gap', () => store.gap('room', 1).then(gap => gap.truncated ? 0 : 2)],
		['currentEpoch', (i, epoch) => store.currentEpoch('room').then(current => current === epoch ? 2 : 0)],
		['currentEpoch of a topic without one', i => store.currentEpoch('new:' + i).then(epoch => epoch > 0 ? 2 : 0)]
	])('all get an answer from %s', async (_, ask) => {
		for (let i = 1; i <= 3; i++) await store.publish(platform, 'room', 'msg', { i });
		const epoch = await store.currentEpoch('room');
		expect(await everybody(i => ask(i, epoch))).toEqual(new Array(CLIENTS).fill(2));
	});
});

describe('a database that does not answer', () => {
	/** Holds up every read of the counters until release() is called. */
	async function blocked(db) {
		const holder = await db.connect();
		await holder.query('BEGIN');
		await holder.query(`LOCK TABLE ${table}_seq IN ACCESS EXCLUSIVE MODE`);
		return async () => { await holder.query('ROLLBACK'); holder.release(); };
	}

	it('collects no more readers than maxPending', async () => {
		const few = createReplay(client, { ...options, maxPending: 150 });
		const release = await blocked(client);
		try {
			const asked = Array.from({ length: 200 }, (_, i) => few.seq('room:' + i).then(() => 'served', error => error.code));
			const refused = await Promise.all(asked.slice(150));
			expect(refused).toEqual(new Array(50).fill('PG_CAPACITY_EXCEEDED'));
			await release();
			expect(await Promise.all(asked.slice(0, 150))).toEqual(new Array(150).fill('served'));
			await expect(few.seq('room')).resolves.toBe(0);
		} finally { few.destroy(); }
	});

	it('takes as many readers as the client runs at once, however small maxPending is', async () => {
		const few = createReplay(client, { ...options, maxPending: 1 });
		try {
			expect(await Promise.all(Array.from({ length: 100 }, (_, i) => few.seq('room:' + i)))).toEqual(new Array(100).fill(0));
		} finally { few.destroy(); }
	});

	it('ends the wait of a reader that got no slot in the time of one statement', async () => {
		const db = open({ maxInFlight: 2, options: { max: 2, query_timeout: 400, statement_timeout: 0, connectionTimeoutMillis: 200 } });
		const few = createReplay(db, options);
		await few.ready();
		await few.seq('room');
		const release = await blocked(client);
		try {
			const answers = await Promise.allSettled([few.seq('a'), few.seq('b'), few.seq('c')]);
			expect(answers.map(answer => answer.status)).toEqual(['rejected', 'rejected', 'rejected']);
			for (const { reason } of answers) expect(reason.code).toBe('OPERATION_TIMEOUT');
		} finally { await release(); few.destroy(); await db.end(); }
	});

	it('answers at once while the circuit is open', async () => {
		const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 60000 });
		const db = open({ maxInFlight: 2 });
		const guarded = createReplay(db, { ...options, breaker });
		await guarded.seq('room');
		const release = await blocked(client);
		try {
			const held = [db.query(`SELECT count(*) FROM ${table}_seq`), db.query(`SELECT count(*) FROM ${table}_seq`)];
			breaker.failure(new Error('away'));
			await expect(guarded.seq('room')).rejects.toMatchObject({ code: 'CIRCUIT_BROKEN' });
			await release();
			await Promise.all(held);
		} finally { breaker.destroy(); guarded.destroy(); await db.end(); }
	});
});

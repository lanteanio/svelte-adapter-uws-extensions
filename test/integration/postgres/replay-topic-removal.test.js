// A publish beside the removal of its topic, held at each point where the two
// can meet, for each statement that removes topics. Then topics that already
// have an event left over from an earlier removal.
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { createPgClient } from '../../../src/postgres/index.js';
import { createReplay } from '../../../src/postgres/replay.js';
import { getRuntimeEnv, resetRuntimeEnv, setRuntimeEnv } from '../../../src/shared/runtime.js';
import { EXTENSIONS_ERROR_IDS } from '../../../src/error-registry.js';
import { MAX_DROPPED_TOPICS } from '../../../src/shared/replay-dropped.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { replayDroppedCases } from '../../helpers/replay-dropped.js';
import { forgetFixtureMigrations } from '../helpers/postgres-schema.js';

const TABLE = 'svti_replay_removal';
const REMOVAL = 719301, COMMIT = 719302, DONE = 719303, INTERVAL = 1021;
const connect = options => createPgClient({ connectionString: process.env.INTEGRATION_POSTGRES_URL, autoShutdown: false, ...options });
let admin, publisher, remover, holding, holder, platform, cleanup, holdNextPass;
const stores = [];

function make(client, options) {
	const store = createReplay(client, { table: TABLE, cleanupInterval: 0, ...options });
	stores.push(store);
	return store;
}

beforeAll(async () => {
	admin = connect(); publisher = connect(); remover = connect(); holding = connect();
	// Wait inside the statement, after it took its snapshot and before it locks
	// a row.
	const query = remover.query;
	remover.query = (config, ...rest) => {
		if (!/(?:victims|idle) AS \(/.test(config.text)) return query(config, ...rest);
		const text = config.text.replace(/(?:victims|idle) AS \(\s+SELECT (?:s\.)?topic FROM \w+(?: s\b)?/, `$& CROSS JOIN (SELECT pg_advisory_xact_lock_shared(${REMOVAL}) OFFSET 0) held`);
		expect(text).not.toBe(config.text);
		return query({ text, values: config.values }, ...rest);
	};
});
beforeEach(async () => {
	await admin.query(`DROP TABLE IF EXISTS ${TABLE}, ${TABLE}_seq`);
	await forgetFixtureMigrations(admin, [TABLE]);
	await make(admin).ready();
	await admin.query(`CREATE OR REPLACE FUNCTION ${TABLE}_hold() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN PERFORM pg_advisory_xact_lock_shared(TG_ARGV[0]::bigint); RETURN NULL; END $$;
		CREATE OR REPLACE FUNCTION ${TABLE}_hold_row() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN PERFORM pg_advisory_xact_lock_shared(TG_ARGV[0]::bigint); RETURN NEW; END $$;
		CREATE CONSTRAINT TRIGGER hold_publish AFTER INSERT ON ${TABLE} DEFERRABLE INITIALLY DEFERRED
			FOR EACH ROW WHEN (NEW.event = 'held') EXECUTE FUNCTION ${TABLE}_hold(${COMMIT});
		CREATE CONSTRAINT TRIGGER hold_removal AFTER UPDATE ON ${TABLE}_seq DEFERRABLE INITIALLY DEFERRED
			FOR EACH ROW WHEN (NEW.vacant_until IS NOT NULL) EXECUTE FUNCTION ${TABLE}_hold(${DONE})`);
	platform = mockPlatform();
	holder = await admin.connect();
	const native = getRuntimeEnv().timers;
	holdNextPass = false;
	let tick, scheduled;
	setRuntimeEnv({ rng: { float: () => 1 }, timers: {
		set(cb, ms, ...args) {
			// Let faster follow-ups run until the normal interval returns, unless
			// the test needs to inspect the state left by a particular pass.
			if (ms !== INTERVAL && !(holdNextPass && cb === tick)) return native.set(cb, ms, ...args);
			tick = cb;
			scheduled?.resolve(ms !== INTERVAL);
			cleanup = async () => {
				scheduled = Promise.withResolvers();
				await cb();
				return scheduled.promise;
			};
			return { held: true };
		},
		clear(handle) { if (!handle?.held) native.clear(handle); }
	} });
});
afterEach(async () => {
	resetRuntimeEnv();
	for (const store of stores.splice(0)) store.destroy();
	await holder.query('SELECT pg_advisory_unlock_all()');
	holder.release();
});
afterAll(async () => {
	await admin.query(`DROP TABLE IF EXISTS ${TABLE}, ${TABLE}_seq; DROP FUNCTION IF EXISTS ${TABLE}_hold(), ${TABLE}_hold_row()`);
	await forgetFixtureMigrations(admin, [TABLE]);
	await Promise.all([admin.end(), publisher.end(), remover.end(), holding.end()]);
});

const hold = key => holder.query('SELECT pg_advisory_lock($1)', [key]);
const release = key => holder.query('SELECT pg_advisory_unlock($1)', [key]);
const waitsAt = key => expect.poll(async () => (await admin.query("SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND NOT granted AND objid = $1", [key])).rowCount, { interval: 5, timeout: 5000 }).toBeGreaterThan(0);
const events = async topic => (await admin.query(`SELECT seq::int, data FROM ${TABLE} WHERE topic = $1 ORDER BY seq`, [topic])).rows;
const leftovers = async () => (await admin.query(`SELECT r.topic, r.seq FROM ${TABLE} r LEFT JOIN ${TABLE}_seq s USING (topic) WHERE r.seq > COALESCE(s.seq, 0)`)).rows;

// Each removal takes the topics no one used since `old` was published last.
const removals = {
	'the publish that creates one topic too many': () => {
		const store = make(remover, { maxTopics: 1 });
		return () => store.publish(platform, 'newest', 'e', 0);
	},
	'a cleanup pass past maxTopics': () => {
		make(remover, { maxTopics: 1, cleanupInterval: INTERVAL });
		return () => cleanup();
	},
	'a cleanup pass past the ttl': () => {
		make(remover, { ttlSeconds: 1, cleanupInterval: INTERVAL });
		return () => cleanup();
	}
};

describe.each(Object.keys(removals))('beside %s', name => {
	let store, remove;
	async function used() {
		// The cutoff is then the row of 'next', which was used after the held event.
		await store.publish(platform, 'next', 'e', 0);
		await store.publish(platform, 'busy', 'e', 0);
		if (!name.endsWith('ttl')) return;
		// A pass deletes expired events first and holds the counters of their
		// topics until it ends, so those topics go one pass later. Events that
		// have not expired leave the topic to this pass.
		await admin.query(`UPDATE ${TABLE} SET created_at = now() + interval '1 hour'`);
		await new Promise(resolve => setTimeout(resolve, 1100));
	}
	async function works(kept, last = kept.at(-1).seq) {
		expect(await leftovers()).toEqual([]);
		expect(await events('old')).toEqual(kept);
		for (let i = 1; i <= 3; i++) expect(await store.publish(platform, 'old', 'e', 'after ' + i)).toMatchObject({ persisted: true, seq: last + i });
		expect((await store.since('old', last)).map(event => event.data)).toEqual(['after 1', 'after 2', 'after 3']);
	}
	beforeEach(async () => {
		remove = removals[name]();
		store = make(publisher);
		await store.publish(platform, 'old', 'e', 1);
	});

	it('removes the event that was committed before', async () => {
		await store.publish(platform, 'old', 'e', 2);
		await used();
		await remove();
		await works([], 2);
	});

	it('keeps a topic whose event is committed after the look and before the lock', async () => {
		await hold(COMMIT); await hold(REMOVAL);
		const late = store.publish(platform, 'old', 'held', 2);
		await waitsAt(COMMIT);
		await used();
		const removed = remove();
		await waitsAt(REMOVAL);
		holdNextPass = true;
		await release(COMMIT);
		expect(await late).toMatchObject({ persisted: true, seq: 2 });
		// used() could only refresh committed events. A follow-up pass can
		// check expiry after this commit, so keep the late event too.
		if (name.endsWith('ttl')) await admin.query(`UPDATE ${TABLE} SET created_at = now() + interval '1 hour' WHERE event = 'held'`);
		await release(REMOVAL);
		await removed;
		await works([{ seq: 1, data: 1 }, { seq: 2, data: 2 }]);
	});

	it('passes over a topic whose event is not committed yet', async () => {
		await hold(COMMIT);
		const late = store.publish(platform, 'old', 'held', 2);
		await waitsAt(COMMIT);
		await used();
		await remove();
		await release(COMMIT);
		expect(await late).toMatchObject({ persisted: true, seq: 2 });
		await works([{ seq: 1, data: 1 }, { seq: 2, data: 2 }]);
	});

	it.each(['publish', 'publishBatch'])('goes on with the number for a %s that waited for the removal', async method => {
		await used();
		await hold(DONE);
		const removed = remove();
		await waitsAt(DONE);
		holdNextPass = true;
		const late = method === 'publish' ? store.publish(platform, 'old', 'e', 2) : store.publishBatch(platform, [{ topic: 'old', event: 'e', data: 2 }]);
		await expect.poll(async () => (await admin.query("SELECT 1 FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND wait_event = 'transactionid' AND query LIKE '%' || $1 || '%'", [TABLE])).rowCount, { interval: 5 }).toBe(1);
		await release(DONE);
		await removed;
		await late;
		await works([{ seq: 2, data: 2 }]);
	});
});

it('removes a topic with expired events in the pass after theirs', async () => {
	await make(publisher).publish(platform, 'old', 'e', 1);
	await new Promise(resolve => setTimeout(resolve, 1100));
	const counters = async () => (await admin.query(`SELECT 1 FROM ${TABLE}_seq WHERE vacant_until IS NULL`)).rowCount;
	holdNextPass = true;
	// Even a pass that spent its whole budget on the lock rotates the
	// cleanup policies. Start with expiry again if no work was possible.
	await expect.poll(async () => {
		const store = make(remover, { ttlSeconds: 1, cleanupInterval: INTERVAL });
		const more = await cleanup();
		if (!more || !(await events('old')).length) return true;
		store.destroy();
		return false;
	}, { interval: 100, timeout: 5000 }).toBe(true);
	expect([await counters(), await events('old')]).toEqual([1, []]);
	holdNextPass = false;
	await cleanup();
	expect(await counters()).toBe(0);
});

describe('a topic with an event left over from an earlier removal', () => {
	const leave = (topic, seq) => admin.query(`INSERT INTO ${TABLE} (topic, seq, event, data) VALUES ($1, $2, 'e', '"left over"')`, [topic, seq]);

	it.each([undefined, 1])('works again with maxInFlight %s and never serves the event', async maxInFlight => {
		const client = connect({ maxInFlight });
		try {
			const store = make(client, { localFanoutOnStorageFailure: true });
			await leave('old', 3); await leave('old', 5); await leave('other', 9);
			// Without a counter these are all the store has of the topic.
			expect((await store.since('old', 0)).map(event => event.seq)).toEqual([3, 5]);
			expect(await store.publish(platform, 'old', 'e', 1)).toMatchObject({ persisted: true, seq: 1 });
			const epoch = await store.currentEpoch('old');
			expect((await store.since('old', 0)).map(event => event.data)).toEqual([1]);
			expect((await store.since('old', 0, epoch)).map(event => event.data)).toEqual([1]);
			expect(await store.gap('old', 1)).toEqual({ truncated: false, missingFrom: null });
			for (let i = 2; i <= 6; i++) expect(await store.publish(platform, 'old', 'e', i)).toMatchObject({ outcome: 'committed', persisted: true, seq: i });
			expect((await events('old')).map(row => row.data)).toEqual([1, 2, 3, 4, 5, 6]);
			expect(await events('other')).toHaveLength(1);
		} finally { await client.end(); }
	});

	it('stores a batch and a group that reach the number', async () => {
		const store = make(publisher);
		await leave('a', 2); await leave('b', 3);
		expect(await store.publishBatch(platform, ['a', 'b', 'a', 'b', 'b', 'c'].map((topic, i) => ({ topic, event: 'e', data: i })))).toBe(true);
		expect(await events('a')).toEqual([{ seq: 1, data: 0 }, { seq: 2, data: 2 }]);
		expect(await events('b')).toEqual([{ seq: 1, data: 1 }, { seq: 2, data: 3 }, { seq: 3, data: 4 }]);
		await leave('a', 6);
		const results = await Promise.all(Array.from({ length: 8 }, (_, i) => store.publish(platform, 'a', 'e', i)));
		expect(results.map(result => result.seq)).toEqual([3, 4, 5, 6, 7, 8, 9, 10]);
		expect(await leftovers()).toEqual([]);
	});

	it('takes a number given by the caller', async () => {
		const store = make(publisher);
		await leave('source', 40);
		expect(await store.publish(platform, 'source', 'e', 'x', { seq: 25 })).toMatchObject({ persisted: true, seq: 25 });
		expect(await store.publish(platform, 'source', 'e', 'y', { seq: 40 })).toMatchObject({ persisted: true, seq: 40 });
		expect((await store.read('source', 25)).events.map(event => event.data)).toEqual(['y']);
	});

	it.each(['no counter', 'a counter', 'a counter removed since'])('removes the event when a number given by the caller steps over it with %s', async state => {
		const store = make(publisher), other = state === 'a counter' ? make(publisher) : store;
		if (state === 'a counter removed since') {
			await store.publish(platform, 'source', 'e', 'w', { seq: 70 }); await store.publish(platform, 'source', 'e', 'w', { seq: 71 });
			await admin.query(`DELETE FROM ${TABLE}`); await admin.query(`DELETE FROM ${TABLE}_seq`);
		}
		if (state === 'a counter') await other.publish(platform, 'source', 'e', 'x', { seq: 25 });
		await leave('source', 40); await leave('source', 60); await leave('other', 41);
		if (state !== 'a counter') await store.publish(platform, 'source', 'e', 'x', { seq: 25 });
		await store.publish(platform, 'source', 'e', 'y', { seq: 50 });
		await store.publish(platform, 'source', 'e', 'z', { seq: 80 });
		expect(await store.read('source', 25)).toMatchObject({ complete: true, seq: 80, events: [{ seq: 50, data: 'y' }, { seq: 80, data: 'z' }] });
		expect(await events('source')).toEqual([{ seq: 25, data: 'x' }, { seq: 50, data: 'y' }, { seq: 80, data: 'z' }]);
		expect(await events('other')).toHaveLength(1);
	});

	it('refuses a number given by the caller that another publish passed meanwhile', async () => {
		const store = make(publisher), client = connect(), query = client.query, late = make(client);
		try {
			await store.publish(platform, 'source', 'e', 'x', { seq: 25 });
			await leave('source', 40);
			client.query = async (config, ...rest) => {
				const result = await query(config, ...rest);
				if (/counters AS/.test(config.text)) await store.publish(platform, 'source', 'e', 'y', { seq: 41 });
				return result;
			};
			await expect(late.publish(platform, 'source', 'e', 'z', { seq: 40 })).rejects.toThrow('seq 40 is not above');
			expect((await events('source')).map(row => row.seq)).toEqual([25, 41]);
		} finally { await client.end(); }
	});

	it('counts size from the last event', async () => {
		const store = make(publisher, { size: 1 });
		make(remover, { size: 1, cleanupInterval: INTERVAL });
		await leave('old', 9);
		for (let i = 1; i <= 3; i++) await store.publish(platform, 'old', 'e', i);
		await cleanup();
		expect(await events('old')).toEqual([{ seq: 3, data: 3 }, { seq: 9, data: 'left over' }]);
		expect((await store.read('old', 2, await store.currentEpoch('old')))).toMatchObject({ complete: true, events: [{ seq: 3 }] });
	});

	it('counts size without the event when the caller gives the numbers', async () => {
		const store = make(publisher, { size: 1 });
		await leave('source', 90);
		for (const seq of [5, 6]) await store.publish(platform, 'source', 'e', seq, { seq });
		expect(await events('source')).toEqual([{ seq: 6, data: 6 }]);
		expect(await store.read('source', 5)).toMatchObject({ complete: true, events: [{ seq: 6 }] });
	});

	it.each(['the ttl', 'an erasure'])('keeps the history complete when %s removes the event', async by => {
		const store = make(publisher, { forgetUserId: () => 'ann' });
		if (by === 'the ttl') make(remover, { ttlSeconds: 60, cleanupInterval: INTERVAL });
		await store.publish(platform, 'source', 'e', 'x', { seq: 25 });
		await store.publish(platform, 'source', 'e', 'y', { seq: 26 });
		await admin.query(`INSERT INTO ${TABLE} (topic, seq, event, data, user_id, created_at) VALUES ('source', 40, 'e', '1', 'bob', now() - interval '1 hour')`);
		if (by === 'the ttl') await cleanup(); else expect(await store.purgeUser(null, 'bob')).toBe(1);
		expect((await events('source')).map(row => row.seq)).toEqual([25, 26]);
		expect(await store.read('source', 25)).toMatchObject({ complete: true, events: [{ seq: 26 }] });
	});

	it('leaves the events alone when another unique value is taken', async () => {
		const store = make(publisher);
		await store.publish(platform, 'old', 'e', 1);
		await leave('old', 7);
		await admin.query(`SELECT setval(pg_get_serial_sequence($1, $2), 1, false)`, [TABLE, TABLE + '_id']);
		expect(await store.publish(platform, 'old', 'e', 2)).toMatchObject({ outcome: 'storage-rejected', persisted: false, error: { code: '23505' } });
		expect(await events('old')).toHaveLength(2);
	});

	it('reports the conflict when the event cannot be removed', async () => {
		const store = make(publisher);
		await leave('old', 1);
		await admin.query(`CREATE FUNCTION ${TABLE}_refuse() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'no deletes'; END $$;
			CREATE TRIGGER refuse BEFORE DELETE ON ${TABLE} FOR EACH ROW EXECUTE FUNCTION ${TABLE}_refuse()`);
		try { expect(await store.publish(platform, 'old', 'e', 1)).toMatchObject({ outcome: 'storage-rejected', persisted: false, error: { code: '23505' } }); }
		finally { await admin.query(`DROP FUNCTION ${TABLE}_refuse() CASCADE`); }
	});
});

describe('dropped topics', () => {
	const age = (columns, topics) => admin.query(`UPDATE ${TABLE}_seq SET ${columns} WHERE topic = ANY($1)`, [topics]);
	replayDroppedCases(() => ({
		create: options => make(admin, options.ttlSeconds ? { ...options, cleanupInterval: INTERVAL } : options),
		platform, warning: EXTENSIONS_ERROR_IDS.POSTGRES_REPLAY_DROPPED_TOPICS_IN_USE,
		expireRecords: topics => age("vacant_until = now() - interval '1 day 1 minute'", topics),
		async expireEvents(_replay, topic) {
			await admin.query(`UPDATE ${TABLE} SET created_at = now() - interval '2 minutes' WHERE topic = $1`, [topic]);
			await age("last_used_at = now() - interval '2 minutes'", [topic]);
			for (let pass = 0; pass < 4; pass++) await cleanup();
			expect((await admin.query(`SELECT now() - vacant_until < interval '2 minutes' AS kept FROM ${TABLE}_seq WHERE topic = $1`, [topic])).rows).toEqual([{ kept: true }]);
		}
	}));

	const remembered = async () => (await admin.query(`SELECT count(*)::int AS n FROM ${TABLE}_seq WHERE vacant_until IS NOT NULL`)).rows[0].n;
	const fill = topics => admin.query(`INSERT INTO ${TABLE}_seq (topic, seq, epoch, vacant_until) SELECT 'filler-' || i, 1, 1, now() - interval '1 hour' FROM generate_series(1, $1::int) i`, [topics]);

	it('remembers a bounded number, by cleanup passes and without them', async () => {
		const store = make(admin, { maxTopics: 1 });
		await fill(MAX_DROPPED_TOPICS + 300);
		await store.publish(platform, 'old', 'e', 1);
		for (let i = 0; i < 255; i++) await store.publish(platform, 'topic-' + i, 'e', 1);
		expect(await remembered()).toBe(MAX_DROPPED_TOPICS + 300 + 255);
		await store.publish(platform, 'last', 'e', 1);
		expect(await remembered()).toBe(MAX_DROPPED_TOPICS);
		make(admin, { cleanupInterval: INTERVAL });
		await admin.query(`UPDATE ${TABLE}_seq SET topic = 'renamed-' || topic WHERE topic LIKE 'filler-%'`);
		await fill(100);
		for (let pass = 0; pass < 4; pass++) await cleanup();
		expect(await remembered()).toBe(MAX_DROPPED_TOPICS);
		// The ones dropped last stay.
		expect(await store.seq('old')).toBe(1);
	});

	const inUse = async () => (await admin.query(`SELECT topic FROM ${TABLE}_seq WHERE vacant_until IS NULL ORDER BY last_used_at, topic`)).rows.map(row => row.topic);

	it('drops one topic per new one, the oldest first', async () => {
		const store = make(admin, { maxTopics: 50 }), other = make(publisher, { maxTopics: 50 });
		const order = [];
		const say = async (name, by = store) => {
			await by.publish(platform, name, 'e', 1);
			if (order.includes(name)) order.splice(order.indexOf(name), 1);
			order.push(name);
			if (order.length > 50) order.shift();
			expect(await inUse()).toEqual(order);
		};
		for (let i = 0; i < 80; i++) await say('t-' + i);
		// Topics that are used again, dropped by another store or dropped before.
		for (const i of [30, 31, 33, 36, 37, 38, 39, 40]) await say('t-' + i);
		for (let i = 80; i < 90; i++) await say('t-' + i, i % 3 ? store : other);
		for (const i of [1, 2, 3]) await say('t-' + i);
		await store.publishBatch(platform, ['x', 'y', 'z'].map(topic => ({ topic, event: 'e', data: 1 })));
		expect(await inUse()).toHaveLength(50);
		expect((await inUse()).slice(-3)).toEqual(['x', 'y', 'z']);
	});

	it.each(['the ttl', 'a smaller maxTopics'])('drops nothing below maxTopics after another server removed topics by %s', async by => {
		const store = make(admin, { maxTopics: 50, ttlSeconds: 60 });
		const topics = Array.from({ length: 50 }, (_, i) => 't-' + i);
		for (const topic of topics) await store.publish(platform, topic, 'e', 1);
		await store.publish(platform, 'one more', 'e', 1);
		if (by === 'the ttl') await age("last_used_at = last_used_at - interval '1 minute'", topics.slice(20, 40));
		else {
			// Expiring 1,000 events uses the first pass's row budget before it can drop topics.
			await store.publishBatch(platform, Array.from({ length: 999 }, () => ({ topic: 'one more', event: 'e', data: 1 })));
			const expired = await admin.query(`UPDATE ${TABLE} SET created_at = now() - interval '2 minutes' WHERE topic = 'one more'`);
			expect(expired.rowCount).toBe(1000);
		}
		make(publisher, { maxTopics: by === 'the ttl' ? 50 : 30, ttlSeconds: 60, cleanupInterval: INTERVAL });
		await cleanup();
		const left = await inUse();
		expect(left).toHaveLength(30);
		for (let i = 0; i < 20; i++) await store.publish(platform, 'new-' + i, 'e', 1);
		expect((await inUse()).slice(0, 30)).toEqual(left);
		await store.publish(platform, 'last', 'e', 1);
		expect(await inUse()).toHaveLength(50);
		expect(await store.since(left[0], 0)).toEqual([]);
		expect(await store.since(left[1], 0)).toHaveLength(1);
	});

	it('drops one topic per new one when several servers and calls open topics at once', async () => {
		const servers = [admin, publisher, holding].map(client => make(client, { maxTopics: 200 }));
		const old = Array.from({ length: 200 }, (_, i) => 'old-' + String(i).padStart(3, '0'));
		for (const topic of old) await servers[0].publish(platform, topic, 'e', 1);
		await age("last_used_at = now() - interval '1 hour'", old);
		for (let round = 0, opened = 0; round < 24; round++) {
			const calls = 1 + round % 4;
			await Promise.all(servers.flatMap((store, s) => Array.from({ length: calls }, (_, i) => store.publish(platform, `t-${round}-${s}-${i}`, 'e', 1))));
			opened += calls * servers.length;
			expect((await inUse()).filter(topic => topic.startsWith('old'))).toEqual(old.slice(opened));
		}
	});

	it('does not wait for a batch when it removes old records', async () => {
		const store = make(admin), other = make(remover, { maxTopics: 1 });
		// The batch takes them by name, a removal the oldest record first. Each could
		// then hold the row the other one waits for.
		for (const topic of ['b', 'a']) await store.publish(platform, topic, 'e', 1);
		await other.publish(platform, 'first', 'e', 1);
		await age("vacant_until = now() - interval '2 days'", ['b']);
		await age("vacant_until = now() - interval '1 day 1 minute'", ['a']);
		await admin.query(`CREATE TRIGGER hold_batch BEFORE UPDATE ON ${TABLE}_seq
			FOR EACH ROW WHEN (NEW.topic = 'a') EXECUTE FUNCTION ${TABLE}_hold_row(${COMMIT})`);
		await hold(COMMIT);
		const batch = store.publishBatch(platform, ['a', 'b'].map(topic => ({ topic, event: 'e', data: 2 })));
		await waitsAt(COMMIT);
		let removed = false;
		const opens = (async () => {
			for (let i = 0; i < 260; i++) await other.publish(platform, 'topic-' + i, 'e', 1);
			removed = true;
		})();
		await expect.poll(async () => removed || (await admin.query("SELECT 1 FROM pg_locks WHERE locktype = 'transactionid' AND NOT granted")).rowCount > 0, { interval: 20, timeout: 20_000 }).toBe(true);
		const waited = !removed;
		await release(COMMIT);
		await Promise.all([batch, opens]);
		expect(waited).toBe(false);
		expect([await store.seq('a'), await store.seq('b')]).toEqual([1, 1]);
	}, 40_000);

	it('keeps the epoch of a cleared topic for a day after the drop', async () => {
		const store = make(admin, { maxTopics: 1 });
		await store.publish(platform, 'room', 'e', 1);
		await store.clearTopic('room');
		const epoch = await store.currentEpoch('room');
		await store.publish(platform, 'other', 'e', 1);
		make(remover, { maxTopics: 1, cleanupInterval: INTERVAL });
		const passes = async () => {
			for (let pass = 0; pass < 4; pass++) await cleanup();
			return (await admin.query(`SELECT epoch::float8, vacant_until IS NOT NULL AS dropped FROM ${TABLE}_seq WHERE topic = 'room'`)).rows;
		};
		expect(await passes()).toEqual([{ epoch, dropped: true }]);
		await age("vacant_until = vacant_until - interval '23 hours'", ['room']);
		expect(await passes()).toEqual([{ epoch, dropped: true }]);
		await age("vacant_until = vacant_until - interval '1 hour'", ['room']);
		expect(await passes()).toEqual([]);
	});

	it('looks like a topic without a history to a server of an earlier version', async () => {
		const store = make(admin, { maxTopics: 1, ttlSeconds: 60 });
		for (const topic of ['room', 'other']) await store.publish(platform, topic, 'e', 1);
		// Earlier versions start a new epoch when this time has passed.
		expect((await admin.query(`SELECT vacant_until < now() AS past FROM ${TABLE}_seq WHERE topic = 'room'`)).rows).toEqual([{ past: true }]);
	});
});

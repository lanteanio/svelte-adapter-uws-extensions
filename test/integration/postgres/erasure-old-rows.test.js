// The tables of 0.5.11 have no column for the user of a row.
import { randomUUID } from 'node:crypto';
import { afterAll, afterEach, beforeAll, beforeEach, expect, it } from 'vitest';
import { createPgClient } from '../../../src/postgres/index.js';
import { createReplay } from '../../../src/postgres/replay.js';
import { createTaskRunner } from '../../../src/postgres/tasks.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { forgetFixtureMigrations } from '../helpers/postgres-schema.js';

const REPLAY = 'svti_replay_old_rows', TASKS = 'svti_tasks_old_rows';
const author = ({ data }) => data?.author;
let client, stores;

const replay = options => {
	const store = createReplay(client, { table: REPLAY, cleanupInterval: 0, ...options });
	stores.push(store);
	return store;
};
async function drop() {
	await client.query(`DROP TABLE IF EXISTS ${REPLAY}, ${REPLAY}_seq, ${TASKS}, ${TASKS}_receipts, ${TASKS}_pending`);
	await forgetFixtureMigrations(client, [REPLAY, TASKS]);
}
const texts = async () => (await client.query(`SELECT topic, data FROM ${REPLAY} ORDER BY ${REPLAY}_id`)).rows.map(row => row.topic + ':' + row.data?.text);
async function storeOld(topic, ...events) {
	for (const data of events) await client.query(`INSERT INTO ${REPLAY} (topic, seq, event, data)
		SELECT $1, (SELECT count(*) + 1 FROM ${REPLAY} WHERE topic = $1), 'said', $2::jsonb`, [topic, JSON.stringify(data)]);
	await client.query(`INSERT INTO ${REPLAY}_seq (topic, seq) VALUES ($1, $2) ON CONFLICT (topic) DO UPDATE SET seq = EXCLUDED.seq`, [topic, events.length]);
}

beforeAll(() => { client = createPgClient({ connectionString: process.env.INTEGRATION_POSTGRES_URL, autoShutdown: false }); });
beforeEach(async () => {
	stores = [];
	await drop();
	await client.query(`CREATE TABLE ${REPLAY} (${REPLAY}_id BIGSERIAL PRIMARY KEY, topic TEXT NOT NULL, seq BIGINT NOT NULL, event TEXT NOT NULL, data JSONB, created_at TIMESTAMPTZ DEFAULT now())`);
	await client.query(`CREATE INDEX idx_${REPLAY}_topic_seq ON ${REPLAY} (topic, seq)`);
	await client.query(`CREATE TABLE ${REPLAY}_seq (topic TEXT PRIMARY KEY, seq BIGINT NOT NULL DEFAULT 0)`);
});
afterEach(() => { for (const store of stores) store.destroy(); });
afterAll(async () => { try { await drop(); } finally { await client.end(); } });

it('erases the events that 0.5 stored, and only those of the user in the tenant', async () => {
	const events = [{ author: 'ann', text: 1 }, { author: 'bob', text: 2 }, null, { author: 'ann', text: 3 }];
	for (const topic of ['room', '@t/acme/room', '@s/all']) await storeOld(topic, ...events);
	const store = replay({ forgetUserId: author });
	await store.publish(mockPlatform(), 'room', 'said', { author: 'ann', text: 4 });

	expect(await store.purgeUser(null, 'ann')).toBe(5);
	expect(await texts()).toEqual(['room:2', 'room:undefined', '@t/acme/room:1', '@t/acme/room:2', '@t/acme/room:undefined', '@t/acme/room:3', '@s/all:2', '@s/all:undefined']);
	expect(await store.purgeUser(null, 'ann')).toBe(0);
	// A shared event does not say which tenant its bob belongs to.
	await expect(store.purgeUser('acme', 'bob')).rejects.toMatchObject({ code: 'ERASURE_INCOMPLETE', legacyResidue: true, removed: 1 });
	expect(await texts()).toEqual(['room:2', 'room:undefined', '@t/acme/room:1', '@t/acme/room:undefined', '@t/acme/room:3', '@s/all:2', '@s/all:undefined']);
});

it('asks the tenant extractor for the shared events that 0.5 stored', async () => {
	await storeOld('@s/all', { author: 'ann', tenant: 'acme', text: 1 }, { author: 'ann', tenant: 'other', text: 2 });
	const store = replay({ forgetUserId: author, forgetTenantId: ({ data }) => data.tenant });
	expect(await store.purgeUser('acme', 'ann')).toBe(1);
	expect(await texts()).toEqual(['@s/all:2']);
});

it('reads old events past the first page', async () => {
	await client.query(`INSERT INTO ${REPLAY} (topic, seq, event, data) SELECT 'room', i, 'said', jsonb_build_object('author', CASE i % 2 WHEN 0 THEN 'ann' ELSE 'bob' END) FROM generate_series(1, 700) i`);
	await client.query(`INSERT INTO ${REPLAY}_seq (topic, seq) VALUES ('room', 700)`);
	const store = replay({ forgetUserId: author });
	expect(await store.purgeUser(null, 'ann')).toBe(350);
	expect((await client.query(`SELECT DISTINCT data->>'author' AS author FROM ${REPLAY}`)).rows).toEqual([{ author: 'bob' }]);
});

it('erases the tasks that 0.5 stored', async () => {
	await client.query(`CREATE TABLE ${TASKS} (svti_tasks_id UUID PRIMARY KEY, name TEXT NOT NULL, input JSONB, svti_idempotency_key TEXT, request_id TEXT, status TEXT NOT NULL,
		result JSONB, error JSONB, fence UUID NOT NULL, fence_expires_at TIMESTAMPTZ NOT NULL, attempts INT NOT NULL DEFAULT 1, created_at TIMESTAMPTZ NOT NULL DEFAULT now(), updated_at TIMESTAMPTZ NOT NULL DEFAULT now())`);
	for (let i = 0; i < 150; i++) await client.query(`INSERT INTO ${TASKS} (svti_tasks_id, name, input, status, fence, fence_expires_at) VALUES ($1, 'mail', $2, 'committed', $3, now())`,
		[randomUUID(), JSON.stringify({ user: i % 3 ? 'bob' : 'ann' }), randomUUID()]);
	const runner = createTaskRunner(client, { table: TASKS, recoveryInterval: 0, cleanupInterval: 0, dispatchInterval: 0, forgetUserId: input => input.user });
	stores.push(runner);
	expect(await runner.purgeUser(null, 'ann')).toBe(50);
	expect((await client.query(`SELECT input->>'user' AS owner, count(*)::int AS n FROM ${TASKS} GROUP BY 1`)).rows).toEqual([{ owner: 'bob', n: 100 }]);
});

it('rejects over rows that the extractor cannot read, and says how to go on', async () => {
	await storeOld('room', { by: { id: 'ann' } }, { said: 1 }, null);
	await storeOld('@t/acme/room', { said: 1 });
	const broken = replay({ forgetUserId: ({ data }) => data.by.id });
	const failed = { code: 'ERASURE_INCOMPLETE', erasureIncomplete: true };
	await expect(broken.purgeUser(null, 'ann')).rejects.toMatchObject({ ...failed, removed: 1, message: expect.stringMatching(new RegExp('2 row\\(s\\) without a user in ' + REPLAY + ' .*first: ' + REPLAY + '_id = 2\\)')) });
	await expect(broken.purgeUser(null, 'bob')).rejects.toMatchObject({ ...failed, removed: 0 });
	expect(await replay({ forgetUserId: ({ data }) => data?.by?.id }).purgeUser(null, 'ann')).toBe(0);

	const task = createTaskRunner(client, { table: TASKS, recoveryInterval: 0, cleanupInterval: 0, dispatchInterval: 0, forgetUserId: input => input.by.id });
	stores.push(task);
	await task.ready();
	const ids = [randomUUID(), randomUUID()];
	for (const [i, input] of [{ by: { id: 'ann' } }, { said: 1 }].entries()) {
		await client.query(`INSERT INTO ${TASKS} (svti_tasks_id, name, input, status, fence, fence_expires_at) VALUES ($1, 'mail', $2, 'committed', $3, now())`, [ids[i], JSON.stringify(input), randomUUID()]);
	}
	await expect(task.purgeUser(null, 'ann')).rejects.toMatchObject({ ...failed, removed: 1, message: expect.stringContaining('svti_tasks_id = ' + ids[1]) });
	expect((await client.query(`SELECT svti_tasks_id AS id FROM ${TASKS}`)).rows).toEqual([{ id: ids[1] }]);
});

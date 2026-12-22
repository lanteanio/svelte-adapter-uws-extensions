import { afterAll, afterEach, beforeAll, beforeEach, expect, it } from 'vitest';
import { createPgClient } from '../../../src/postgres/index.js';
import { createReplay } from '../../../src/postgres/replay.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { sharedReplayErasureContract } from '../../helpers/shared-replay-erasure-contract.js';
import { forgetFixtureMigrations } from '../helpers/postgres-schema.js';

const TABLE = 'svti_replay_shared_erasure';
const both = { forgetUserId: ({ data }) => data?.author, forgetTenantId: ({ data }) => data?.tenant };
let client, platform, stores;

const create = options => {
	const store = createReplay(client, { table: TABLE, cleanupInterval: 0, ...options });
	stores.push(store);
	return store;
};
async function drop() {
	await client.query(`DROP TABLE IF EXISTS ${TABLE}, ${TABLE}_seq`);
	await forgetFixtureMigrations(client, [TABLE]);
}

beforeAll(() => { client = createPgClient({ connectionString: process.env.INTEGRATION_POSTGRES_URL, autoShutdown: false }); });
beforeEach(async () => { await drop(); platform = mockPlatform(); stores = []; });
afterEach(() => { for (const store of stores) store.destroy(); });
afterAll(async () => { try { await drop(); } finally { await client.end(); } });

sharedReplayErasureContract('postgres replay', { create, platform: () => platform });

it('raises the floor of a caller-numbered shared topic when its newest event is erased', async () => {
	const store = create(both);
	await store.publish(platform, '@s/caller', 'created', { author: 'bob', tenant: 'b' }, { seq: 10 });
	await store.publish(platform, '@s/caller', 'created', { author: 'ann', tenant: 'a' }, { seq: 20 });
	expect(await store.purgeUser('a', 'ann')).toBe(1);
	expect(await store.read('@s/caller', 10)).toMatchObject({ complete: false });
	expect(await store.read('@s/caller', 20)).toMatchObject({ complete: true });
});

it('erases shared rows of publishBatch', async () => {
	const store = create(both);
	await store.publishBatch(platform, ['a', 'b'].map(tenant => ({ topic: '@s/gallery', event: 'created', data: { author: 'ann', tenant } })));
	expect(await store.purgeUser('a', 'ann')).toBe(1);
	expect((await store.since('@s/gallery', 0)).map(event => event.data.tenant)).toEqual(['b']);
});

it('erases exactly the pairs another store wrote with both extractors', async () => {
	const paired = create(both);
	for (const tenant of ['a', 'b', null]) await paired.publish(platform, '@s/gallery', 'created', { author: 'ann', tenant });
	const plain = create({ forgetUserId: both.forgetUserId });
	expect(await plain.purgeUser('b', 'ann')).toBe(1);
	expect(await plain.purgeUser(null, 'ann')).toBe(1);
	expect((await plain.since('@s/gallery', 0)).map(event => event.data.tenant)).toEqual(['a']);
});

it('keeps an id PostgreSQL text cannot hold apart from the one it would turn into', async () => {
	const store = create(both);
	for (const author of ['x\ud800', 'x\ufffd', 'x\0']) await store.publish(platform, 'notes', 'created', { author });
	expect(await store.purgeUser(null, 'x\ud800')).toBe(1);
	expect(await store.purgeUser(null, 'x\0')).toBe(1);
	expect((await store.since('notes', 0)).map(event => event.data.author)).toEqual(['x\ufffd']);
});

it('finds ids as earlier versions stored them and leaves the ones they could be mistaken for', async () => {
	const store = create({ forgetUserId: both.forgetUserId });
	const write = (topic, author, column) => client.query(`WITH s AS (INSERT INTO ${TABLE}_seq (topic, seq, epoch) VALUES ($1, 1, 1)
		ON CONFLICT (topic) DO UPDATE SET seq = ${TABLE}_seq.seq + 1 RETURNING seq)
		INSERT INTO ${TABLE} (topic, seq, event, data, user_id) SELECT $1, seq, 'created', $2, $3 FROM s`, [topic, JSON.stringify({ author }), column]);
	await store.ready();
	await write('notes', '["a","ann"]', '["a","ann"]');
	await write('notes', '"quoted', '"quoted');
	await write('notes', 'nul', '"a\\u0000b"');
	await write('@s/gallery', 'ann of a', '["a","ann"]');
	expect(await store.purgeUser(null, '["a","ann"]')).toBe(1);
	expect(await store.purgeUser(null, '"quoted')).toBe(1);
	expect(await store.purgeUser(null, '"a\\u0000b"')).toBe(0);
	expect((await store.since('notes', 0)).map(event => event.data.author)).toEqual(['nul']);
	expect((await store.since('@s/gallery', 0)).length).toBe(1);
});

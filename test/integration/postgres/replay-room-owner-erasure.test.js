import { afterAll, afterEach, beforeAll, beforeEach, expect, it } from 'vitest';
import { createPgClient } from '../../../src/postgres/index.js';
import { createReplay } from '../../../src/postgres/replay.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { roomOwnerErasureContract } from '../../helpers/room-owner-erasure-contract.js';
import { forgetFixtureMigrations } from '../helpers/postgres-schema.js';

const TABLE = 'svti_replay_room_owner';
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

roomOwnerErasureContract('postgres replay', { create, platform: () => platform });

const broken = () => { throw new TypeError('no author in this event'); };
const insert = (topic, key, userId = null) => client.query(`INSERT INTO ${TABLE} (topic, seq, event, data, user_id)
	SELECT $1, 1 + COALESCE(max(seq), 0), 'set', $2, $3 FROM ${TABLE} WHERE topic = $1`, [topic, JSON.stringify({ key, reason: 'claimed' }), userId]);
const keys = async topic => (await client.query(`SELECT data->>'key' AS key FROM ${TABLE} WHERE topic = $1 ORDER BY seq`, [topic])).rows.map(row => row.key);

it.each([['both extractors', { forgetUserId: broken, forgetTenantId: broken }], ['only a user extractor', { forgetUserId: broken }]])(
	'goes by the key of an entry that an earlier version gave a user id, with %s', async (_, options) => {
		const store = create(options);
		await store.ready();
		for (const [key, userId] of [['@t/a/ann', '@t/a/ann'], ['@t/b/ann', 'ann'], ['ann', 'ann'], ['bob', 'ann'], [null, 'ann']]) await insert('@s/hall:owner', key, userId);
		await insert('hall:owner', 'bob', 'ann');
		expect(await store.purgeUser(null, '@t/a/ann')).toBe(0);
		expect(await store.purgeUser('a', 'ann')).toBe(1);
		expect(await store.purgeUser(null, 'ann')).toBe(1);
		expect(await keys('@s/hall:owner')).toEqual(['@t/b/ann', 'bob', null]);
		expect(await keys('hall:owner')).toEqual(['bob']);
	});

// Long topics are found through the index, short ones by reading the table.
it.each([1, 400])('finds an entry in a topic without a sequence row among %i other events per topic', async length => {
	const store = create({});
	await store.ready();
	for (const topic of ['a', 'm:owner', 'z:owner:x']) await store.publish(platform, topic, 'created', 0);
	await client.query(`INSERT INTO ${TABLE} (topic, seq, event) SELECT topic, seq + n, 'created' FROM ${TABLE}_seq, generate_series(1, $1) n`, [length]);
	for (const topic of ['a:owner', 'm:owner', 'zz:owner']) for (const key of ['ann', 'bob']) await insert(topic, key);
	await client.query('ANALYZE ' + TABLE);
	expect(await store.purgeUser(null, 'ann')).toBe(3);
	for (const topic of ['a:owner', 'zz:owner']) expect(await keys(topic)).toEqual(['bob']);
});

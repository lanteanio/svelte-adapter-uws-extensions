// The snapshot hooks printed in the document guide, run on PostgreSQL.
import { afterEach, beforeEach, expect, it } from 'vitest';
import { createPgClient } from '../../../src/postgres/index.js';
import { createCrdtCluster } from '../../../src/redis/crdt.js';
import { mockRedisClient } from '../../helpers/mock-redis.js';
import { loadDocExample } from '../../helpers/doc-example.js';

let client, a, b, persist;
beforeEach(async () => {
	client = createPgClient({ connectionString: process.env.INTEGRATION_POSTGRES_URL, autoShutdown: false });
	await client.query('DROP TABLE IF EXISTS documents');
	await client.query('CREATE TABLE documents (topic text PRIMARY KEY, state bytea NOT NULL, fence bigint NOT NULL, revision bigint NOT NULL)');
	const redis = mockRedisClient('crdtexample:');
	[a, b] = [createCrdtCluster(redis), createCrdtCluster(redis)];
	({ persist } = await loadDocExample('docs/extensions/crdt.md', 'const revisions = new WeakMap()', { modules: { './pg.js': { pool: client } } }));
});
afterEach(async () => {
	a.destroy();
	b.destroy();
	await client.query('DROP TABLE IF EXISTS documents');
	await client.end();
});

const stored = async () => (await client.query("SELECT state, fence::float8, revision::int FROM documents WHERE topic = 'board:1'")).rows[0];
const save = (worker, text, hooks = persist) => worker.persistWithLease('board:1', hooks, { getState: () => Buffer.from(text), merge: () => {}, alwaysLoad: true });

it('saves one document from two workers in turn and hands each the snapshot of the other', async () => {
	const merged = [];
	for (const [worker, text] of [[a, 'one'], [b, 'two'], [a, 'three']]) {
		expect(await worker.persistWithLease('board:1', persist, {
			getState: () => Buffer.from(text), merge: bytes => { merged.push(bytes.toString()); }, alwaysLoad: true
		})).toMatchObject({ stored: true });
	}
	expect(merged).toEqual(['one', 'two']);
	expect(await stored()).toMatchObject({ state: Buffer.from('three'), revision: 3 });
});

it.each([[false, 'first write'], [true, 'later write']])('refuses the late %s of a worker whose lease another one took over', async saved => {
	if (saved) await save(b, 'before');
	const held = Promise.withResolvers(), storing = Promise.withResolvers();
	const late = save(a, 'late', {
		load: persist.load,
		async store(...args) { storing.resolve(); await held.promise; return persist.store(...args); }
	});
	await storing.promise;
	// What a successor does once the lease ran out: load, then write with a larger fence.
	const signal = new AbortController().signal, { fence } = await stored() ?? { fence: 0 };
	await persist.load('board:1', { signal });
	await persist.store('board:1', Buffer.from('successor'), { fence: Number(fence) + 1, signal });
	held.resolve();
	await expect(late).rejects.toThrow('Another worker saved this document');
	expect((await stored()).state.toString()).toBe('successor');
});

it('refuses a stalled writer with a larger fence after the counter went back', async () => {
	await save(a, 'before');
	const [stalled, current] = [new AbortController().signal, new AbortController().signal];
	const { fence } = await stored();
	await persist.load('board:1', { signal: stalled });
	await persist.load('board:1', { signal: current });
	await persist.store('board:1', Buffer.from('current'), { fence: fence + 1, signal: current });
	await expect(persist.store('board:1', Buffer.from('stalled'), { fence: fence + 100, signal: stalled })).rejects.toThrow('Another worker');
	// The other check: a revision read again does not help an old fence.
	await persist.load('board:1', { signal: stalled });
	await expect(persist.store('board:1', Buffer.from('stalled'), { fence, signal: stalled })).rejects.toThrow('Another worker');
	expect((await stored()).state.toString()).toBe('current');
});

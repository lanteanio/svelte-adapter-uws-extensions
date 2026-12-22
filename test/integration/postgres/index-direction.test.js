import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { createPgClient, migrate, validateSchema } from '../../../src/postgres/index.js';
import { schemaFor } from '../../../src/postgres/_schema.js';

// While a direction is declared, idx_svti_alarms_fire_at names it.
// The setup file has loaded the module already, so it is loaded again to see the mock.
const declared = vi.hoisted(() => { vi.resetModules(); return { columns: null }; });
vi.mock('../../../src/postgres/_schema.js', async original => {
	const real = await original();
	return { ...real, schemaFor(options) {
		const schema = real.schemaFor(options);
		const index = schema.tables[0].indexes.find(entry => entry.name === 'idx_svti_alarms_fire_at');
		if (declared.columns) index.columns = declared.columns;
		return schema;
	} };
});

const name = 'index_direction';
const stores = ['replay', 'idempotency', 'jobs', 'tasks', 'dead-letter', 'alarm-store', 'forget-jobs', 'forget-cluster', 'aggregate-generations'];
let admin, client;
const connect = options => createPgClient({ connectionString: process.env.INTEGRATION_POSTGRES_URL, autoShutdown: false, options });
const create = (table, index, columns) => client.query(`CREATE ${index.unique ? 'UNIQUE ' : ''}INDEX ${index.name} ON ${table} (${columns.join(', ')})${index.predicate ? ` WHERE ${index.predicate}` : ''}`);
const drop = index => client.query(`DROP INDEX IF EXISTS ${index.name}`);
const descending = columns => columns.map(column => column.endsWith(' DESC') ? column : column + ' DESC');

beforeEach(async () => {
	admin = connect();
	await admin.query(`DROP SCHEMA IF EXISTS ${name} CASCADE`);
	await admin.query(`CREATE SCHEMA ${name}`);
	client = connect({ options: `-c search_path=${name}` });
});
afterEach(async () => {
	declared.columns = null;
	await client.end();
	await admin.query(`DROP SCHEMA IF EXISTS ${name} CASCADE`);
	await admin.end();
});

// Listing indexes are compared with their direction, so they are left out here.
const undirected = indexes => indexes.filter(index => !index.checkNullOrder);
const indexes = stores.flatMap(store => schemaFor({ store }).tables.flatMap(({ name: table, indexes }) => undirected(indexes).map(index => [index.name, store, table, index])));

it.each(indexes)('accepts %s of %s in descending order', async (_name, store, table, index) => {
	await migrate(client, { store });
	await drop(index);
	await create(table, index, descending(index.columns));
	await validateSchema(client, { store });
	await migrate(client, { store });
	// The columns still count.
	await drop(index);
	await create(table, index, descending([...index.columns, index.columns[0]]));
	await expect(validateSchema(client, { store })).rejects.toThrow(`incompatible index ${index.name}`);
});

it.each(stores)('upgrades %s tables whose indexes are all in descending order', async store => {
	await migrate(client, { store });
	const schema = schemaFor({ store });
	const present = [...schema.tables.flatMap(({ name: table, indexes }) => undirected(indexes).map(index => [table, index])), ...schema.retiredIndexes.map(index => [index.table, index])];
	for (const [table, index] of present) {
		await drop(index);
		await create(table, index, descending(index.columns));
	}
	await client.query('DELETE FROM svti_schema_migrations');
	await migrate(client, { store });
	await validateSchema(client, { store });
	for (const index of schema.retiredIndexes) expect((await client.query('SELECT to_regclass($1) AS retired', [index.name])).rows).toEqual([{ retired: null }]);
});

it('compares the direction of an index that declares one', async () => {
	const index = schemaFor({ store: 'alarm-store' }).tables[0].indexes.find(entry => entry.name === 'idx_svti_alarms_fire_at');
	await migrate(client, { store: 'alarm-store' });
	declared.columns = ['fire_at DESC'];
	await expect(validateSchema(client, { store: 'alarm-store' })).rejects.toThrow('incompatible index idx_svti_alarms_fire_at');
	await drop(index);
	await create('svti_alarms', index, ['fire_at DESC']);
	await validateSchema(client, { store: 'alarm-store' });
});

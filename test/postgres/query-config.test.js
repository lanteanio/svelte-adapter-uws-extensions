import { Query } from 'pg';
import { expect, it } from 'vitest';
import { createPgClient } from '../../src/postgres/index.js';

// Let pg normalize the actual arguments without opening a socket.
async function query(...args) {
	return new Query(...args);
}

it.each(['pool', 'checkout'])('keeps inherited query fields and bindings on a %s', async mode => {
	const pool = { query, async connect() { return { query, release() {} }; } };
	const pg = createPgClient({ pool, preparedStatements: false });
	const client = mode === 'pool' ? pg : await pg.connect();
	try {
		class Statement {
			name = 'lookup';
			#id = 23;
			get text() { return 'SELECT $1::integer'; }
			get values() { return [this.#id]; }
			get rowMode() { return 'array'; }
		}
		const statement = Object.freeze(new Statement());
		const result = await client.query(statement);
		expect(result.text).toBe(statement.text);
		expect(result.values).toEqual([23]);
		expect(result.name).toBeUndefined();
		expect(result._rowMode).toBe('array');
		expect((await client.query(statement, [42])).values).toEqual([42]);
		expect(statement.values).toEqual([23]);
		expect(statement.name).toBe('lookup');
	} finally {
		client.release?.();
		await pg.end();
	}
});

it('keeps private fields accessible to own getters with separate bindings', async () => {
	class Statement {
		name = 'private_sql';
		#sql = 'SELECT $1';
		constructor() {
			Object.defineProperty(this, 'text', { enumerable: true, get() { return this.#sql; } });
		}
	}
	const pg = createPgClient({ pool: { query }, preparedStatements: false });
	try {
		const statement = new Statement();
		const result = await pg.query(statement, [42]);
		expect(result.text).toBe(statement.text);
		expect(result.values).toEqual([42]);
		expect(Object.hasOwn(statement, 'values')).toBe(false);
	} finally {
		await pg.end();
	}
});

it('does not read the discarded name or lose inherited values with own text', async () => {
	const pg = createPgClient({ pool: { query }, preparedStatements: false });
	try {
		const config = Object.create({ values: [17] }, {
			text: { value: 'SELECT $1', enumerable: true },
			name: { get() { throw new Error('unexpected name read'); }, enumerable: true }
		});
		const result = await pg.query(config);
		expect(result.name).toBeUndefined();
		expect(result.values).toEqual([17]);
	} finally {
		await pg.end();
	}
});

it('rejects a failed query getter through the pool promise', async () => {
	const pg = createPgClient({ pool: { query }, preparedStatements: false });
	try {
		const config = { name: 'lookup', get text() { throw Error('failed to read SQL'); } };
		await expect(pg.query(config)).rejects.toThrow('failed to read SQL');
	} finally {
		await pg.end();
	}
});

it('reads own getters on the original frozen template and lets pg override bindings', async () => {
	const pg = createPgClient({ pool: { query }, preparedStatements: false });
	try {
		const config = Object.freeze({
			name: 'lookup',
			get text() { return this === config ? 'SELECT $1' : 'wrong receiver'; },
			values: [1]
		});
		const result = await pg.query(config, [2]);
		expect(result.text).toBe('SELECT $1');
		expect(result.values).toEqual([2]);
		expect(config.values).toEqual([1]);
	} finally {
		await pg.end();
	}
});

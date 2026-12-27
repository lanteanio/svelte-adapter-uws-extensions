import { describe, it, expect } from 'vitest';
import { EventEmitter } from 'node:events';
import pg from 'pg';
import { withTransaction } from '../../shared/pg-tx.js';

function makeMockClient() {
	const queries = [];
	let released = false;
	const client = {
		pool: {
			async connect() {
				return {
					query: async (text, values) => {
						queries.push(text);
						if (text === 'THROW') throw new Error('forced');
						return { rows: [], rowCount: 0 };
					},
					release: () => { released = true; }
				};
			}
		}
	};
	return { client, queries, isReleased: () => released };
}

/**
 * A real pg.Pool over connections without a server. `lose()` ends a
 * connection the way pg does; `unheard` holds the errors that nobody
 * listened for, each of which would have ended the process.
 */
function makeRealPool({ onConnected, answer } = {}) {
	const unheard = [];
	const loss = new Error('terminating connection due to administrator command');
	class FakeConnection extends EventEmitter {
		_queryable = true;
		connect(callback) {
			setImmediate(() => {
				callback();
				onConnected?.(this);
			});
		}
		async query(text) {
			await answer?.(text, this);
			if (!this._queryable) {
				throw new Error('Client has encountered a connection error and is not queryable');
			}
			return { rows: [], rowCount: 0 };
		}
		lose() {
			this._queryable = false;
			try { this.emit('error', loss); } catch (err) { unheard.push(err); }
		}
		end(callback) { callback?.(); }
	}
	const pool = new pg.Pool({ Client: FakeConnection, max: 1 });
	pool.on('error', () => {});
	return { pool, unheard, loss };
}

describe('shared/pg-tx', () => {
	it('wraps fn in BEGIN/COMMIT on a single pooled connection', async () => {
		const { client, queries, isReleased } = makeMockClient();
		await withTransaction(client, async (tx) => {
			await tx.query('DELETE FROM a');
			await tx.query('DELETE FROM b');
		});
		expect(queries).toEqual(['BEGIN', 'DELETE FROM a', 'DELETE FROM b', 'COMMIT']);
		expect(isReleased()).toBe(true);
	});

	it('returns the value fn returns', async () => {
		const { client } = makeMockClient();
		const result = await withTransaction(client, async () => 42);
		expect(result).toBe(42);
	});

	it('issues ROLLBACK and re-throws when fn throws', async () => {
		const { client, queries, isReleased } = makeMockClient();
		await expect(
			withTransaction(client, async (tx) => {
				await tx.query('DELETE FROM a');
				throw new Error('boom');
			})
		).rejects.toThrow('boom');
		expect(queries).toEqual(['BEGIN', 'DELETE FROM a', 'ROLLBACK']);
		expect(isReleased()).toBe(true);
	});

	it('issues ROLLBACK when an inner query throws', async () => {
		const { client, queries, isReleased } = makeMockClient();
		await expect(
			withTransaction(client, async (tx) => {
				await tx.query('THROW');
			})
		).rejects.toThrow('forced');
		expect(queries).toEqual(['BEGIN', 'THROW', 'ROLLBACK']);
		expect(isReleased()).toBe(true);
	});

	it('releases the connection even when ROLLBACK itself throws (best-effort)', async () => {
		const client = {
			pool: {
				async connect() {
					return {
						query: async (text) => {
							if (text === 'ROLLBACK') throw new Error('rollback failed');
							if (text === 'WORK') throw new Error('original failure');
							return { rows: [], rowCount: 0 };
						},
						release: () => {}
					};
				}
			}
		};
		// Original error is preserved despite ROLLBACK throwing.
		await expect(
			withTransaction(client, async (tx) => {
				await tx.query('WORK');
			})
		).rejects.toThrow('original failure');
	});

	describe('a connection that ends while a transaction has it', () => {
		it('is heard when it ends in the moment the pool hands it out', async () => {
			const { pool, unheard, loss } = makeRealPool({ onConnected: (c) => c.lose() });
			await expect(withTransaction({ pool }, async () => {})).rejects.toBe(loss);
			expect(unheard).toEqual([]);
			expect(pool.totalCount).toBe(0);
		});

		it('is heard between two statements, and the reason of the end is reported', async () => {
			const { pool, unheard, loss } = makeRealPool();
			await expect(
				withTransaction({ pool }, async (tx) => {
					await tx.query('DELETE FROM a');
					tx.lose();
					await tx.query('DELETE FROM b');
				})
			).rejects.toBe(loss);
			expect(unheard).toEqual([]);
			expect(pool.totalCount).toBe(0);
		});

		it('keeps the error of the statement when the connection ends during ROLLBACK', async () => {
			const { pool, unheard } = makeRealPool({
				answer: (text, connection) => {
					if (text === 'WORK') throw new Error('original failure');
					if (text === 'ROLLBACK') connection.lose();
				}
			});
			await expect(
				withTransaction({ pool }, (tx) => tx.query('WORK'))
			).rejects.toThrow('original failure');
			expect(unheard).toEqual([]);
			expect(pool.totalCount).toBe(0);
		});

		it('leaves the next transaction a working connection', async () => {
			let first = true;
			const { pool, unheard } = makeRealPool({
				onConnected: (c) => { if (first) c.lose(); first = false; }
			});
			await expect(withTransaction({ pool }, async () => 1)).rejects.toThrow('administrator');
			await expect(withTransaction({ pool }, async () => 2)).resolves.toBe(2);
			expect(unheard).toEqual([]);
			expect(pool.totalCount).toBe(1);
		});
	});

	it('closes a connection whose transaction may still be open', async () => {
		const { pool } = makeRealPool({
			answer: (text) => { if (text === 'COMMIT' || text === 'ROLLBACK') throw new Error('timeout'); }
		});
		await expect(withTransaction({ pool }, async () => {})).rejects.toThrow('timeout');
		expect(pool.totalCount).toBe(0);
	});

	it('leaves no listener of its own on the connections of the pool', async () => {
		const { pool } = makeRealPool();
		let connection;
		for (let i = 0; i < 3; i++) {
			await withTransaction({ pool }, async (tx) => { connection = tx; });
		}
		expect(pool.idleCount).toBe(1);
		// The one of the pool itself.
		expect(connection.listenerCount('error')).toBe(1);
	});

	it.each([
		['passes its arguments on and uses the connection', (pool) => ({
			async connect(...args) { const c = await pool.connect(...args); c.tag = 1; return c; }
		})],
		['is a Proxy that uses the connection', (pool) => new Proxy(pool, {
			get(target, key) {
				if (key !== 'connect') return Reflect.get(target, key);
				return async (...args) => { const c = await target.connect(...args); c.tag = 1; return c; };
			}
		})],
		['declares a callback and uses the connection', (pool) => Object.assign(Object.create(pool), {
			async connect(callback) { const c = await pool.connect(callback); c.tag = 1; return c; }
		})],
		['answers a callback and a promise', (pool) => ({
			async connect(callback) { const c = await pool.connect(); callback?.(undefined, c); return c; }
		})]
	])('gives every connection back to a pool whose wrapper %s', async (_, wrap) => {
		const { pool, loss, unheard } = makeRealPool();
		let connection;
		for (let i = 0; i < 3; i++) {
			await withTransaction({ pool: wrap(pool) }, async (tx) => { connection = tx; });
		}
		expect(pool.idleCount).toBe(1);
		expect(connection.listenerCount('error')).toBe(1);

		await expect(withTransaction({ pool: wrap(pool) }, async (tx) => {
			tx.lose();
			await tx.query('DELETE FROM a');
		})).rejects.toBe(loss);
		expect(unheard).toEqual([]);
		expect(pool.totalCount).toBe(0);
	});

	it('takes a connection that is given without a promise', async () => {
		const pool = { connect: () => ({ query: async () => ({ rows: [], rowCount: 0 }), release() {} }) };
		await expect(withTransaction({ pool }, async () => 1)).resolves.toBe(1);
	});

	it('rejects when the pool has no connection to give', async () => {
		const { pool } = makeRealPool();
		await pool.end();
		await expect(withTransaction({ pool }, async () => {})).rejects.toThrow('after calling end');
		const promiseOnly = { connect: async () => { throw new Error('refused'); } };
		await expect(withTransaction({ pool: promiseOnly }, async () => {})).rejects.toThrow('refused');
	});
});

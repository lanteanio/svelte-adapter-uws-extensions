/**
 * Postgres transaction helper for `pg.Pool`-wrapping clients.
 *
 * The default `pgClient.query(...)` delegates to `pool.query(...)`,
 * which checks out a fresh connection per call. Multi-statement
 * sequences ("DELETE FROM a; DELETE FROM b;") issued through that path
 * are NOT in the same transaction - they may even land on different
 * Postgres backends - so a crash between them leaves the table state
 * partially updated.
 *
 * `withTransaction(client, fn)` checks out a single connection,
 * issues BEGIN, runs `fn(tx)` where `tx` exposes a `query` method
 * pinned to the same connection, and finally COMMITs (or ROLLBACKs
 * + re-throws on error). The connection is released regardless; one
 * that ended, or whose transaction may still be open, is closed by the
 * pool instead of being handed out again.
 *
 * @module svelte-adapter-uws-extensions/shared/pg-tx
 */

/**
 * @typedef {Object} PgTxClient
 * @property {(text: string, values?: any[]) => Promise<import('pg').QueryResult>} query
 */

/**
 * Take a connection out of `pool` with `onError` listening from the start.
 *
 * pg-pool stops listening when it hands a connection out, and an `error`
 * event without a listener ends the process. The callback runs before any
 * other event can; a promise would resolve too late.
 *
 * @param {import('pg').Pool} pool
 * @param {(err: Error) => void} onError
 * @returns {Promise<import('pg').PoolClient>}
 */
function checkOut(pool, onError) {
	return new Promise((resolve, reject) => {
		const take = (pgClient) => {
			if (typeof pgClient.on === 'function') pgClient.on('error', onError);
			resolve(pgClient);
		};
		const pending = /** @type {any} */ (pool.connect((err, pgClient) => {
			if (err) reject(err);
			else take(pgClient);
		}));
		// A pool stand-in may know only the promise form.
		pending?.then((pgClient) => { if (pgClient) take(pgClient); }, reject);
	});
}

/**
 * Run `fn(tx)` inside a Postgres transaction on a single pooled
 * connection. The transaction is committed when `fn` resolves and
 * rolled back if `fn` throws (the original error is re-thrown). If the
 * connection ends in between, the promise rejects with what ended it.
 *
 * @template T
 * @param {import('../postgres/index.js').PgClient} client
 * @param {(tx: PgTxClient) => Promise<T>} fn
 * @returns {Promise<T>}
 */
export async function withTransaction(client, fn) {
	/** @type {Error | undefined} What ended the connection. */
	let lost;
	const onError = (err) => { lost ??= err; };
	const pgClient = await checkOut(client.pool, onError);
	let settled = false;
	try {
		await pgClient.query('BEGIN');
		const result = await fn(pgClient);
		await pgClient.query('COMMIT');
		settled = true;
		return result;
	} catch (err) {
		// After a loss pg only says that the client is not queryable.
		const reason = lost ?? err;
		try {
			await pgClient.query('ROLLBACK');
			settled = true;
		} catch { /* best-effort */ }
		throw reason;
	} finally {
		if (typeof pgClient.removeListener === 'function') pgClient.removeListener('error', onError);
		pgClient.release(lost ?? !settled);
	}
}

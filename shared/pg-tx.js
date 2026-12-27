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
 * Whether `pool.connect` is the method of pg-pool and not one of a wrapper.
 *
 * pg-pool returns no promise when it gets a callback, so a wrapper that waits
 * for the connection itself would fail and never give it back.
 */
function connectsLikePgPool(pool) {
	let owner = pool;
	while (owner && !Object.hasOwn(owner, 'newClient')) owner = Object.getPrototypeOf(owner);
	return !!owner && pool.connect === owner.connect;
}

/**
 * Take a connection out of `pool` with `onError` listening from the start.
 *
 * pg-pool stops listening when it hands a connection out, and an `error`
 * event without a listener ends the process. The callback runs before any
 * other event can; a promise resolves a moment later.
 *
 * @param {import('pg').Pool} pool
 * @param {(err: Error) => void} onError
 * @returns {Promise<import('pg').PoolClient>}
 */
async function checkOut(pool, onError) {
	const listen = (pgClient) => {
		if (typeof pgClient.removeListener === 'function') pgClient.on('error', onError);
		return pgClient;
	};
	if (!connectsLikePgPool(pool)) return listen(await pool.connect());
	return new Promise((resolve, reject) => {
		pool.connect((err, pgClient) => {
			if (err) reject(err);
			else resolve(listen(pgClient));
		});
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

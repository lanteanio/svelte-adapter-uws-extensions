import { withTransaction } from '../shared/pg-tx.js';
import { clearTimer, setTimer } from '../shared/runtime.js';

const OPERATION_MS = 10000;
const QUERY_MS = 5000;

// Keep a caller's stronger remote_apply setting. Every successful write waits for
// durable WAL even when the pool normally uses asynchronous commits.
// Ensure a pool configured to receive only errors still sees an interrupted wait.
const confirmWrites = `SELECT
	set_config('synchronous_commit', CASE current_setting('synchronous_commit') WHEN 'remote_apply' THEN 'remote_apply' ELSE 'on' END, true),
	set_config('client_min_messages', CASE current_setting('client_min_messages') WHEN 'error' THEN 'warning' ELSE current_setting('client_min_messages') END, true)`;

async function confirmSynchronousCommit(connection, config, label) {
	let interrupted = false;
	const onNotice = notice => {
		// PostgreSQL has already committed locally when this wait is interrupted.
		// It can emit a warning and finish COMMIT without a standby acknowledgement.
		if (notice?.routine === 'SyncRepWaitForLSN') interrupted = true;
	};
	connection.on?.('notice', onNotice);
	try {
		const result = await connection.query(config);
		if (interrupted) throw new Error(label + ': synchronous commit was not confirmed');
		return result;
	} finally {
		connection.removeListener?.('notice', onNotice);
	}
}

/** Bounded erasure-store work; an expired caller never starts another write. */
export async function erasureTransaction(client, ready, operation, options = {}) {
	const controller = new AbortController();
	const reason = new Error('postgres erasure store: operation deadline exceeded');
	let timer;
	const expired = new Promise((_, reject) => {
		timer = setTimer(() => { controller.abort(reason); reject(reason); }, OPERATION_MS);
	});
	const check = () => { if (controller.signal.aborted) throw reason; };
	const bounded = {
		async connect() {
			check();
			const connection = typeof client.connect === 'function'
				? await client.connect(options.background ? undefined : { signal: controller.signal }) : await client.pool.connect();
			try { check(); } catch (error) { connection.release(); throw error; }
			return {
				query(input, values) {
					const text = typeof input === 'string' ? input : input.text;
					try { if (!/^ROLLBACK\b/.test(text)) check(); }
					catch (error) {
						// COMMIT has not been sent. Keep the actual-work promise
						// pending until the open transaction has been rolled back.
						if (/^COMMIT\b/.test(text)) return connection.query({ text: 'ROLLBACK', query_timeout: QUERY_MS }).then(() => { throw error; }, () => { throw error; });
						throw error;
					}
					const config = typeof input === 'string' ? { text, values } : { ...input, values: input.values ?? values };
					if (/^BEGIN\b/.test(text)) config.text += "; SET LOCAL statement_timeout = '5s'; SET LOCAL lock_timeout = '5s'";
					config.query_timeout = Math.min(config.query_timeout > 0 ? config.query_timeout : QUERY_MS, QUERY_MS);
					if (options.synchronousCommit && /^COMMIT\b/.test(text)) return confirmSynchronousCommit(connection, config, options.synchronousCommit);
					return connection.query(config);
				},
				on: (...args) => connection.on?.(...args),
				removeListener: (...args) => connection.removeListener?.(...args),
				release: error => connection.release(error)
			};
		}
	};
	const work = (async () => {
		await ready();
		check();
		const result = await withTransaction(bounded, async tx => {
			if (options.synchronousCommit) await tx.query(confirmWrites);
			const result = await operation(tx);
			check();
			return result;
		}, { isolation: 'read committed' });
		// Only a confirmed COMMIT can announce durable side effects. Caller
		// timeout does not discard a later, successfully confirmed commit.
		try { options.committed?.(result); } catch { /* diagnostics do not refuse committed work */ }
		return result;
	})().finally(() => options.released?.());
	try { return await Promise.race([work, expired]); }
	finally { clearTimer(timer); }
}

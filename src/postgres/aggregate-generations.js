import { MAX_SEQUENCE, DEFAULT_MAX_TOPICS, checkNamespace, checkTopic, issuedSequence, storeError } from '../shared/aggregate-generation.js';
import { defineOptions, option } from '../shared/options.js';
import { assertSafeTableName } from '../shared/pg-migrate.js';
import { createStoreSchema } from './migrations.js';
import { erasureTransaction } from './_erasure-transaction.js';

const validateOptions = defineOptions({
	factory: 'createAggregateGenerationStore',
	label: 'postgres aggregate generations',
	types: 'PgAggregateGenerationStoreOptions in postgres/aggregate-generations.d.ts'
}, {
	namespace: option.known, maxTopics: option.positiveInteger, table: option.known, autoMigrate: option.boolean
});

// Keep a caller's stronger remote_apply setting. Every successful write waits for
// durable WAL even when the pool normally uses asynchronous commits.
// Ensure a pool configured to receive only errors still sees an interrupted wait.
const confirmWrites = `SELECT
	set_config('synchronous_commit', CASE current_setting('synchronous_commit') WHEN 'remote_apply' THEN 'remote_apply' ELSE 'on' END, true),
	set_config('client_min_messages', CASE current_setting('client_min_messages') WHEN 'error' THEN 'warning' ELSE current_setting('client_min_messages') END, true)`;

/** Create the PostgreSQL implementation of the svelte-realtime AggregateGenerationStore. */
export function createAggregateGenerationStore(client, options) {
	options = validateOptions(options ?? {});
	const namespace = checkNamespace(options.namespace);
	const tableName = options.table ?? 'svti_aggregate_generations';
	if (typeof tableName !== 'string') throw new TypeError('postgres aggregate generations: table must be a string');
	assertSafeTableName(tableName, 'postgres aggregate generations');
	const table = tableName.toLowerCase();
	const marks = table + '_marks';
	const maxTopics = options.maxTopics ?? DEFAULT_MAX_TOPICS;
	const schema = createStoreSchema(client, 'aggregate-generations', table, options.autoMigrate !== false);
	const token = sequence => Object.freeze({ namespace, sequence });
	const write = operation => erasureTransaction(client, schema.ensure, async tx => {
		await tx.query(confirmWrites);
		return operation(tx);
	}, { synchronousCommit: true });

	return {
		namespace,
		ready: schema.ready,
		status: schema.status,
		recheck: schema.recheck,

		async issueErasure() {
			return write(async tx => {
				const { rows } = await tx.query(`INSERT INTO ${table} AS n (namespace, issued, topic_count) VALUES ($1, 1, 0)
					ON CONFLICT (namespace) DO UPDATE SET issued = n.issued + 1 WHERE n.issued < $2::numeric
					RETURNING issued::text`, [namespace, MAX_SEQUENCE]);
				if (!rows.length) throw storeError('EXHAUSTED', 'the erasure sequence reached 2^128-1');
				return token(rows[0].issued);
			});
		},

		async readGeneration(topic) {
			checkTopic(topic);
			await schema.ensure();
			const { rows: [row] } = await client.query({
				text: `SELECT pg_is_in_recovery() AS standby,
					(SELECT mark::text FROM ${marks} WHERE namespace = $1 AND topic = $2) AS mark`,
				values: [namespace, Buffer.from(topic, 'utf16le')], query_timeout: 5000
			}, undefined, { signal: AbortSignal.timeout(10000) });
			if (row.standby) throw new Error('postgres aggregate generations: readGeneration requires a primary connection');
			return token(row.mark ?? '0');
		},

		async advanceGeneration(topic, erasure) {
			checkTopic(topic);
			const sequence = issuedSequence(namespace, erasure);
			// UTF-16LE preserves every JS code unit including NUL and lone surrogates.
			// Its 2048-byte maximum fits the composite B-tree key with the namespace.
			const key = Buffer.from(topic, 'utf16le');
			return write(async tx => {
				// Issuance, the capacity check and every new mark use this same
				// namespace row. READ COMMITTED gives each lock holder its predecessor's
				// committed counter and topic count, including at the first issuance.
				const { rows: [authority] } = await tx.query(`SELECT issued::text, topic_count::text FROM ${table} WHERE namespace = $1 FOR UPDATE`, [namespace]);
				if (!authority || BigInt(sequence) > BigInt(authority.issued)) {
					throw storeError('UNISSUED', 'the erasure sequence was not issued in this namespace');
				}
				const { rows: [existing] } = await tx.query(`SELECT mark::text FROM ${marks} WHERE namespace = $1 AND topic = $2`, [namespace, key]);
				if (existing) {
					if (BigInt(existing.mark) >= BigInt(sequence)) return token(existing.mark);
					await tx.query(`UPDATE ${marks} SET mark = $3 WHERE namespace = $1 AND topic = $2`, [namespace, key, sequence]);
				} else {
					if (BigInt(authority.topic_count) >= BigInt(maxTopics)) throw storeError('CAPACITY', 'the namespace holds its maximum number of topics');
					await tx.query(`INSERT INTO ${marks} (namespace, topic, mark) VALUES ($1, $2, $3)`, [namespace, key, sequence]);
					await tx.query(`UPDATE ${table} SET topic_count = topic_count + 1 WHERE namespace = $1`, [namespace]);
				}
				return token(sequence);
			});
		}
	};
}

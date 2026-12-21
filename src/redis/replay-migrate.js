/**
 * One-time migration of a topic's replay buffer from the default sorted-set
 * storage to the stream storage.
 *
 * Both backends share the per-topic `replay:seq:{topic}` and
 * `replay:epoch:{topic}` counter keys (identical key names and semantics), so a
 * migration only has to copy the message BUFFER - it never touches the seq high
 * water or the epoch generation, and resume-by-seq / resume-by-epoch keep
 * working across the switch automatically. The source buffer
 * (`replay:buf:{topic}`, a sorted set) and the target buffer
 * (`replay:streambuf:{topic}`, a stream) use different key prefixes, so the
 * migration is non-destructive by construction: it writes the stream and leaves
 * the sorted set in place for the operator to delete after verifying.
 *
 * Opt-in (the on-the-wire entry IDs change shape from a sorted-set score to a
 * `<seq>-0` stream ID), discrete-command (no Lua, so it is cluster-portable),
 * and idempotent at TOPIC granularity (a re-run skips an already-migrated topic
 * unless `force` is set). The stream is written in the current entry format
 * (`event` + `data`, no per-entry topic field), so a migrated buffer is already
 * in the compact layout.
 *
 * @module svelte-adapter-uws-extensions/redis/replay-migrate
 */

import { keepClientCommandDataOutOfErrors } from '../shared/command-errors.js';
import { REPLAY_PAGE, eachReplayTopic } from './_replay-maintenance.js';
import { firstCommandError } from '../shared/cluster.js';
import { createInputDropReporter } from '../shared/input-drops.js';
import { EXTENSIONS_ERROR_IDS } from '../error-registry.js';
import { defineOptions, describeValue, option } from '../shared/options.js';

// The sorted-set per-topic buffer key shape: `replay:buf:{<topic>}`. The braces
// are LITERAL Redis hash-tag characters wrapping the topic (so all of a topic's
// keys co-locate on one slot), not a glob group. The discovery SCAN globs the
// topic with `*` inside the literal braces; the stream backend's buffer is
// `replay:streambuf:{<topic>}`, a distinct prefix, so the glob never matches it.
const SRC_BUF_PREFIX = 'replay:buf:{';

function srcBufKey(client, topic) {
	return client.key('replay:buf:{' + topic + '}');
}

function dstBufKey(client, topic) {
	return client.key('replay:streambuf:{' + topic + '}');
}

const validateOptions = defineOptions({
	factory: 'migrateReplayToStream',
	label: 'migrateReplayToStream',
	types: 'MigrateReplayOptions in redis/replay.d.ts'
}, {
	topics: option.known,
	size: option.known,
	force: option.known,
	dryRun: option.known
});

/**
 * Migrate one or more topics' replay buffers from the sorted-set backend to the
 * stream backend.
 *
 * @param {import('./index.js').RedisClient} client
 * @param {object} [options]
 * @param {string[]} [options.topics] - Migrate exactly these topics. Omitted ->
 *   discover every sorted-set buffer via a cluster-aware SCAN and migrate all.
 * @param {number} [options.size=1000] - The `MAXLEN ~` cap applied to the target
 *   stream. Match the `size` the deployment passes to `createReplay`.
 * @param {boolean} [options.force=false] - When the target stream already has
 *   entries: `false` skips the topic (`reason: 'target-exists'`); `true` UNLINKs
 *   the target first and re-migrates (recovery from a crashed run).
 * @param {boolean} [options.dryRun=false] - Compute and report the plan without
 *   writing anything.
 * @returns {Promise<{ migrated: Array<{ topic: string, entries: number, highWaterSeq: number }>, skipped: Array<{ topic: string, reason: string, error?: string }> }>}
 *   `migrated[].entries` is the number of source entries written to the stream
 *   (before any `MAXLEN ~` trim); `highWaterSeq` is the largest seq migrated (0
 *   for an empty source).
 */
export async function migrateReplayToStream(client, options = {}) {
	keepClientCommandDataOutOfErrors(client);
	if (!client || typeof client !== 'object' || !client.redis || typeof client.key !== 'function') {
		throw new Error('migrateReplayToStream: a redis client (from createRedisClient) is required');
	}
	options = validateOptions(options);
	const { topics, size = 1000, force = false, dryRun = false } = options;
	if (topics !== undefined &&
		(!Array.isArray(topics) || topics.some((t) => typeof t !== 'string' || t.length === 0))) {
		throw new Error('migrateReplayToStream: topics must be an array of non-empty strings');
	}
	if (typeof size !== 'number' || !Number.isInteger(size) || size < 1) {
		throw new Error(`migrateReplayToStream: size must be a positive integer, got ${describeValue(size)}`);
	}
	if (typeof force !== 'boolean') {
		throw new Error(`migrateReplayToStream: force must be a boolean, got ${describeValue(force)}`);
	}
	if (typeof dryRun !== 'boolean') {
		throw new Error(`migrateReplayToStream: dryRun must be a boolean, got ${describeValue(dryRun)}`);
	}

	const redis = client.redis;
	const inputDropped = createInputDropReporter(undefined, 'replay', EXTENSIONS_ERROR_IDS.REDIS_REPLAY_INPUT_DROPPED);
	const migrated = [];
	const skipped = [];

	// Producers must be paused. Rank pages preserve equal-score source order,
	// including corrupt or duplicated sequence values in historical buffers.
	async function readSource(source, count, onPage, report) {
		let entries = 0, highWaterSeq = 0, trimFloor = 0;
		for (let start = 0; start < count; start += REPLAY_PAGE) {
			const members = await redis.zrange(source, start, Math.min(start + REPLAY_PAGE, count) - 1);
			if (members.length !== Math.min(REPLAY_PAGE, count - start)) throw new Error('replay migration source changed during scan');
			const page = [];
			for (let index = 0; index < members.length; index++) {
				let value;
				try { value = JSON.parse(members[index]); } catch { /* reported below */ }
				if (!value || !Number.isInteger(value.seq) || value.seq < 1 || typeof value.event !== 'string') {
					if (report) inputDropped('corrupt_entry', 'migration');
					continue;
				}
				if (value.seq <= highWaterSeq) {
					if (report) inputDropped('non_monotonic', 'migration');
					continue;
				}
				entries++;
				highWaterSeq = value.seq;
				if (start + index === count - size - 1) trimFloor = value.seq;
				if (onPage) page.push(value);
			}
			if (page.length) await onPage(page);
		}
		return { entries, highWaterSeq, trimFloor };
	}

	async function convert(topic) {
		try {
			const source = srcBufKey(client, topic), target = dstBufKey(client, topic);
			const existing = await redis.xlen(target);
			if (existing > 0 && !force) { skipped.push({ topic, reason: 'target-exists' }); return; }
			const count = await redis.zcard(source);
			const floorKey = client.key('replay:vacant:{' + topic + '}');
			const state = dryRun ? null : await redis.get(floorKey);
			const oldFloor = state?.startsWith('f:') ? Number(state.slice(2)) : null;
			// A forced replacement and exact MAXLEN trims may discard history.
			// Establish the caller-numbered floor before either can write. A
			// bounded second pass avoids retaining the topic's payloads in RAM.
			let summary;
			if (oldFloor !== null) {
				summary = await readSource(source, count, null, true);
				const removed = summary.entries === count ? summary.trimFloor : Number(await redis.get(client.key('replay:seq:{' + topic + '}')));
				if (removed > oldFloor) await redis.set(floorKey, 'f:' + removed, 'XX', 'KEEPTTL');
			}
			if (existing > 0 && !dryRun) await redis.unlink(target);
			// Set with the first page, so a copy that fails or outlives its
			// topic does not leave a stream that never expires.
			let remaining = dryRun ? -1 : await redis.pttl(client.key('replay:seq:{' + topic + '}'));
			const write = async page => {
				const pipeline = redis.pipeline();
				for (const entry of page) pipeline.xadd(target, 'MAXLEN', oldFloor === null ? '~' : '=', size, entry.seq + '-0',
					'event', entry.event, 'data', JSON.stringify(entry.data ?? null));
				const results = await pipeline.exec();
				if (!results || results.length !== page.length) throw new Error('missing replay migration pipeline replies');
				const error = firstCommandError(results);
				if (error) throw error;
				if (results.some((reply, index) => reply?.[1] !== page[index].seq + '-0')) throw new Error('incomplete replay migration pipeline');
				if (remaining > 0) {
					await redis.pexpire(target, remaining);
					remaining = -1;
				}
			};
			const { entries, highWaterSeq } = await readSource(source, count, dryRun ? null : write, !summary);
			migrated.push({ topic, entries, highWaterSeq });
		} catch (error) {
			skipped.push({ topic, reason: 'error', error: String(error?.message ?? error) });
		}
	}
	if (topics) {
		for (const topic of topics) await convert(topic);
	} else {
		// SCAN may repeat a key during a dictionary resize. A forced
		// migration must not rebuild the same target a second time.
		const seen = new Set();
		await eachReplayTopic(client, SRC_BUF_PREFIX, async topic => {
			if (seen.has(topic)) return;
			seen.add(topic);
			await convert(topic);
		});
	}
	return { migrated, skipped };
}

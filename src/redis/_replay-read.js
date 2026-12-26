import { CALLER_FLOOR } from './_replay-sequence.js';
import { evalCachedName } from '../shared/eval-cached.js';
import { execMultiSlot, firstCommandError } from '../shared/cluster.js';
import { withBreaker } from '../shared/breaker.js';
import { EPOCH_SCRIPT, FRESH_EPOCH, VACANT_EPOCH, VACANT_TTL_SECONDS } from './_replay-topics.js';

// A presented generation, current counter and retained entries share one
// Redis script. Both buffers co-locate the keys on the topic's cluster slot.
function readScript(stream) {
	return `
-- ${stream ? 'REPLAY_STREAM_READ_V1' : 'REPLAY_READ_V1'}
${FRESH_EPOCH}
${VACANT_EPOCH}
${CALLER_FLOOR}
local live = redis.call('exists', KEYS[1]) == 1
local seq = '0'
local current
local dropped = false
if live then
  seq = redis.call('get', KEYS[1]) or '0'
  current = redis.call('get', KEYS[3]) or '0'
else
  local kept, mode
  current, kept, mode = vacantEpoch(KEYS[3], KEYS[4], ARGV[3], tonumber(ARGV[4]), ARGV[5] == '1')
  current = current or ''
  seq = kept or '0'
  dropped = mode == 'f'
end
local floor = live and callerFloor(redis.call('get', KEYS[4])) or ''
-- A caller-numbered topic without events has lost everything up to its number.
if dropped or (floor ~= '' and redis.call('exists', KEYS[2]) == 0) then floor = seq end
if (floor == '' or ARGV[6] ~= '1') and ARGV[2] ~= '' and ARGV[2] ~= current then
  return {seq, current, 1, floor, {}}
end
if not live then return {seq, current, 0, floor, {}} end
if ARGV[7] == '1' then
  return {seq, current, 0, floor, ${stream
	? "redis.call('xrange', KEYS[2], '(' .. ARGV[1] .. '-0', '+', 'COUNT', 1)"
	: "redis.call('zrangebyscore', KEYS[2], '(' .. ARGV[1], '+inf', 'LIMIT', 0, 1)"}}
end
return {seq, current, 0, floor, ${stream
	? "redis.call('xrange', KEYS[2], '(' .. ARGV[1] .. '-0', '+')"
	: "redis.call('zrangebyscore', KEYS[2], '(' .. ARGV[1], '+inf')"}}
`;
}

export function createReplayReads({ redis, topics, epochCache, ttl, b, bufKey, outdated, stream = false }) {
	const { keys } = topics;
	const vacantTtl = ttl || VACANT_TTL_SECONDS;
	const READ_SCRIPT = readScript(stream);
	// The first read in each interval updates LRU use in the same round trip.
	// execMultiSlot follows native per-command ASK/MOVED replies during resharding.
	async function readStamped(topic, method, ...args) {
		if (!topics.readStampDue(topic)) return redis[method](...args);
		const replies = await execMultiSlot(redis, [
			[method, ...args], [topics.touchCommand(), 2, keys.seq(topic), keys.used(topic)]
		]);
		const [error, value] = replies[0];
		if (error) throw error;
		return value;
	}
	// The number of a dropped topic is in its record. A topic that returned
	// between the two reads has its counter again.
	async function currentSeq(topic) {
		const seq = await readStamped(topic, 'get', keys.seq(topic));
		if (seq !== null) return parseInt(seq, 10);
		const state = await redis.get(keys.vacant(topic));
		const kept = /^d:\d+:(\d+)f?(?:o\d+)?e?$/.exec(state ?? '');
		if (kept) return parseInt(kept[1], 10);
		return state === 'c' || state?.startsWith('c:') || state?.startsWith('f:') ? parseInt(await redis.get(keys.seq(topic)) ?? '0', 10) : 0;
	}
	// A topic's current generation (EPOCH_SCRIPT): its seq space's epoch, or
	// its vacant token while it has none, drawn and kept when `create` is set.
	// Without `create` a topic with no token answers null and gets no key: the
	// resume hook asks about topics a client names. An old client that presents
	// no epoch SKIPS the comparison entirely (an unconditional match).
	function epochCommand(topic, create) {
		return [evalCachedName(redis, EPOCH_SCRIPT), 3, keys.seq(topic), keys.epoch(topic), keys.vacant(topic), topics.drawEpoch(), vacantTtl, create ? '1' : '0'];
	}
	/** @param {string} raw */
	function parseEpoch(topic, raw) {
		if (raw === '' || raw === null || raw === undefined) return null;
		const epoch = parseInt(raw, 10);
		epochCache.set(topic, epoch);
		return epoch;
	}

	async function currentEpoch(topic) {
		const [name, ...args] = epochCommand(topic, true);
		return parseEpoch(topic, await withBreaker(b, () => redis[name](...args))) ?? 0;
	}

	// Batched read for the resume hook: one pipeline round trip on standalone,
	// per-node fan-out on Cluster (each command is single-slot; the batch may
	// cross slots, which execMultiSlot handles). A topic with no generation to
	// compare reads as -1, which no presented epoch matches.
	async function currentEpochs(names) {
		const commands = names.map((t) => epochCommand(t, false));
		const res = await withBreaker(b, async () => {
			const results = await execMultiSlot(redis, commands);
			const error = firstCommandError(results);
			if (error) throw error;
			return results;
		});
		const out = new Map();
		for (let i = 0; i < names.length; i++) {
			const [err, val] = res[i];
			if (err) throw err;
			out.set(names[i], parseEpoch(names[i], val) ?? -1);
		}
		return out;
	}

	/**
	 * One epoch-aware read (READ_SCRIPT), with the topic's use stamp in the same
	 * round trip when due. `create` is false for a read a client names.
	 * `lost`: an event is missing in it that no number tells.
	 * @returns {Promise<{ lost: boolean, seq: number, epoch: number | null, stale: boolean, floor: number | null, raw: any[] }>}
	 */
	async function readGeneration(topic, sinceSeq, epoch, create, callerCursor = false, firstOnly = false) {
		const presented = epoch === undefined || epoch === null ? '' : Number.isInteger(epoch) ? String(epoch) : 'invalid';
		const name = evalCachedName(redis, READ_SCRIPT);
		const args = [4, keys.seq(topic), bufKey(topic), keys.epoch(topic), keys.vacant(topic),
			Number.isSafeInteger(sinceSeq) ? sinceSeq : Number.MAX_SAFE_INTEGER, presented, topics.drawEpoch(), vacantTtl, create ? '1' : '0', callerCursor ? '1' : '0', firstOnly ? '1' : '0'];
		const before = outdated(topic);
		const reply = await readStamped(topic, name, ...args);
		return { lost: before || outdated(topic), seq: parseInt(reply[0], 10) || 0, epoch: parseEpoch(topic, reply[1]), stale: Number(reply[2]) === 1, floor: reply[3] === '' ? null : Number(reply[3]), raw: reply[4] };
	}

	return { currentEpoch, currentEpochs, currentSeq, readGeneration, readStamped };
}

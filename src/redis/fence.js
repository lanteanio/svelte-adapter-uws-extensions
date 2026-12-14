/**
 * Redis-backed fence provider for the Postgres task runner.
 *
 * Plugs into `createTaskRunner({ fence })` to add a second source of
 * truth for "is this attempt's fence still alive." The Postgres row
 * remains the canonical record of task state; this provider stores a
 * mirror of the fence value in Redis under a short TTL, refreshed by
 * heartbeat. Two layers of fence-loss detection then run on every tick:
 * the runner's Postgres conditional UPDATE plus this provider's Redis
 * value-equality check. Either reporting "lost" aborts the handler.
 *
 * The primary value is force-takeover detection. If an operator manually
 * deletes the fence key in Redis (or another instance forces it via
 * `release`), the heartbeat sees the divergence and bails immediately,
 * even if the Postgres row's fence_expires_at would still pass.
 *
 * @module svelte-adapter-uws-extensions/redis/fence
 */

import { keepClientCommandDataOutOfErrors } from '../shared/command-errors.js';
import { evalCached } from '../shared/eval-cached.js';
import { defineOptions, option } from '../shared/options.js';

/**
 * Lua: set the fence key with TTL only if the caller's generation is strictly
 * newer than any stored generation (or idempotently matches the same
 * generation and fence value). Legacy plain-string values without a generation
 * tag are treated as untagged and overwritten cleanly during rolling upgrades.
 *
 * KEYS[1] = fence key
 * ARGV[1] = fence value
 * ARGV[2] = TTL in seconds
 * ARGV[3] = generation (positive integer string)
 *
 * Returns 1 if acquired, 0 if rejected by a newer or conflicting generation.
 */
const ACQUIRE_SCRIPT = `
local prefix = '__fence_v1__:'
local v = redis.call('GET', KEYS[1])
local encoded = prefix .. ARGV[3] .. ':' .. ARGV[1]
if not v then
  redis.call('SET', KEYS[1], encoded, 'EX', ARGV[2])
  return 1
end
local curGen = nil
local curFence = v
if string.sub(v, 1, #prefix) == prefix then
  local rest = string.sub(v, #prefix + 1)
  local sep = string.find(rest, ':', 1, true)
  if sep then
    local genStr = string.sub(rest, 1, sep - 1)
    if string.match(genStr, '^[1-9]%d*$') then
      local g = tonumber(genStr)
      if g and g <= 9007199254740991 then
        curGen = g
        curFence = string.sub(rest, sep + 1)
      end
    end
  end
end
if curGen == nil then
  redis.call('SET', KEYS[1], encoded, 'EX', ARGV[2])
  return 1
end
local newGen = tonumber(ARGV[3])
if newGen > curGen or (newGen == curGen and curFence == ARGV[1]) then
  redis.call('SET', KEYS[1], encoded, 'EX', ARGV[2])
  return 1
end
return 0
`;

/**
 * Lua: refresh the fence's TTL only if our value still owns the key.
 * Dual-reads both generation-tagged and legacy plain-string values.
 *
 * KEYS[1] = fence key
 * ARGV[1] = expected fence value
 * ARGV[2] = new TTL in milliseconds
 *
 * Returns 1 if still owned (TTL refreshed), 0 if not (key absent or
 * holds a different fence).
 */
const HEARTBEAT_SCRIPT = `
local prefix = '__fence_v1__:'
local v = redis.call('GET', KEYS[1])
if not v then return 0 end
local curFence = v
if string.sub(v, 1, #prefix) == prefix then
  local rest = string.sub(v, #prefix + 1)
  local sep = string.find(rest, ':', 1, true)
  if sep then
    local genStr = string.sub(rest, 1, sep - 1)
    if string.match(genStr, '^[1-9]%d*$') then
      local g = tonumber(genStr)
      if g and g <= 9007199254740991 then
        curFence = string.sub(rest, sep + 1)
      end
    end
  end
end
if curFence == ARGV[1] then
  redis.call('PEXPIRE', KEYS[1], ARGV[2])
  return 1
end
return 0
`;

/**
 * Lua: delete the fence key only if our value still owns it.
 * Dual-reads both generation-tagged and legacy plain-string values.
 *
 * KEYS[1] = fence key
 * ARGV[1] = expected fence value
 *
 * Returns 1 if released, 0 if not (key absent or holds a different
 * fence).
 */
const RELEASE_SCRIPT = `
local prefix = '__fence_v1__:'
local v = redis.call('GET', KEYS[1])
if not v then return 0 end
local curFence = v
if string.sub(v, 1, #prefix) == prefix then
  local rest = string.sub(v, #prefix + 1)
  local sep = string.find(rest, ':', 1, true)
  if sep then
    local genStr = string.sub(rest, 1, sep - 1)
    if string.match(genStr, '^[1-9]%d*$') then
      local g = tonumber(genStr)
      if g and g <= 9007199254740991 then
        curFence = string.sub(rest, sep + 1)
      end
    end
  end
end
if curFence == ARGV[1] then
  redis.call('DEL', KEYS[1])
  return 1
end
return 0
`;

/**
 * @typedef {Object} RedisFenceOptions
 * @property {string} [keyPrefix='fence:'] - Prefix prepended (after the client keyPrefix) to every fence key.
 */

/**
 * @typedef {Object} RedisFenceProvider
 * @property {(taskId: string, fence: string, ttlSec: number, generation?: number) => Promise<boolean>} acquire
 * @property {(taskId: string, fence: string, ttlSec: number) => Promise<boolean>} heartbeat
 * @property {(taskId: string, fence: string) => Promise<void>} release
 */

const validateOptions = defineOptions({
	factory: 'createRedisFence',
	label: 'redis fence',
	types: 'RedisFenceOptions in redis/fence.d.ts'
}, {
	keyPrefix: option.known
});

/**
 * Create a Redis fence provider. Pass the returned object as the
 * `fence` option of `createTaskRunner`.
 *
 * @param {import('./index.js').RedisClient} client
 * @param {RedisFenceOptions} [options]
 * @returns {RedisFenceProvider}
 */
export function createRedisFence(client, options = {}) {
	keepClientCommandDataOutOfErrors(client);
	options = validateOptions(options);
	if (options.keyPrefix !== undefined && typeof options.keyPrefix !== 'string') {
		throw new Error('redis fence: keyPrefix must be a string');
	}
	const keyPrefix = options.keyPrefix !== undefined ? options.keyPrefix : 'fence:';
	const redis = client.redis;

	function fullKey(taskId) {
		if (typeof taskId !== 'string' || taskId.length === 0) {
			throw new Error('redis fence: taskId must be a non-empty string');
		}
		return client.key(keyPrefix + taskId);
	}

	function validateFence(fence) {
		if (typeof fence !== 'string' || fence.length === 0) {
			throw new Error('redis fence: fence must be a non-empty string');
		}
		if (fence.startsWith('__fence_v1__:')) {
			throw new Error('redis fence: fence must not start with reserved prefix "__fence_v1__:"');
		}
	}

	function validateTtl(ttlSec) {
		if (!Number.isInteger(ttlSec) || ttlSec < 1) {
			throw new Error('redis fence: ttlSec must be a positive integer');
		}
	}

	return {
		// When `generation` is provided (from Postgres `fence_seq`), acquire()
		// runs ACQUIRE_SCRIPT to reject writes whose generation is lower than
		// (or equal with a different fence to) the stored generation, stopping a
		// stalled worker from clobbering a live successor's mirror key. Without
		// `generation`, acquire() retains 3-arg plain-string SET semantics so
		// direct callers and rolling deployments remain compatible.
		async acquire(taskId, fence, ttlSec, generation) {
			const key = fullKey(taskId);
			validateFence(fence);
			validateTtl(ttlSec);
			if (generation === undefined) {
				await redis.set(key, fence, 'EX', ttlSec);
				return true;
			}
			if (!Number.isSafeInteger(generation) || generation < 1) {
				throw new Error('redis fence: generation must be a positive safe integer');
			}
			const r = await evalCached(redis, ACQUIRE_SCRIPT, 1, key, fence, ttlSec, generation);
			return Number(r) === 1;
		},

		async heartbeat(taskId, fence, ttlSec) {
			const key = fullKey(taskId);
			validateFence(fence);
			validateTtl(ttlSec);
			const r = await evalCached(redis, HEARTBEAT_SCRIPT, 1, key, fence, ttlSec * 1000);
			return Number(r) === 1;
		},

		async release(taskId, fence) {
			const key = fullKey(taskId);
			validateFence(fence);
			await evalCached(redis, RELEASE_SCRIPT, 1, key, fence);
		}
	};
}

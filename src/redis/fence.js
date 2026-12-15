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

// A plain fence can be any nonempty string, including a complete textual
// generation tag. ED A0 80 encodes a surrogate, which cannot occur in the
// UTF-8 bytes sent by a string client. Only the script writes that marker.
const READ_FENCE = `
local marker = string.char(237, 160, 128)
local curFence = redis.call('GET', KEYS[1])
local curGen
if curFence then
  local gen, owner = string.match(curFence, '^' .. marker .. '([1-9]%d*):(.+)$')
  if gen then
    curGen = tonumber(gen)
    curFence = owner
  end
end
`;

// Accept a newer generation or an idempotent retry by its current owner.
const ACQUIRE_SCRIPT = `${READ_FENCE}
local generation = tonumber(ARGV[3])
if curGen and (generation < curGen or (generation == curGen and curFence ~= ARGV[1])) then
  return 0
end
redis.call('SET', KEYS[1], marker .. ARGV[3] .. ':' .. ARGV[1], 'EX', ARGV[2])
return 1
`;

const HEARTBEAT_SCRIPT = `${READ_FENCE}
if curFence ~= ARGV[1] then return 0 end
return redis.call('PEXPIRE', KEYS[1], ARGV[2])
`;

const RELEASE_SCRIPT = `${READ_FENCE}
if curFence ~= ARGV[1] then return 0 end
return redis.call('DEL', KEYS[1])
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
		return fence.toWellFormed();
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
			fence = validateFence(fence);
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
			fence = validateFence(fence);
			validateTtl(ttlSec);
			const r = await evalCached(redis, HEARTBEAT_SCRIPT, 1, key, fence, ttlSec * 1000);
			return Number(r) === 1;
		},

		async release(taskId, fence) {
			const key = fullKey(taskId);
			fence = validateFence(fence);
			await evalCached(redis, RELEASE_SCRIPT, 1, key, fence);
		}
	};
}

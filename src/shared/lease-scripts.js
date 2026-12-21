/**
 * Shared Lua scripts for Redis lease primitives.
 *
 * `redis/lock` (request-scoped `withLock(fn)`) and `redis/leader`
 * (long-lived `isLeader()` observer) refresh their lease with the same
 * compare-and-pexpire, centralized here so they can't drift on the
 * value-guard semantics. The compare-and-delete releases a lock; the leader
 * has its own scripts to acquire and release. Both scripts are O(1) and
 * Redis-cluster-safe (single key).
 *
 * @module svelte-adapter-uws-extensions/shared/lease-scripts
 */

/**
 * Compare-and-pexpire: refresh the TTL only if the value still matches.
 *
 * KEYS[1] = lease key
 * ARGV[1] = expected value (this holder's identity)
 * ARGV[2] = new TTL in milliseconds
 *
 * Returns 1 if still owned (TTL refreshed), 0 if not (key absent or
 * holds a different value).
 */
export const LEASE_RENEW_SCRIPT = `
local v = redis.call('GET', KEYS[1])
if v == ARGV[1] then
  redis.call('PEXPIRE', KEYS[1], ARGV[2])
  return 1
end
return 0
`;

/**
 * Compare-and-delete: clear the key only if the value still matches.
 *
 * KEYS[1] = lease key
 * ARGV[1] = expected value (this holder's identity)
 *
 * Returns 1 if released, 0 if not.
 */
export const LEASE_RELEASE_SCRIPT = `
local v = redis.call('GET', KEYS[1])
if v == ARGV[1] then
  redis.call('DEL', KEYS[1])
  return 1
end
return 0
`;

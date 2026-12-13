/**
 * Cached-script eval that works on ANY ioredis instance - a single-node Redis, a
 * Cluster, or the in-process test double - however the client was created (the
 * `createRedisClient` wrapper, or a raw `new Redis.Cluster(...)` a cluster
 * deployment builds itself). Routes a hot Lua script through EVALSHA via ioredis
 * `defineCommand`, which owns the EVALSHA send, the NOSCRIPT reload, and (on a
 * cluster) loading the script on each node, so the ~40-byte SHA ships per call
 * instead of the full body. A drop-in for `redis.eval(script, numKeys,
 * ...keysAndArgs)`: same argument order and reply shape.
 *
 * State is per-instance (a WeakMap keyed by the redis instance): the script text
 * -> defined-command-name map plus a sequence counter, so two clients never
 * collide and the cache is collected with the instance. Each unique script text
 * is registered exactly once per instance, so `defineCommand` is never called
 * twice for the same script.
 *
 * @module svelte-adapter-uws-extensions/shared/eval-cached
 */

/** @type {WeakMap<any, { commands: Map<string, string>, names: Set<string>, seq: number }>} */
const registries = new WeakMap();

// A single disconnect can reject both offline and already-written commands
// with the same error. Mark only a private copy for the unsent operation.
const unsent = new WeakSet();

export function unsentCommand(error) {
	if (!(error instanceof Error)) return error;
	const copy = Object.setPrototypeOf(new Error(), Object.getPrototypeOf(error));
	Object.defineProperties(copy, Object.getOwnPropertyDescriptors(error));
	unsent.add(copy);
	return copy;
}

export function commandWasUnsent(error) {
	// Consume the marker before handing the error to the caller. A wrapper
	// may reuse that same error on a subsequent request that was sent.
	return unsent.delete(error);
}

/** Whether a method was defined by this cache, with a dynamic key count first. */
export function isCachedCommand(redis, name) {
	return registries.get(redis)?.names.has(name) ?? false;
}

function registryFor(redis) {
	let reg = registries.get(redis);
	if (!reg) {
		reg = { commands: new Map(), names: new Set(), seq: 0 };
		registries.set(redis, reg);
	}
	return reg;
}

/**
 * Register `script` as a cached command on `redis` (idempotent per instance,
 * same registry {@link evalCached} uses) and return the defined command NAME.
 * This form exists for the PIPELINE case: ioredis exposes defined commands on
 * pipelines built AFTER the definition, so a caller registers the name once up
 * front and then invokes `pipe[name](numKeys, ...keysAndArgs)` inside each
 * batch - the ~40-byte SHA ships per batch instead of the script body.
 * @param {any} redis an ioredis Redis or Cluster instance (or the test double)
 * @param {string} script the Lua source
 * @returns {string} the defined command name
 */
export function evalCachedName(redis, script) {
	const reg = registryFor(redis);
	let name = reg.commands.get(script);
	if (name === undefined) {
		name = 'ecmd' + (reg.seq++);
		redis.defineCommand(name, { lua: script });
		reg.commands.set(script, name);
		reg.names.add(name);
	}
	return name;
}

/**
 * @param {any} redis an ioredis Redis or Cluster instance (or the test double)
 * @param {string} script the Lua source
 * @param {number} numKeys number of KEYS arguments
 * @param {...any} args the KEYS then ARGV values
 * @returns {Promise<any>} the script's reply
 */
export function evalCached(redis, script, numKeys, ...args) {
	return redis[evalCachedName(redis, script)](numKeys, ...args);
}

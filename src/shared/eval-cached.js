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
 * A command is named after its script, so every copy of this package on a client
 * (two server bundles, say) uses one definition per script and cannot run
 * another script under the name. The lookup state is per copy and instance.
 *
 * @module svelte-adapter-uws-extensions/shared/eval-cached
 */

import { createHash } from 'node:crypto';

/** @type {WeakMap<any, { commands: Map<string, string>, names: Set<string> }>} */
const registries = new WeakMap();

/** Whether a method was defined by this cache, with a dynamic key count first. */
export function isCachedCommand(redis, name) {
	return registries.get(redis)?.names.has(name) ?? false;
}

function registryFor(redis) {
	let reg = registries.get(redis);
	if (!reg) {
		reg = { commands: new Map(), names: new Set() };
		registries.set(redis, reg);
	}
	return reg;
}

// Not redis[method]: a proxy may hand out functions bound to the client.
const ownMethod = (redis, method) => Object.getOwnPropertyDescriptor(redis, method)?.value;

function define(redis, name, script) {
	redis.defineCommand(name, { lua: script });
	if (!redis.options?.enableAutoPipelining) return;
	if (redis.isCluster) groupByKey(redis, name);
	// A pipeline copies the client's commands when it opens, so one that is
	// already collecting lacks this command, and ioredis would crash the process.
	for (const open of redis._autoPipelines?.values() ?? []) {
		for (const method of [name, name + 'Buffer']) open[method] = ownMethod(redis, method);
	}
}

/**
 * ioredis picks the automatic pipeline of a Cluster by a command's first
 * argument, which is the key count here, and refuses a pipeline whose keys
 * belong to different nodes. Lead with the key for that choice; the command
 * drops it again before it is written.
 */
function groupByKey(redis, name) {
	const script = redis.scriptsSet?.[name];
	if (!script) return;
	script.Command = class extends script.Command {
		constructor(name, args, options, callback) {
			super(name, Array.isArray(args[1]) ? args.toSpliced(1, 1) : args, options, callback);
		}
	};
	for (const method of [name, name + 'Buffer']) {
		const run = ownMethod(redis, method);
		redis[method] = function (...args) {
			return this.isPipeline || !(args[0] > 0) ? run.apply(this, args) : run.call(this, [args[1]], ...args);
		};
	}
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
		name = 'ecmd_' + createHash('sha1').update(script).digest('hex');
		if (!(name in redis)) define(redis, name, script);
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

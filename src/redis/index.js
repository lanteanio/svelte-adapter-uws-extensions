/**
 * Redis client factory for svelte-adapter-uws-extensions.
 *
 * Wraps ioredis with lifecycle management and graceful shutdown
 * via the SvelteKit `sveltekit:shutdown` event.
 *
 * @module svelte-adapter-uws-extensions/redis
 */

import { registerClusterHealth, redisConnectionState } from '../shared/cluster-dashboard.js';
import { isCluster } from '../shared/cluster.js';
import { keepCommandDataOutOfErrors } from '../shared/command-errors.js';
import { closeConnection } from '../shared/redis-subscriber.js';
import { domainToASCII } from 'node:url';
import Redis from 'ioredis';
import { ConnectionError, nameAndCodeOnly } from '../shared/errors.js';
import { MAX_REDIS_DUPLICATES_PER_CLIENT } from '../shared/caps.js';
import { EXTENSIONS_ERROR_IDS } from '../error-registry.js';
import { emitRegisteredFailure } from '../shared/diagnostic.js';
import { credential, defineOptions, option } from '../shared/options.js';
import { tlsConnector } from '../shared/redis-reset.js';
import { guardRedisConnection, reportRedisErrors } from '../shared/redis-connection.js';
import { quitCluster, stopSlotRefresh } from './cluster-lifecycle.js';

/**
 * @typedef {Object} RedisClientOptions
 * @property {string} [url='redis://localhost:6379'] - Redis connection URL
 * @property {string} [keyPrefix=''] - Prefix for the keys of all extensions and for `redis.key(k)`
 * @property {boolean} [autoShutdown=true] - Listen for `sveltekit:shutdown` and disconnect
 * @property {import('ioredis').RedisOptions} [options] - Override ioredis defaults: one retry, 5s command/connect/socket deadlines, no automatic replay of unanswered commands, reconnect without replay on READONLY errors, bounded startup buffering and no offline buffering after first ready
 */

/**
 * @typedef {Object} RedisClient
 * @property {import('ioredis').Redis} redis - The underlying ioredis instance
 * @property {string} keyPrefix - The key prefix
 * @property {(key: string) => string} key - Prefix a key: `keyPrefix + key`
 * @property {(overrides?: import('ioredis').RedisOptions) => import('ioredis').Redis} duplicate - Create a new connection with the same config (for subscribers)
 * @property {() => Promise<void>} quit - Gracefully disconnect and remove the `sveltekit:shutdown` listener
 */

const READONLY_ERROR = /^READONLY\b/;

/**
 * Reconnect without replaying the failing command when a demoted primary
 * answers READONLY after failover.
 *
 * @param {Error} err
 * @returns {boolean | 1 | 2}
 */
function reconnectOnReadonly(err) {
	return typeof err?.message === 'string' && READONLY_ERROR.test(err.message) ? 1 : false;
}

const validateOptions = defineOptions({
	factory: 'createRedisClient',
	label: 'redis client',
	types: 'RedisClientOptions in redis/index.d.ts'
}, {
	// The URL and the ioredis options carry the password and TLS material.
	url: credential(option.string),
	keyPrefix: option.string,
	// Only literal false disables the shutdown hook.
	autoShutdown: option.boolean,
	options: credential(option.object)
});

// ioredis reads the scheme of any other address as its host.
const SCHEMES = { redis: 'redis:', valkey: 'redis:', tcp: 'redis:', rediss: 'rediss:', valkeys: 'rediss:' };

/**
 * The address in a form that ioredis 5.10 and newer versions read alike: 5.10
 * finds another host in some valid addresses, and Node prints those with their
 * password in a warning. Throws for no valid URL, as ioredis does from 5.11 on.
 * A Unix socket path stays as it is, with or without `unix://`.
 * @param {string} url
 */
function normalizeAddress(url) {
	if (url.startsWith('/') && !url.startsWith('//')) return url;
	const socket = /^\s*(?:unix|redis\+unix|file):\/\/(\/[^]*)$/i.exec(url);
	if (socket) return socket[1].trim();
	// A number alone is a port.
	if (/^\s*\d+\s*$/.test(url)) return url.trim();
	const [, scheme, rest] = /** @type {RegExpExecArray} */ (/^(?:([a-z][a-z0-9+.-]*):(?=\/\/))?([^]*)$/i.exec(url.trim()));
	const protocol = scheme === undefined ? 'redis:' : SCHEMES[scheme.toLowerCase()];
	if (!protocol) throw Object.assign(new TypeError('unsupported scheme'), { code: 'ERR_INVALID_URL_SCHEME' });
	const relative = rest.startsWith('//');
	const parsed = new URL(protocol + (relative ? '' : '//') + rest);
	// Only http and the like have their host names converted to ASCII.
	if (parsed.hostname.includes('%')) {
		const name = decodeURIComponent(parsed.hostname);
		// An encoded delimiter would cut the name short.
		const host = /[#/?@:\\]/.test(name) ? '' : domainToASCII(name);
		if (!host) throw Object.assign(new TypeError('Invalid URL'), { code: 'ERR_INVALID_URL' });
		parsed.hostname = host;
	}
	// Without a scheme a path names a socket, and 5.10 takes `/` for one too.
	return relative || parsed.pathname.length < 2 ? parsed.href : parsed.href.slice('redis://'.length);
}

/**
 * Create a Redis client.
 *
 * @param {RedisClientOptions} [options]
 * @returns {RedisClient}
 *
 * @example
 * ```js
 * import { createRedisClient } from 'svelte-adapter-uws-extensions/redis';
 *
 * export const redis = createRedisClient({
 *   url: 'redis://localhost:6379',
 *   keyPrefix: 'myapp:'
 * });
 * ```
 */
export function createRedisClient(options = {}) {
	options = validateOptions(options);
	const url = options.url || 'redis://localhost:6379';
	const keyPrefix = options.keyPrefix || '';
	const autoShutdown = options.autoShutdown !== false;

	/** @type {import('ioredis').RedisOptions} */
	const redisOpts = {
		autoResendUnfulfilledCommands: false,
		maxRetriesPerRequest: 1,
		commandTimeout: 5000,
		connectTimeout: 5000,
		socketTimeout: 5000,
		enableReadyCheck: true,
		lazyConnect: false,
		reconnectOnError: reconnectOnReadonly,
		...(options.options || {})
	};
	redisOpts.Connector = tlsConnector(redisOpts, url);

	let redis;
	try {
		redis = new Redis(normalizeAddress(url), redisOpts);
	} catch (err) {
		// No part of the url is shown, masked or not: a password holding an
		// unencoded '#', '/' or '?' is what makes the parser refuse it, and it
		// also ends the userinfo where a mask would look for it. The parser's
		// error carries the whole string as `input`, so the cause keeps only
		// its name and code.
		const cause = nameAndCodeOnly(err);
		throw new TypeError(
			`redis: failed to create client (${cause.message}); the url is not shown because it can carry a credential`,
			{ cause }
		);
	}

	guardRedisConnection(redis, options.options?.enableOfflineQueue === true);
	return manageClient(redis, keyPrefix, autoShutdown, overrides => {
		// Subscriber connections must buffer their initial/reconnect admission.
		const Connector = tlsConnector({ ...redis.options, ...overrides });
		const dup = redis.duplicate({ enableOfflineQueue: true, ...overrides, Connector });
		guardRedisConnection(dup, true);
		return dup;
	});
}

const validateClusterOptions = defineOptions({
	factory: 'createRedisClusterClient',
	label: 'redis cluster client',
	types: 'RedisClusterClientOptions in redis/index.d.ts'
}, {
	keyPrefix: option.string,
	autoShutdown: option.boolean
});

/**
 * Wrap an ioredis Cluster with lifecycle management. The application configures
 * its nodes, timeouts and retries on the Cluster.
 *
 * @param {import('ioredis').Cluster} cluster
 * @param {import('./index.js').RedisClusterClientOptions} [options]
 * @returns {import('./index.js').RedisClusterClient}
 */
export function createRedisClusterClient(cluster, options = {}) {
	if (!isCluster(cluster) || cluster.isCluster !== true || typeof cluster.duplicate !== 'function') {
		throw new TypeError('createRedisClusterClient requires an ioredis Cluster');
	}
	refuseDriverPrefix(cluster.options);
	const { keyPrefix = '', autoShutdown = true } = validateClusterOptions(options);
	keepCommandDataOutOfErrors(cluster);
	return manageClient(cluster, keyPrefix, autoShutdown, overrides => {
		refuseDriverPrefix(overrides);
		// Cluster.duplicate takes startup nodes first and replaces redisOptions
		// wholesale. A connection name override must preserve credentials and TLS.
		return cluster.duplicate([], {
			...overrides,
			redisOptions: { ...cluster.options.redisOptions, ...overrides?.redisOptions }
		});
	});
}

// ioredis prefixes keys and shard channels, but no ordinary channels, and shard
// channels twice after a reconnect.
function refuseDriverPrefix(options) {
	if (options?.keyPrefix || options?.redisOptions?.keyPrefix) {
		throw new TypeError('createRedisClusterClient: the ioredis Cluster must not have a keyPrefix, set keyPrefix on createRedisClusterClient instead');
	}
}

function manageClient(redis, keyPrefix, autoShutdown, duplicate) {
	reportRedisErrors(redis);

	// Track duplicate connections for cleanup
	/** @type {Set<import('ioredis').Redis | import('ioredis').Cluster>} */
	const duplicates = new Set();
	let duplicatesWarnFired = false;

	/** @type {boolean} */
	let shuttingDown = false;
	/** @type {Promise<void> | null} */
	let quitPromise = null;
	const stopDashboard = registerClusterHealth('redis', () => ({
		backend: 'redis', connection: redisConnectionState(redis), duplicates: duplicates.size
	}));

	function quit() {
		if (quitPromise) return quitPromise;
		shuttingDown = true;
		let finishQuit;
		quitPromise = new Promise((resolve) => { finishQuit = resolve; });
		stopDashboard();
		// A client released by a development reload must not keep its listener.
		if (typeof process !== 'undefined') process.removeListener('sveltekit:shutdown', quit);
		(async () => {
			try {
				const all = [redis, ...duplicates];
				await Promise.allSettled(all.map(async (connection) => {
					if (isCluster(connection)) return quitCluster(connection);
					// A connection without a ready socket cannot drain through QUIT.
					// Terminal shutdown cancels its next attempt and rejects its queue.
					if (connection.status !== 'ready') {
						closeConnection(connection);
						return;
					}
					// The socket can close after this check but before QUIT is written.
					// Never reconnect just to replay the work ahead of a queued QUIT.
					const stopRetry = () => closeConnection(connection);
					connection.once('reconnecting', stopRetry);
					try { await connection.quit(); }
					catch { /* closed below */ }
					finally {
						connection.removeListener('reconnecting', stopRetry);
						// QUIT may resolve before the peer's FIN arrives. Make the
						// retiring socket unwritable before returning to the caller.
						if (connection.status !== 'end') closeConnection(connection);
					}
				}));
				duplicates.clear();
			} finally {
				finishQuit();
			}
		})();
		return quitPromise;
	}

	if (autoShutdown && typeof process !== 'undefined') {
		process.once('sveltekit:shutdown', quit);
	}

	return {
		redis,
		keyPrefix,

		key(k) {
			return keyPrefix + k;
		},

		duplicate(overrides) {
			if (shuttingDown) throw new ConnectionError('redis', 'client is shut down');
			const dup = duplicate(overrides);
			duplicates.add(dup);
			if (duplicates.size >= MAX_REDIS_DUPLICATES_PER_CLIENT && !duplicatesWarnFired) {
				duplicatesWarnFired = true;
				emitRegisteredFailure(EXTENSIONS_ERROR_IDS.REDIS_DUPLICATES, {
					attributes: { duplicates: duplicates.size }
				});
			}
			// Untrack only on 'end' - the TERMINAL edge (manual quit/disconnect
			// or retry exhaustion). 'close' also fires on every transient
			// disconnect and is followed by 'reconnecting'; dropping the dup
			// there would let a reconnecting subscriber outlive quit() with a
			// live socket and retry timer.
			dup.on('end', () => {
				duplicates.delete(dup);
				if (isCluster(dup)) stopSlotRefresh(dup);
			});
			return dup;
		},

		quit
	};
}

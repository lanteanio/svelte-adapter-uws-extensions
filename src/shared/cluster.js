/**
 * Cluster-aware Redis helpers shared across the redis/ plugins.
 */

import { MAX_REDIS_PIPELINE_COMMANDS, MAX_REDIS_INFLIGHT_BATCHES } from './caps.js';
import { ConnectionError } from './errors.js';
import { isCachedCommand } from './eval-cached.js';
import { clearTimer, monotonicNow, setTimer } from './runtime.js';

/**
 * True when the client is an ioredis Cluster (vs a standalone Redis).
 * Detected via the `nodes()` method, the canonical Cluster API surface.
 *
 * @param {import('ioredis').Redis | import('ioredis').Cluster} redis
 * @returns {boolean}
 */
export function isCluster(redis) {
	return redis !== null && typeof redis === 'object' && typeof (/** @type {any} */ (redis).nodes) === 'function';
}

const SLOT_READ_INTERVAL_MS = 1000;
/** @type {WeakMap<object, { last: number, next: Promise<void> | null }>} */
const slotReads = new WeakMap();
function slotReadsOf(cluster) {
	let reads = slotReads.get(cluster);
	if (reads === undefined) slotReads.set(cluster, reads = { last: -Infinity, next: null });
	return reads;
}

/**
 * Read the slot map. All who ask before the read starts share it. One that is
 * already under way can be older than the change its caller has to see.
 * @param {any} cluster
 * @param {boolean} [paced] - start at least a second after the last read, together with followSlotOwners
 * @returns {Promise<void>}
 */
function readSlotMap(cluster, paced = true) {
	const reads = slotReadsOf(cluster);
	return reads.next ??= (async () => {
		await null;
		const wait = paced ? reads.last + SLOT_READ_INTERVAL_MS - monotonicNow() : 0;
		if (wait > 0) await new Promise((resolve) => { setTimer(() => resolve(undefined), wait); });
		// ioredis starts no second read beside its own.
		while (cluster.isRefreshing) await new Promise((resolve) => { cluster.refreshSlotsCache(() => resolve(undefined)); });
		reads.last = monotonicNow();
		reads.next = null;
		await new Promise((resolve, reject) => {
			cluster.refreshSlotsCache((/** @type {unknown} */ error) => error ? reject(error) : resolve(undefined));
		});
	})();
}

/** With `clusterNodeRetryStrategy` ioredis goes on listing a node it has lost. */
function isConnected(node) {
	return node.status !== 'reconnecting' && node.status !== 'close' && node.status !== 'end';
}

/** The first node the slot map names, or the first master, without a connection in `nodes`. */
function missingNode(cluster, nodes, replicas = false) {
	if (!cluster.slots?.length) return null;
	const known = new Set(nodes.filter(isConnected).map((node) => node.options?.host + ':' + node.options?.port));
	// ioredis shares one array across the slots of a range.
	let previous;
	for (const range of cluster.slots) {
		if (range === previous || !range) continue;
		previous = range;
		for (const address of replicas ? range : range.slice(0, 1)) if (!known.has(address)) return address;
	}
	return null;
}

/**
 * The masters of a Cluster for work that has to reach all of them, or the
 * client itself without a Cluster.
 *
 * ioredis lists the masters it has a connection to, as of the last slot map it
 * read. A lost one is gone from the list until a command for one of its slots
 * fails, and a shard that was added is not in it until a command is redirected
 * there. A job would leave out their keys and report success. So the map is read
 * first, and every master it names has to be in the list.
 *
 * @param {import('ioredis').Redis | import('ioredis').Cluster} redis
 * @param {boolean} [again] - the last map was not good enough
 * @returns {Promise<{ nodes: import('ioredis').Redis[], missing: ConnectionError | null }>} `missing` if a master could not be found
 */
async function knownMasters(redis, again = false) {
	if (!isCluster(redis)) return { nodes: [/** @type {any} */ (redis)], missing: null };
	const cluster = /** @type {any} */ (redis);
	// A new Cluster can have no master before its first slot discovery. Use its
	// normal command queue and connection policy.
	if (['wait', 'connecting', 'connect'].includes(cluster.status) && !cluster.nodes('master').length) await cluster.ping();
	let missing = null;
	if (typeof cluster.refreshSlotsCache === 'function') {
		// Reading makes ioredis connect to a lost master again, so not at once each time.
		const paced = again || missingNode(cluster, cluster.nodes('master')) !== null;
		try { await readSlotMap(cluster, paced); } catch (error) { missing = new ConnectionError('redis', 'the cluster slot map could not be read', error); }
	}
	const nodes = cluster.nodes('master').filter(isConnected);
	if (nodes.length === 0) throw missing ?? new ConnectionError('redis', 'cluster has no known masters');
	const address = missingNode(cluster, nodes);
	if (address !== null) missing = new ConnectionError('redis', 'no connection to the cluster master ' + address, missing?.cause);
	return { nodes, missing };
}

/** Every master of a Cluster, or the client itself without one. Rejects while a master is missing. */
export async function allMasters(redis) {
	const { nodes, missing } = await knownMasters(redis);
	if (missing !== null) throw missing;
	return nodes;
}

const MASTER_LOOKS = 5;

/**
 * Call `visit` with every master of a Cluster in turn, for a scan that has to
 * find every key, or with the client itself without a Cluster.
 *
 * A key whose slot moves from a master not yet visited to one already visited is
 * in neither scan. So the slot owners are compared before and after, and unless
 * nothing moved, every master is visited once more. A key that moves only once
 * is then found by one of the two rounds, also while a slot is only partly moved.
 * `visit` can therefore see a key twice.
 *
 * Rejects if a master cannot be reached, with `partial` after visiting the others.
 *
 * @param {import('ioredis').Redis | import('ioredis').Cluster} redis
 * @param {(node: import('ioredis').Redis) => Promise<void> | void} visit
 * @param {{ partial?: boolean }} [options]
 */
export async function visitMasters(redis, visit, { partial = false } = {}) {
	if (!isCluster(redis)) { await visit(/** @type {any} */ (redis)); return; }
	for (let round = 1; ; round++) {
		let nodes, missing, before;
		for (let look = 1; ; look++) {
			({ nodes, missing } = await knownMasters(redis, look > 1));
			if (missing === null) {
				try { before = await slotOwners(nodes); } catch (error) { missing = error; }
			}
			if (missing !== null || !before.stranger) break;
			// The node that answered may not have heard of a new master yet, or the
			// new master is still receiving its first slot.
			if (look === MASTER_LOOKS) { missing = new ConnectionError('redis', 'the slot map does not name every cluster master yet'); break; }
		}
		if (missing !== null && !partial) throw missing;
		for (const node of nodes) await visit(node);
		if (missing !== null) throw missing;
		if (round === 2 || before.owners !== null && before.owners === (await slotOwners(nodes)).owners) return;
	}
}

/**
 * Who owns which slot, as the masters `nodes` see it. A slot that is moving shows
 * as such only on the two masters involved, so each one is asked. `owners` is null
 * while a slot is moving or the masters disagree, and if the Redis user may not
 * run CLUSTER NODES. `stranger`: one of them names a master that is not in `nodes`.
 * @param {any[]} nodes
 * @returns {Promise<{ owners: string | null, stranger: boolean }>}
 */
async function slotOwners(nodes) {
	let views;
	try { views = await Promise.all(nodes.map((node) => node.cluster('NODES'))); }
	catch (error) {
		if (error?.name === 'ReplyError') return { owners: null, stranger: false };
		throw error;
	}
	const asked = new Set(), named = new Set();
	for (const view of views) {
		for (const fields of masterLines(view)) {
			if (fields[2].includes('myself')) asked.add(fields[0]);
			if (fields.length > 8) named.add(fields[0]);
			for (const field of fields.slice(8)) {
				// The other side of a moving slot is its owner, which has a line.
				const moving = MOVING_SLOT.exec(field);
				if (moving?.[1] === '>') named.add(moving[2]);
			}
		}
	}
	let stranger = false;
	for (const id of named) stranger ||= !asked.has(id);
	return { owners: ownersFingerprint(views), stranger };
}

/**
 * Every node of a Cluster, or null while the slot map names one that ioredis
 * does not list. The map is then read for the next call.
 * @param {any} cluster
 */
export function allNodes(cluster) {
	const nodes = cluster.nodes('all');
	if (!Array.isArray(nodes) || nodes.length === 0) return null;
	if (missingNode(cluster, nodes, true) === null) return nodes;
	if (typeof cluster.refreshSlotsCache === 'function') readSlotMap(cluster).catch(() => {});
	return null;
}

const followed = new WeakSet();
/**
 * Make a Cluster client look up the slot owners again when it loses a node.
 *
 * ioredis drops the connection of a dead master and asks for the new owner
 * only once a command fails or is redirected. A PUBLISH never is: without a
 * connection to the owner of its slot it takes a random node each time, so
 * the order would stay lost after the failover.
 *
 * Until a replica takes over, the slot map still names the dead master, and
 * reading it makes ioredis connect to that master and lose it again. Reads
 * therefore start at least a second apart. They go on until the lost master
 * is connected again or the map names another one.
 *
 * @param {import('ioredis').Redis | import('ioredis').Cluster} redis
 * @returns {boolean} whether messages can be sent through the owner of a slot
 */
export function followSlotOwners(redis) {
	const cluster = /** @type {any} */ (redis);
	if (!isCluster(redis) || typeof cluster.sendCommand !== 'function') return false;
	if (followed.has(redis) || typeof cluster.refreshSlotsCache !== 'function' || typeof cluster.on !== 'function') return true;
	followed.add(redis);
	/** @type {any} */
	let timer = null;
	const reads = slotReadsOf(cluster);
	/** @type {Set<string>} */
	const lost = new Set();
	function readSoon() {
		if (timer !== null || cluster.status !== 'ready') return;
		timer = setTimer(read, Math.max(0, reads.last + SLOT_READ_INTERVAL_MS - monotonicNow()));
		timer?.unref?.();
	}
	function read() {
		timer = null;
		if (cluster.status !== 'ready') return;
		// A read already under way can have started before the loss, and ioredis starts no second one.
		if (cluster.isRefreshing) {
			reads.last = monotonicNow();
			readSoon();
		} else readSlotMap(cluster).then(reopen, readSoon);
	}
	// ioredis opens a connection with the first command for it. If the map still
	// names a lost master, open it now, also while the application sends nothing.
	// Do not wait for the connection to fail before the next read: a host that
	// hangs can accept it and never answer.
	function reopen() {
		const named = new Set();
		for (const node of cluster.nodes('master')) {
			const address = node.options.host + ':' + node.options.port;
			if (node.status === 'ready' || !lost.has(address)) continue;
			named.add(address);
			if (node.status === 'wait') node.connect().catch(() => {});
		}
		for (const address of lost) if (!named.has(address)) lost.delete(address);
		if (lost.size > 0) readSoon();
	}
	cluster.on('-node', (/** @type {any} */ node) => {
		if (node?.options) lost.add(node.options.host + ':' + node.options.port);
		readSoon();
	});
	// After losing every connection the client starts over, with a map that can
	// still name the lost master.
	cluster.on('ready', () => { if (lost.size > 0) readSoon(); });
	cluster.on('disconnecting', () => {
		if (timer !== null) clearTimer(timer);
		timer = null;
	});
	return true;
}

/** ioredis can select a replica for read-only commands, including via a custom selector. */
export function usesReplicaReads(redis) {
	return isCluster(redis) && (redis.options?.scaleReads ?? 'master') !== 'master';
}

/**
 * Check the bytes before a store's hash tag at construction. A complete
 * outer tag pins every key to one slot. Without one, the key builder must
 * supply a nonempty tag for each topic or group.
 */
export function needsClusterTag(client, storePrefix = '') {
	if (!isCluster(client.redis)) return false;
	const prefix = (client.redis.options?.keyPrefix || '') + client.key(storePrefix);
	const open = prefix.indexOf('{');
	if (open < 0) return true;
	const close = prefix.indexOf('}', open + 1);
	if (close <= open + 1) {
		throw new TypeError('Redis Cluster key prefix contains an empty tag or unmatched "{": use a complete nonempty hash tag');
	}
	return false;
}

/** Preserve the key spelling while refusing values that create an empty tag. */
export function clusterTag(value, required) {
	if (required && (value === '' || value[0] === '}')) {
		throw new TypeError('Redis Cluster key requires a nonempty hash tag');
	}
	return value;
}

/**
 * A fingerprint of a Cluster's slot ownership, for telling whether it moved
 * between two reads: each master's id and slot ranges from CLUSTER NODES,
 * sorted. Every master is asked, since a slot that is migrating shows as such
 * only on the two masters involved; null while any of them reports a slot
 * migrating or importing, or when the masters disagree. An empty string on a
 * standalone server.
 *
 * @param {import('ioredis').Redis | import('ioredis').Cluster} redis
 * @param {import('ioredis').Redis[]} [nodes] - the masters from `allMasters`, if the caller has them
 * @returns {Promise<string | null>}
 */
export async function clusterTopology(redis, nodes) {
	if (!isCluster(redis)) return '';
	return ownersFingerprint(await Promise.all((nodes ?? await allMasters(redis)).map((/** @type {any} */ node) => node.cluster('NODES'))));
}

/** A slot the master of a CLUSTER NODES line gives to or takes from the master with this id. */
const MOVING_SLOT = /^\[\d+-([<>])-([^\]]+)\]$/;

/** The lines of the masters in a CLUSTER NODES reply, as fields. Their slots start at the ninth. */
function masterLines(view) {
	return String(view).split('\n')
		.map((line) => line.trim().split(' '))
		.filter((fields) => fields.length >= 8 && fields[2].split(',').includes('master'));
}

function ownersFingerprint(views) {
	let fingerprint;
	for (const view of views) {
		const lines = masterLines(view);
		if (lines.some((fields) => MOVING_SLOT.test(fields.at(-1)))) return null;
		const own = lines
			.map((fields) => fields[0] + ' ' + fields.slice(8).join(' '))
			.sort()
			.join('\n');
		if (fingerprint !== undefined && own !== fingerprint) return null;
		fingerprint = own;
	}
	return fingerprint ?? null;
}

const executionQueues = new WeakMap();
const redirectGuards = new WeakMap();

// ioredis shares one address array across a contiguous range in its slot
// cache. Its direct MOVED handler edits that array in place, including when
// the driver itself retries a refused pipeline entry. Give just the moved
// slot a private copy immediately before the native handler edits it.
function guardSlotRedirects(redis) {
	const active = redirectGuards.get(redis);
	if (active) { active.users++; return active.release; }
	const original = redis.handleError;
	if (typeof original !== 'function' || typeof redis.refreshSlotsCache !== 'function' ||
		!Array.isArray(redis.slots) || !Array.isArray(redis._groupsBySlot)) return;
	const own = Object.getOwnPropertyDescriptor(redis, 'handleError');
	if (own ? !own.writable : !Object.isExtensible(redis)) return;

	const state = { users: 1, release };
	function release() {
		if (--state.users !== 0) return;
		redirectGuards.delete(redis);
		if (redis.handleError !== guarded) return;
		if (own) Object.defineProperty(redis, 'handleError', own);
		else delete redis.handleError;
	}
	function guarded(error, ttl, handlers) {
		if (state.users && typeof error?.message === 'string' && error.message.startsWith('MOVED ') &&
			typeof handlers?.moved === 'function' && Object.getOwnPropertyDescriptor(handlers, 'moved')?.writable) {
			const cluster = this;
			const moved = handlers.moved;
			// A configured retry delay binds this callback for later, possibly
			// after another topology refresh. Preserve its arguments and receiver.
			handlers.moved = function (slot, ...args) {
				const index = Number(slot);
				if (Number.isInteger(index) && index >= 0 && index < 16384) {
					const owners = cluster.slots[index];
					if (Array.isArray(owners)) cluster.slots[index] = owners.slice();
				}
				return moved.call(this, slot, ...args);
			};
			try { return original.call(this, error, ttl, handlers); }
			finally { handlers.moved = moved; }
		}
		return original.call(this, error, ttl, handlers);
	}
	Object.defineProperty(redis, 'handleError', own ? { ...own, value: guarded } : {
		value: guarded, configurable: true, writable: true
	});
	redirectGuards.set(redis, state);
	return state.release;
}

// Leave half the client budget available when one Cluster allocation stalls.
const MAX_NODE_BATCHES = Math.max(1, Math.floor(MAX_REDIS_INFLIGHT_BATCHES / 2));
function withExecutionSlot(redis, run, owner = null) {
	let state = executionQueues.get(redis);
	if (!state) { state = { active: 0, owners: new Map(), queue: [] }; executionQueues.set(redis, state); }
	const available = group => group === null || (state.owners.get(group) || 0) < MAX_NODE_BATCHES;
	const drain = () => {
		for (let i = 0; state.active < MAX_REDIS_INFLIGHT_BATCHES && i < state.queue.length;) {
			const next = state.queue[i];
			if (!available(next.owner)) { i++; continue; }
			state.queue.splice(i, 1);
			next.start();
		}
	};
	const start = () => {
		state.active++;
		if (owner !== null) state.owners.set(owner, (state.owners.get(owner) || 0) + 1);
		let result;
		try { result = run(); } catch (error) { result = Promise.reject(error); }
		return Promise.resolve(result).finally(() => {
			state.active--;
			if (owner !== null) {
				const left = state.owners.get(owner) - 1;
				if (left) state.owners.set(owner, left); else state.owners.delete(owner);
			}
			drain();
		});
	};
	if (state.active < MAX_REDIS_INFLIGHT_BATCHES && available(owner)) return start();
	return new Promise((resolve, reject) => {
		state.queue.push({ owner, start: () => start().then(resolve, reject) });
	});
}

const UNKEYED_GROUP = Symbol('unkeyed Redis commands');
const ROUTED_COMMANDS = Symbol('individually routed Redis commands');
const FIRST_KEY_METHODS = new Set(['spublish', 'get', 'set', 'del', 'unlink', 'expire', 'pexpire', 'hgetall', 'hset', 'hdel', 'hpexpire', 'zrangebyscore', 'xrange']);
function allocationGroup(redis, command) {
	const method = command[0];
	if (method === 'publish') return UNKEYED_GROUP;
	return keyOwner(redis, FIRST_KEY_METHODS.has(method) ? command[1]
		: (method === 'eval' || method === 'evalsha') && Number(command[2]) > 0 ? command[3]
		: isCachedCommand(redis, method) && Number(command[1]) > 0 ? command[2] : null);
}

/** The current owner allocation of a key, or null when the topology does not name one. */
function keyOwner(redis, key) {
	if (typeof key !== 'string' || !Array.isArray(redis.slots)) return null;
	const prefix = redis.options?.keyPrefix || '';
	if (typeof prefix !== 'string') return null;
	const owners = redis.slots[keySlot(prefix + key)];
	return Array.isArray(owners) && owners.length ? ownerName(owners) : null;
}

// ioredis shares one node list across every slot of a range, so its joined
// name is kept per list. A MOVED reply rewrites the list in place, which the
// copy of its nodes detects.
const ownerNames = new WeakMap();
function ownerName(owners) {
	const cached = ownerNames.get(owners);
	if (cached !== undefined && cached.nodes.length === owners.length) {
		let i = 0;
		while (i < owners.length && cached.nodes[i] === owners[i]) i++;
		if (i === owners.length) return cached.name;
	}
	const name = owners.join(';');
	ownerNames.set(owners, { name, nodes: owners.slice() });
	return name;
}

/**
 * Keyed Redis refresh work with at most one running and one pending refresh
 * per Redis owner, so an owner that stalls never holds back the others.
 *
 * `submit(items, context)` routes each item by `key(item)`. Each item is one
 * command, or with `commands` the item appends its commands to `out`; they all
 * share that key's slot. Idle owners start at once and form one cycle. An
 * owner that is still busy keeps only the newest items, which run as their own
 * cycle when its refresh settles, after `current(item)` drops the ones no
 * longer wanted and with the state that `commands` reads at that moment; when
 * `admit()` is false or throws then, they are dropped without a cycle. Each
 * submit discards every older pending refresh, so nothing a newer submit left
 * out runs later. `currentCommand` additionally checks each generated command
 * after admission to the shared execution budget, immediately before dispatch.
 * Skipped commands have null results and do not count toward cycle.total.
 *
 * `together(commands, batch, results)` may answer for many commands at once
 * where keys of several slots fit into one command, so not on a Cluster. It
 * stores what it could settle in `results` and resolves to the indexes that
 * still need their own command.
 *
 * `onError(error, context)` hears the first failure of each cycle when it happens, and
 * `onSettled(commands, results, context)` each refresh once it answers (`results` is
 * null when the call failed as a whole). `onComplete` receives `{ context,
 * error, failed, total, failedCommand, deferred }` once every refresh the
 * cycle started has settled: `total` and `failed` count its commands, and
 * `deferred` counts the owners it found busy. These three may throw without
 * stopping the refreshes. `submit.busySince()` is the monotonic start of the
 * oldest refresh still running, or Infinity.
 *
 * @param {import('ioredis').Redis | import('ioredis').Cluster} redis
 * @param {{
 *   key: (item: any) => string,
 *   commands?: ((item: any, out: Array<[string, ...any]>) => void) | null,
 *   current?: ((item: any) => boolean) | null,
 *   currentCommand?: ((command: any[]) => boolean) | null,
 *   together?: ((commands: any[][], batch: number[], results: any[]) => Promise<number[]>) | null,
 *   admit?: (() => boolean) | null,
 *   contextForPending?: ((previous: any) => any) | null,
 *   onError?: ((error: any, context: any) => void) | null,
 *   onSettled?: ((commands: Array<[string, ...any]>, results: Array<[Error | null, any] | null> | null, context: any, error?: any) => void) | null,
 *   onComplete?: ((cycle: { context: any, error: any, failed: number, total: number, failedCommand: any[] | null, deferred: number }) => void) | null
 * }} options
 */
export function coalescedByOwner(redis, {
	key, commands = null, current = null, currentCommand = null, together = null, admit = null, contextForPending = null, onError = null, onSettled = null, onComplete = null
}) {
	/** @type {Map<string | null, { since: number | null, pending: { items: any[], context: any } | null }>} */
	const owners = new Map();
	let stopped = false;
	const cycleFor = context => ({ context, error: null, failed: 0, total: 0, failedCommand: null, deferred: 0, open: 1 });
	// An observer that throws must not leave an owner marked busy.
	function notify(callback, a, b, c, d) {
		if (callback === null) return;
		try { callback(a, b, c, d); } catch { /* the refresh state stays consistent */ }
	}
	function admitted() {
		if (admit === null) return true;
		try { return admit(); } catch { return false; }
	}
	function release(cycle) {
		if (--cycle.open === 0) notify(onComplete, cycle);
	}
	function fail(cycle, error, command) {
		if (cycle.error !== null) return;
		cycle.error = error;
		cycle.failedCommand = command;
		notify(onError, error, cycle.context);
	}
	function settled(cycle, list, results) {
		cycle.total += list.length;
		if (currentCommand !== null && results) for (const result of results) if (result === null) cycle.total--;
		for (let i = 0; results && i < results.length; i++) {
			const error = results[i] && results[i][0];
			if (error) { cycle.failed++; fail(cycle, error, list[i]); }
		}
		notify(onSettled, list, results, cycle.context);
	}
	function rejected(cycle, list, error) {
		cycle.total += list.length;
		cycle.failed += list.length;
		fail(cycle, error, list[0]);
		notify(onSettled, list, null, cycle.context, error);
	}
	function run(owner, state, list, cycle) {
		cycle.open++;
		state.since = monotonicNow();
		execOwner(redis, owner, list, currentCommand, together)
			.then(results => settled(cycle, list, results), error => rejected(cycle, list, error))
			.finally(() => {
				state.since = null;
				release(cycle);
				runPending(owner, state);
			});
	}
	function runPending(owner, state) {
		if (state.since !== null) return;
		const next = state.pending;
		state.pending = null;
		if (stopped || next === null || !admitted()) { owners.delete(owner); return; }
		let context = next.context;
		if (contextForPending !== null) {
			try { context = contextForPending(next.context); } catch { owners.delete(owner); return; }
			if (context === undefined) { owners.delete(owner); return; }
		}
		const cycle = cycleFor(context);
		const list = [];
		try {
			for (const item of next.items) {
				if (current !== null && !current(item)) continue;
				if (commands === null) list.push(item);
				else commands(item, list);
			}
		} catch (error) { list.length = 0; fail(cycle, error, null); }
		if (list.length) run(owner, state, list, cycle);
		else owners.delete(owner);
		release(cycle);
	}
	function submit(items, context) {
		if (stopped) return;
		for (const state of owners.values()) state.pending = null;
		const cycle = cycleFor(context);
		// Per owner: the commands to send now, or the items a busy owner keeps.
		/** @type {Map<string | null, { list: any[] | null, items: any[] | null }>} */
		const parts = new Map();
		const partFor = owner => {
			let part = parts.get(owner);
			if (part === undefined) {
				const busy = (owners.get(owner)?.since ?? null) !== null;
				part = busy ? { list: null, items: [] } : { list: [], items: null };
				parts.set(owner, part);
			}
			return part;
		};
		try {
			if (!isCluster(redis)) {
				if (items.length) {
					const part = partFor(null);
					if (part.list === null) part.items = items;
					else if (commands === null) part.list = items;
					else for (const item of items) commands(item, part.list);
				}
			} else {
				let lastOwner, part;
				for (const item of items) {
					const owner = keyOwner(redis, key(item));
					if (owner !== lastOwner || part === undefined) { lastOwner = owner; part = partFor(owner); }
					if (part.list === null) part.items.push(item);
					else if (commands === null) part.list.push(item);
					else commands(item, part.list);
				}
			}
		} catch (error) { parts.clear(); fail(cycle, error, null); }
		for (const [owner, { list, items: kept }] of parts) {
			let state = owners.get(owner);
			if (list === null) { state.pending = { items: kept, context }; cycle.deferred++; continue; }
			if (list.length === 0) continue;
			if (!state) { state = { since: null, pending: null }; owners.set(owner, state); }
			run(owner, state, list, cycle);
		}
		release(cycle);
	}
	submit.busySince = () => {
		let since = Infinity;
		for (const state of owners.values()) if (state.since !== null && state.since < since) since = state.since;
		return since;
	};
	submit.stop = () => {
		stopped = true;
		for (const state of owners.values()) state.pending = null;
	};
	return submit;
}

/**
 * Execute a set of independent single-slot commands and return their results
 * in ioredis pipeline shape: an array of `[err, value]` tuples index-aligned
 * with `commands`. Each command is a tuple `[method, ...args]`, e.g.
 * `['eval', SCRIPT, 2, k1, k2, arg]` or `['hpexpire', key, ms, 'FIELDS', 1, f]`.
 *
 * Commands are split into bounded pipelines with one shared concurrency budget
 * per client, with half that budget available to any one known Cluster allocation.
 * Cluster pipelines contain keys assigned to the same current node
 * allocation group; missing topology falls back to individually routed commands.
 * Explicit MOVED/ASK refusals retry only the refused command through Cluster,
 * never successful writes or ambiguous transport failures.
 *
 * Each command's own keys must still co-locate to one slot (e.g. via a shared
 * `{hash-tag}`); this helper fans commands across nodes, it does not let a
 * single multi-key command cross slots.
 *
 * @param {import('ioredis').Redis | import('ioredis').Cluster} redis
 * @param {Array<[string, ...any]>} commands
 * @param {((command: [string, ...any], index: number) => boolean) | null} [currentCommand]
 * @returns {Promise<Array<[Error | null, any] | null>>}
 */
export async function execMultiSlot(redis, commands, currentCommand = null) {
	if (commands.length === 0) return [];
	const clustered = isCluster(redis);
	if (!clustered && commands.length <= MAX_REDIS_PIPELINE_COMMANDS) {
		// Commands the caller no longer wants once the execution slot opens.
		let refused = null, replies;
		try {
			replies = await withExecutionSlot(redis, () => {
				if (currentCommand !== null) for (let i = 0; i < commands.length; i++) {
					if (!currentCommand(commands[i], i)) (refused ??= new Set()).add(i);
				}
				if (refused?.size === commands.length) return [];
				const pipe = redis.pipeline();
				for (let i = 0; i < commands.length; i++) {
					if (refused?.has(i)) continue;
					const [method, ...args] = commands[i];
					pipe[method](...args);
				}
				return pipe.exec();
			});
		} catch (error) {
			return commands.map((_, i) => refused?.has(i) ? null : [error, undefined]);
		}
		if (refused === null) return replies;
		let next = 0;
		return commands.map((_, i) => refused.has(i) ? null : replies[next++]);
	}
	if (!clustered) return execGroups(redis, commands, [{ group: 'standalone', indexes: null, offset: 0 }], false, currentCommand);
	const groups = new Map();
	for (let i = 0; i < commands.length; i++) {
		const group = allocationGroup(redis, commands[i]);
		const id = group === null ? ROUTED_COMMANDS : group;
		let indexes = groups.get(id);
		if (!indexes) { indexes = []; groups.set(id, indexes); }
		indexes.push(i);
	}
	return execGroups(redis, commands, Array.from(groups, ([group, indexes]) => ({ group, indexes, offset: 0 })), true, currentCommand);
}

/**
 * `execMultiSlot` for commands already grouped under one owner allocation
 * (null when the topology names none), without grouping them again.
 */
function execOwner(redis, owner, commands, currentCommand, together) {
	const clustered = isCluster(redis);
	if (!clustered && currentCommand === null && together === null) return execMultiSlot(redis, commands);
	return execGroups(redis, commands, [{ group: clustered && owner === null ? ROUTED_COMMANDS : owner, indexes: null, offset: 0 }], clustered, currentCommand, clustered ? null : together);
}

function indexRange(start, end) {
	const range = new Array(end - start);
	for (let i = start; i < end; i++) range[i - start] = i;
	return range;
}

/**
 * Write one pipeline of commands assigned to a single allocation and store
 * their replies in `results`. The pipeline is written before the first await.
 */
async function pipelineBatch(redis, commands, batch, clustered, results, individual) {
	let replies;
	try {
		const pipe = redis.pipeline();
		for (const index of batch) {
			const [method, ...args] = commands[index];
			pipe[method](...args);
		}
		replies = await pipe.exec();
	} catch (error) {
		// ioredis rejects this topology mismatch before writing the pipeline.
		if (clustered && error.message === 'All keys in the pipeline should belong to the same slots allocation group') {
			for (const index of batch) await individual(index);
			return;
		}
		for (const index of batch) results[index] = [error, undefined];
		return;
	}
	for (let i = 0; i < batch.length; i++) {
		const reply = replies[i];
		if (clustered && /^(MOVED|ASK) \d+ /.test(reply?.[0]?.message || '')) await individual(batch[i]);
		else results[batch[i]] = reply;
	}
}

/**
 * `execMultiSlot` outside the shared in-flight budget: every pipeline and
 * individually routed command is written before this returns, however many
 * other calls hold the budget. Only for writes that must reach Redis from a
 * caller that may not run past its first await, such as a close hook during a
 * graceful shutdown; everything else queues through `execMultiSlot`.
 *
 * @param {import('ioredis').Redis | import('ioredis').Cluster} redis
 * @param {Array<[string, ...any]>} commands
 * @returns {Promise<Array<[Error | null, any]>>}
 */
export async function execMultiSlotNow(redis, commands) {
	if (commands.length === 0) return Promise.resolve([]);
	const clustered = isCluster(redis);
	const results = new Array(commands.length);
	const groups = new Map();
	for (let i = 0; i < commands.length; i++) {
		const group = clustered ? allocationGroup(redis, commands[i]) : UNKEYED_GROUP;
		const id = group === null ? ROUTED_COMMANDS : group;
		let indexes = groups.get(id);
		if (!indexes) { indexes = []; groups.set(id, indexes); }
		indexes.push(i);
	}
	async function individual(index) {
		const [method, ...args] = commands[index];
		try { results[index] = [null, await redis[method](...args)]; }
		catch (error) { results[index] = [error, undefined]; }
	}
	const release = clustered && guardSlotRedirects(redis);
	try {
		const writes = [];
		for (const [group, indexes] of groups) {
			if (group === ROUTED_COMMANDS) { for (const index of indexes) writes.push(individual(index)); continue; }
			for (let offset = 0; offset < indexes.length; offset += MAX_REDIS_PIPELINE_COMMANDS) {
				writes.push(pipelineBatch(redis, commands, indexes.slice(offset, offset + MAX_REDIS_PIPELINE_COMMANDS), clustered, results, individual));
			}
		}
		await Promise.all(writes);
		return results;
	} finally { if (release) release(); }
}

// Entries without `indexes` cover every command in order.
async function execGroups(redis, commands, entries, clustered, currentCommand = null, together = null) {
	let cursor = 0;
	const scheduled = new Map();
	const results = new Array(commands.length);
	function wanted(index) {
		if (currentCommand === null || currentCommand(commands[index], index)) return true;
		results[index] = null;
		return false;
	}
	async function individual(index) {
		if (!wanted(index)) return;
		const [method, ...args] = commands[index];
		try { results[index] = [null, await redis[method](...args)]; }
		catch (error) { results[index] = [error, undefined]; }
	}
	async function worker() {
		while (entries.length) {
			let searched = 0;
			while (searched < entries.length && clustered && entries[cursor].group !== ROUTED_COMMANDS && (scheduled.get(entries[cursor].group) || 0) >= MAX_NODE_BATCHES) {
				cursor = (cursor + 1) % entries.length;
				searched++;
			}
			// Active workers resume the remaining groups when their calls settle.
			if (searched === entries.length) return;
			const entry = entries[cursor];
			const { group, indexes, offset } = entry;
			const size = indexes === null ? commands.length : indexes.length;
			const end = Math.min(size, offset + (group === ROUTED_COMMANDS ? 1 : MAX_REDIS_PIPELINE_COMMANDS));
			let batch = indexes === null ? indexRange(offset, end) : indexes.slice(offset, end);
			entry.offset = end;
			if (end === size) entries.splice(cursor, 1);
			else cursor++;
			if (cursor >= entries.length) cursor = 0;
			scheduled.set(group, (scheduled.get(group) || 0) + 1);
			await withExecutionSlot(redis, async () => {
				// Ownership may change while another plugin occupies the client budget.
				// Validate immediately before issuing writes, including individually routed retries.
				if (currentCommand !== null) batch = batch.filter(wanted);
				if (together !== null && batch.length > 0) batch = (await together(commands, batch, results)).filter(wanted);
				if (batch.length === 0) return;
				if (group === ROUTED_COMMANDS) { await individual(batch[0]); return; }
				await pipelineBatch(redis, commands, batch, clustered, results, individual);
			}, clustered && group !== ROUTED_COMMANDS ? group : null).finally(() => {
				scheduled.set(group, scheduled.get(group) - 1);
			});
		}
	}
	// Workers pull at most one batch each, so one large call never enqueues an
	// unbounded number of promises ahead of unrelated calls sharing the client.
	const release = clustered && guardSlotRedirects(redis);
	try {
		const settled = await Promise.allSettled(Array.from({ length: Math.min(MAX_REDIS_INFLIGHT_BATCHES, commands.length) }, worker));
		const failed = settled.find(result => result.status === 'rejected');
		if (failed) throw failed.reason;
		return results;
	} finally { if (release) release(); }
}

/**
 * The first per-command error in a pipeline, transaction or `execMultiSlot`
 * result, or null when every command succeeded. `exec()` resolves even when
 * individual commands fail (READONLY after a failover, OOM, NOPERM): each
 * failure is an `[err, value]` entry, never a rejection, so a caller that only
 * handles the rejection counts those commands as done.
 *
 * @param {Array<[Error | null, any]> | null | undefined} results
 * @returns {Error | null}
 */
export function firstCommandError(results) {
	if (!results) return null;
	for (let i = 0; i < results.length; i++) {
		const err = results[i] && results[i][0];
		if (err) return err;
	}
	return null;
}

const HASH_SLOTS = 16384;

/**
 * Extract the part of a key Redis hashes, matching its `keyHashSlot` rule
 * exactly: if the key contains a `{` and a `}` follows it with at least one
 * character in between, only that substring is hashed; otherwise the whole key
 * is. `{user}.x` -> `user`, `foo{bar}{zap}` -> `bar`, `foo{{bar}}zap` -> `{bar`,
 * `foo{}{bar}` -> `foo{}{bar}` (the first tag is empty, so the whole key).
 *
 * @param {string} key
 * @returns {string}
 */
function hashTag(key) {
	const open = key.indexOf('{');
	if (open === -1) return key;
	const close = key.indexOf('}', open + 1);
	if (close === -1 || close === open + 1) return key;
	return key.slice(open + 1, close);
}

/**
 * CRC-16/XMODEM (CCITT, polynomial 0x1021, no input/output reflection, zero
 * init) over a byte buffer - the exact variant Redis Cluster uses for slot
 * assignment. The conformance check value for the ASCII string "123456789" is
 * 0x31C3 (12739).
 *
 * @param {Buffer | Uint8Array} bytes
 * @returns {number}
 */
function crc16(bytes) {
	let crc = 0;
	for (let i = 0; i < bytes.length; i++) {
		crc ^= bytes[i] << 8;
		for (let j = 0; j < 8; j++) {
			crc = (crc & 0x8000) ? ((crc << 1) ^ 0x1021) & 0xffff : (crc << 1) & 0xffff;
		}
	}
	return crc;
}

/**
 * Compute the Redis Cluster hash slot (0 - 16383) for a key, client-side -
 * identical to `CLUSTER KEYSLOT key`, which is `CRC16(hashTag(key)) % 16384`.
 * Lets the sharded plugins resolve a channel's slot with no network round trip.
 *
 * The slot a key maps to is topology-independent and never changes; only the
 * node that currently owns a slot can move on a reshard, which is resolved
 * separately against `CLUSTER SLOTS`. The key is hashed as its UTF-8 bytes,
 * matching how Redis hashes the key bytes on the wire.
 *
 * @param {string} key
 * @returns {number} slot in the range [0, 16383]
 */
export function keySlot(key) {
	return crc16(Buffer.from(hashTag(key), 'utf8')) % HASH_SLOTS;
}

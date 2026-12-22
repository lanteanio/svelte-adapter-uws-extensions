import Redis from 'ioredis';

/**
 * A PUBLISH that ioredis sends through the Cluster master owning `slot`.
 *
 * PUBLISH names no key, so ioredis picks a random node for each one, and a
 * later message can reach a subscriber before an earlier one. This keeps its
 * usual routing and reconnection handling while every message of one topic
 * takes the same path. It is an ordinary global-channel PUBLISH: no Lua runs
 * and it needs no permission beyond PUBLISH.
 */
export class TopicPublish extends Redis.Command {
	/**
	 * @param {string} channel
	 * @param {string} message
	 * @param {number} slot
	 * @param {string} [slotKey] - A key in `slot`, needed only in a pipeline
	 */
	constructor(channel, message, slot, slotKey) {
		super('publish', [channel, message]);
		this.routeSlot = slot;
		this.routeKey = slotKey;
	}
	// ioredis uses getSlot for a single command and getKeys for a pipeline.
	getSlot() { return this.routeSlot; }
	getKeys() { return this.routeKey === undefined ? [] : [this.routeKey]; }
}

/** @typedef {{ opened: Set<string>, detour: number }} Routes */
/** @type {WeakMap<object, Routes>} */
const clusters = new WeakMap();

/**
 * Whether the connection to the owner of `slot` takes messages. ioredis holds
 * them while it opens one for the first time. A lost one has to be ready again.
 * An open one that is silent keeps its messages: any that went past it would
 * arrive before those it holds.
 */
function takesMessages(redis, routes, slot) {
	const address = redis.slots?.[slot]?.[0];
	if (address === undefined || !redis.connectionPool?.getInstanceByKey) return true;
	const node = redis.connectionPool.getInstanceByKey(address);
	// ioredis has dropped the lost node and would pick a random one each time.
	if (!node) return false;
	if (node.status === 'ready') {
		routes.opened.add(address);
		return true;
	}
	if (!routes.opened.has(address)) return true;
	// Only a command opens this connection, and none is sent to it.
	if (node.status === 'wait') node.connect().catch(() => {});
	return false;
}

/** A slot whose owner is ready, or `slot` if there is none. */
function detourFor(redis, routes, slot) {
	const ready = (other) => redis.connectionPool.getInstanceByKey(redis.slots[other]?.[0])?.status === 'ready';
	if (ready(routes.detour)) return routes.detour;
	// ioredis shares one array across the slots of a range.
	for (let other = 0, range; other < redis.slots.length; other++) {
		if (redis.slots[other] === range) continue;
		range = redis.slots[other];
		if (ready(other)) return routes.detour = other;
	}
	return slot;
}

/**
 * PUBLISH through the master that owns `slot`, so that messages for one slot
 * arrive in the order they were sent. Without a connection to that master
 * ioredis would hold them, or send each one through a random node. All of them
 * then go through one other master until the owner or its successor is there.
 * @param {any} redis - a Cluster
 * @param {string} channel
 * @param {string} message
 * @param {number} slot
 */
export function publishOnSlot(redis, channel, message, slot) {
	let routes = clusters.get(redis);
	if (routes === undefined) clusters.set(redis, routes = { opened: new Set(), detour: 0 });
	const route = takesMessages(redis, routes, slot) ? slot : detourFor(redis, routes, slot);
	return redis.sendCommand(new TopicPublish(channel, message, route));
}

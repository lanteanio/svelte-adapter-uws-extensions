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

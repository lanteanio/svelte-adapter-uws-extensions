/**
 * Members the adapter keeps on its platform under a symbol, for its own
 * plugins and for libraries. They are not in its platform contract, so an
 * activation check cannot name one that a bus wrap leaves out.
 *
 * @module svelte-adapter-uws-extensions/shared/platform-slots
 */

const SLOTS = [
	// `(topic, receive)`: calls back for events that sibling workers published.
	Symbol.for('adapter-uws.platform.relay-watch'),
	// `(ws, send)`: groups the frames `send` writes into few socket writes.
	Symbol.for('adapter-uws.platform.send-burst'),
	// Set for a subscribe hook on a broadcast group: a join with it is the page's.
	Symbol.for('adapter-uws.platform.page-joins')
];

/**
 * Put the slots `platform` has on its wrap. They are fixed when the adapter
 * makes a platform, and copying them is cheaper than a getter for each: an app
 * can wrap once per message.
 *
 * @param {any} platform
 * @param {any} wrapped
 */
export function passSlots(platform, wrapped) {
	for (const slot of SLOTS) {
		const value = platform[slot];
		if (value !== undefined) wrapped[slot] = value;
	}
}

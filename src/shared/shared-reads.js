// Clients that come back together ask for the same topics at the same moment.
// They share the reads of the store instead of sending one each.
import { AsyncLocalStorage } from 'node:async_hooks';
import { clearTimer, setTimer } from './runtime.js';

// Those who come while a read is under way wait for its answer no longer than
// this. A store far away takes longer, and a read on a dead connection takes as
// long as its deadline.
const NEXT_READ_MS = 10;

/**
 * @typedef {{ seq: number, topic: string, event: string, data: any }} ReplayEvent
 * @typedef {{ lost: boolean, seq: number, epoch: number | null, floor: number | null, stale: boolean }} ReplayHead
 * @typedef {object} Call
 * @property {number} since
 * @property {(value: any) => void} resolve
 * @property {(error: unknown) => void} reject
 */

/** One read for everybody who asked before it was sent. */
class Group {
	started = false;
	/** @type {((start: () => void) => void) | undefined} */
	run = undefined;
	/** @type {any} */
	timer = undefined;
	constructor(/** @type {any[]} */ args, /** @type {Call} */ call) {
		this.args = args;
		this.calls = [call];
	}
	/** The lowest position of the callers. */
	since() {
		let since = this.calls[0].since;
		for (const call of this.calls) if (call.since < since) since = call.since;
		return since;
	}
}

// The data came out of JSON. What the application's own parser made of it
// cannot be copied without knowing it.
function copy(/** @type {any} */ value) {
	if (typeof value !== 'object' || value === null) return value;
	if (Array.isArray(value)) return value.map(copy);
	const prototype = Object.getPrototypeOf(value);
	if (prototype !== Object.prototype && prototype !== null) throw new TypeError('not plain data');
	const out = prototype === null ? Object.create(null) : {};
	for (const key of Object.keys(value)) {
		if (key === '__proto__') Object.defineProperty(out, key, { value: copy(value[key]), writable: true, enumerable: true, configurable: true });
		else out[key] = copy(value[key]);
	}
	return out;
}

/**
 * The part of a read after `since`. An entry that could not be decoded has no
 * number, so it counts for everybody whose part it may belong to. Callers that
 * share a read get objects of their own, since any of them may change its data
 * on the way to its client.
 * @param {ReplayHead & { entries: (ReplayEvent | null)[] }} read
 * @param {number} since
 * @param {boolean} shared
 */
function partOf({ lost, seq, epoch, floor, stale, entries }, since, shared) {
	let from = entries.length;
	let unread = 0;
	for (; from > 0; from--) {
		const entry = entries[from - 1];
		if (entry === null) unread++;
		else if (entry.seq <= since) break;
	}
	let events = /** @type {ReplayEvent[]} */ (from === 0 && !shared ? entries : entries.slice(from));
	if (unread) events = events.filter(Boolean);
	if (shared) events = events.map(event => ({ ...event, data: copy(event.data) }));
	return { lost, seq, epoch, floor, stale, events, stored: events.length + unread };
}

/**
 * Lets callers that want the same topic under the same epoch share one read.
 *
 * An event can be stored right after a read was sent. Whoever asks from then on
 * is owed it, so they wait for the next read, which goes out when this one has
 * answered. A caller that finds no read under way sends its own at once.
 *
 * `read(begin, topic, epoch, create, callerCursor)` calls `begin()` when it is
 * about to send, which closes the group and gives the position to read from.
 * It answers what the topic holds after that, in order, with null for an entry
 * it could not decode.
 *
 * @param {(begin: () => number, topic: string, epoch: unknown, create: boolean, callerCursor: boolean) =>
 *   Promise<ReplayHead & { entries: (ReplayEvent | null)[] }>} read
 */
export function createSharedReads(read) {
	/** @type {Map<string, { next: Group | null, running: number }>} */
	const topics = new Map();

	/** @param {string} key @param {{ next: Group | null, running: number }} line @param {Group} group */
	function start(key, line, group) {
		group.started = true;
		if (group.timer !== undefined) clearTimer(group.timer);
		line.running++;
		const begin = () => {
			if (line.next === group) line.next = null;
			return group.since();
		};
		const [topic, epoch, create, callerCursor] = group.args;
		read(begin, topic, epoch, create, callerCursor).then(result => answer(group, result), error => {
			for (const call of group.calls) call.reject(error);
		}).finally(() => {
			// A read that failed before it was sent has closed nothing.
			if (line.next === group) line.next = null;
			line.running--;
			const next = line.next;
			if (next !== null) { if (!next.started) next.run?.(() => start(key, line, next)); }
			else if (line.running === 0) topics.delete(key);
		});
	}

	/** @param {Group} group @param {any} result */
	function answer({ args, calls }, result) {
		const shared = calls.length > 1;
		// All parts are made before the first caller runs and can change its own.
		for (const call of calls) {
			try { call.resolve(partOf(result, call.since, shared)); }
			catch {
				const alone = new Group(args, call);
				start('', { next: null, running: 0 }, alone);
			}
		}
	}

	/**
	 * @param {string} topic @param {number} since @param {unknown} epoch
	 * @param {boolean} create @param {boolean} callerCursor
	 * @returns {Promise<ReplayHead & { events: ReplayEvent[], stored: number }>}
	 */
	return (topic, since, epoch, create, callerCursor) => new Promise((resolve, reject) => {
		const call = { since, resolve, reject };
		const key = (epoch == null ? '' : Number.isInteger(epoch) ? epoch : '?') + (create ? '+' : '-') + (callerCursor ? '+' : '-') + topic;
		let line = topics.get(key);
		if (line === undefined) topics.set(key, line = { next: null, running: 0 });
		if (line.next !== null) { line.next.calls.push(call); return; }
		const group = line.next = new Group([topic, epoch, create, callerCursor], call);
		if (line.running === 0) { start(key, line, group); return; }
		const waiting = line;
		group.run = AsyncLocalStorage.snapshot();
		group.timer = setTimer(() => {
			if (!group.started) group.run?.(() => start(key, waiting, group));
		}, NEXT_READ_MS);
		group.timer?.unref?.();
	});
}

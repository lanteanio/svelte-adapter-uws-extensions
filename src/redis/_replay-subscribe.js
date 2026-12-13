import { MAX_RESUME_TOPICS } from '../shared/caps.js';

// The same transport slot the adapter's in-memory replay plugin uses.
const SYNC_TOPIC_EPOCH = Symbol.for('adapter-uws.platform.sync-topic-epoch');
const MAX_ACTIVE = 16;
const pending = new WeakMap();

// A subscribe ack reads the epoch synchronously. Read the store before the
// hook resolves, even on a cache hit: another worker may have reset the topic.
// Share only concurrent reads and limit work across sockets on the same store.
export async function prepareReplayEpoch(platform, topic) {
	const replay = platform?.replay;
	if (typeof replay?.currentEpoch !== 'function' || typeof replay.cachedEpoch !== 'function' ||
		typeof topic !== 'string' || topic.startsWith('__')) return;
	let state = pending.get(replay);
	if (!state) {
		state = { active: 0, queue: [], reads: new Map() };
		pending.set(replay, state);
	}
	let read = state.reads.get(topic);
	if (!read) {
		if (state.reads.size >= MAX_RESUME_TOPICS) throw new RangeError('Too many replay topics awaiting subscription');
		const start = state.active < MAX_ACTIVE
			? (++state.active, Promise.resolve())
			: new Promise(resolve => state.queue.push(resolve));
		read = start.then(() => replay.currentEpoch(topic)).finally(() => {
			state.reads.delete(topic);
			if (state.queue.length) state.queue.shift()();
			else state.active--;
		});
		state.reads.set(topic, read);
	}
	const epoch = await read;
	if (typeof platform[SYNC_TOPIC_EPOCH] === 'function') platform[SYNC_TOPIC_EPOCH](topic, epoch);
}

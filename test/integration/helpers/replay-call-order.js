import { expect } from 'vitest';
import { setTimeout as delay } from 'node:timers/promises';

// Check storage and live delivery independently, without sorting either one.
// Keep reads close to the writes so a later topic can evict an older one.
export async function checkReplayOrder(store, platform, { mixed = false, topics = 100, events = 5, gapMs = 0 } = {}) {
	const expected = Array.from({ length: events }, (_, i) => [i + 1, i]);
	for (let start = 0; start < topics; start += 10) {
		const group = Array.from({ length: Math.min(10, topics - start) }, (_, i) => 'order:' + (start + i));
		await Promise.all(group.map(async topic => {
			const writes = [];
			for (let i = 0; i < events; i++) {
				if (gapMs && i) await delay(gapMs);
				if (mixed && i === 1) {
					writes.push(store.publishBatch(platform, [i, i + 1].map(data => ({ topic, event: 'step', data }))));
					i++;
				} else {
					writes.push(store.publish(platform, topic, 'step', i));
				}
			}
			await Promise.all(writes);
			const stored = await store.since(topic, 0);
			expect(stored.map(row => [row.seq, row.data]), topic + ' storage').toEqual(expected);
			const live = platform.published.filter(frame => frame.topic === topic);
			expect(live.map(frame => [frame.options?.seq, frame.data]), topic + ' delivery').toEqual(expected);
		}));
	}
}

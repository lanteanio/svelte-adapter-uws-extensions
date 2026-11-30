import { expect, it } from 'vitest';

/** Run against each durable store and its mock through the public API. */
export function replayGenerationCases(fixture) {
	it('pairs events with their generation and refuses a stale wire cursor', async () => {
		const { replay, platform } = fixture();
		const topic = 'generations';
		const empty = await replay.read(topic, 0);
		expect(empty).toEqual({ events: [], seq: 0, epoch: expect.any(Number), complete: false });
		expect(empty.epoch).toBeGreaterThan(0);
		expect(await replay.currentEpoch(topic)).toBe(empty.epoch);
		expect(await replay.read(topic, 0, empty.epoch)).toEqual({ ...empty, complete: true });
		await replay.publish(platform, topic, 'change', { n: 1 });
		const event = { topic, event: 'change', seq: 1, data: { n: 1 } };
		expect(await replay.read(topic, 0)).toEqual({ events: [event], seq: 1, epoch: empty.epoch, complete: false });
		expect(await replay.read(topic, 0, empty.epoch)).toEqual({ events: [event], seq: 1, epoch: empty.epoch, complete: true });
		for (const bad of [2, -1, 0.5, '0', NaN]) {
			expect(await replay.read(topic, bad, empty.epoch)).toEqual({ events: [], seq: 1, epoch: empty.epoch, complete: false });
		}
		await replay.clearTopic(topic);
		await replay.publish(platform, topic, 'change', { n: 2 });
		const epoch = await replay.currentEpoch(topic);
		expect(epoch).not.toBe(empty.epoch);
		expect(await replay.read(topic, 0, empty.epoch)).toEqual({ events: [], seq: 1, epoch, complete: false });
		expect(await replay.since(topic, 0, empty.epoch)).toBeNull();
		expect(await replay.since(topic, 0, String(epoch))).toBeNull();
		platform.reset();
		expect(await replay.replay({}, topic, 0, platform, 'req', empty.epoch)).toBeUndefined();
		expect(platform.sent.map(({ event, data }) => ({ event, data }))).toEqual([{ event: 'end', data: { reqId: 'req', truncated: true } }]);
	});
	it('adopts an empty generation through a clear and reports retained history after trimming', async () => {
		const { replay, platform } = fixture();
		const topic = 'generation-retention';
		const epoch = await replay.currentEpoch(topic);
		await replay.clearTopic(topic);
		expect(await replay.currentEpoch(topic)).toBe(epoch);
		const writes = Array.from({ length: 7 }, (_, i) => replay.publish(platform, topic, 'change', i));
		await Promise.all(writes);
		const result = await replay.read(topic, 0, epoch);
		expect(result.seq).toBe(7);
		expect(result.epoch).toBe(epoch);
		expect(result.complete).toBe(result.events.length === 7);
		expect((await replay.read(topic, 6, epoch)).complete).toBe(true);
	});
}

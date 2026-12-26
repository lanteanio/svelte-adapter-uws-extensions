import { expect, it } from 'vitest';
import { mockPlatform } from './mock-platform.js';

const GAP = '__realtime.gap';
const LARGE = 'x'.repeat(270_000);
const TOO_LARGE = { code: 'REPLAY_SERIALIZATION_FAILED' };

/** The topics a platform was told to load again, in order. */
export const gaps = platform => platform.published.filter(({ event }) => event === GAP).map(({ topic }) => topic);

/**
 * What a store does about an event that it did not store. `open()` gives two
 * servers with one store each on the same backend, a third store that sends the
 * events it cannot store, and `refuse(on)` for the writes of the first server.
 *
 * @param {() => Promise<{ writer: any, sender: any, other: any, refuse: (on: boolean) => any }>} open
 * @param {(ms: number) => Promise<any>} wait
 */
export function replayLossCases(open, wait) {
	it('has the pages load again and calls no older cursor complete after an event that is too large', async () => {
		const { writer, sender, other } = await open(), platform = mockPlatform();
		await writer.publish(platform, 'flag', 'set', true);
		await writer.publish(platform, 'log', 'add', 1, { seq: 10 });
		expect([writer.tellsLostEvents, sender.tellsLostEvents]).toEqual([true, true]);
		const topics = ['flag', 'log', 'empty'], old = {};
		for (const topic of topics) old[topic] = await other.currentEpoch(topic);
		await expect(writer.publish(platform, 'flag', 'set', LARGE)).rejects.toMatchObject(TOO_LARGE);
		await expect(writer.publish(platform, 'log', 'add', LARGE, { seq: 40 })).rejects.toMatchObject(TOO_LARGE);
		await expect(writer.publish(platform, 'empty', 'add', 1n)).rejects.toMatchObject(TOO_LARGE);

		// At once on the server that lost them.
		expect(await writer.read('flag', 1, old.flag)).toMatchObject({ complete: false, events: [] });
		expect((await writer.read('log', 10)).complete).toBe(false);
		expect(await writer.since('empty', 0, old.empty)).toBeNull();
		expect(await writer.gap('flag', 1)).toEqual({ truncated: true, missingFrom: 2 });

		await wait(2000);
		expect(gaps(platform).sort()).toEqual([...topics].sort());
		expect(platform.published.at(-1)).toMatchObject({ data: { source: 'replay', reason: 'publish-incomplete' }, options: { seq: false, jitterMs: 2000 } });

		// And on another one, which never heard of them.
		for (const topic of ['flag', 'empty']) {
			expect(await other.since(topic, topic === 'flag' ? 1 : 0, old[topic])).toBeNull();
			expect((await other.read(topic, topic === 'flag' ? 1 : 0, old[topic])).complete).toBe(false);
		}
		expect((await other.read('log', 10)).complete).toBe(false);

		// The entries and the numbers stay.
		expect((await other.read('flag', 0)).events).toEqual([{ seq: 1, topic: 'flag', event: 'set', data: true }]);
		const epoch = await other.currentEpoch('flag');
		expect(await writer.read('flag', 1, epoch)).toMatchObject({ complete: true, seq: 1 });
		await writer.publish(platform, 'flag', 'set', false);
		expect(platform.published.at(-1).options).toMatchObject({ seq: 2, epoch });
		// The refused number can be repeated.
		await writer.publish(platform, 'log', 'add', 2, { seq: 40 });
		expect((await other.read('log', 39)).complete).toBe(false);
		expect((await other.read('log', 40)).complete).toBe(true);
	});

	it('waits with both until the store accepts writes again', async () => {
		const { writer, sender, other, refuse } = await open(), platform = mockPlatform();
		await writer.publish(platform, 'stored', 'add', 1);
		const old = { stored: await other.currentEpoch('stored'), empty: await other.currentEpoch('empty') };
		await refuse(true);
		for (let i = 2; i < 5; i++) expect((await writer.publish(platform, 'stored', 'add', i)).outcome).toBe('storage-rejected');
		expect((await sender.publish(platform, 'empty', 'add', 5)).outcome).toBe('degraded');
		// Nobody ever asked for the epoch of this one, so the store knows nothing about it.
		await writer.publish(platform, 'fresh', 'add', 6);
		await wait(4500);
		expect(gaps(platform)).toEqual([]);
		expect(platform.published.map(({ data }) => data)).toEqual([1, 5]);
		await refuse(false);
		await wait(6000);
		expect(gaps(platform).sort()).toEqual(['empty', 'fresh', 'stored']);
		expect((await other.read('stored', 1, old.stored)).complete).toBe(false);
		expect((await other.read('empty', 0, old.empty)).complete).toBe(false);
		expect(await other.read('stored', 0, await other.currentEpoch('stored'))).toMatchObject({ complete: true, seq: 1 });
	});

	it('shares one new epoch among the servers that lost events of a topic', async () => {
		const { writer, other } = await open(), platform = mockPlatform();
		await writer.publish(platform, 'room', 'add', 1);
		const old = await other.currentEpoch('room');
		await expect(writer.publish(platform, 'room', 'add', 1n)).rejects.toMatchObject(TOO_LARGE);
		await expect(other.publish(platform, 'room', 'add', 1n)).rejects.toMatchObject(TOO_LARGE);
		await wait(2000);
		const epoch = writer.cachedEpoch('room');
		expect(epoch).not.toBe(old);
		expect(other.cachedEpoch('room')).toBe(epoch);
		expect(await other.currentEpoch('room')).toBe(epoch);
		// A later loss is no longer covered by it.
		await expect(other.publish(platform, 'room', 'add', 1n)).rejects.toMatchObject(TOO_LARGE);
		await wait(10_000);
		expect(await writer.currentEpoch('room')).not.toBe(epoch);
	});

	it('takes neither a refused call nor a stored event for a loss', async () => {
		const { writer, other } = await open(), platform = mockPlatform();
		await writer.publish(platform, 'log', 'add', 1, { seq: 10 });
		const old = await other.currentEpoch('log');
		await expect(writer.publish(platform, 'log', 'add', 1, { seq: 9 })).rejects.toMatchObject({ code: 'REPLAY_SEQ_NOT_INCREASING' });
		await expect(writer.publish(platform, 'log', 'add', 1)).rejects.toMatchObject({ code: 'REPLAY_SEQ_MODE' });
		await expect(writer.publish(platform, 'log', 'add', 1, { seq: 'eleven' })).rejects.toThrow('positive integer');
		await expect(writer.publish({ get publish() { throw new Error('lookup'); } }, 'log', 'add', 1, { seq: 12 })).rejects.toThrow('lookup');
		await expect(writer.publish({}, 'log', 'add', 1, { seq: 12 })).rejects.toThrow('must be a function');
		await wait(2000);
		expect(gaps(platform)).toEqual([]);
		expect(await other.currentEpoch('log')).toBe(old);
		// Stored, but it reached no page: they load again, and the cursors stay good.
		const failing = { ...platform, publish(topic, event, ...rest) {
			if (event !== GAP) throw new Error('fan-out');
			return platform.publish(topic, event, ...rest);
		} };
		expect((await writer.publish(failing, 'log', 'add', 2, { seq: 11 })).outcome).toBe('fanout-failed');
		await wait(2000);
		expect(gaps(platform)).toEqual(['log']);
		expect(await other.currentEpoch('log')).toBe(old);
		expect((await other.read('log', 10)).events).toHaveLength(1);
	});
}

/** The dedup of `publishIdempotent` beside a new epoch. */
export function replayLossRequestCases(open, wait) {
	it('still knows earlier requests after a new epoch, also when maxTopics dropped the topic since', async () => {
		const { writer, other } = await open(), platform = mockPlatform();
		const send = store => store.publishIdempotent(platform, 'requests', 'add', 1, { producerId: 'p', requestId: 'r' });
		expect(await send(writer)).toEqual({ seq: 1, isDuplicate: false });
		const old = await other.currentEpoch('requests');
		await expect(writer.publishIdempotent(platform, 'requests', 'add', LARGE, { producerId: 'p', requestId: 'large' })).rejects.toMatchObject(TOO_LARGE);
		await wait(2000);
		expect(gaps(platform)).toEqual(['requests']);
		expect(await other.currentEpoch('requests')).not.toBe(old);
		expect(await send(other)).toEqual({ seq: 1, isDuplicate: true });
		await writer.publish(platform, 'requests', 'add', 2);
		expect(await send(other)).toEqual({ seq: 1, isDuplicate: true });
		// The stores keep three topics.
		for (const topic of ['a', 'b', 'c']) { await wait(20); await writer.publish(platform, topic, 'add', 1); }
		expect(await send(other)).toEqual({ seq: 1, isDuplicate: true });
		expect(await other.seq('requests')).toBe(2);
		await expect(writer.publish(platform, 'requests', 'add', 1n)).rejects.toMatchObject(TOO_LARGE);
		await wait(10_000);
		expect(await send(other)).toEqual({ seq: 1, isDuplicate: true });
		await writer.publish(platform, 'requests', 'add', 3);
		expect(await send(other)).toEqual({ seq: 1, isDuplicate: true });
		await writer.clearTopic('requests');
		expect(await send(other)).toEqual({ seq: 1, isDuplicate: false });
	});
}

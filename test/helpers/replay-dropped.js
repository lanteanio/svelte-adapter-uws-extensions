// What a store keeps of a topic it dropped, run against each store and its mock.
import { expect, it } from 'vitest';
import { subscribedWs } from './mock-ws.js';
import { setOperationalEventSink } from '../../src/shared/diagnostic.js';
import { extensionsErrorDefinition } from '../../src/error-registry.js';

const FIRST_REPORTS = Symbol.for('svelte-adapter-uws-extensions.first-reports.v1');

/**
 * @param {() => { create: (options: object) => any, platform: any, warning: string, settled?: () => Promise<void>, expireRecords: (topics: string[]) => Promise<void>, expireEvents?: (replay: any, topic: string) => Promise<void> }} fixture
 *   `expireRecords` lets the day of the given dropped topics pass, `expireEvents`
 *   the ttlSeconds of a topic.
 */
export function replayDroppedCases(fixture) {
	/** The frames `replay()` sends: the numbers of the messages, then how it ended. */
	async function answer(replay, platform, topic, since, epoch) {
		platform.reset();
		const covered = await replay.replay(subscribedWs(topic), topic, since, platform, 'r', epoch);
		const last = platform.sent.at(-1);
		return [...platform.sent.filter(frame => frame.event === 'msg').map(frame => frame.data.seq), last.data.truncated ? 'truncated' : last.event, covered];
	}
	async function publish(replay, platform, topic, data, options) {
		const result = await replay.publish(platform, topic, 'said', data, options);
		expect(result).toMatchObject({ outcome: 'committed' });
		return platform.published.at(-1).options;
	}
	/** Two topics with one place: each event drops the other one. */
	async function rig(options = {}) {
		const { create, platform, settled, ...rest } = fixture();
		const replay = create({ maxTopics: 1, ...options });
		await publish(replay, platform, 'seed', 0);
		await settled?.();
		return { replay, platform, ...rest, say: (topic, data, seq) => publish(replay, platform, topic, data, seq && { seq }) };
	}

	it('goes on with the numbers and the epoch of every dropped topic', async () => {
		const { create, platform, settled } = fixture();
		const replay = create({ maxTopics: 100 });
		const names = Array.from({ length: 600 }, (_, i) => 'board-' + i), known = new Map();
		for (const name of names) known.set(name, await publish(replay, platform, name, 0));
		await settled?.();
		expect(new Set([...known.values()].map(({ epoch }) => epoch)).size).toBe(600);
		for (let i = 0; i < 150; i++) {
			const name = names[(i * 377 + (i >> 2)) % 600], { seq, epoch } = known.get(name);
			const next = await publish(replay, platform, name, i);
			expect(next).toEqual({ seq: seq + 1, epoch });
			known.set(name, next);
		}
		for (const [name, { seq, epoch }] of known) {
			expect(await replay.seq(name)).toBe(seq);
			expect(await replay.currentEpoch(name)).toBe(epoch);
			expect(await replay.read(name, seq, epoch)).toEqual({ events: [], seq, epoch, complete: true });
		}
	});

	it('lets only the last number of a dropped topic pass', async () => {
		const { replay, platform, say } = await rig();
		await say('room', 1); await say('room', 2);
		const { seq, epoch } = await say('room', 3);
		await say('other', 1);
		expect(seq).toBe(3);
		const gone = async () => {
			expect(await answer(replay, platform, 'room', 3, epoch)).toEqual(['end', 3]);
			expect(await answer(replay, platform, 'room', 3)).toEqual(['end', 3]);
			for (const since of [0, 1, 2]) {
				expect((await answer(replay, platform, 'room', since, epoch))[0]).toBe('truncated');
				expect(await replay.read('room', since, epoch)).toEqual({ events: [], seq: 3, epoch, complete: false });
				expect(await replay.since('room', since, epoch)).toBeNull();
			}
			expect((await answer(replay, platform, 'room', 4, epoch))[0]).toBe('truncated');
			expect(await answer(replay, platform, 'room', 3, epoch + 1)).toEqual(['rehydrate', undefined]);
			expect(await replay.since('room', 3, epoch)).toEqual([]);
			expect(await replay.gap('room', 2)).toEqual({ truncated: true, missingFrom: 3 });
			expect(await replay.gap('room', 3)).toEqual({ truncated: false, missingFrom: null });
			const resumed = await replay.resumeHook()(subscribedWs('room'), { lastSeenSeqs: { room: 3 }, lastSeenEpochs: { room: epoch }, platform });
			expect(resumed).toEqual({ room: 3 });
		};
		await gone();
		// Reads neither bring the topic back nor change its record.
		await gone();
		expect(await say('room', 4)).toEqual({ seq: 4, epoch });
		expect(await answer(replay, platform, 'room', 3, epoch)).toEqual([4, 'end', 4]);
		expect(await answer(replay, platform, 'room', 2, epoch)).toEqual([4, 'truncated', 4]);
	});

	it('keeps the numbering of the caller and raises its lower bound', async () => {
		const { replay, platform, say } = await rig();
		await say('log', 1, 10); await say('log', 2, 20);
		const { epoch } = await say('log', 3, 30);
		await say('other', 1);
		expect(await replay.read('log', 30)).toMatchObject({ seq: 30, epoch, complete: true });
		expect(await replay.read('log', 20)).toMatchObject({ events: [], seq: 30, complete: false });
		expect((await answer(replay, platform, 'log', 20, epoch))[0]).toBe('truncated');
		expect(await replay.since('log', 20, epoch)).toBeNull();
		expect(await replay.gap('log', 29)).toEqual({ truncated: true, missingFrom: 30 });
		await expect(replay.publish(platform, 'log', 'said', 0)).rejects.toMatchObject({ code: 'REPLAY_SEQ_MODE' });
		await expect(replay.publish(platform, 'log', 'said', 0, { seq: 30 })).rejects.toMatchObject({ code: 'REPLAY_SEQ_NOT_INCREASING' });
		expect(await say('log', 4, 45)).toEqual({ seq: 45, epoch });
		expect(await replay.read('log', 30)).toMatchObject({ seq: 45, complete: true, events: [{ seq: 45 }] });
		expect(await replay.read('log', 29)).toMatchObject({ seq: 45, complete: false });
		await say('other', 2);
		await expect(replay.publish(platform, 'other', 'said', 0, { seq: 9 })).rejects.toMatchObject({ code: 'REPLAY_SEQ_MODE' });
	});

	it('starts a new epoch on clearTopic() and clear(), also for a dropped topic', async () => {
		const { replay, platform, say } = await rig();
		await say('room', 1);
		const { epoch } = await say('room', 2);
		await say('other', 1);
		await replay.clearTopic('room');
		const cleared = await replay.currentEpoch('room');
		expect(cleared).not.toBe(epoch);
		expect(await replay.seq('room')).toBe(0);
		expect(await answer(replay, platform, 'room', 2, epoch)).toEqual(['rehydrate', undefined]);
		// Cleared, dropped and published again: still the epoch of the clear.
		await say('other', 2);
		expect(await replay.currentEpoch('room')).toBe(cleared);
		expect(await say('room', 3)).toEqual({ seq: 1, epoch: cleared });

		await say('other', 3);
		await replay.clear();
		expect(await replay.seq('room')).toBe(0);
		const after = await say('room', 4);
		expect(after.seq).toBe(1);
		expect([epoch, cleared]).not.toContain(after.epoch);
		await replay.clearTopic('room');
		expect(await say('log', 1, 10)).toMatchObject({ seq: 10 });
		await say('other', 4);
		await replay.clearTopic('log');
		expect(await say('log', 2)).toMatchObject({ seq: 1 });
	});

	it('forgets a dropped topic after its day and counts from 1 in a new epoch', async () => {
		const { replay, platform, say, expireRecords } = await rig();
		await say('room', 1);
		const { epoch } = await say('room', 2);
		await say('log', 1, 10);
		await say('audit', 1, 10);
		await say('other', 1);
		await expireRecords(['room', 'log', 'audit']);
		expect(await replay.seq('room')).toBe(0);
		expect(await answer(replay, platform, 'room', 2, epoch)).toEqual(['rehydrate', undefined]);
		const next = await say('room', 3);
		expect(next.seq).toBe(1);
		expect(next.epoch).not.toBe(epoch);
		expect(await say('log', 2)).toMatchObject({ seq: 1 });

		// A server read opens the next generation, and the first event takes it.
		await say('other', 2);
		await expireRecords(['room', 'log']);
		const vacant = await replay.currentEpoch('room');
		expect(vacant).not.toBe(next.epoch);
		expect(await replay.read('room', 0, vacant)).toMatchObject({ seq: 0, complete: true });
		expect(await say('room', 4)).toEqual({ seq: 1, epoch: vacant });
		const { epoch: opened } = await replay.read('audit', 0);
		expect(await replay.read('audit', 0, opened)).toMatchObject({ seq: 0, complete: true });
		expect(await say('audit', 2)).toEqual({ seq: 1, epoch: opened });
	});

	it('starts a batch at 1 when the day of its topics is over', async () => {
		const { replay, platform, say, expireRecords } = await rig();
		if (!replay.publishBatch) return;
		await say('room', 1);
		const { epoch } = await say('room', 2);
		await say('log', 1, 10);
		await say('other', 1);
		await expireRecords(['room', 'log']);
		await replay.publishBatch(platform, ['room', 'log', 'room'].map((topic, data) => ({ topic, event: 'said', data })));
		expect(await replay.seq('room')).toBe(2);
		expect(await replay.seq('log')).toBe(1);
		expect(await replay.currentEpoch('room')).not.toBe(epoch);
		expect(await say('log', 2)).toMatchObject({ seq: 2 });
	});

	it('keeps the place of a topic whose events expired', async () => {
		const { create, platform, expireEvents } = fixture();
		if (!expireEvents) return;
		const replay = create({ maxTopics: 10, ttlSeconds: 60 });
		await publish(replay, platform, 'room', 1);
		const { epoch } = await publish(replay, platform, 'room', 2);
		await publish(replay, platform, 'log', 1, { seq: 10 });
		await publish(replay, platform, 'log', 2, { seq: 20 });
		await expireEvents(replay, 'room');
		await expireEvents(replay, 'log');
		expect(await answer(replay, platform, 'room', 2, epoch)).toEqual(['end', 2]);
		expect((await answer(replay, platform, 'room', 1, epoch))[0]).toBe('truncated');
		expect(await replay.read('log', 20)).toMatchObject({ seq: 20, complete: true });
		expect(await replay.read('log', 10)).toMatchObject({ seq: 20, complete: false });
		expect(await publish(replay, platform, 'room', 3)).toEqual({ seq: 3, epoch });
		expect(await answer(replay, platform, 'room', 1, epoch)).toEqual([3, 'truncated', 3]);
		await publish(replay, platform, 'log', 3, { seq: 30 });
		expect(await replay.read('log', 20)).toMatchObject({ seq: 30, complete: true, events: [{ seq: 30 }] });
		expect(await replay.read('log', 19)).toMatchObject({ complete: false });
	});

	it('warns once when dropped topics keep getting events, and not about quiet ones', async () => {
		const { create, platform, warning, settled, expireEvents } = fixture();
		delete globalThis[FIRST_REPORTS];
		const records = [], { event } = extensionsErrorDefinition(warning);
		const dispose = setOperationalEventSink(record => { if (record.event === event) records.push(record); });
		try {
			const replay = create({ maxTopics: 12 });
			for (let i = 0; i < 40; i++) await publish(replay, platform, 'order-' + i, 0);
			await settled?.();
			for (let i = 0; i < 11; i++) await publish(replay, platform, 'order-' + i, 1);
			expect(records).toEqual([]);
			for (let i = 11; i < 25; i++) await publish(replay, platform, 'order-' + i, 1);
			expect(records.map(({ attributes }) => attributes)).toEqual([{ maxTopics: 12 }]);
			if (!expireEvents) return;
			// Topics that lost their events to ttlSeconds say nothing about the limit.
			delete globalThis[FIRST_REPORTS];
			records.length = 0;
			const expiring = create({ maxTopics: 12, ttlSeconds: 60 });
			const names = Array.from({ length: 24 }, (_, i) => 'idle-' + i);
			for (const name of names) {
				await publish(expiring, platform, name, 0);
				await expireEvents(expiring, name);
			}
			for (const name of names) await publish(expiring, platform, name, 1);
			for (const name of names) expect(await expiring.seq(name)).toBe(2);
			expect(records).toEqual([]);
		} finally {
			dispose();
			delete globalThis[FIRST_REPORTS];
		}
	});
}

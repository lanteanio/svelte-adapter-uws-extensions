import { trackedUnsubscribe } from 'svelte-adapter-uws/subscriptions';
import { subscribedWs } from './mock-ws.js';
import { expect, it, vi } from 'vitest';
import { SEND_BURST } from '../../src/shared/send-burst.js';

/** Interpose at exactly one atomic read, whether it runs directly or in a pipeline. */
export function interceptReplayRead(client, around) {
	const original = client.redis.eval.bind(client.redis);
	client.redis.eval = (...args) => {
		if (!/-- REPLAY_(?:STREAM_)?READ_V1/.test(args[0])) return original(...args);
		client.redis.eval = original;
		return around(() => original(...args));
	};
}

/** Run against each durable store and its mock through the public API. */
export function replayGenerationCases(fixture) {
	it('publishes the allocated sequence and generation together across a topic reset', async () => {
		const { replay, platform } = fixture();
		const cold = 'live-generation-first-write';
		expect(replay.cachedEpoch(cold)).toBe(0);
		await replay.publish(platform, cold, 'change', 0);
		expect(replay.cachedEpoch(cold)).toBe(platform.published.at(-1).options.epoch);
		const topic = 'live-generation-reset';
		for (let generation = 0; generation < 2; generation++) {
			const vacant = await replay.currentEpoch(topic);
			await replay.publish(platform, topic, 'change', generation);
			const live = platform.published.at(-1).options;
			expect(live).toEqual({ seq: 1, epoch: vacant });
			expect(await replay.read(topic, live.seq, live.epoch)).toMatchObject({ complete: true, seq: 1, epoch: vacant });
			await replay.clearTopic(topic);
			expect(await replay.currentEpoch(topic)).not.toBe(vacant);
			expect(await replay.read(topic, live.seq, live.epoch)).toMatchObject({ complete: false, events: [] });
		}
	});

	it('refuses an old live cursor after a reset counts past it but continues a current cursor', async () => {
		const { replay, platform } = fixture();
		const topic = 'live-generation-reuse';
		for (let i = 1; i <= 3; i++) await replay.publish(platform, topic, 'change', i);
		const previous = platform.published.at(-1).options;
		await replay.clearTopic(topic);
		for (let i = 1; i <= 3; i++) await replay.publish(platform, topic, 'change', i);
		const current = platform.published.at(-1).options;
		expect(current.seq).toBe(previous.seq);
		expect(current.epoch).not.toBe(previous.epoch);
		await replay.publish(platform, topic, 'change', 4);
		expect(await replay.read(topic, previous.seq, previous.epoch)).toEqual({
			seq: 4, epoch: current.epoch, complete: false, events: []
		});
		expect(await replay.read(topic, current.seq, current.epoch)).toMatchObject({
			seq: 4, epoch: current.epoch, complete: true, events: [{ seq: 4, data: 4 }]
		});
	});

	it('rehydrates with a null epoch after clear until a new generation exists', async () => {
		const { replay, platform } = fixture();
		const topic = 'deleted-generation';
		await replay.publish(platform, topic, 'change', 1);
		const { seq, epoch } = platform.published.at(-1).options;
		await replay.clear();
		platform.reset();
		const request = id => replay.replay(subscribedWs(topic), topic, seq, platform, id, epoch);
		expect(await request('missing')).toBeUndefined();
		expect(await request('still-missing')).toBeUndefined();
		const vacant = await replay.currentEpoch(topic);
		expect(vacant).toBeGreaterThan(0);
		expect(await request('vacant')).toBeUndefined();
		expect(platform.sent.map(({ event, data }) => ({ event, data }))).toEqual([
			{ event: 'rehydrate', data: { reqId: 'missing', epoch: null } },
			{ event: 'rehydrate', data: { reqId: 'still-missing', epoch: null } },
			{ event: 'rehydrate', data: { reqId: 'vacant', epoch: vacant } }
		]);
	});

	it('reports a cleared counter to preflight and ends an epoch-less wire replay plainly', async () => {
		const { replay, platform } = fixture();
		const topic = 'cleared-counter';
		for (let i = 0; i < 5; i++) await replay.publish(platform, topic, 'change', i);
		const previous = await replay.currentEpoch(topic);
		await replay.clearTopic(topic);
		expect(await replay.gap(topic, 5)).toEqual({ truncated: true, missingFrom: 6 });
		const vacant = await replay.read(topic, 5);
		expect(vacant).toEqual({ events: [], seq: 0, epoch: expect.any(Number), complete: false });
		expect(vacant.epoch).not.toBe(previous);
		platform.reset();
		await replay.replay(subscribedWs(topic), topic, 5, platform, 'legacy');
		await replay.replay(subscribedWs(topic), topic, 5, platform, 'stale', previous);
		expect(platform.sent.map(({ event, data }) => ({ event, data }))).toEqual([
			{ event: 'end', data: { reqId: 'legacy' } },
			{ event: 'rehydrate', data: { reqId: 'stale', epoch: vacant.epoch } }
		]);
	});

	it('checks the epoch of an integer position beyond the wire sequence range', async () => {
		const { replay, platform } = fixture();
		const topic = 'wide-position';
		await replay.publish(platform, topic, 'change', 1);
		const previous = await replay.currentEpoch(topic);
		await replay.clearTopic(topic);
		await replay.publish(platform, topic, 'change', 2);
		const current = await replay.currentEpoch(topic);
		for (const since of [2 ** 53, Number.MAX_VALUE]) {
			expect(await replay.since(topic, since, previous)).toBeNull();
			expect(await replay.since(topic, since, current)).toEqual([]);
			expect(await replay.since(topic, since)).toEqual([]);
		}
		expect(await replay.since(topic, -1, previous)).toEqual([]);
	});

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
		expect(await replay.replay(subscribedWs(topic), topic, 0, platform, 'req', empty.epoch)).toBeUndefined();
		expect(platform.sent.map(({ event, data }) => ({ event, data }))).toEqual([{ event: 'rehydrate', data: { reqId: 'req', epoch } }]);
	});
	it('adopts an empty generation through a clear and reports retained history after trimming', async () => {
		const { replay, platform } = fixture();
		const topic = 'generation-retention';
		const epoch = await replay.currentEpoch(topic);
		await replay.clearTopic(topic);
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
	it('answers since() with an epoch from the messages read() calls complete', async () => {
		const { replay, platform } = fixture();
		const name = 'since-loss';
		for (let i = 1; i <= 8; i++) await replay.publish(platform, name, 'msg', i);
		const epoch = await replay.currentEpoch(name);
		const kept = [];
		for (let cursor = 0; cursor <= 8; cursor++) {
			const { events, complete } = await replay.read(name, cursor, epoch);
			expect(await replay.since(name, cursor, epoch), 'after ' + cursor).toEqual(complete ? events : null);
			if (complete) kept.push(events.length);
		}
		// A real stream trims whole nodes, so it may hold more than the configured five.
		const held = (await replay.since(name, 0)).map(m => m.seq);
		expect(held.slice(-5)).toEqual([4, 5, 6, 7, 8]);
		expect(kept).toEqual(Array.from({ length: held.length + 1 }, (_, i) => held.length - i));
		expect(await replay.since(name, 9, epoch)).toEqual([]);
	});
	it('stores caller numbering exactly, rejects mixed writes and distinguishes gaps from loss', async () => {
		const { replay, platform } = fixture();
		const name = 'caller-seq';
		const base = Number.MAX_SAFE_INTEGER - 20;
		await replay.publish(platform, name, 'msg', 'first', { seq: BigInt(base) });
		const epoch = await replay.currentEpoch(name);
		for (const seq of [base + 2, base + 4, base + 6, base + 8, base + 14, Number.MAX_SAFE_INTEGER]) {
			await replay.publish(platform, name, 'msg', seq, { seq });
		}
		expect(await replay.seq(name)).toBe(Number.MAX_SAFE_INTEGER);
		const expected = [base + 4, base + 6, base + 8, base + 14, Number.MAX_SAFE_INTEGER];
		expect((await replay.since(name, base + 2, epoch)).map(m => m.seq)).toEqual(expected);
		expect(await replay.since(name, base, epoch)).toBeNull();
		expect((await replay.since(name, base)).map(m => m.seq)).toEqual(expected);
		for (const supplied of [undefined, epoch + 1]) {
			const older = await replay.read(name, base, supplied);
			expect(older).toMatchObject({ seq: Number.MAX_SAFE_INTEGER, epoch, complete: false });
			const current = await replay.read(name, base + 2, supplied);
			expect(current.complete).toBe(true);
			expect(current.events.map(m => m.seq)).toEqual(expected);
		}
		expect(await replay.since(name, 0, epoch + 1)).toBeNull();
		expect(await replay.gap(name, base + 2)).toEqual({ truncated: false, missingFrom: null });
		expect(await replay.gap(name, base)).toEqual({ truncated: true, missingFrom: base + 1 });
		await expect(replay.publish(platform, name, 'msg', 1)).rejects.toMatchObject({ code: 'REPLAY_SEQ_MODE' });
		await expect(replay.publish(platform, name, 'msg', 1, { seq: base })).rejects.toMatchObject({ code: 'REPLAY_SEQ_NOT_INCREASING', name: 'RangeError' });
		await expect(replay.publish(platform, name, 'msg', 1, { seq: 2n ** 53n })).rejects.toThrow("9007199254740992n exceeds the wire's safe-integer range");
		await expect(replay.publish(platform, name, 'msg', 1, { relay: false })).rejects.toThrow('a platform.publish option');
		await expect(replay.publish(platform, name, 'msg', 1, [1])).rejects.toThrow('options must be a plain object');
		platform.reset();
		await replay.replay(subscribedWs(name), name, base + 2, platform, 'req');
		expect(platform.sent.filter(frame => frame.event === 'msg').map(frame => frame.data.seq)).toEqual(expected);
		expect(platform.sent.at(-1).data).toEqual({ reqId: 'req' });
		await replay.clearTopic(name);
		platform.reset();
		await replay.replay(subscribedWs(name), name, base, platform, 'empty');
		expect(platform.sent.map(({ event, data }) => ({ event, data }))).toEqual([{ event: 'end', data: { reqId: 'empty' } }]);
		platform.reset();
		await replay.replay(subscribedWs(name), name, base, platform, 'stale', epoch);
		expect(platform.sent.map(({ event, data }) => ({ event, data }))).toEqual([{ event: 'rehydrate', data: { reqId: 'stale', epoch: await replay.currentEpoch(name) } }]);

		await replay.publish(platform, name, 'msg', 1);
		await expect(replay.publish(platform, name, 'msg', 1, { seq: 9 })).rejects.toMatchObject({ code: 'REPLAY_SEQ_MODE' });
	});

	it.each([['its own numbers', undefined], ['the caller\'s numbers', 10]])('checks the name of the last seen message on a topic with %s', async (_, step) => {
		const { replay, platform } = fixture();
		const topic = 'last-seen-' + (step ?? 'own'), at = n => n * (step ?? 1);
		for (const n of [1, 2, 3, 4]) await replay.publish(platform, topic, n === 2 ? 'moved' : 'said', n, step && { seq: at(n) });
		const { epoch } = platform.published.at(-1).options;
		async function answer(since, event, given = epoch) {
			platform.reset();
			const covered = await replay.replay(subscribedWs(topic), topic, since, platform, 'r', given, event);
			const end = platform.sent.at(-1);
			expect(end.event).toBe('end');
			return { got: platform.sent.filter(m => m.event === 'msg').map(m => m.data.data), truncated: end.data.truncated ?? false, covered };
		}
		for (const given of [epoch, null]) {
			expect(await answer(at(2), 'moved', given)).toEqual({ got: [3, 4], truncated: false, covered: at(4) });
			expect(await answer(at(4), 'said', given)).toEqual({ got: [], truncated: false, covered: at(4) });
			// Numbers of platform.publish(): inside the buffer's range, at its end and past it.
			expect(await answer(at(2), 'typing', given)).toEqual({ got: [3, 4], truncated: true, covered: at(4) });
			expect(await answer(at(4), 'typing', given)).toEqual({ got: [], truncated: true, covered: undefined });
			expect(await answer(at(4) + 7, 'typing', given)).toEqual({ got: [], truncated: true, covered: undefined });
			expect(await answer(at(4) + 7, undefined, given)).toEqual({ got: [], truncated: true, covered: undefined });
			// Without a name the answer is the one of a client that cannot give it.
			expect(await answer(at(2), undefined, given)).toEqual({ got: [3, 4], truncated: false, covered: at(4) });
		}
		if (step) expect(await answer(25, 'said')).toMatchObject({ got: [3, 4], truncated: true });
		await replay.clearTopic(topic);
		expect(await answer(3, 'typing', null)).toMatchObject({ got: [], truncated: false });
	});

	it('sends the frames of one answer in one burst, and the same frames without the slot', async () => {
		const { replay, platform } = fixture();
		const topic = 'burst';
		for (let i = 1; i <= 4; i++) await replay.publish(platform, topic, 'said', i);
		const { epoch } = platform.published.find(message => message.topic === topic).options;
		let inside = false, grouped = [];
		const burst = vi.fn((_ws, frames) => {
			inside = true;
			try { frames(); } finally { inside = false; }
		});
		const send = platform.send.bind(platform);
		let onSend = () => {};
		const sending = vi.spyOn(platform, 'send').mockImplementation((ws, to, event, data) => {
			grouped.push(inside);
			onSend(ws, data);
			return send(ws, to, event, data);
		});
		/** The answer with the slot and without it: equal, and in one burst unless it is a single frame. */
		async function answers(run) {
			const seen = [];
			for (const slot of [burst, undefined]) {
				if (slot) platform[SEND_BURST] = slot;
				else delete platform[SEND_BURST];
				platform.reset();
				burst.mockClear();
				grouped = [];
				const ws = subscribedWs(topic);
				const covered = await run(ws).catch(error => error.message);
				const frames = platform.sent.map(({ event, data }) => [event, data?.data ?? data?.code ?? data?.truncated]);
				if (slot && frames.length > 1) expect(burst).toHaveBeenCalledExactlyOnceWith(ws, expect.any(Function));
				else expect(burst).not.toHaveBeenCalled();
				expect(new Set(grouped)).toEqual(new Set([Boolean(slot && frames.length > 1)]));
				seen.push({ frames, covered });
			}
			expect(seen[0]).toEqual(seen[1]);
			return seen[0];
		}
		const messages = [1, 2, 3, 4].map(n => ['msg', n]), end = ['end', undefined];
		try {
			expect(await answers(ws => replay.replay(ws, topic, 0, platform, 'r'))).toEqual({ frames: [...messages, end], covered: 4 });
			expect(await answers(ws => replay.replay(ws, topic, 4, platform, 'r'))).toEqual({ frames: [end], covered: 4 });
			expect(await answers(ws => replay.replay(ws, topic, 9, platform, 'r', epoch))).toEqual({ frames: [['truncated', undefined], ['end', true]], covered: undefined });
			expect(await answers(ws => replay.resumeHook()(ws, { lastSeenSeqs: { [topic]: 1 }, platform }).then(() => undefined)))
				.toMatchObject({ frames: [...messages.slice(1), end] });
			// The topic is gone after the second message: a refusal, and nothing after it.
			onSend = (ws, data) => { if (data?.data === 2) trackedUnsubscribe(ws, topic); };
			expect(await answers(ws => replay.replay(ws, topic, 0, platform, 'r'))).toEqual({ frames: [...messages.slice(0, 2), ['denied', 'FORBIDDEN']], covered: undefined });
			onSend = (_ws, data) => { if (data?.data === 3) throw new Error('from the socket'); };
			expect(await answers(ws => replay.replay(ws, topic, 0, platform, 'r'))).toMatchObject({ frames: messages.slice(0, 2), covered: 'from the socket' });
		} finally {
			sending.mockRestore();
			delete platform[SEND_BURST];
		}
	});

	it('stores omitted data as null and refuses unrepresentable payloads before claiming their sequence', async () => {
		const { replay, platform } = fixture();
		const topic = 'caller-null';
		await replay.publish(platform, topic, 'msg', undefined, { seq: 10 });
		expect(await replay.since(topic, 0)).toEqual([{ topic, event: 'msg', data: null, seq: 10 }]);
		platform.reset();
		for (const data of [() => {}, Symbol('no JSON'), { toJSON: () => undefined }]) {
			await expect(replay.publish(platform, topic, 'msg', data, { seq: 20 })).rejects.toThrow();
		}
		expect(await replay.seq(topic)).toBe(10);
		expect(platform.published).toHaveLength(0);
		await replay.publish(platform, topic, 'msg', null, { seq: 20 });
		expect(await replay.seq(topic)).toBe(20);
	});

	it('lets exactly one publisher claim a caller sequence and refuses all competing writes', async () => {
		const { replay, platform } = fixture();
		const name = 'caller-race';
		await replay.publish(platform, name, 'created', 'first', { seq: 100 });
		const attempts = await Promise.allSettled(Array.from({ length: 10 }, (_, n) =>
			replay.publish(platform, name, 'created', n, { seq: 301 })));
		expect(attempts.filter(x => x.status === 'fulfilled')).toHaveLength(1);
		for (const attempt of attempts.filter(x => x.status === 'rejected')) {
			expect(attempt.reason).toMatchObject({ name: 'RangeError', code: 'REPLAY_SEQ_NOT_INCREASING' });
			expect(attempt.reason.message).toContain("current seq 301");
		}
		expect((await replay.since(name, 0)).map(x => x.seq)).toEqual([100, 301]);
	});

}

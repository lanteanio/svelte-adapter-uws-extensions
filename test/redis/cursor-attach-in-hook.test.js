// attach() asks the application's subscribe hook whether the connection may
// have the topic. A hook that itself calls attach() for the topic it is
// deciding, as the 0.5 guide had it next to presence.join, must not be asked
// again by its own call without end. The platform here runs the hook for a
// check the way the adapter does.

import { afterEach, describe, expect, it } from 'vitest';
import { mockRedisClient } from '../../src/testing/mock-redis.js';
import { mockPlatform } from '../../src/testing/mock-platform.js';
import { mockWs } from '../../src/testing/mock-ws.js';
import { createCursor, SubscribeDeniedError } from '../../src/redis/cursor.js';

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const opts = { throttle: 0, topicThrottle: 0, snapshotIntervalMs: 0, select: (u) => ({ id: u.id }) };

let cursors;
afterEach(() => cursors?.destroy());

/** A platform whose check runs `hook`, and the number of times the hook ran. */
function setup(prefix, makeHook) {
	cursors = createCursor(mockRedisClient(prefix), opts);
	const platform = mockPlatform();
	const runs = { count: 0 };
	const hook = makeHook(cursors, platform);
	const run = async (ws, topic) => { runs.count++; return hook(ws, topic); };
	platform.checkSubscribe = async (ws, topic) => {
		try {
			const answer = await run(ws, topic);
			return answer === false ? 'FORBIDDEN' : typeof answer === 'string' ? answer : null;
		} catch { return 'INTERNAL_ERROR'; }
	};
	return { platform, runs, frame: run };
}

async function moves(ws, topic, platform) {
	cursors.hooks.message(ws, { data: { type: 'cursor', topic, data: { x: 1 } }, platform });
	await sleep(20);
	return cursors.stats().activeTopicsTotal;
}

describe('attach() called from the subscribe hook of its own topic', () => {
	it('grants the tap once and runs the hook once for the frame and once for the check', async () => {
		const { platform, runs, frame } = setup('h1:', (c, p) => async (ws, topic) => {
			await sleep(1); // the hook looks something up first
			if (topic === 'board') await c.attach(ws, topic, p);
		});
		const ws = mockWs({ id: 'alice' });
		await frame(ws, 'board');
		expect(runs.count).toBe(2);
		expect(await moves(ws, 'board', platform)).toBe(1);
	});

	it('grants nothing when the hook refuses the topic after its attach', async () => {
		const { platform, runs, frame } = setup('h2:', (c, p) => async (ws, topic) => { await c.attach(ws, topic, p); return false; });
		const ws = mockWs({ id: 'mallory' });
		await expect(frame(ws, 'board')).rejects.toBeInstanceOf(SubscribeDeniedError);
		expect(runs.count).toBe(2);
		expect(await moves(ws, 'board', platform)).toBe(0);
	});

	it.each([[true, null], [false, 'FORBIDDEN']])('ends when the hook does not wait for its attach and answers %s', async (answer, refused) => {
		const outcomes = [];
		const { platform, runs, frame } = setup('h6:' + answer, (c, p) => async (ws, topic) => {
			sleep(5).then(() => c.attach(ws, topic, p)).then(() => outcomes.push(null), (error) => outcomes.push(error.reason));
			return answer;
		});
		const ws = mockWs({ id: 'alice' });
		await frame(ws, 'board');
		await sleep(80);
		expect(outcomes).toEqual([refused, refused]);
		expect(runs.count).toBe(2);
		expect(await moves(ws, 'board', platform)).toBe(answer ? 1 : 0);
	});

	it('attaches again from work the hook left behind, once the topic was left', async () => {
		const late = [];
		const { platform, runs, frame } = setup('h7:', (c, p) => async (ws, topic) => {
			late.push(sleep(30).then(() => c.attach(ws, topic, p)));
			await c.attach(ws, topic, p);
		});
		const ws = mockWs({ id: 'alice' });
		await frame(ws, 'board');
		cursors.detach(ws, 'board', platform);
		await Promise.all(late);
		expect(ws.isSubscribed('__cursor:board')).toBe(true);
		expect(runs.count).toBeLessThanOrEqual(5);
	});

	it('ends when the hooks of two topics attach each other', async () => {
		const other = { a: 'b', b: 'a' };
		const { runs, frame } = setup('h3:', (c, p) => async (ws, topic) => { await c.attach(ws, other[topic], p); });
		await frame(mockWs({ id: 'alice' }), 'a');
		expect(runs.count).toBeLessThanOrEqual(4);
	});
});

describe('attach() from a message or an RPC', () => {
	it('still refuses a topic the hook refuses', async () => {
		const { platform, runs } = setup('h4:', () => async (_ws, topic) => topic !== 'private');
		const ws = mockWs({ id: 'mallory' });
		await expect(cursors.attach(ws, 'private', platform)).rejects.toMatchObject({ code: 'SUBSCRIBE_DENIED', reason: 'FORBIDDEN' });
		expect(runs.count).toBe(1);
		expect(await moves(ws, 'private', platform)).toBe(0);
	});

	it('waits for its own answer while another attach for the topic is being checked', async () => {
		const { platform } = setup('h8:', (c, p) => async (ws, topic) => { await c.attach(ws, topic, p); await sleep(20); return false; });
		const ws = mockWs({ id: 'mallory' });
		const outcomes = await Promise.all([1, 2].map(() => cursors.attach(ws, 'private', platform).then(() => null, (error) => error.reason)));
		expect(outcomes).toEqual(['FORBIDDEN', 'FORBIDDEN']);
	});

	it('asks again for a second attach that runs beside the first', async () => {
		const { platform, runs } = setup('h5:', () => async () => { await sleep(10); });
		const ws = mockWs({ id: 'alice' });
		await Promise.all([cursors.attach(ws, 'board', platform), cursors.attach(ws, 'board', platform)]);
		expect(runs.count).toBe(2);
	});
});

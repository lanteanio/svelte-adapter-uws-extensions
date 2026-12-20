import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { createPresence } from '../../src/redis/presence.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { mockWs } from '../helpers/mock-ws.js';
import { clientRoster } from '../helpers/park-frame.js';

let client;
const trackers = [];

beforeEach(() => {
	vi.useFakeTimers();
	client = mockRedisClient();
});

afterEach(() => {
	for (const tracker of trackers.splice(0)) tracker.destroy();
	vi.useRealTimers();
});

function worker() {
	const tracker = createPresence(client, {
		heartbeat: 1000,
		select: user => ({ id: user.id, name: user.name })
	});
	trackers.push(tracker);
	const platform = mockPlatform();
	return {
		tracker, platform,
		join: async (id, name = id) => {
			const ws = mockWs({ id, name });
			await tracker.join(ws, 'room', platform);
			return ws;
		},
		roster: () => { tracker.flushDiffs(); return clientRoster(platform.published); }
	};
}

function holdMutableFrames(matches) {
	const duplicate = client.duplicate.bind(client);
	const frames = [];
	let subscriber = false;
	client.duplicate = (...args) => {
		if (subscriber) return duplicate(...args);
		subscriber = true;
		const sub = duplicate(...args), listen = sub.on;
		sub.on = function(event, listener) {
			if (event !== 'message') return listen.call(this, event, listener);
			return listen.call(this, event, (channel, raw) => {
				const frame = JSON.parse(raw);
				if (matches(frame)) frames.push({ frame, deliver: () => listener(channel, JSON.stringify(frame)) });
				else listener(channel, raw);
			});
		};
		return sub;
	};
	return frames;
}

it('rejects an unstamped heartbeat delayed behind the final leave', async () => {
	const held = holdMutableFrames(frame => frame.event === 'heartbeat' && frame.payload.alice);
	const viewer = worker(), host = worker();
	await viewer.join('observer');
	const alice = await host.join('alice', 'Old');
	await vi.advanceTimersByTimeAsync(1000);
	expect(held).toHaveLength(1);
	await host.tracker.leave(alice, host.platform);
	expect(viewer.roster()).not.toHaveProperty('alice');
	delete held[0].frame.joined;
	held[0].deliver();
	expect(viewer.roster()).not.toHaveProperty('alice');
});

it('keeps a replacement authoritative and refreshes it with legacy heartbeats', async () => {
	const held = holdMutableFrames(frame => frame.event === 'heartbeat' && frame.payload.alice);
	const viewer = worker(), host = worker();
	await viewer.join('observer');
	const old = await host.join('alice', 'Old');
	await vi.advanceTimersByTimeAsync(1000);
	await host.tracker.leave(old, host.platform);
	const fresh = await host.join('alice', 'Fresh');
	expect(viewer.roster().alice).toEqual({ id: 'alice', name: 'Fresh' });
	delete held[0].frame.joined;
	held[0].deliver();
	expect(viewer.platform.published.at(-1)).toMatchObject({ event: 'heartbeat', data: ['alice'] });
	expect(viewer.roster().alice).toEqual({ id: 'alice', name: 'Fresh' });
	await vi.advanceTimersByTimeAsync(1000);
	expect(held).toHaveLength(2);
	delete held[1].frame.joined;
	held[1].deliver();
	expect(viewer.platform.published.at(-1)).toMatchObject({ event: 'heartbeat', data: ['alice'] });
	expect(viewer.roster().alice).toEqual({ id: 'alice', name: 'Fresh' });
	await vi.advanceTimersByTimeAsync(1000);
	await host.tracker.leave(fresh, host.platform);
	expect(viewer.roster()).not.toHaveProperty('alice');
	delete held[2].frame.joined;
	held[2].deliver();
	expect(viewer.roster()).not.toHaveProperty('alice');
});

it('rejects an unstamped join delayed behind its leave', async () => {
	const held = holdMutableFrames(frame => frame.event === 'join' && frame.payload?.key === 'alice');
	const viewer = worker(), host = worker();
	await viewer.join('observer');
	const alice = await host.join('alice', 'Old');
	expect(held).toHaveLength(1);
	await host.tracker.leave(alice, host.platform);
	expect(viewer.roster()).not.toHaveProperty('alice');
	delete held[0].frame.payload.joined;
	held[0].deliver();
	expect(viewer.roster()).not.toHaveProperty('alice');
});

import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { createPresence } from '../../src/redis/presence.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { mockWs } from '../helpers/mock-ws.js';
import { onRelay } from '../helpers/presence-relay.js';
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

// 0.6.0-next.66 sends no stamp. Its joins and updates name the incarnation and
// number the write, its leaves carry neither.
describe('with a 0.6.0-next.66 worker', () => {
	const send = (event, payload) => client.redis.publish(client.key('presence:events:room'), JSON.stringify({ instanceId: 'next66', topic: 'room', event, payload }));
	const user = name => ({ id: 'alice', name });
	const join = (name, incarnation, revision = 1) => send('join', { key: 'alice', data: user(name), identity: true, authority: incarnation, incarnation, revision });
	const update = (name, incarnation, revision) => send('updated', { key: 'alice', data: user(name), identity: true, authority: incarnation, incarnation, revision });
	const leave = name => send('leave', { key: 'alice', data: user(name) });

	async function departed() {
		const viewer = worker(), host = worker();
		await viewer.join('observer');
		await host.tracker.leave(await host.join('alice', 'First'), host.platform);
		expect(viewer.roster()).not.toHaveProperty('alice');
		return { viewer, host };
	}

	it('shows a member who joins and leaves there after an earlier departure', async () => {
		const { viewer, host } = await departed();
		for (const round of [1, 2]) {
			await join('There ' + round, 'n:' + round);
			expect(viewer.roster().alice).toEqual(user('There ' + round));
			await update('Renamed ' + round, 'n:' + round, 2);
			expect(viewer.roster().alice).toEqual(user('Renamed ' + round));
			await leave('Renamed ' + round);
			expect(viewer.roster()).not.toHaveProperty('alice');
		}
		await host.join('alice', 'Back');
		expect(viewer.roster().alice).toEqual(user('Back'));
	});

	it('takes off a member who joined here and leaves there', async () => {
		const { viewer, host } = await departed();
		const tab = await host.join('alice', 'Here');
		// The other worker has a tab of the same member and keeps it.
		await client.redis.hset(client.key('presence:user:{room}:alice'), 'next66', '1');
		await host.tracker.leave(tab, host.platform);
		expect(viewer.roster().alice).toEqual(user('Here'));
		await leave('Here');
		expect(viewer.roster()).not.toHaveProperty('alice');
	});

	it('shows a member who joins here and there at once when only the other worker announces it', async () => {
		const { viewer, host } = await departed();
		// The other worker has written the row, and its announcement is on its way.
		const restore = onRelay(client, async () => 1);
		await host.join('alice', 'There');
		restore();
		const { epoch, revision } = JSON.parse(await client.redis.hget(client.key('presence:pending:{room}'), 'alice'));
		await viewer.join('alice', 'There');
		expect(viewer.roster()).not.toHaveProperty('alice');
		await join('There', epoch, revision);
		expect(viewer.roster().alice).toEqual(user('There'));
	});

	it('keeps an erased member out although the clock here is behind', async () => {
		const { viewer } = await departed();
		await vi.advanceTimersByTimeAsync(10);
		await join('Erased', 'n:1');
		expect(viewer.roster().alice).toEqual(user('Erased'));
		vi.setSystemTime(Date.now() - 3000);
		await send('leave', { key: 'alice', data: null });
		expect(viewer.roster()).not.toHaveProperty('alice');
		await client.redis.publish(client.key('presence:events:room'), JSON.stringify({ instanceId: 'next66', topic: 'room', event: 'heartbeat', payload: { alice: user('Erased') } }));
		await update('Erased', 'n:1', 2);
		expect(viewer.roster()).not.toHaveProperty('alice');
	});

	it('tells several earlier memberships from the present one', async () => {
		const { viewer } = await departed();
		for (const round of [1, 2, 3]) {
			await join('There ' + round, 'n:' + round);
			if (round < 3) await leave('There ' + round);
		}
		await update('Late', 'n:1', 2);
		expect(viewer.roster().alice).toEqual(user('There 3'));
		await leave('There 3');
		await update('Late', 'n:1', 2);
		expect(viewer.roster()).not.toHaveProperty('alice');
	});

	it('keeps late frames of an ended membership out', async () => {
		const { viewer } = await departed();
		await join('Gone', 'n:1');
		await leave('Gone');
		await join('Gone', 'n:1');
		await update('Gone', 'n:1', 2);
		expect(viewer.roster()).not.toHaveProperty('alice');
		await join('Current', 'n:2');
		await update('Gone', 'n:1', 3);
		await update('Older', 'n:2', 1);
		await send('updated', { key: 'alice', data: user('Unnamed'), identity: true });
		expect(viewer.roster().alice).toEqual(user('Current'));
	});

	it('keeps a stamped frame of the earlier membership out', async () => {
		const held = holdMutableFrames(frame => frame.event === 'heartbeat' && frame.payload.alice);
		const viewer = worker(), host = worker();
		await viewer.join('observer');
		const first = await host.join('alice', 'First');
		await vi.advanceTimersByTimeAsync(1000);
		await host.tracker.leave(first, host.platform);
		await join('There', 'n:1');
		held[0].deliver();
		expect(viewer.roster().alice).toEqual(user('There'));
	});

	it('brings a member back when the leave belonged to an earlier membership', async () => {
		const { viewer, host } = await departed();
		await host.join('alice', 'Here');
		await leave('First');
		await vi.advanceTimersByTimeAsync(1000);
		expect(viewer.roster().alice).toEqual(user('Here'));
		expect(host.roster().alice).toEqual(user('Here'));
	});
});

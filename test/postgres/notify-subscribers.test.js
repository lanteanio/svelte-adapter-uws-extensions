import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { createNotifyBridge } from '../../src/postgres/notify.js';
import { resetRuntimeEnv, setRuntimeEnv } from '../../src/shared/runtime.js';
import { mockPgClient } from '../../src/testing/mock-pg.js';
import { mockPlatform, mockPlatformContractWithout } from '../helpers/mock-platform.js';
import { mockWs } from '../helpers/mock-ws.js';
import { captureRegistered } from '../helpers/diagnostic-line.js';

const channel = 'orders_changed';
let db, platform, bridge, diagnostics;

beforeEach(() => {
	vi.useFakeTimers();
	setRuntimeEnv({ clock: { monotonic: () => Date.now() }, rng: { float: () => 0 } });
	db = mockPgClient();
	platform = mockPlatform();
	diagnostics = captureRegistered();
});

afterEach(async () => {
	await bridge?.deactivate();
	diagnostics.stop();
	resetRuntimeEnv();
	vi.useRealTimers();
});

async function start(options = {}) {
	bridge = createNotifyBridge(db, { channel, reconnectInterval: 10, ...options });
	await bridge.activate(platform);
}

async function connect(...topics) {
	const ws = mockWs();
	for (const topic of topics) expect(await platform.subscribe(ws, topic)).toBeNull();
	return ws;
}

const listener = () => [...db._getChannelListeners().get(channel)][0];
const notices = () => platform.published.filter(item => item.event === '__realtime.gap');
const notified = () => notices().map(item => item.topic).sort();
const change = topic => db.query('SELECT pg_notify($1, $2)', [channel, JSON.stringify({ topic, event: 'created' })]);

async function reconnect() {
	const old = listener();
	old._emit('end');
	await vi.advanceTimersByTimeAsync(20);
	expect(listener()).toBeDefined();
	expect(listener()).not.toBe(old);
}

it('lists connections only on recovery and includes native subscriptions known from earlier notifications', async () => {
	const scan = vi.spyOn(platform, 'sendTo');
	const ws = await connect('orders:seen', 'orders:first', '__private');
	await connect('orders:first', 'other');
	ws.subscribe('orders:native');
	await start({ allowSystemTopics: true });
	await change('orders:seen');
	await change('orders:native');
	await change('__private');
	await vi.advanceTimersByTimeAsync(1000);
	expect(scan).not.toHaveBeenCalled();
	expect(notices()).toEqual([]);
	await reconnect();
	expect(scan).toHaveBeenCalledTimes(1);
	expect(platform.sent).toEqual([]);
	expect(notified()).toEqual(['orders:first', 'orders:native', 'orders:seen', 'other']);
	for (const notice of notices()) {
		expect(notice.data).toEqual({ source: 'postgres-notify', reason: 'reconnect' });
		expect(notice.options).toEqual({ relay: false, seq: false, jitterMs: 1000 });
	}
});

it.each([[1, 1000], [1537, 1537], [5000, 2000]])('sizes the reload window for %i open connections even on single-viewer topics', async (connections, jitterMs) => {
	platform.connections = connections;
	await connect('orders:one');
	await start();
	await change('orders:one');
	await reconnect();
	expect(notices().map(item => item.options.jitterMs)).toEqual([jitterMs]);
});

it('passes distinct application topics to the filter and publishes only valid returned topics once', async () => {
	await connect('orders:a', 'prices', '__private');
	await connect('orders:a', 'orders:b');
	const provider = vi.fn(async topics => [...topics.filter(topic => topic.startsWith('orders:')), 'orders:a', '__internal', null]);
	await start({ gapTopics: provider });
	await reconnect();
	expect(provider).toHaveBeenCalledExactlyOnceWith(['orders:a', 'prices', 'orders:b']);
	expect(notified()).toEqual(['orders:a', 'orders:b']);
});

it('takes a fresh snapshot after a failed provider mutates its argument', async () => {
	await connect('orders:a');
	const provider = vi.fn(topics => topics).mockImplementationOnce(topics => {
		topics.pop();
		throw new Error('unavailable');
	});
	await start({ gapTopics: provider });
	await reconnect();
	expect(notices()).toEqual([]);
	await connect('orders:b');
	await vi.advanceTimersByTimeAsync(100);
	expect(notified()).toEqual(['orders:a', 'orders:b']);
});

it.each([
	['an explicit list', ['orders:a'], ['orders:a']],
	['an empty list', [], []],
	['a provider without parameters', () => ['orders:a'], ['orders:a']]
])('honors %s even with other subscribed and observed topics', async (_, gapTopics, expected) => {
	await connect('orders:a', 'other');
	await start({ gapTopics });
	await change('other');
	await reconnect();
	expect(notified()).toEqual(expected);
});

it('calls an advisory provider without arguments and relays its catalog without scanning', async () => {
	await connect('other');
	const scan = vi.spyOn(platform, 'sendTo');
	const provider = vi.fn(() => ['orders:remote']);
	await start({ multiListener: 'advisory', lockId: 42, gapTopics: provider });
	await vi.advanceTimersByTimeAsync(1);
	expect(scan).not.toHaveBeenCalled();
	expect(provider).toHaveBeenCalledExactlyOnceWith();
	expect(notices()).toEqual([{
		topic: 'orders:remote', event: '__realtime.gap',
		data: { source: 'postgres-notify', reason: 'leader-handover' },
		options: { seq: false, jitterMs: 1000 }
	}]);
});

it('honors a custom contract without sendTo even when the object has that method', async () => {
	const scan = vi.spyOn(platform, 'sendTo');
	await connect('held', 'observed');
	await start({ platformContract: mockPlatformContractWithout('sendTo') });
	await change('observed');
	await reconnect();
	expect(scan).not.toHaveBeenCalled();
	expect(notified()).toEqual(['observed']);
});

it('retains the observed fallback when a custom connection scan throws', async () => {
	await connect('observed');
	platform.sendTo = () => { throw new Error('unavailable'); };
	await start();
	await change('observed');
	await reconnect();
	expect(notified()).toEqual(['observed']);
});

it('can list connections when the custom contract omits native subscriber counts', async () => {
	await connect('held', '__sys');
	await connect('held', 'also');
	await start({ platformContract: mockPlatformContractWithout('subscribers') });
	await reconnect();
	expect(notified()).toEqual(['also', 'held']);
});

it('recovers after a startup refusal before a connection exists', async () => {
	vi.spyOn(db, 'createClient').mockImplementationOnce(() => { throw new Error('unavailable'); });
	await expect(start({ autoReconnect: false })).rejects.toThrow('unavailable');
	await connect('orders:late');
	await bridge.activate(platform);
	await vi.advanceTimersByTimeAsync(5);
	expect(notified()).toEqual(['orders:late']);
});

it('coalesces five reconnects, rescans after the last and waits ten seconds between rounds', async () => {
	const scan = vi.spyOn(platform, 'sendTo');
	const times = [];
	const publish = platform.publish;
	await connect('orders:a');
	await start();
	await change('orders:a');
	platform.publish = (...args) => { times.push(Date.now()); return publish(...args); };
	await reconnect();
	expect(notified()).toEqual(['orders:a']);
	for (let i = 0; i < 4; i++) {
		await vi.advanceTimersByTimeAsync(1000);
		await reconnect();
	}
	const last = Date.now();
	await connect('orders:late');
	await vi.advanceTimersByTimeAsync(times[0] + 9999 - Date.now());
	expect(scan).toHaveBeenCalledTimes(1);
	expect(notified()).toEqual(['orders:a']);
	await vi.advanceTimersByTimeAsync(20000);
	expect(scan).toHaveBeenCalledTimes(2);
	expect(notified()).toEqual(['orders:a', 'orders:a', 'orders:late']);
	expect(times[1]).toBeGreaterThan(last);
	expect(times[1] - times[0]).toBe(10000);
});

it('does not send a pending round while disconnected or after shutdown', async () => {
	await connect('orders:a');
	await start({ reconnectInterval: 20000 });
	listener()._emit('end');
	await vi.advanceTimersByTimeAsync(20010);
	expect(notified()).toEqual(['orders:a']);
	listener()._emit('end');
	await vi.advanceTimersByTimeAsync(1);
	await bridge.activate(platform);
	await vi.advanceTimersByTimeAsync(1);
	listener()._emit('end');
	await vi.advanceTimersByTimeAsync(10000);
	expect(notified()).toEqual(['orders:a']);
	await bridge.deactivate();
	await vi.advanceTimersByTimeAsync(30000);
	expect(notified()).toEqual(['orders:a']);
});

it('cancels the delayed scan on deactivate', async () => {
	const scan = vi.spyOn(platform, 'sendTo');
	await connect('orders:a');
	await start();
	await reconnect();
	await reconnect();
	await bridge.deactivate();
	await vi.advanceTimersByTimeAsync(30000);
	expect(scan).toHaveBeenCalledTimes(1);
	expect(notified()).toEqual(['orders:a']);
});

it('yields while listing many subscriptions and cancels the rest of the scan on shutdown', async () => {
	await connect(...Array.from({ length: 400 }, (_, i) => 'orders:' + i));
	const provider = vi.fn(topics => topics);
	await start({ gapTopics: provider });
	const counts = vi.spyOn(platform, 'subscribers');
	listener()._emit('end');
	await vi.advanceTimersByTimeAsync(11);
	expect(counts.mock.calls.length).toBeGreaterThan(0);
	expect(counts.mock.calls.length).toBeLessThan(400);
	const inspected = counts.mock.calls.length;
	await bridge.deactivate();
	await vi.advanceTimersByTimeAsync(1000);
	expect(counts.mock.calls.length).toBe(inspected);
	expect(provider).not.toHaveBeenCalled();
	expect(notices()).toEqual([]);
});

it('does not cap held subscriptions at the size of the forwarding history', async () => {
	const ws = mockWs();
	for (let i = 0; i < 8193; i++) await platform.subscribe(ws, 'orders:' + i);
	await start();
	await reconnect();
	await vi.advanceTimersByTimeAsync(500);
	expect(notices()).toHaveLength(8193);
	expect(new Set(notified()).size).toBe(8193);
});

it('cancels the remaining offers on shutdown between slices', async () => {
	const topics = Array.from({ length: 400 }, (_, i) => 'orders:' + i);
	await connect(...topics);
	await start({ gapTopics: topics });
	listener()._emit('end');
	await vi.advanceTimersByTimeAsync(11);
	const sent = notices().length;
	expect(sent).toBeGreaterThan(0);
	expect(sent).toBeLessThan(topics.length);
	await bridge.deactivate();
	await vi.advanceTimersByTimeAsync(1000);
	expect(notices()).toHaveLength(sent);
});

it('discards a late filter result from an earlier connection', async () => {
	const pending = Promise.withResolvers();
	const provider = vi.fn(topics => topics).mockReturnValueOnce(pending.promise);
	await connect('orders:a');
	await start({ gapTopics: provider });
	await reconnect();
	await reconnect();
	pending.resolve(['old']);
	await vi.advanceTimersByTimeAsync(20000);
	expect(notified()).toEqual(['orders:a']);
});

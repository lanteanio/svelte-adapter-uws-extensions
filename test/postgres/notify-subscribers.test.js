import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { registerPgLifecycle } from '../../src/postgres/_client-lifecycle.js';
import { createNotifyBridge } from '../../src/postgres/notify.js';
import { createPubSubBus } from '../../src/redis/pubsub.js';
import { resetRuntimeEnv, setRuntimeEnv } from '../../src/shared/runtime.js';
import { mockPgClient } from '../../src/testing/mock-pg.js';
import { mockPlatform, mockPlatformContractWithout } from '../helpers/mock-platform.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockWs } from '../helpers/mock-ws.js';
import { captureRegistered } from '../helpers/diagnostic-line.js';

const channel = 'orders_changed';
const publishOnly = {
	schemaVersion: 1, adapter: 'local',
	members: { publish: { kind: 'function', context: 'worker' } }
};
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

it.each([
	['bigint', () => 1n],
	['throwing getter', () => { throw new Error('unavailable'); }],
	['numeric string', () => '1700'],
	['infinity', () => Infinity],
	['NaN', () => NaN],
	['absent count', () => undefined]
])('uses a one-second reload window on a publish-only platform (%s)', async (_, get) => {
	platform = { publish: vi.fn(() => true) };
	Object.defineProperty(platform, 'connections', { get });
	await start({ platformContract: publishOnly });
	await change('orders:a');
	await reconnect();
	expect(platform.publish).toHaveBeenLastCalledWith('orders:a', '__realtime.gap',
		{ source: 'postgres-notify', reason: 'reconnect' }, { seq: false, relay: false, jitterMs: 1000 });
});

it('gives a filter the observed fallback without sendTo and honors publish refusals', async () => {
	const publish = vi.fn(() => true);
	const deliverReceived = vi.fn();
	platform = { publish, deliverReceived };
	const provider = vi.fn(topics => topics.filter(topic => topic !== 'other'));
	await start({ platformContract: publishOnly, gapTopics: provider });
	await change('orders:a');
	await change('orders:a');
	await change('other');
	publish.mockClear().mockReturnValue(false);
	await reconnect();
	for (let i = 0; i < 6; i++) {
		await bridge.activate({ publish });
		await vi.advanceTimersByTimeAsync(300);
	}
	await vi.advanceTimersByTimeAsync(5000);
	expect(provider).toHaveBeenCalledExactlyOnceWith(['orders:a', 'other']);
	expect(publish).toHaveBeenCalledTimes(5);
	for (const [topic, event, , options] of publish.mock.calls) {
		expect([topic, event, options]).toEqual(['orders:a', '__realtime.gap', { relay: false, seq: false, jitterMs: 1000 }]);
	}
	expect(deliverReceived).not.toHaveBeenCalled();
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

it('never switches to publish when local delivery refuses or throws', async () => {
	await connect('refused', 'throws');
	const publish = vi.spyOn(platform, 'publish');
	const receive = vi.spyOn(platform, 'deliverReceived').mockImplementation(topic => {
		if (topic === 'throws') throw new Error('delivery failed');
		return false;
	});
	await start();
	await reconnect();
	await vi.advanceTimersByTimeAsync(5000);
	expect(receive.mock.calls.map(call => call[0])).toEqual(['refused', 'throws', 'refused', 'refused', 'refused', 'refused']);
	expect(publish).not.toHaveBeenCalled();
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
	const receive = platform.deliverReceived;
	await connect('orders:a');
	await start();
	await change('orders:a');
	platform.deliverReceived = (...args) => { times.push(Date.now()); return receive(...args); };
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

it('retains the deadline and rescans when activating a fresh bus wrapper', async () => {
	const bus = createPubSubBus(mockRedisClient('orders:'));
	try {
		await bus.activate(platform);
		const ws = await connect('orders:held');
		ws.subscribe('orders:native');
		bridge = createNotifyBridge(db, { channel, reconnectInterval: 10 });
		await bridge.activate(bus.wrap(platform));
		await change('orders:native');
		await reconnect();
		expect(notified()).toEqual(['orders:held', 'orders:native']);
		await reconnect();
		const current = listener();
		await vi.advanceTimersByTimeAsync(5000);
		await bridge.activate(bus.wrap(platform));
		expect(listener()).toBe(current);
		await connect('orders:new');
		await vi.advanceTimersByTimeAsync(4900);
		expect(notices()).toHaveLength(2);
		await vi.advanceTimersByTimeAsync(100);
		expect(notified()).toEqual(['orders:held', 'orders:held', 'orders:native', 'orders:native', 'orders:new']);
	} finally { await bus.deactivate(); }
});

it('rescans a replacement platform and drops the stale provider result', async () => {
	const pending = Promise.withResolvers();
	const provider = vi.fn(topics => topics).mockReturnValueOnce(pending.promise);
	await connect('previous');
	await start({ gapTopics: provider });
	await reconnect();
	expect(provider).toHaveBeenCalledExactlyOnceWith(['previous']);
	const old = platform;
	platform = mockPlatform();
	await connect('current');
	await bridge.activate(platform);
	pending.resolve(['stale']);
	await vi.advanceTimersByTimeAsync(1000);
	expect(old.published).toEqual([]);
	expect(notified()).toEqual(['current']);
	await bridge.activate(mockPlatform());
	await vi.advanceTimersByTimeAsync(20000);
	expect(provider).toHaveBeenCalledTimes(2);
});

it('finishes interrupted offers on the current wrapper without repeating successful topics', async () => {
	const topics = Array.from({ length: 300 }, (_, i) => 'orders:' + i);
	await connect(...topics);
	const receive = vi.spyOn(platform, 'deliverReceived').mockReturnValueOnce(false);
	await start();
	listener()._emit('end');
	await vi.advanceTimersByTimeAsync(14);
	expect(receive.mock.calls.length).toBeGreaterThan(1);
	expect(receive.mock.calls.length).toBeLessThan(300);
	await bridge.activate(new Proxy(platform, {}));
	await vi.advanceTimersByTimeAsync(1000);
	expect(notified()).toEqual(topics.slice().sort());
	expect(receive).toHaveBeenCalledTimes(301);
});

it('merges observed topics across further losses and retries even after live eviction', async () => {
	const ws = await connect('held');
	ws.subscribe('native:first');
	ws.subscribe('native:second');
	const provider = vi.fn(topics => topics.filter(topic => topic.startsWith('native:')));
	await start({ gapTopics: provider });
	await change('native:first');
	await reconnect();
	await reconnect();
	for (let i = 0; i < 8192; i++) db._notify(channel, JSON.stringify({ topic: 'new:' + i, event: 'changed' }));
	await change('native:second');
	await reconnect();
	provider.mockImplementationOnce(topics => {
		topics.length = 0;
		throw new Error('unavailable');
	});
	await vi.advanceTimersByTimeAsync(11000);
	expect(notified()).toEqual(['native:first', 'native:first', 'native:second']);
	await reconnect();
	await vi.advanceTimersByTimeAsync(11000);
	expect(notified()).toEqual(['native:first', 'native:first', 'native:second', 'native:second']);
});

it('shares successful notices across recovering channels only on the same platform', async () => {
	const peer = mockPlatform();
	await peer.subscribe(mockWs(), 'orders');
	await connect('orders', 'prices', 'other');
	const receive = vi.spyOn(platform, 'deliverReceived').mockReturnValueOnce(false);
	const bridges = [];
	async function listen(name, target, prefix) {
		const gapTopics = prefix ? topics => topics.filter(t => t.startsWith(prefix)) : undefined;
		const b = createNotifyBridge(db, { channel: name, reconnectInterval: 10, gapTopics });
		bridges.push(b);
		await b.activate(target);
		return () => [...db._getChannelListeners().get(name)][0]._emit('end');
	}
	try {
		const first = await listen('first', platform, 'orders');
		const second = await listen('second', platform);
		const third = await listen('third', platform, 'prices');
		const other = await listen('other', peer);
		first();
		await vi.advanceTimersByTimeAsync(100);
		second();
		third();
		other();
		await vi.advanceTimersByTimeAsync(500);
		expect(notices()).toEqual([]);
		expect(peer.published.map(item => item.topic)).toEqual(['orders']);
		await vi.advanceTimersByTimeAsync(2000);
		expect(notified()).toEqual(['orders', 'other', 'prices']);
		expect(receive).toHaveBeenCalledTimes(4);
		first();
		await vi.advanceTimersByTimeAsync(5000);
		expect(notices()).toHaveLength(3);
		await vi.advanceTimersByTimeAsync(6000);
		expect(notified()).toEqual(['orders', 'orders', 'other', 'prices']);
	} finally { await Promise.all(bridges.map(b => b.deactivate())); }
});

it('keeps a later channel loss separate and releases the hold when only one bridge remains', async () => {
	await connect('orders');
	await start();
	const other = createNotifyBridge(db, { channel: 'second', reconnectInterval: 10 });
	try {
		await other.activate(platform);
		await reconnect();
		await vi.advanceTimersByTimeAsync(1100);
		expect(notified()).toEqual(['orders']);
		// A reload for the first channel can already have finished.
		[...db._getChannelListeners().get('second')][0]._emit('end');
		await vi.advanceTimersByTimeAsync(1100);
		expect(notified()).toEqual(['orders', 'orders']);
	} finally { await other.deactivate(); }
	await vi.advanceTimersByTimeAsync(10000);
	await reconnect();
	expect(notices()).toHaveLength(3);
});

it('does not share a pending notice with a different platform after reactivation', async () => {
	const old = platform;
	await connect('orders');
	await start();
	const other = createNotifyBridge(db, { channel: 'second', reconnectInterval: 10 });
	try {
		await other.activate(old);
		await reconnect();
		[...db._getChannelListeners().get('second')][0]._emit('end');
		await vi.advanceTimersByTimeAsync(50);
		platform = mockPlatform();
		await connect('orders');
		await bridge.activate(platform);
		await vi.advanceTimersByTimeAsync(1500);
		expect(notified()).toEqual(['orders']);
		expect(old.published.map(item => item.topic)).toEqual(['orders']);
	} finally { await other.deactivate(); }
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

it('caps pending observed topics at 16384 across stacked recoveries', async () => {
	const provider = vi.fn(topics => topics.slice(0, 1))
		.mockImplementationOnce(topics => topics.slice(0, 1))
		.mockImplementationOnce(() => []);
	await start({ gapTopics: provider });
	await change('round0');
	await reconnect();
	expect(provider).toHaveBeenCalledTimes(1);
	for (let wave = 0; wave < 3; wave++) {
		for (let i = 0; i < 8192; i++) db._notify(channel, JSON.stringify({ topic: `w${wave}:${i}`, event: 'changed' }));
		await Promise.resolve();
		await reconnect();
	}
	await vi.advanceTimersByTimeAsync(11000);
	expect(provider).toHaveBeenCalledTimes(2);
	const offered = new Set(provider.mock.calls[1][0]);
	expect(offered.size).toBe(16384);
	expect(offered.has('w0:0')).toBe(false);
	expect(offered.has('w1:0')).toBe(true);
	expect(offered.has('w2:8191')).toBe(true);
});

it('does not leak worker state or delay sibling bridges when activation rejects on a closing client', async () => {
	const closing = mockPgClient();
	registerPgLifecycle(closing, { closing: true, stoppers: new Set() });
	const rejected = createNotifyBridge(closing, { channel: 'closing_channel', reconnectInterval: 10 });
	const prevEnv = process.env.NODE_ENV;
	process.env.NODE_ENV = 'development';
	try {
		await expect(rejected.activate(platform)).rejects.toMatchObject({ code: 'PG_CLIENT_CLOSING' });
		const contributor = globalThis[Symbol.for('svelte-adapter-uws.dashboard-contributors')]?.get('cluster-health');
		expect(contributor?.()?.notify).toBeUndefined();
	} finally {
		process.env.NODE_ENV = prevEnv;
	}
	// If activePlatform had been mutated, re-activating with the same object would skip assertWorker.
	const origPublish = platform.publish;
	platform.publish = undefined;
	try {
		await expect(rejected.activate(platform)).rejects.toThrow();
	} finally {
		platform.publish = origPublish;
	}
	// A sibling bridge on the same platform stays sole worker (no 1000 ms hold).
	await connect('orders:solo');
	await start();
	await reconnect();
	expect(notified()).toEqual(['orders:solo']);
});

it('does not retry unsubscribed local topics or notify late subscribers, while retrying genuinely refused subscribed topics', async () => {
	const receive = vi.spyOn(platform, 'deliverReceived');
	await start();
	await change('orders:empty');
	const ws = await connect('orders:busy');
	receive.mockClear();
	receive.mockImplementation((topic) => {
		if (topic === 'orders:busy') return false;
		return platform.subscribers(topic) > 0;
	});
	await reconnect();
	// Past the 100 ms first retry backoff; a late subscriber must not get a stale notice.
	await vi.advanceTimersByTimeAsync(150);
	await connect('orders:empty');
	await vi.advanceTimersByTimeAsync(5000);
	expect(receive.mock.calls.filter(call => call[0] === 'orders:empty')).toHaveLength(1);
	expect(receive.mock.calls.filter(call => call[0] === 'orders:busy')).toHaveLength(5);
	// Also stop retrying a genuinely refused topic once its subscriber leaves.
	receive.mockClear();
	await vi.advanceTimersByTimeAsync(10000);
	await reconnect();
	expect(receive.mock.calls.filter(call => call[0] === 'orders:busy')).toHaveLength(1);
	await platform.unsubscribe(ws, 'orders:busy');
	await vi.advanceTimersByTimeAsync(5000);
	expect(receive.mock.calls.filter(call => call[0] === 'orders:busy')).toHaveLength(1);
});

it('does not send a reconnect notice on initial LISTEN after deactivate and reactivate', async () => {
	await connect('orders:a');
	await start();
	await bridge.deactivate();
	await bridge.activate(platform);
	await vi.advanceTimersByTimeAsync(5000);
	expect(notices()).toEqual([]);
	await reconnect();
	expect(notified()).toEqual(['orders:a']);
});

it('does not rescan, re-invoke gapTopics, or reset refusal attempts when retargeted mid-offer', async () => {
	const topics = Array.from({ length: 300 }, (_, i) => 'orders:' + i);
	await connect(...topics);
	const scan = vi.spyOn(platform, 'sendTo');
	const provider = vi.fn(list => list);
	const origReceive = platform.deliverReceived;
	const receive = vi.spyOn(platform, 'deliverReceived').mockImplementation((topic, event, data, options) => {
		if (topic === 'orders:0') return false;
		return origReceive.call(platform, topic, event, data, options);
	});
	await start({ gapTopics: provider });
	listener()._emit('end');
	await vi.advanceTimersByTimeAsync(14);
	expect(receive.mock.calls.length).toBeGreaterThan(1);
	expect(receive.mock.calls.length).toBeLessThan(300);
	await bridge.activate(new Proxy(platform, {}));
	await vi.advanceTimersByTimeAsync(5000);
	expect(scan).toHaveBeenCalledTimes(1);
	expect(provider).toHaveBeenCalledTimes(1);
	expect(receive.mock.calls.filter(call => call[0] === 'orders:0')).toHaveLength(5);
	expect(notified()).toEqual(topics.slice(1).sort());
});

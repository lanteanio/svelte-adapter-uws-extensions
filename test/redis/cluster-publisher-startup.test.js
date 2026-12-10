import { EventEmitter } from 'node:events';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { createClusterPublisher } from '../../src/redis/_cluster-publisher.js';
import { resetRuntimeEnv, setRuntimeEnv } from '../../src/shared/runtime.js';

beforeEach(() => {
	vi.useFakeTimers();
	vi.setSystemTime(0);
	setRuntimeEnv({ clock: { monotonic: () => Date.now() } });
});
afterEach(() => { resetRuntimeEnv(); vi.useRealTimers(); });

function connection(status, options = {}) {
	const redis = Object.assign(new EventEmitter(), { status, options });
	redis.connect = vi.fn(() => {
		redis.status = 'connecting';
		return new Promise(resolve => redis.once('ready', resolve));
	});
	redis.ready = () => { redis.status = 'ready'; redis.emit('ready'); };
	return redis;
}

function cluster(status, masters, options = {}) {
	const root = connection(status, options);
	root.nodes = vi.fn(() => masters);
	return { root, publisher: createClusterPublisher(root, 5000) };
}

it.each(['wait', 'connecting'])('waits for discovery from %s and submits only to the current master', async status => {
	const replica = connection('ready'), oldMaster = connection('wait'), primary = connection('ready');
	const masters = [replica];
	const { root, publisher } = cluster(status, masters);
	const write = vi.fn(() => 1);
	const sent = publisher.submit(write);
	expect(root.connect).toHaveBeenCalledTimes(status === 'wait' ? 1 : 0);
	expect(root.nodes).not.toHaveBeenCalled();
	masters.splice(0, 1, oldMaster);
	root.ready();
	await Promise.resolve();
	expect(oldMaster.connect).toHaveBeenCalledOnce();
	expect(write).not.toHaveBeenCalled();
	masters.splice(0, 1, primary);
	oldMaster.ready();
	await expect(sent).resolves.toBe(1);
	expect(write.mock.calls).toEqual([[primary]]);
});

it.each([{ enableOfflineQueue: false }, { redisOptions: { enableOfflineQueue: false } }])('starts cold discovery without buffering a fail-fast publication (%j)', async options => {
	const node = connection('wait', { enableOfflineQueue: true });
	const { publisher, root } = cluster('wait', [node], options);
	const write = vi.fn(() => 11);
	await expect(publisher.submit(write)).rejects.toMatchObject({ code: 'REDIS_CLUSTER_PUBLISHER_UNAVAILABLE' });
	expect(root.connect).toHaveBeenCalledOnce();
	root.ready();
	await Promise.resolve();
	expect(node.connect).toHaveBeenCalledOnce();
	node.ready();
	expect(write).not.toHaveBeenCalled();
	expect(publisher.submit(write)).toBe(11);
	expect(write.mock.calls).toEqual([[node]]);
});

it('honors the physical fail-fast setting and refuses all reconnecting masters without a wait', async () => {
	const node = connection('wait', { enableOfflineQueue: false });
	const { publisher } = cluster('ready', [node]);
	const write = vi.fn();
	await expect(publisher.submit(write)).rejects.toMatchObject({ code: 'REDIS_CLUSTER_PUBLISHER_UNAVAILABLE' });
	expect(node.connect).toHaveBeenCalledOnce();
	node.status = 'reconnecting';
	await expect(publisher.submit(write)).rejects.toMatchObject({ code: 'REDIS_CLUSTER_PUBLISHER_UNAVAILABLE' });
	expect(write).not.toHaveBeenCalled();
	node.ready();
	publisher.submit(write);
	expect(write.mock.calls).toEqual([[node]]);
});

it.each([
	['queue expiry', {}, {}, 5000],
	['caller command timeout', { redisOptions: { commandTimeout: 47 } }, {}, 47],
	['physical connect timeout', {}, { connectTimeout: 29 }, 29]
])('respects %s measured from enqueue and never submits a timed-out frame', async (_label, options, nodeOptions, ms) => {
	const node = connection('connecting', nodeOptions);
	const { publisher } = cluster('ready', [node], options);
	vi.setSystemTime(10);
	const write = vi.fn();
	const stopped = expect(publisher.submit(write, 0)).rejects.toMatchObject({ code: 'REDIS_CLUSTER_PUBLISHER_UNAVAILABLE' });
	await vi.advanceTimersByTimeAsync(ms - 11);
	expect(node.listenerCount('close')).toBe(1);
	await vi.advanceTimersByTimeAsync(1);
	await stopped;
	expect(node.listenerCount('close')).toBe(0);
	node.ready();
	expect(write).not.toHaveBeenCalled();
});

it('cancels the old generation even after ready was emitted, leaving fresh writes usable', async () => {
	const node = connection('connecting');
	const { publisher } = cluster('ready', [node]);
	const stale = vi.fn(), fresh = vi.fn();
	const sending = publisher.submit(stale);
	node.ready();
	publisher.cancel();
	await expect(sending).rejects.toMatchObject({ code: 'BUS_DEACTIVATED' });
	expect(stale).not.toHaveBeenCalled();
	publisher.submit(fresh);
	expect(fresh.mock.calls).toEqual([[node]]);
});

it('never retries a write rejected after admission', async () => {
	const node = connection('wait');
	const { publisher } = cluster('ready', [node]);
	const failure = new Error('published but acknowledgement lost');
	const write = vi.fn(() => Promise.reject(failure));
	const sending = publisher.submit(write);
	node.ready();
	await expect(sending).rejects.toBe(failure);
	expect(write).toHaveBeenCalledOnce();
});

it.each(['release', 'cancel', 'deadline', 'throw'])('coalesces eager fail-fast warmup through %s', async mode => {
	const node = connection('wait');
	const { publisher, root } = cluster('connecting', [node], { enableOfflineQueue: false, redisOptions: { commandTimeout: 75 } });
	const write = vi.fn();
	if (mode === 'throw') node.connect.mockImplementation(() => { throw new Error('synchronous connection failure'); });
	for (let i = 0; i < 10; i++) {
		await expect(publisher.submit(write)).rejects.toMatchObject({ code: 'REDIS_CLUSTER_PUBLISHER_UNAVAILABLE' });
	}
	expect(root.listenerCount('ready')).toBe(1);
	if (mode === 'cancel') publisher.cancel();
	if (mode === 'deadline') await vi.advanceTimersByTimeAsync(75);
	root.ready();
	await vi.advanceTimersByTimeAsync(0);
	expect(root.listenerCount('close')).toBe(0);
	expect(node.connect).toHaveBeenCalledTimes(mode === 'release' || mode === 'throw' ? 1 : 0);
	expect(write).not.toHaveBeenCalled();
	if (mode === 'release') {
		node.ready();
		publisher.submit(write);
		expect(write.mock.calls).toEqual([[node]]);
	}
});

it('acquires an unused replacement after failover without replaying an uncertain publication', async () => {
	const old = connection('ready'), standby = connection('wait');
	const masters = [old, standby];
	const { publisher } = cluster('ready', masters);
	const uncertain = Promise.withResolvers();
	const original = vi.fn(() => uncertain.promise), fresh = vi.fn();
	const first = publisher.submit(original);
	masters.shift();
	old.status = 'end';
	const error = new Error('connection lost after write');
	uncertain.reject(error);
	await expect(first).rejects.toBe(error);
	const next = publisher.submit(fresh);
	expect(standby.connect).toHaveBeenCalledOnce();
	expect(fresh).not.toHaveBeenCalled();
	standby.ready();
	await next;
	expect(original.mock.calls).toEqual([[old]]);
	expect(fresh.mock.calls).toEqual([[standby]]);
	standby.status = 'connecting';
	standby.retryAttempts = 2;
	await expect(publisher.submit(fresh)).rejects.toMatchObject({ code: 'REDIS_CLUSTER_PUBLISHER_UNAVAILABLE' });
	expect(standby.listenerCount('close')).toBe(0);
	expect(fresh).toHaveBeenCalledOnce();
});

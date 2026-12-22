import { describe, it, expect, vi } from 'vitest';

// We cannot import createRedisClient directly because it imports ioredis at module level.
// Instead, test the factory logic by mocking ioredis.

vi.mock('ioredis', () => {
	const MockRedis = vi.fn(function (_url, opts) {
		this.options = opts || {};
		this.listeners = {};
		this.status = 'ready';
		this.duplicate = vi.fn(() => new MockRedis());
		this.quit = vi.fn(() => Promise.resolve());
		this.disconnect = vi.fn();
		this.on = vi.fn((event, cb) => {
			(this.listeners[event] ||= []).push(cb);
			return this;
		});
		this.removeListener = (event, cb) => { this.listeners[event] = (this.listeners[event] || []).filter(listener => listener !== cb && listener.listener !== cb); };
		this.once = (event, cb) => {
			const listener = () => { this.removeListener(event, listener); cb(); };
			listener.listener = cb;
			return this.on(event, listener);
		};
		this._emit = (event) => { for (const cb of [...(this.listeners[event] || [])]) cb(); };
	});
	return { default: MockRedis };
});

const { createRedisClient } = await import('../../src/redis/index.js');
const { beforeQuit, quitConnections } = await import('../../src/shared/redis-lifecycle.js');
const { EXTENSIONS_ERROR_IDS } = await import('../../src/error-registry.js');
const { MAX_REDIS_DUPLICATES_PER_CLIENT } = await import('../../src/shared/caps.js');
const { registeredRecord } = await import('../helpers/diagnostic-line.js');

describe('createRedisClient', () => {
	it('returns a client with the expected API', () => {
		const client = createRedisClient();
		expect(client.redis).toBeDefined();
		expect(typeof client.key).toBe('function');
		expect(typeof client.duplicate).toBe('function');
		expect(typeof client.quit).toBe('function');
		expect(client.keyPrefix).toBe('');
	});

	it('uses the given keyPrefix', () => {
		const client = createRedisClient({ keyPrefix: 'myapp:' });
		expect(client.keyPrefix).toBe('myapp:');
		expect(client.key('foo')).toBe('myapp:foo');
		expect(client.key('bar:baz')).toBe('myapp:bar:baz');
	});

	it('key() with empty prefix returns key as-is', () => {
		const client = createRedisClient();
		expect(client.key('test')).toBe('test');
	});

	it('duplicate() creates a new connection', () => {
		const client = createRedisClient();
		const duplicate = vi.spyOn(client.redis, 'duplicate');
		const dup = client.duplicate();
		expect(dup).toBeDefined();
		expect(duplicate).toHaveBeenCalledOnce();
	});

	it('quit() calls quit on all connections', async () => {
		const client = createRedisClient();
		client.duplicate();
		await client.quit();
		expect(client.redis.quit).toHaveBeenCalled();
	});

	it('quit() is idempotent', async () => {
		const client = createRedisClient();
		await client.quit();
		await client.quit();
		// Should only call quit once on the redis instance
		expect(client.redis.quit).toHaveBeenCalledTimes(1);
	});

	it('refuses new duplicates both during and after terminal shutdown', async () => {
		const client = createRedisClient({ autoShutdown: false });
		let finish;
		client.redis.quit.mockImplementation(() => new Promise(resolve => { finish = resolve; }));
		const duplicate = vi.spyOn(client.redis, 'duplicate');
		const quitting = client.quit();
		let secondDone = false;
		const second = client.quit().then(() => { secondDone = true; });
		expect(() => client.duplicate()).toThrow(/shut down/);
		await Promise.resolve();
		await Promise.resolve();
		expect(secondDone).toBe(false);
		finish();
		await Promise.all([quitting, second]);
		expect(secondDone).toBe(true);
		expect(() => client.duplicate()).toThrow(/shut down/);
		expect(duplicate).not.toHaveBeenCalled();
	});

	it('a transient close does not untrack a duplicate - it still quits at shutdown', async () => {
		const client = createRedisClient();
		const dup = client.duplicate();
		// ioredis emits 'close' on every transient disconnect (followed by
		// 'reconnecting'); the duplicate is still alive and must stay owned.
		dup._emit('close');
		await client.quit();
		expect(dup.quit).toHaveBeenCalled();
	});

	it('a terminal end untracks the duplicate - shutdown does not quit it again', async () => {
		const client = createRedisClient();
		const dup = client.duplicate();
		dup._emit('end');
		await client.quit();
		expect(dup.quit).not.toHaveBeenCalled();
	});
});

describe('createRedisClient quit() with work to finish', () => {
	/** Register work the way a store does, which withdraws it once it is done. */
	function owe(redis, work) {
		const done = beforeQuit(redis, () => work().finally(done));
		return done;
	}

	it('sends QUIT once all of it is done, including what was added meanwhile', async () => {
		const client = createRedisClient({ autoShutdown: false });
		const dup = client.duplicate();
		const order = [];
		client.redis.quit.mockImplementation(async () => { order.push('quit'); });
		owe(client.redis, async () => {
			order.push('first');
			await Promise.resolve();
			owe(client.redis, async () => { order.push('second'); });
		});
		owe(client.redis, () => Promise.reject(new Error('failed')));
		owe(client.redis, async () => { order.push('withdrawn'); })();
		const quitting = client.quit();
		expect(() => client.duplicate()).toThrow(/shut down/);
		await quitting;
		expect(order).toEqual(['first', 'second', 'quit']);
		expect(dup.quit).toHaveBeenCalledOnce();
	});

	it('finishes the work of a duplicate before that connection quits', async () => {
		const client = createRedisClient({ autoShutdown: false });
		const dup = client.duplicate();
		const order = [];
		dup.quit.mockImplementation(async () => { order.push('quit'); });
		owe(dup, async () => { await Promise.resolve(); order.push('work'); });
		await client.quit();
		expect(order).toEqual(['work', 'quit']);
	});

	it('starts the work but does not wait for it without a connection, and leaves no timer', async () => {
		vi.useFakeTimers();
		try {
			const client = createRedisClient({ autoShutdown: false });
			client.redis.status = 'reconnecting';
			const work = vi.fn(() => new Promise(() => {}));
			owe(client.redis, work);
			await client.quit();
			expect(work).toHaveBeenCalledOnce();
			expect(client.redis.quit).not.toHaveBeenCalled();
			expect(client.redis.disconnect).toHaveBeenCalledOnce();
			expect(vi.getTimerCount()).toBe(0);
		} finally { vi.useRealTimers(); }
	});

	it('has two wrappers of one connection wait for the same work', async () => {
		const client = createRedisClient({ autoShutdown: false });
		let finish;
		const work = new Promise(resolve => { finish = resolve; });
		owe(client.redis, () => work);
		const quitting = [quitConnections([client.redis]), quitConnections([client.redis])];
		await new Promise(resolve => setImmediate(resolve));
		expect(client.redis.quit).not.toHaveBeenCalled();
		finish();
		await Promise.all(quitting);
		expect(client.redis.quit).toHaveBeenCalled();
	});

	it('closes every connection after five seconds, counted from quit()', async () => {
		vi.useFakeTimers();
		try {
			const client = createRedisClient({ autoShutdown: false });
			const [blocked, idle] = [client.duplicate(), client.duplicate()];
			owe(client.redis, () => new Promise(resolve => setTimeout(resolve, 3000)));
			client.redis.quit.mockImplementation(() => new Promise(() => {}));
			owe(blocked, () => new Promise(() => {}));
			let done = false;
			const quitting = client.quit().then(() => { done = true; });
			await vi.advanceTimersByTimeAsync(4999);
			expect(done).toBe(false);
			expect(idle.disconnect).toHaveBeenCalledOnce();
			expect(client.redis.quit).toHaveBeenCalledOnce();
			expect(client.redis.disconnect).not.toHaveBeenCalled();
			await vi.advanceTimersByTimeAsync(1);
			await quitting;
			expect(client.redis.disconnect).toHaveBeenCalledOnce();
			expect(blocked.disconnect).toHaveBeenCalledOnce();
			expect(vi.getTimerCount()).toBe(0);
		} finally { vi.useRealTimers(); }
	});

	it('leaves a connection the application opened itself alone', () => {
		const finish = vi.fn();
		const redis = {};
		expect(() => beforeQuit(redis, finish)()).not.toThrow();
		expect(Reflect.ownKeys(redis)).toEqual([]);
		expect(finish).not.toHaveBeenCalled();
	});
});

describe('createRedisClient connection errors', () => {
	it('reports an error on the main connection through the registry, with the URL redacted', async () => {
		const { captureRegistered } = await import('../helpers/diagnostic-line.js');
		const client = createRedisClient({ autoShutdown: false });
		const onError = client.redis.listeners.error?.[0];
		expect(typeof onError).toBe('function');
		const sink = captureRegistered();
		try {
			onError(Object.assign(new Error('connect failed for redis://app:hunter2@cache.internal:6379'), { code: 'ECONNREFUSED' }));
		} finally {
			sink.stop();
		}
		expect(sink.ids()).toEqual([EXTENSIONS_ERROR_IDS.REDIS_CLIENT]);
		expect(JSON.stringify(sink.records)).not.toContain('hunter2');
	});
});

describe('createRedisClient shutdown listener', () => {
	it('quit() removes its sveltekit:shutdown listener', async () => {
		const before = process.listenerCount('sveltekit:shutdown');
		const clients = Array.from({ length: 3 }, () => createRedisClient());
		expect(process.listenerCount('sveltekit:shutdown')).toBe(before + 3);
		await Promise.all(clients.map((client) => client.quit()));
		expect(process.listenerCount('sveltekit:shutdown')).toBe(before);
	});
});

describe('createRedisClient duplicate bound', () => {
	it('reports once when the duplicate count reaches the bound', () => {
		const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
		try {
			const client = createRedisClient({ autoShutdown: false });
			for (let i = 0; i < MAX_REDIS_DUPLICATES_PER_CLIENT + 5; i++) client.duplicate();
			expect(warn).toHaveBeenCalledOnce();
			const record = registeredRecord(warn.mock.calls[0][0], EXTENSIONS_ERROR_IDS.REDIS_DUPLICATES);
			expect(record.attributes).toEqual({ duplicates: MAX_REDIS_DUPLICATES_PER_CLIENT });
		} finally {
			warn.mockRestore();
		}
	});
});

describe('createRedisClient reconnectOnError', () => {
	it('defaults to reconnecting without replay on READONLY errors only', () => {
		const client = createRedisClient({ autoShutdown: false });
		const reconnect = client.redis.options.reconnectOnError;
		expect(typeof reconnect).toBe('function');

		expect(reconnect(new Error("READONLY You can't write against a read only replica."))).toBe(1);
		expect(reconnect(new Error('READONLY'))).toBe(1);
		expect(reconnect(new Error('READONLY: replica'))).toBe(1);

		expect(reconnect(new Error('CLUSTERDOWN Hash slot not served'))).toBe(false);
		expect(reconnect(new Error('ERR unknown command'))).toBe(false);
		expect(reconnect(new Error('ERR READONLY replica'))).toBe(false);
		expect(reconnect(new Error('READONLYX replica'))).toBe(false);
		expect(reconnect(new Error(''))).toBe(false);
		expect(reconnect(null)).toBe(false);
		expect(reconnect(undefined)).toBe(false);
		expect(reconnect({})).toBe(false);
		expect(reconnect({ message: 123 })).toBe(false);
		expect(reconnect({ message: null })).toBe(false);
	});

	it('preserves caller-supplied reconnectOnError', () => {
		const custom = vi.fn(() => 2);
		const withCustom = createRedisClient({ autoShutdown: false, options: { reconnectOnError: custom } });
		expect(withCustom.redis.options.reconnectOnError).toBe(custom);

		const disabled = createRedisClient({ autoShutdown: false, options: { reconnectOnError: null } });
		expect(disabled.redis.options.reconnectOnError).toBeNull();
	});
});

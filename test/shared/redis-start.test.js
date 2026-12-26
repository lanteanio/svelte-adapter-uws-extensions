import { EventEmitter } from 'node:events';
import Redis from 'ioredis';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { CircuitBrokenError } from '../../src/shared/breaker.js';
import { ConnectionError, TimeoutError } from '../../src/shared/errors.js';
import { redisAway, startingActivation } from '../../src/shared/redis-start.js';
import { captureRegistered } from '../helpers/diagnostic-line.js';

const refused = () => new ConnectionError('redis', 'connection retries exhausted');
const reply = message => new Redis.ReplyError(message);
const WAITING = 'EXTENSIONS-ERR-REDIS-START-WAITING', CONTINUED = 'redis.start.continued';

describe('redisAway', () => {
	it.each([
		['retries that ran out', refused()],
		['a deadline', new TimeoutError('redis', 'command', 5000)],
		['an open circuit', new CircuitBrokenError()],
		['a refused connection', Object.assign(new Error('connect'), { code: 'ECONNREFUSED' })],
		['a Cluster without a slot map', Object.assign(new Error('Failed to refresh slots cache.'), { name: 'ClusterAllFailedError', lastNodeError: new Error('Connection is closed.') })],
		['a Redis that loads its data', reply('LOADING Redis is loading the dataset in memory')]
	])('is true for %s', (_name, err) => expect(redisAway(err)).toBe(true));

	it.each([
		['a wrong password', reply('WRONGPASS invalid username-password pair or user is disabled.')],
		['a missing password', reply('NOAUTH Authentication required.')],
		['a refusal behind a closed connection', new ConnectionError('redis', 'connection closed', reply('WRONGPASS invalid'))],
		['a refusal of a Cluster node', Object.assign(new Error('Failed to refresh slots cache.'), { name: 'ClusterAllFailedError', lastNodeError: reply('NOPERM no') })],
		['a password nobody asked for', new ConnectionError('redis', 'password-only authentication refused because the Redis default user has no password')],
		['any other error', new TypeError('platform')]
	])('is false for %s', (_name, err) => expect(redisAway(err)).toBe(false));
});

describe('an activation while the server starts', () => {
	let redis, once, outcome, records, starting;
	const init = { ready: false };
	beforeEach(() => {
		vi.useFakeTimers();
		records = captureRegistered();
		redis = Object.assign(new EventEmitter(), { status: 'reconnecting', options: { host: 'db.example', port: 6380 } });
		outcome = refused();
		once = vi.fn(async () => { if (outcome) throw outcome; });
		starting = startingActivation(redis, once);
	});
	afterEach(() => { records.stop(); vi.useRealTimers(); });
	const settled = (promise) => {
		const seen = { state: 'pending' };
		promise.then(() => { seen.state = 'active'; }, (err) => { seen.state = err; });
		return seen;
	};

	describe('when the server is asked to stop', () => {
		// The adapter has these listeners from the start of the process.
		const adapter = () => {};
		beforeEach(() => { process.on('SIGTERM', adapter); });
		afterEach(() => { process.removeListener('SIGTERM', adapter); });
		const listeners = () => process.listenerCount('SIGTERM') - 1;

		it('ends the wait without an error', async () => {
			const start = settled(starting.activate(init));
			await vi.advanceTimersByTimeAsync(1500);
			expect([start.state, listeners()]).toEqual(['pending', 1]);
			process.emit('SIGTERM', 'SIGTERM');
			await vi.advanceTimersByTimeAsync(0);
			expect([start.state, listeners()]).toEqual(['active', 0]);
			expect(records.ids()).toEqual([WAITING]);
		});

		it('hears it during the first attempt as well', async () => {
			const failed = Promise.withResolvers();
			once.mockImplementationOnce(() => failed.promise);
			const start = settled(starting.activate(init));
			process.emit('SIGTERM', 'SIGTERM');
			failed.reject(refused());
			await vi.advanceTimersByTimeAsync(0);
			expect([start.state, listeners(), once.mock.calls.length]).toEqual(['active', 0, 1]);
		});

		it('leaves no listener behind, whatever the outcome', async () => {
			outcome = null;
			await starting.activate(init);
			outcome = reply('WRONGPASS invalid');
			await expect(starting.activate(init)).rejects.toBe(outcome);
			outcome = refused();
			const start = settled(starting.activate(init));
			await vi.advanceTimersByTimeAsync(0);
			starting.cancel(new Error('deactivated'));
			await vi.advanceTimersByTimeAsync(0);
			expect(start.state.message).toBe('deactivated');
			expect(listeners()).toBe(0);
		});

		it('adds none where Node ends the process by itself', async () => {
			process.removeListener('SIGTERM', adapter);
			settled(starting.activate(init));
			await vi.advanceTimersByTimeAsync(0);
			expect(process.listenerCount('SIGTERM')).toBe(0);
			starting.cancel(new Error('deactivated'));
			await vi.advanceTimersByTimeAsync(0);
		});
	});

	it('tries again after 1, 2, 4 and at most 30 seconds and says so once', async () => {
		const start = settled(starting.activate(init));
		for (const [ms, calls] of [[999, 1], [1, 2], [2000, 3], [4000, 4], [8000, 5], [16000, 6], [30000, 7], [30000, 8]]) {
			await vi.advanceTimersByTimeAsync(ms);
			expect(once).toHaveBeenCalledTimes(calls);
		}
		expect(start.state).toBe('pending');
		expect(records.ids()).toEqual([WAITING]);
		expect(records.records[0].attributes.address).toBe('db.example:6380');
		outcome = null;
		await vi.advanceTimersByTimeAsync(30000);
		expect(start.state).toBe('active');
		expect(records.ids()).toEqual([WAITING, CONTINUED]);
		expect(vi.getTimerCount()).toBe(0);
	});

	it('goes on as soon as the client is connected', async () => {
		const start = settled(starting.activate(init));
		await vi.advanceTimersByTimeAsync(500);
		outcome = null;
		redis.emit('ready');
		await vi.advanceTimersByTimeAsync(0);
		expect(start.state).toBe('active');
		expect(redis.listenerCount('ready') + redis.listenerCount('end')).toBe(0);
	});

	it('shares one wait and one line between two starts of a client', async () => {
		const other = startingActivation(redis, once);
		const starts = [starting.activate(init), starting.activate(init), other.activate(init)].map(settled);
		await vi.advanceTimersByTimeAsync(10);
		expect(records.ids()).toEqual([WAITING]);
		outcome = null;
		redis.emit('ready');
		await vi.advanceTimersByTimeAsync(0);
		expect(starts.map(({ state }) => state)).toEqual(['active', 'active', 'active']);
		expect(records.ids()).toEqual([WAITING, CONTINUED]);
	});

	it('ends with a refusal, a cancellation or a client that is closed', async () => {
		const refusal = settled(starting.activate(init));
		await vi.advanceTimersByTimeAsync(0);
		outcome = reply('WRONGPASS invalid');
		redis.emit('ready');
		await vi.advanceTimersByTimeAsync(0);
		expect(refusal.state).toBe(outcome);

		outcome = refused();
		const cancelled = settled(starting.activate(init));
		await vi.advanceTimersByTimeAsync(0);
		const stop = new Error('deactivated');
		starting.cancel(stop);
		await vi.advanceTimersByTimeAsync(0);
		expect(cancelled.state).toBe(stop);

		const closed = settled(starting.activate(init));
		await vi.advanceTimersByTimeAsync(0);
		redis.status = 'end';
		redis.emit('end');
		await vi.advanceTimersByTimeAsync(0);
		expect(closed.state).toBe(outcome);
		expect(records.ids()).toEqual([WAITING, WAITING, WAITING]);
		expect(vi.getTimerCount()).toBe(0);
	});

	it('reports the failure at once when init is over', async () => {
		await expect(starting.activate({ ready: true })).rejects.toBe(outcome);
		expect(once).toHaveBeenCalledTimes(1);
		expect(records.ids()).toEqual([]);
	});
});

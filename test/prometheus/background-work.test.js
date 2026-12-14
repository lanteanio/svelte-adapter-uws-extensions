import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { existsSync } from 'node:fs';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { createMetrics } from '../../src/prometheus/index.js';
import { BACKGROUND_METRICS, createBackgroundMetrics } from '../../src/shared/background-metrics.js';
import { samplePgBackgroundQueue } from '../../src/shared/background-queue.js';
import { setOperationalEventSink } from '../../src/shared/diagnostic.js';
import { createJobQueue } from '../../src/postgres/jobs.js';
import { createTaskRunner } from '../../src/postgres/tasks.js';
import { createDeadLetter as createRedisDeadLetter } from '../../src/redis/dead-letter.js';
import { mockPgClient } from '../helpers/mock-pg.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { resetRuntimeEnv, setRuntimeEnv } from '../../src/shared/runtime.js';

const NAME = 'svelte_realtime_background_';
const leadMetrics = process.env.SVELTE_REALTIME_DIR
	? pathToFileURL(resolve(process.env.SVELTE_REALTIME_DIR, 'src/server/background-metrics.js'))
	: new URL('../../../svelte-realtime/src/server/background-metrics.js', import.meta.url);
async function flush() { for (let i = 0; i < 300; i++) await Promise.resolve(); }
function sample(registry, suffix, kind) {
	const line = registry.serialize().split('\n').find(line => line.startsWith(`${NAME}${suffix}{kind="${kind}"}`));
	return line ? Number(line.slice(line.lastIndexOf(' ') + 1)) : 0;
}

describe('durable background metrics', () => {
	let clock;
	let producers;
	beforeEach(() => {
		clock = 100_000;
		producers = [];
		vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'setInterval', 'clearInterval'] });
		setRuntimeEnv({ clock: { now: () => clock, wallEpoch: () => clock, monotonic: () => clock } });
	});
	afterEach(async () => {
		for (const producer of producers) producer.destroy();
		await flush();
		vi.clearAllTimers();
		vi.useRealTimers();
		resetRuntimeEnv();
	});
	function runner(client, metrics) {
		const value = createTaskRunner(client, { metrics, dispatchInterval: 0, recoveryInterval: 0, cleanupInterval: 0 });
		producers.push(value);
		return value;
	}

	// CI supplies the pinned realtime package. A local sibling checkout can
	// check source parity with a later contract as well.
	it.runIf(Boolean(process.env.SVELTE_REALTIME_DIR) || existsSync(leadMetrics))('matches realtime BACKGROUND_METRICS and shares every instrument', async () => {
		const { BACKGROUND_METRICS: lead } = await import(leadMetrics.href);
		const registerLead = (reg) => {
			for (const [field, descriptor] of Object.entries(BACKGROUND_METRICS)) {
				expect(descriptor).toEqual(lead[field]);
				const { type, name, help, labelNames, buckets } = lead[field];
				if (type === 'histogram') reg.histogram(name, help, { labelNames, buckets });
				else reg[type](name, help, labelNames);
			}
		};
		// Realtime first, then extensions.
		const registryA = createMetrics();
		registerLead(registryA);
		runner(mockPgClient(), registryA);
		expect(registryA.serialize()).toContain(NAME + 'retries_exhausted_total');
		// Extensions first, then realtime.
		const registryB = createMetrics();
		runner(mockPgClient(), registryB);
		registerLead(registryB);
		expect(registryB.serialize()).toContain(NAME + 'retries_exhausted_total');
	});

	it('does not leak a background sampler when createTaskRunner rejects cleanupInterval', async () => {
		const m = createMetrics();
		const client = mockPgClient();
		const createClient = vi.spyOn(client, 'createClient');
		expect(() => createTaskRunner(client, { metrics: m, cleanupInterval: 2147483648, dispatchInterval: 0, recoveryInterval: 0 })).toThrow(/cleanupInterval/);
		await flush();
		vi.advanceTimersByTime(5000);
		await flush();
		expect(createClient).not.toHaveBeenCalled();
		expect(m.serialize()).not.toContain(NAME);
	});

	it('writes one handover zero, even when a queued flush and local activity follow the loss', async () => {
		const m = createMetrics(), desc = BACKGROUND_METRICS.queued;
		const set = vi.spyOn(m.gauge(desc.name, desc.help, desc.labelNames), 'set');
		const background = createBackgroundMetrics(m, 'job');
		await flush();
		background.queue(3, 5);
		await flush();
		set.mockClear();
		background.queue(4, 6);
		background.queue(0, 0);
		expect(set).toHaveBeenCalledTimes(1);
		expect(set).toHaveBeenCalledWith({ kind: 'job' }, 0);
		const attempt = background.start();
		await flush();
		background.finish(attempt, 'ok');
		await flush();
		background.stop();
		expect(set).toHaveBeenCalledTimes(1);
	});

	it('leaves realtime queue gauges alone when a local dead-letter producer has no sample', async () => {
		const registry = createMetrics();
		const { queued, oldestAge } = BACKGROUND_METRICS;
		const labels = { kind: 'dlq' };
		const depth = registry.gauge(queued.name, queued.help, queued.labelNames);
		const age = registry.gauge(oldestAge.name, oldestAge.help, oldestAge.labelNames);
		depth.set(labels, 7);
		age.set(labels, 13);
		const passive = createBackgroundMetrics(registry, 'dlq', false);
		await flush();
		expect(sample(registry, 'queued', 'dlq')).toBe(7);
		expect(sample(registry, 'oldest_age_seconds', 'dlq')).toBe(13);
		passive.stop();
		expect(sample(registry, 'queued', 'dlq')).toBe(7);
		expect(sample(registry, 'oldest_age_seconds', 'dlq')).toBe(13);

		const owner = createBackgroundMetrics(registry, 'dlq', false);
		owner.queue(0, 0);
		await flush();
		expect(sample(registry, 'queued', 'dlq')).toBe(0);
		owner.queue(2, 3);
		await flush();
		expect(sample(registry, 'queued', 'dlq')).toBe(2);
		owner.stop();
		expect(sample(registry, 'queued', 'dlq')).toBe(0);
	});

	it('registers byte-identical descriptors beside another producer of the schema', async () => {
		const m = createMetrics();
		const total = m.counter(NAME + 'total', 'Background work items by kind and result', ['kind', 'result']);
		const duration = m.histogram(NAME + 'duration_seconds', 'Background work item run time in seconds by kind and result', {
			labelNames: ['kind', 'result'], buckets: [0.001, 0.005, 0.025, 0.1, 0.25, 1, 2.5, 10, 30, 60, 300, 900, 3600]
		});
		m.gauge(NAME + 'inflight', 'Background work items running in this process', ['kind']);
		m.gauge(NAME + 'queued', 'Background work items waiting to start', ['kind']);
		m.gauge(NAME + 'oldest_age_seconds', 'Age in seconds of the oldest waiting background work item', ['kind']);
		m.counter(NAME + 'retries_exhausted_total', 'Background work items that failed on the last attempt their retry policy allows', ['kind']);
		const tasks = runner(mockPgClient(), m);
		tasks.register('work', async () => { clock += 250; return 1; });
		await expect(tasks.run('work')).resolves.toBe(1);
		await flush();
		expect(total.serialize()).toContain('total{kind="task",result="ok"} 1');
		expect(duration.serialize()).toContain('duration_seconds_sum{kind="task",result="ok"} 0.25');
		expect(sample(m, 'inflight', 'task')).toBe(0);
	});

	it('counts attempts and only exhausts retries on their final allowed failure', async () => {
		const m = createMetrics();
		const tasks = runner(mockPgClient(), m);
		tasks.register('retrying', async () => { clock += 10; throw new Error('failed'); }, { retry: { maxAttempts: 3, backoff: () => 0 } });
		await expect(tasks.run('retrying')).rejects.toThrow('failed');
		tasks.register('declined', async () => { throw new Error('declined'); }, { retry: { maxAttempts: 3, on: () => false } });
		await expect(tasks.run('declined')).rejects.toThrow('declined');
		await flush();
		expect(m.serialize()).toContain('total{kind="task",result="error"} 4');
		expect(sample(m, 'retries_exhausted_total', 'task')).toBe(1);
	});

	it('sums local running handlers and retains them through runner destruction', async () => {
		const m = createMetrics();
		const a = runner(mockPgClient(), m);
		const b = runner(mockPgClient(), m);
		let finishA, finishB;
		const startedA = Promise.withResolvers();
		const startedB = Promise.withResolvers();
		a.register('work', () => { startedA.resolve(); return new Promise(resolve => { finishA = resolve; }); });
		b.register('work', () => { startedB.resolve(); return new Promise(resolve => { finishB = resolve; }); });
		const first = a.run('work');
		const second = b.run('work');
		await Promise.all([startedA.promise, startedB.promise]);
		await flush();
		expect(sample(m, 'inflight', 'task')).toBe(2);
		a.destroy();
		await flush();
		expect(sample(m, 'inflight', 'task')).toBe(2);
		finishA(1);
		finishB(2);
		await Promise.all([first, second]);
		await flush();
		expect(sample(m, 'inflight', 'task')).toBe(0);
	});

	it('records manual job claims through local complete and fail without counting missing rows', async () => {
		const m = createMetrics();
		const jobs = createJobQueue(mockPgClient(), { metrics: m });
		producers.push(jobs);
		await jobs.enqueue('work', 1);
		await jobs.enqueue('work', 2);
		const claims = await jobs.claim('work', { batchSize: 2 });
		await flush();
		expect(sample(m, 'inflight', 'job')).toBe(2);
		clock += 100;
		await jobs.complete([claims[0], { id: '99999', claimToken: claims[0].claimToken }]);
		clock += 200;
		await jobs.fail(claims[1]);
		await jobs.complete(claims[0]);
		await flush();
		expect(sample(m, 'inflight', 'job')).toBe(0);
		expect(m.serialize()).toContain('total{kind="job",result="ok"} 1');
		expect(m.serialize()).toContain('total{kind="job",result="error"} 1');
		expect(m.serialize()).toContain('duration_seconds_sum{kind="job",result="ok"} 0.1');
		expect(sample(m, 'retries_exhausted_total', 'job')).toBe(0);
	});

	it('samples shared queue depth at most once per interval under continuous successful writes', async () => {
		const client = mockPgClient(), metrics = createMetrics();
		const connect = client.connect.bind(client);
		let samples = 0;
		client.connect = async (...args) => {
			const owner = await connect(...args);
			const query = owner.query.bind(owner);
			owner.query = (input, ...rest) => {
				if (input?.text?.includes('AS queued')) samples++;
				return query(input, ...rest);
			};
			return owner;
		};
		const jobs = createJobQueue(client, { metrics });
		producers.push(jobs);
		await jobs.ready();
		await flush();
		const initial = samples;
		expect(initial).toBe(1);
		for (let n = 0; n < 8; n++) {
			await jobs.enqueue('work', n);
			const [job] = await jobs.claim('work');
			await jobs.complete(job);
			await flush();
		}
		expect(samples).toBe(initial);
		await vi.advanceTimersByTimeAsync(1000);
		await flush();
		expect(samples).toBe(initial + 1);
	});

	it('writes shared queue gauges from one advisory owner and zeroes it at handover', async () => {
		const client = mockPgClient();
		const ma = createMetrics(), mb = createMetrics();
		const a = createJobQueue(client, { metrics: ma });
		const b = createJobQueue(client, { metrics: mb });
		producers.push(a, b);
		await a.enqueue('work', 1);
		await a.enqueue('work', 2);
		clock += 2000;
		await vi.advanceTimersByTimeAsync(1000);
		await flush();
		expect(sample(ma, 'queued', 'job') + sample(mb, 'queued', 'job')).toBe(2);
		const [owner, oldMetrics, nextMetrics] = sample(ma, 'queued', 'job') ? [a, ma, mb] : [b, mb, ma];
		expect(sample(oldMetrics, 'oldest_age_seconds', 'job')).toBeGreaterThanOrEqual(2);
		owner.destroy();
		expect(sample(oldMetrics, 'queued', 'job')).toBe(0);
		expect(sample(oldMetrics, 'oldest_age_seconds', 'job')).toBe(0);
		await flush();
		await vi.advanceTimersByTimeAsync(1000);
		await flush();
		expect(sample(nextMetrics, 'queued', 'job')).toBe(2);
	});

	it('expires an idle local observation before a remote successor completes it', async () => {
		const client = mockPgClient();
		const m = createMetrics();
		const local = createJobQueue(client, { metrics: m, visibilityTimeout: 100 });
		const remote = createJobQueue(client);
		producers.push(local, remote);
		await local.enqueue('work', 1);
		const [old] = await local.claim('work');
		await flush();
		expect(sample(m, 'inflight', 'job')).toBe(1);
		// No operation on the local queue drives expiry or successor cleanup.
		clock += 101;
		await vi.advanceTimersByTimeAsync(101);
		await flush();
		expect(sample(m, 'inflight', 'job')).toBe(0);
		expect(m.serialize()).toContain('total{kind="job",result="timeout"} 1');
		expect(m.serialize()).not.toContain('duration_seconds_count{kind="job",result="timeout"}');
		const [current] = await remote.claim('work');
		expect(current.claimToken).not.toBe(old.claimToken);
		expect(await remote.complete(current)).toBe(1);
		clock += 1000;
		await vi.advanceTimersByTimeAsync(1000);
		expect(sample(m, 'inflight', 'job')).toBe(0);
		expect(m.serialize()).toContain('total{kind="job",result="timeout"} 1');
	});

	it('extends only a matching local observation and canonicalizes handle keys', async () => {
		const m = createMetrics();
		const jobs = createJobQueue(mockPgClient(), { metrics: m, visibilityTimeout: 100 });
		producers.push(jobs);
		await jobs.enqueue('work', 1);
		const [job] = await jobs.claim('work');
		const handle = { id: String(job.id).padStart(5, '0'), claimToken: job.claimToken.toUpperCase() };
		clock += 50;
		await vi.advanceTimersByTimeAsync(50);
		expect(await jobs.extend(handle, 500)).toBe(1);
		clock += 60;
		await vi.advanceTimersByTimeAsync(60);
		expect(sample(m, 'inflight', 'job')).toBe(1);
		expect(await jobs.complete(handle)).toBe(1);
		await flush();
		expect(sample(m, 'inflight', 'job')).toBe(0);
		expect(m.serialize()).toContain('total{kind="job",result="ok"} 1');
	});

	it('does not create a second outcome for a late valid-generation acknowledgement', async () => {
		const m = createMetrics();
		const jobs = createJobQueue(mockPgClient(), { metrics: m, visibilityTimeout: 100 });
		producers.push(jobs);
		await jobs.enqueue('work', 1);
		const [job] = await jobs.claim('work');
		clock += 101;
		await vi.advanceTimersByTimeAsync(101);
		await flush();
		expect(sample(m, 'inflight', 'job')).toBe(0);
		// The observation deadline does not revoke an unreplaced SQL token.
		expect(await jobs.complete(job)).toBe(1);
		expect(await jobs.complete(job)).toBe(0);
		await flush();
		expect(m.serialize()).toContain('total{kind="job",result="timeout"} 1');
		expect(m.serialize()).not.toContain('total{kind="job",result="ok"}');
		jobs.destroy();
		await flush();
		expect(vi.getTimerCount()).toBe(0);
	});

	it('reorders extended deadlines and removes duplicate-settled entries without stale timers', async () => {
		const m = createMetrics();
		const jobs = createJobQueue(mockPgClient(), { metrics: m });
		producers.push(jobs);
		await jobs.enqueue('first', 1);
		const [first] = await jobs.claim('first', { visibilityTimeoutMs: 100 });
		clock += 20;
		await vi.advanceTimersByTimeAsync(20);
		await jobs.enqueue('second', 2);
		await jobs.claim('second', { visibilityTimeoutMs: 300 });
		expect(await jobs.extend(first, 500)).toBe(1);
		clock += 301;
		await vi.advanceTimersByTimeAsync(301);
		await flush();
		expect(sample(m, 'inflight', 'job')).toBe(1);
		expect(m.serialize()).toContain('total{kind="job",result="timeout"} 1');
		expect(await jobs.complete([first, first])).toBe(1);
		clock += 1000;
		await vi.advanceTimersByTimeAsync(1000);
		await flush();
		expect(sample(m, 'inflight', 'job')).toBe(0);
		expect(m.serialize()).toContain('total{kind="job",result="ok"} 1');
		expect(m.serialize()).toContain('total{kind="job",result="timeout"} 1');
		jobs.destroy();
		await flush();
		expect(vi.getTimerCount()).toBe(0);
	});

	it('clears one queue observation without inventing an outcome for it', async () => {
		const m = createMetrics();
		const jobs = createJobQueue(mockPgClient(), { metrics: m });
		producers.push(jobs);
		await jobs.enqueue('cleared', 1);
		await jobs.enqueue('waiting', 2);
		await jobs.claim('cleared', { visibilityTimeoutMs: 100 });
		await jobs.claim('waiting', { visibilityTimeoutMs: 200 });
		await jobs.clear('cleared');
		clock += 201;
		await vi.advanceTimersByTimeAsync(201);
		await flush();
		expect(sample(m, 'inflight', 'job')).toBe(0);
		expect(m.serialize()).toContain('total{kind="job",result="timeout"} 1');
		expect(m.serialize()).not.toContain('result="ok"');
		expect(m.serialize()).not.toContain('result="error"');
	});

	it('retains a single physical checkout for a blocked owner probe and releases it after destruction', async () => {
		const client = mockPgClient(), metrics = createMetrics();
		const bootstrap = createJobQueue(client);
		await bootstrap.ready();
		bootstrap.destroy();
		const parked = Promise.withResolvers();
		const connect = vi.fn(() => parked.promise);
		client.connect = connect;
		const jobs = createJobQueue(client, { metrics, autoMigrate: false });
		producers.push(jobs);
		await flush();
		expect(connect).toHaveBeenCalledTimes(1);
		await vi.advanceTimersByTimeAsync(8000);
		expect(connect).toHaveBeenCalledTimes(1);
		expect(sample(metrics, 'queued', 'job')).toBe(0);
		jobs.destroy();
		const late = { query: vi.fn(), release: vi.fn() };
		parked.resolve(late);
		await flush();
		expect(late.query).not.toHaveBeenCalled();
		expect(late.release).toHaveBeenCalledTimes(1);
	});

	it('backs off repeat PostgreSQL depth query failures, reports once and resets after recovery', async () => {
		const client = mockPgClient(), registry = createMetrics();
		const connect = client.connect.bind(client);
		const text = 'SELECT queue_sample';
		let unavailable = false;
		const reads = vi.fn(() => {
			if (unavailable) throw Object.assign(new Error('private database text'), { code: '42703' });
			return { rows: [{ queued: 3, oldest: clock - 500, observed: clock }] };
		});
		vi.spyOn(client, 'connect').mockImplementation(async () => {
			const connection = await connect();
			const query = connection.query.bind(connection);
			connection.query = async (input, ...args) => input?.text === text ? reads() : query(input, ...args);
			return connection;
		});
		const events = [];
		const dispose = setOperationalEventSink((event) => events.push(event));
		const background = createBackgroundMetrics(registry, 'job');
		const sampler = samplePgBackgroundQueue(client, 'svti_jobs', text, async () => {}, background);
		async function advance(ms) {
			clock += ms;
			await vi.advanceTimersByTimeAsync(ms);
			await flush();
		}
		try {
			await flush();
			expect(reads).toHaveBeenCalledTimes(1);
			expect(sample(registry, 'queued', 'job')).toBe(3);
			unavailable = true;
			await advance(1000);
			expect(reads).toHaveBeenCalledTimes(2);
			expect(sample(registry, 'queued', 'job')).toBe(0);
			await advance(1000);
			expect(reads).toHaveBeenCalledTimes(2);
			await advance(1000);
			expect(reads).toHaveBeenCalledTimes(3);
			for (let i = 0; i < 3; i++) await advance(1000);
			expect(reads).toHaveBeenCalledTimes(3);
			expect(events.map(event => event.event)).toEqual(['postgres.background.queue.sample.failed']);
			expect(events[0].attributes.error).toEqual({ name: 'Error', code: '42703', message: '<redacted>' });
			unavailable = false;
			await advance(1000);
			expect(reads).toHaveBeenCalledTimes(4);
			expect(sample(registry, 'queued', 'job')).toBe(3);
			unavailable = true;
			await advance(1000);
			expect(events.map(event => event.event)).toEqual(Array(2).fill('postgres.background.queue.sample.failed'));
		} finally {
			await sampler.stop();
			background.stop();
			dispose();
		}
	});

	it('zeros gauges on destruction and ignores a late sampler response', async () => {
		const client = mockPgClient();
		const m = createMetrics();
		const connect = client.connect.bind(client);
		let finishSample;
		vi.spyOn(client, 'connect').mockImplementation(async () => {
			const connection = await connect();
			const query = connection.query.bind(connection);
			connection.query = (input, values) => {
				if (typeof input === 'object' && input.text.includes('AS queued')) return new Promise(resolve => { finishSample = resolve; });
				return query(input, values);
			};
			return connection;
		});
		const jobs = createJobQueue(client, { metrics: m });
		producers.push(jobs);
		await jobs.enqueue('work', 1);
		await flush();
		expect(finishSample).toBeTypeOf('function');
		jobs.destroy();
		finishSample({ rows: [{ queued: 99, oldest: 1, observed: clock }], rowCount: 1 });
		await flush();
		expect(sample(m, 'queued', 'job')).toBe(0);
		expect(sample(m, 'oldest_age_seconds', 'job')).toBe(0);
		expect(sample(m, 'inflight', 'job')).toBe(0);
		expect(vi.getTimerCount()).toBe(0);
	});

	it('does not create metric samplers, instruments or claim state with metrics off', async () => {
		const client = mockPgClient();
		const dedicated = vi.spyOn(client, 'createClient');
		const redis = mockRedisClient();
		const script = vi.spyOn(redis.redis, 'eval');
		const jobs = createJobQueue(client);
		const dlq = createRedisDeadLetter(redis, { ttlMs: 1000 });
		producers.push(jobs, dlq);
		const tasks = runner(client, undefined);
		await tasks.ready();
		tasks.register('work', async () => 1);
		await jobs.enqueue('work', 1);
		const [job] = await jobs.claim('work');
		await jobs.complete(job);
		await tasks.run('work');
		await flush();
		expect(dedicated).not.toHaveBeenCalled();
		expect(script).not.toHaveBeenCalled();
	});
});

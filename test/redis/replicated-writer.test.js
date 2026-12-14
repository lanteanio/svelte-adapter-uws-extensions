import { EventEmitter } from 'node:events';
import { describe, expect, it, vi } from 'vitest';
import { createCircuitBreaker } from '../../src/shared/breaker.js';
import { keySlot } from '../../src/shared/cluster.js';
import { createReplicatedWriter } from '../../src/shared/replicated-writer.js';

function routedWriter(exec, maxRedirections = 3) {
	const keys = Array.from({ length: 10 }, (_, i) => 'replicated-' + i);
	const slots = [];
	for (const key of keys) slots[keySlot(key)] = ['master-' + key];
	const owned = {
		status: 'ready', slots, on() {},
		pipeline() {
			const batch = [];
			return {
				eval(_script, _count, key) { batch.push(key); },
				evalsha(_sha, _count, key) { batch.push(key); },
				wait() {},
				exec() { return exec(batch); }
			};
		}
	};
	const redis = { status: 'ready', options: { maxRedirections }, nodes: () => [], duplicate: () => owned };
	const writer = createReplicatedWriter({ redis }, { minReplicas: 1, timeoutMs: 100 });
	return { keys, run: (key, breaker) => writer.run(breaker, 'return 1', [key], [], () => true) };
}

const replies = (batch) => [...batch.map(() => [null, 1]), [null, 1]];

describe('replicated writer admission across cluster owners', () => {
	it('detaches from the shared client and settles a write whose pipeline is still waiting', async () => {
		const started = Promise.withResolvers(), held = Promise.withResolvers();
		const node = Object.assign(new EventEmitter(), {
			status: 'ready',
			disconnect: vi.fn(),
			pipeline: () => ({ eval() {}, wait() {}, exec() { started.resolve(); return held.promise; } })
		});
		const duplicate = vi.fn(() => node);
		const redis = Object.assign(new EventEmitter(), { nodes: () => [], duplicate });
		const writer = createReplicatedWriter({ redis }, { minReplicas: 1, timeoutMs: 100 });
		const run = () => writer.run(undefined, 'return 1', ['one'], [], () => true);
		const pending = run();
		await started.promise;
		expect(redis.listenerCount('end')).toBe(1);
		writer.destroy();
		await expect(pending).rejects.toThrow('destroyed');
		held.resolve([[null, 1], [null, 1]]);
		expect(redis.listenerCount('end')).toBe(0);
		expect(node.disconnect).toHaveBeenCalledOnce();
		node.emit('error', new Error('socket closed'));
		await expect(run()).rejects.toThrow('destroyed');
		expect(duplicate).toHaveBeenCalledOnce();
	});

	it('bounds redirected sockets and releases every remaining target at teardown', async () => {
		const targets = [];
		let port = 7000;
		const template = {
			duplicate() {
				const target = Object.assign(new EventEmitter(), {
					status: 'ready',
					disconnect: vi.fn(),
					pipeline: () => ({ asking() {}, eval() {}, evalsha() {}, wait() {}, exec: async () => [[null, 'OK'], [null, 1], [null, 1]] })
				});
				targets.push(target);
				return target;
			}
		};
		const owner = Object.assign(new EventEmitter(), {
			status: 'ready', nodes: () => [template], disconnect() {},
			pipeline: () => ({ eval() {}, evalsha() {}, wait() {}, exec: async () => [[new Error('ASK 0 [::1]:' + port)], [null, 0]] })
		});
		const redis = Object.assign(new EventEmitter(), { nodes: () => [], duplicate: () => owner });
		const writer = createReplicatedWriter({ redis }, { minReplicas: 1, timeoutMs: 100 });
		for (let next = 7000; next < 7040; next++) {
			if (next === 7032) {
				port = 7000;
				await writer.run(undefined, 'return 1', ['one'], [], () => true);
			}
			port = next;
			await writer.run(undefined, 'return 1', ['one'], [], () => true);
		}
		expect(targets).toHaveLength(40);
		expect(targets[0].disconnect).not.toHaveBeenCalled();
		expect(targets[1].disconnect).toHaveBeenCalledOnce();
		expect(targets.filter(node => !node.disconnect.mock.calls.length)).toHaveLength(32);
		writer.destroy();
		for (const target of targets) expect(target.disconnect).toHaveBeenCalledOnce();
	});

	it('leaves other owners available and counts pending writes across the store', async () => {
		const gate = Promise.withResolvers();
		let blocking = true;
		const { keys, run } = routedWriter(async (batch) => {
			if (blocking && batch[0] !== keys[9]) await gate.promise;
			return replies(batch);
		});
		const admitted = [];
		// Saturation of one owner leaves room for a different master.
		for (let i = 0; i < 510; i++) admitted.push(run(keys[0]));
		const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 1 });
		breaker.failure(new Error('previous backend failure'));
		await vi.waitFor(() => expect(breaker.state).toBe('probing'));
		const atOwner = run(keys[0], breaker).catch((err) => err);
		await atOwner;
		expect(breaker.state).toBe('probing');
		// Local rejection gives back the half-open probe. A different owner can
		// immediately use it and report a real backend success.
		expect((await run(keys[9], breaker)).reply).toBe(1);
		expect(breaker.state).toBe('healthy');
		breaker.destroy();
		// Fill the remaining 3,586 global reservations over eight masters, all
		// below their owner cap. Even a free master now reaches the store cap.
		for (let i = 0; i < 3586; i++) admitted.push(run(keys[1 + i % 8]));
		const atStore = run(keys[9]).catch((err) => err);
		const observed = await Promise.race([
			Promise.all([atOwner, atStore]), new Promise((resolve) => setImmediate(() => resolve([])))
		]);
		blocking = false;
		gate.resolve();
		await Promise.all([...admitted, atOwner, atStore]);
		expect(observed).toHaveLength(2);
		for (const err of observed) expect(err).toMatchObject({ name: 'RangeError', code: 'REDIS_REPLICATION_CAPACITY' });
		expect((await run(keys[0])).reply).toBe(1);
	});

	it('settles every write when a pipeline returns no replies or is repeatedly refused before sending', async () => {
		let mode = 'split';
		let flushes = 0;
		const { keys, run } = routedWriter(async (batch) => {
			flushes++;
			if (mode === 'split') throw new Error('All keys in the pipeline should belong to the same slots allocation group');
			if (mode === 'empty') return null;
			return replies(batch);
		});
		const split = await Promise.allSettled([run(keys[0]), run(keys[0])]);
		expect(split.map((r) => r.status)).toEqual(['rejected', 'rejected']);
		expect(flushes).toBe(3);
		mode = 'empty';
		await expect(run(keys[0])).rejects.toThrow('no replies');
		mode = 'ok';
		expect((await run(keys[0])).reply).toBe(1);
	});

	it('disables automatic redirects and failover retries only on the writer duplicate', async () => {
		const key = 'replicated-cluster-opts';
		const slots = [];
		slots[keySlot(key)] = ['master-1'];
		let duplicatedOptions;
		const owned = {
			status: 'ready', slots, on() {},
			pipeline() {
				return {
					eval() {},
					evalsha() {},
					wait() {},
					async exec() { return [[null, 1], [null, 1]]; }
				};
			}
		};
		const redis = {
			status: 'ready',
			options: { maxRedirections: 3, redisOptions: { commandTimeout: 500 } },
			nodes: () => [],
			duplicate(_nodes, options) {
				duplicatedOptions = options;
				return owned;
			}
		};
		const writer = createReplicatedWriter({ redis }, { minReplicas: 1, timeoutMs: 100 });
		expect((await writer.run(undefined, 'return 1', [key], [], () => true)).reply).toBe(1);
		expect(redis.options.maxRedirections).toBe(3);
		expect(duplicatedOptions.maxRedirections).toBe(0);
		expect(duplicatedOptions.retryDelayOnFailover).toBe(0);
		expect(duplicatedOptions.retryDelayOnClusterDown).toBe(0);
		expect(duplicatedOptions.redisOptions.autoResendUnfulfilledCommands).toBe(false);
	});

	it('wraps inherited reconnectOnError without replaying commands on standalone duplicates', async () => {
		let receivedOptions;
		const owned = Object.assign(new EventEmitter(), {
			status: 'ready',
			disconnect() {},
			pipeline() {
				return {
					eval() {},
					evalsha() {},
					wait() {},
					async exec() { return [[null, 1], [null, 1]]; }
				};
			}
		});
		const inheritedReconnect = (err) => {
			if (typeof err?.message === 'string' && /^READONLY\b/.test(err.message)) return 1;
			if (typeof err?.message === 'string' && /^CUSTOM_REPLAY\b/.test(err.message)) return 2;
			return false;
		};
		const client = {
			redis: { status: 'ready', options: { reconnectOnError: inheritedReconnect } },
			duplicate(opts) {
				receivedOptions = opts;
				return owned;
			}
		};
		const writer = createReplicatedWriter(client, { minReplicas: 1, timeoutMs: 100 });
		expect((await writer.run(undefined, 'return 1', ['k'], [], () => true)).reply).toBe(1);
		expect(typeof receivedOptions.reconnectOnError).toBe('function');
		expect(receivedOptions.reconnectOnError(new Error("READONLY You can't write against a read only replica."))).toBe(1);
		expect(receivedOptions.reconnectOnError(new Error('CUSTOM_REPLAY retry'))).toBe(1);
		expect(receivedOptions.reconnectOnError(new Error('CLUSTERDOWN Hash slot not served'))).toBe(false);
		writer.destroy();
	});
});

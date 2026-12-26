import { describe, it, expect, beforeEach, vi } from 'vitest';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { loadDocExample } from '../helpers/doc-example.js';
import { createFunctionLibrary } from '../../src/redis/functions.js';
import { createCircuitBreaker } from '../../src/shared/breaker.js';

const SAMPLE_LIB = `#!lua name=ws-presence
redis.register_function('cleanup', function(keys, args) return 0 end)
redis.register_function('count_live', function(keys, args) return 0 end)
`;

describe('redis function library', () => {
	let client;

	beforeEach(() => {
		client = mockRedisClient('test:');
	});

	describe('construction', () => {
		it('parses the library name from the shebang', () => {
			const lib = createFunctionLibrary(client, SAMPLE_LIB);
			expect(lib.name).toBe('ws-presence');
		});

		it('rejects code without a shebang', () => {
			expect(() => createFunctionLibrary(client, 'redis.register_function("x", ...)'))
				.toThrow('shebang');
		});

		it('rejects empty code', () => {
			expect(() => createFunctionLibrary(client, '')).toThrow('non-empty string');
		});

		it('rejects non-string code', () => {
			expect(() => createFunctionLibrary(client, null)).toThrow('non-empty string');
		});
	});

	describe('load', () => {
		it('issues FUNCTION LOAD REPLACE on first call', async () => {
			const calls = [];
			const origFunction = client.redis.function;
			client.redis.function = async (...args) => {
				calls.push(args);
				return origFunction.call(client.redis, ...args);
			};

			const lib = createFunctionLibrary(client, SAMPLE_LIB);
			await lib.load();

			expect(calls).toHaveLength(1);
			expect(calls[0][0]).toBe('LOAD');
			expect(calls[0][1]).toBe('REPLACE');
			expect(calls[0][2]).toBe(SAMPLE_LIB);
		});

		it('persists the library across loads (REPLACE semantics)', async () => {
			const lib = createFunctionLibrary(client, SAMPLE_LIB);
			await lib.load();
			expect(client._functionLibraries.has('ws-presence')).toBe(true);

			// Load again with different code - REPLACE makes this idempotent.
			const updated = SAMPLE_LIB.replace('return 0', 'return 1');
			const lib2 = createFunctionLibrary(client, updated);
			await lib2.load();
			expect(client._functionLibraries.get('ws-presence')).toBe(updated);
		});

		it('throws on Redis < 7', async () => {
			client.redis._info = '# Server\nredis_version:6.2.7\n';
			const lib = createFunctionLibrary(client, SAMPLE_LIB);
			await expect(lib.load()).rejects.toThrow('requires Redis 7 or newer');
		});

		it('throws on unparseable INFO output', async () => {
			client.redis._info = 'not real';
			const lib = createFunctionLibrary(client, SAMPLE_LIB);
			await expect(lib.load()).rejects.toThrow('could not parse Redis version');
		});

		it('runs INFO only once across multiple loads', async () => {
			let infoCalls = 0;
			const origInfo = client.redis.info;
			client.redis.info = async (...args) => {
				infoCalls++;
				return origInfo.call(client.redis, ...args);
			};

			const lib = createFunctionLibrary(client, SAMPLE_LIB);
			await lib.load();
			await lib.load();
			expect(infoCalls).toBe(1);
		});
	});

	describe('call', () => {
		it('issues FCALL with numkeys + keys + args in the right order', async () => {
			const fcallCalls = [];
			const origFcall = client.redis.fcall;
			client.redis.fcall = async (...args) => {
				fcallCalls.push(args);
				return origFcall.call(client.redis, ...args);
			};
			client._registerFunction('cleanup', () => 7);

			const lib = createFunctionLibrary(client, SAMPLE_LIB);
			await lib.load();
			await lib.call('cleanup', { keys: ['k1', 'k2'], args: ['a1', 'a2', 'a3'] });

			expect(fcallCalls).toHaveLength(1);
			expect(fcallCalls[0]).toEqual(['cleanup', 2, 'k1', 'k2', 'a1', 'a2', 'a3']);
		});

		it('returns the function result', async () => {
			client._registerFunction('cleanup', () => 42);

			const lib = createFunctionLibrary(client, SAMPLE_LIB);
			await lib.load();
			const result = await lib.call('cleanup', { keys: ['k1'], args: [] });
			expect(result).toBe(42);
		});

		it('passes keys and args to the registered handler', async () => {
			let receivedKeys, receivedArgs;
			client._registerFunction('cleanup', (keys, args) => {
				receivedKeys = keys;
				receivedArgs = args;
				return 0;
			});

			const lib = createFunctionLibrary(client, SAMPLE_LIB);
			await lib.load();
			await lib.call('cleanup', { keys: ['presence:room1'], args: [Date.now(), 90000] });

			expect(receivedKeys).toEqual(['presence:room1']);
			expect(receivedArgs).toHaveLength(2);
		});

		it('passes bare keys untouched and caller-prefixed keys once', async () => {
			const fcallCalls = [];
			const origFcall = client.redis.fcall;
			client.redis.fcall = async (...args) => {
				fcallCalls.push(args);
				return origFcall.call(client.redis, ...args);
			};
			client._registerFunction('cleanup', () => 0);

			const lib = createFunctionLibrary(client, SAMPLE_LIB);
			await lib.load();
			await lib.call('cleanup', { keys: ['presence:room1'], args: [1] });
			await lib.call('cleanup', { keys: [client.key('presence:room1')], args: [2] });

			expect(fcallCalls).toEqual([
				['cleanup', 1, 'presence:room1', 1],
				['cleanup', 1, 'test:presence:room1', 2]
			]);
		});

		it('handles a call with no keys and no args', async () => {
			client._registerFunction('count_live', () => 0);
			const lib = createFunctionLibrary(client, SAMPLE_LIB);
			await lib.load();
			const result = await lib.call('count_live');
			expect(result).toBe(0);
		});

		it('rejects non-string funcName', async () => {
			const lib = createFunctionLibrary(client, SAMPLE_LIB);
			await lib.load();
			await expect(lib.call(123)).rejects.toThrow('funcName must be a non-empty string');
		});

		it('rejects non-array keys/args', async () => {
			const lib = createFunctionLibrary(client, SAMPLE_LIB);
			await lib.load();
			await expect(lib.call('cleanup', { keys: 'k1' })).rejects.toThrow('keys and args must be arrays');
		});

		it('propagates errors thrown by the function', async () => {
			client._registerFunction('cleanup', () => { throw new Error('Lua error'); });
			const lib = createFunctionLibrary(client, SAMPLE_LIB);
			await lib.load();
			await expect(lib.call('cleanup')).rejects.toThrow('Lua error');
		});
	});

	it('fails administration when cluster discovery has no masters', async () => {
		client.redis.nodes = () => [];
		client.redis.status = 'ready';
		const lib = createFunctionLibrary(client, SAMPLE_LIB);
		await expect(lib.load()).rejects.toThrow('no known masters');
		await expect(lib.delete()).rejects.toThrow('no known masters');
	});
	it('preserves the original call error when restoring the library fails', async () => {
		const lib = createFunctionLibrary(client, SAMPLE_LIB);
		await lib.load();
		const failure = new Error('ERR Function not found');
		const call = vi.spyOn(client.redis, 'fcall').mockRejectedValue(failure);
		const load = vi.spyOn(client.redis, 'function').mockRejectedValue(new Error('installation refused'));
		await expect(lib.call('cleanup')).rejects.toBe(failure);
		expect(call).toHaveBeenCalledTimes(1);
		expect(load).toHaveBeenCalledTimes(1);
	});

	it('restores a lost library after a failed call and leaves intentional deletion in place', async () => {
		const lib = createFunctionLibrary(client, SAMPLE_LIB);
		await lib.load();
		await client.redis.function('DELETE', lib.name);
		await expect(lib.call('cleanup')).rejects.toThrow('Function not found');
		expect(client._functionLibraries.get(lib.name)).toBe(SAMPLE_LIB);
		await lib.delete();
		await expect(lib.call('cleanup')).rejects.toThrow('Function not found');
		expect(client._functionLibraries.has(lib.name)).toBe(false);
	});
	it('preserves a newer library and never replays an ambiguous function error', async () => {
		const lib = createFunctionLibrary(client, SAMPLE_LIB);
		await lib.load();
		const updated = SAMPLE_LIB.replace('return 0', 'return 1');
		await createFunctionLibrary(client, updated).load();
		const fcall = vi.spyOn(client.redis, 'fcall').mockRejectedValue(new Error('ERR Function not found'));
		await expect(lib.call('cleanup')).rejects.toThrow('Function not found');
		expect(fcall).toHaveBeenCalledOnce();
		expect(client._functionLibraries.get(lib.name)).toBe(updated);
	});

	describe('delete', () => {
		it('issues FUNCTION DELETE for the library', async () => {
			const lib = createFunctionLibrary(client, SAMPLE_LIB);
			await lib.load();
			expect(client._functionLibraries.has('ws-presence')).toBe(true);

			await lib.delete();
			expect(client._functionLibraries.has('ws-presence')).toBe(false);
		});

		it('throws if the library was not loaded', async () => {
			const lib = createFunctionLibrary(client, SAMPLE_LIB);
			await expect(lib.delete()).rejects.toThrow('Library not found');
		});
	});

	describe('breaker accounting', () => {
		it.each(['# Server\nredis_version:6.2.7\n', 'missing version'])('returns the probe after an unsupported INFO reply %j', async info => {
			vi.useFakeTimers();
			const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 100 });
			const lib = createFunctionLibrary(client, SAMPLE_LIB, { breaker });
			try {
				breaker.failure(new Error('offline'));
				vi.advanceTimersByTime(100);
				client.redis._info = info;
				for (let i = 0; i < 5; i++) {
					await expect(lib.load()).rejects.toThrow(/Redis 7|parse Redis version/);
					expect(breaker.state).toBe('probing');
				}
				client.redis._info = '# Server\nredis_version:7.4.0\n';
				await lib.load();
				expect(breaker.state).toBe('healthy');
			} finally {
				breaker.destroy();
				vi.useRealTimers();
			}
		});

		it('records failure when load fails', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 5 });
			client.redis.info = async () => { throw new Error('connection lost'); };
			const lib = createFunctionLibrary(client, SAMPLE_LIB, { breaker });

			await expect(lib.load()).rejects.toThrow('connection lost');
			expect(breaker.failures).toBe(1);

			breaker.destroy();
		});

		it('records failure when fcall throws', async () => {
			const breaker = createCircuitBreaker({ failureThreshold: 5 });
			client._registerFunction('cleanup', () => { throw new Error('Lua error'); });

			const lib = createFunctionLibrary(client, SAMPLE_LIB, { breaker });
			await lib.load();
			expect(breaker.failures).toBe(0);

			await expect(lib.call('cleanup')).rejects.toThrow('Lua error');
			expect(breaker.failures).toBe(1);

			breaker.destroy();
		});
	});

	describe('metrics', () => {
		it('counts loads, calls, and errors', async () => {
			const { createMetrics } = await import('../../src/prometheus/index.js');
			const metrics = createMetrics();
			const lib = createFunctionLibrary(client, SAMPLE_LIB, { metrics });

			client._registerFunction('cleanup', () => 0);
			client._registerFunction('count_live', () => { throw new Error('boom'); });

			await lib.load();
			await lib.call('cleanup', { keys: ['k1'] });
			await expect(lib.call('count_live')).rejects.toThrow();

			const out = metrics.serialize();
			expect(out).toMatch(/redis_function_loads_total\{library="ws-presence"\} 1/);
			expect(out).toMatch(/redis_function_calls_total\{function="cleanup",library="ws-presence"\} 1/);
			expect(out).toMatch(/redis_function_errors_total\{function="count_live",library="ws-presence"\} 1/);
		});

		it('counts failed and refused calls as calls too', async () => {
			const { createMetrics } = await import('../../src/prometheus/index.js');
			const metrics = createMetrics(), breaker = createCircuitBreaker({ failureThreshold: 10, resetTimeout: 60_000 });
			const lib = createFunctionLibrary(client, SAMPLE_LIB, { metrics, breaker });
			const count = name => Number(new RegExp('^redis_function_' + name + '_total\\{[^}]*\\} (\\d+)$', 'm').exec(metrics.serialize())?.[1] ?? 0);
			let fails = false;
			client._registerFunction('cleanup', () => { if (fails) throw new Error('boom'); return 0; });
			await lib.load();
			for (fails of [false, true, false, true, false]) await lib.call('cleanup').catch(() => {});
			expect([count('calls'), count('errors')]).toEqual([5, 2]);

			for (let i = 0; i < 10; i++) breaker.failure(new Error('offline'));
			await expect(lib.call('cleanup')).rejects.toMatchObject({ code: 'CIRCUIT_BROKEN' });
			expect([count('calls'), count('errors')]).toEqual([6, 3]);
			breaker.destroy();
		});
	});

	it('runs the guide example with a key under the client prefix', async () => {
		const redis = mockRedisClient('tenant-a:');
		const fcall = vi.spyOn(redis.redis, 'fcall');
		await loadDocExample('docs/extensions/functions.md', 'createFunctionLibrary', {
			modules: { 'svelte-adapter-uws-extensions/redis/functions': { createFunctionLibrary } }, globals: { redis }
		});
		expect(fcall.mock.calls.map(call => call.slice(0, 3))).toEqual([['cleanup', 1, 'tenant-a:presence:room1']]);
	});
});

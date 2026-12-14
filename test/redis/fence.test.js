import { describe, it, expect, beforeEach } from 'vitest';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { createRedisFence } from '../../src/redis/fence.js';

describe('redis fence', () => {
	let client;
	let fence;

	beforeEach(() => {
		client = mockRedisClient('test:');
		fence = createRedisFence(client);
	});

	describe('createRedisFence', () => {
		it('returns a provider with the expected API', () => {
			expect(typeof fence.acquire).toBe('function');
			expect(typeof fence.heartbeat).toBe('function');
			expect(typeof fence.release).toBe('function');
		});

		it('throws on non-string keyPrefix', () => {
			expect(() => createRedisFence(client, { keyPrefix: 42 })).toThrow('keyPrefix');
		});

		it('accepts a custom keyPrefix', async () => {
			const f = createRedisFence(client, { keyPrefix: 'lock:' });
			await f.acquire('task-1', 'fence-a', 30);
			expect([...client._store.keys()]).toContain('test:lock:task-1');
		});
	});

	describe('acquire', () => {
		it('writes the fence value under the key and returns true', async () => {
			expect(await fence.acquire('task-1', 'fence-a', 30)).toBe(true);
			expect(client._store.get('test:fence:task-1')).toBe('fence-a');
		});

		it('overwrites a prior fence value in 3-arg mode', async () => {
			await fence.acquire('task-1', 'fence-a', 30);
			expect(await fence.acquire('task-1', 'fence-b', 30)).toBe(true);
			expect(client._store.get('test:fence:task-1')).toBe('fence-b');
		});

		it('throws on empty taskId', async () => {
			await expect(fence.acquire('', 'fence-a', 30)).rejects.toThrow('taskId');
		});

		it('throws on empty fence', async () => {
			await expect(fence.acquire('task-1', '', 30)).rejects.toThrow('fence');
		});

		it('throws on non-positive ttl', async () => {
			await expect(fence.acquire('task-1', 'fence-a', 0)).rejects.toThrow('ttl');
			await expect(fence.acquire('task-1', 'fence-a', -1)).rejects.toThrow('ttl');
			await expect(fence.acquire('task-1', 'fence-a', 1.5)).rejects.toThrow('ttl');
		});

		it('throws on invalid generation', async () => {
			await expect(fence.acquire('task-1', 'fence-a', 30, 0)).rejects.toThrow('generation');
			await expect(fence.acquire('task-1', 'fence-a', 30, -1)).rejects.toThrow('generation');
			await expect(fence.acquire('task-1', 'fence-a', 30, 1.5)).rejects.toThrow('generation');
			await expect(fence.acquire('task-1', 'fence-a', 30, NaN)).rejects.toThrow('generation');
			await expect(fence.acquire('task-1', 'fence-a', 30, '2')).rejects.toThrow('generation');
			await expect(fence.acquire('task-1', 'fence-a', 30, Number.MAX_SAFE_INTEGER + 1)).rejects.toThrow('generation');
		});

		it('rejects a lower generation and leaves the newer owner intact', async () => {
			expect(await fence.acquire('task-1', 'fence-b', 30, 2)).toBe(true);
			expect(await fence.acquire('task-1', 'fence-a', 30, 1)).toBe(false);
			expect(await fence.heartbeat('task-1', 'fence-b', 30)).toBe(true);
			expect(await fence.heartbeat('task-1', 'fence-a', 30)).toBe(false);
		});

		it('rejects an equal generation with a different fence', async () => {
			expect(await fence.acquire('task-1', 'fence-a', 30, 2)).toBe(true);
			expect(await fence.acquire('task-1', 'fence-b', 30, 2)).toBe(false);
			expect(await fence.heartbeat('task-1', 'fence-a', 30)).toBe(true);
			expect(await fence.heartbeat('task-1', 'fence-b', 30)).toBe(false);
		});

		it('accepts an equal generation with the same fence idempotently', async () => {
			expect(await fence.acquire('task-1', 'fence-a', 30, 2)).toBe(true);
			expect(await fence.acquire('task-1', 'fence-a', 30, 2)).toBe(true);
			expect(await fence.heartbeat('task-1', 'fence-a', 30)).toBe(true);
		});

		it('allows a strictly higher generation to take over', async () => {
			expect(await fence.acquire('task-1', 'fence-a', 30, 1)).toBe(true);
			expect(await fence.acquire('task-1', 'fence-b', 30, 2)).toBe(true);
			expect(await fence.heartbeat('task-1', 'fence-a', 30)).toBe(false);
			expect(await fence.heartbeat('task-1', 'fence-b', 30)).toBe(true);
		});

		it('preserves fence values containing colons', async () => {
			expect(await fence.acquire('task-1', 'ns:fence:a', 30, 1)).toBe(true);
			expect(await fence.heartbeat('task-1', 'ns:fence:a', 30)).toBe(true);
			expect(await fence.heartbeat('task-1', 'ns:fence:b', 30)).toBe(false);
			await fence.release('task-1', 'ns:fence:a');
			expect(client._store.has('test:fence:task-1')).toBe(false);
		});

		it('overwrites a legacy plain-string fence on rolling upgrade and supports dual-read heartbeat and release', async () => {
			// Legacy worker wrote a plain-string fence value.
			await fence.acquire('task-legacy', 'fence-old', 30);
			expect(client._store.get('test:fence:task-legacy')).toBe('fence-old');
			expect(await fence.heartbeat('task-legacy', 'fence-old', 30)).toBe(true);

			// Upgraded worker takes over with a generation-tagged write.
			expect(await fence.acquire('task-legacy', 'fence-new', 30, 2)).toBe(true);
			expect(await fence.heartbeat('task-legacy', 'fence-old', 30)).toBe(false);
			expect(await fence.heartbeat('task-legacy', 'fence-new', 30)).toBe(true);

			// Old worker's late release cannot delete the upgraded owner's key.
			await fence.release('task-legacy', 'fence-old');
			expect(client._store.has('test:fence:task-legacy')).toBe(true);

			// Upgraded owner releases cleanly.
			await fence.release('task-legacy', 'fence-new');
			expect(client._store.has('test:fence:task-legacy')).toBe(false);
		});
	});

	describe('heartbeat', () => {
		it('returns true while the fence value still matches (plain and generation-tagged)', async () => {
			await fence.acquire('task-1', 'fence-a', 30);
			expect(await fence.heartbeat('task-1', 'fence-a', 30)).toBe(true);

			await fence.acquire('task-2', 'fence-b', 30, 1);
			expect(await fence.heartbeat('task-2', 'fence-b', 30)).toBe(true);
		});

		it('returns false when the fence value has changed (force-takeover detection)', async () => {
			await fence.acquire('task-1', 'fence-a', 30);
			// Simulate another worker overwriting the lock
			client._store.set('test:fence:task-1', 'fence-b');
			expect(await fence.heartbeat('task-1', 'fence-a', 30)).toBe(false);
		});

		it('returns false when the key is absent (TTL expired or never acquired)', async () => {
			expect(await fence.heartbeat('never-acquired', 'fence-a', 30)).toBe(false);
		});
	});

	describe('release', () => {
		it('deletes the key when the fence value matches (plain and generation-tagged)', async () => {
			await fence.acquire('task-1', 'fence-a', 30);
			await fence.release('task-1', 'fence-a');
			expect(client._store.has('test:fence:task-1')).toBe(false);

			await fence.acquire('task-2', 'fence-b', 30, 3);
			await fence.release('task-2', 'fence-b');
			expect(client._store.has('test:fence:task-2')).toBe(false);
		});

		it('does not delete when the fence value differs', async () => {
			await fence.acquire('task-1', 'fence-a', 30);
			client._store.set('test:fence:task-1', 'fence-b');
			await fence.release('task-1', 'fence-a');
			expect(client._store.get('test:fence:task-1')).toBe('fence-b');
		});

		it('is a no-op on an already-released key', async () => {
			await fence.release('never-acquired', 'fence-a');
		});
	});

	describe('reserved prefix and canonical generation parsing', () => {
		it('rejects fence values starting with the internal generation prefix', async () => {
			await expect(fence.acquire('task-1', '__fence_v1__:5:abc', 30)).rejects.toThrow('reserved prefix');
			await expect(fence.acquire('task-1', '__fence_v1__:5:abc', 30, 1)).rejects.toThrow('reserved prefix');
			await expect(fence.heartbeat('task-1', '__fence_v1__:5:abc', 30)).rejects.toThrow('reserved prefix');
			await expect(fence.release('task-1', '__fence_v1__:5:abc')).rejects.toThrow('reserved prefix');
		});

		it('allows fence values containing colons', async () => {
			expect(await fence.acquire('task-1', 'worker:1:abc', 30, 2)).toBe(true);
			expect(await fence.heartbeat('task-1', 'worker:1:abc', 30)).toBe(true);
			await fence.release('task-1', 'worker:1:abc');
			expect(client._store.has('test:fence:task-1')).toBe(false);
		});

		it('treats non-canonical generation tags (such as inf or hex) as untagged plain strings', async () => {
			for (const bad of ['__fence_v1__:inf:abc', '__fence_v1__:1e309:abc', '__fence_v1__:0x1:abc', '__fence_v1__:+5:abc', '__fence_v1__:01:abc']) {
				client._store.set('test:fence:task-1', bad);
				expect(await fence.heartbeat('task-1', 'abc', 30)).toBe(false);
				expect(await fence.acquire('task-1', 'real-fence', 30, 1)).toBe(true);
				expect(client._store.get('test:fence:task-1')).toBe('__fence_v1__:1:real-fence');
			}
		});
	});
});

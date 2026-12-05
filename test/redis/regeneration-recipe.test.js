import { expect, it, vi } from 'vitest';
import { coalesceRegeneration } from '../../docs/examples/redis-regeneration.mjs';

it('retains the newer local computation when an old one settles after its share window', async () => {
	vi.useFakeTimers();
	const first = Promise.withResolvers();
	const second = Promise.withResolvers();
	const store = { acquire: vi.fn() };
	const run = coalesceRegeneration(store, { waitMs: 0, localTtlMs: 40 });
	const third = vi.fn();
	try {
		const oldWork = run('page', () => first.promise);
		await vi.advanceTimersByTimeAsync(40);
		const newWork = run('page', () => second.promise);
		first.resolve('old');
		await expect(oldWork).resolves.toBe('old');
		const joined = run('page', third);
		second.resolve('new');
		await expect(newWork).resolves.toBe('new');
		await expect(joined).resolves.toBe('new');
		expect(third).not.toHaveBeenCalled();
		expect(store.acquire).not.toHaveBeenCalled();
	} finally {
		first.resolve();
		second.resolve();
		vi.useRealTimers();
	}
});

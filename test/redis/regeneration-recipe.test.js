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

it.each(['commit', 'abort'])('returns the local outcome when Redis never answers %s', async mode => {
	vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'performance'] });
	const never = Promise.withResolvers();
	const slot = { acquired: true, commit: vi.fn(() => never.promise), abort: vi.fn(() => never.promise) };
	const run = coalesceRegeneration({ acquire: async () => slot }, { settleMs: 20 });
	const error = new Error('render failed');
	const result = { html: '<main>Rendered</main>' };
	let settled = false;
	try {
		const work = run('page', () => {
			if (mode === 'abort') throw error;
			return result;
		}).then(value => {
			settled = true;
			return value;
		}, failure => {
			settled = true;
			return failure;
		});
		await vi.advanceTimersByTimeAsync(19);
		expect(slot[mode]).toHaveBeenCalledOnce();
		expect(settled).toBe(false);
		await vi.advanceTimersByTimeAsync(1);
		await expect(work).resolves.toBe(mode === 'commit' ? result : error);
		expect(slot.abort).toHaveBeenCalledOnce();
	} finally {
		never.resolve();
		vi.useRealTimers();
	}
});

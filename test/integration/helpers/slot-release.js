import { setTimeout as wait } from 'node:timers/promises';
import { expect, it, vi } from 'vitest';

/** Resolves once `key` can be acquired, at the latest two seconds after `start`. */
export async function freed(reader, key, start = performance.now()) {
	await vi.waitFor(async () => {
		const slot = await reader.acquire(key);
		expect(slot.acquired).toBe(true);
		await slot.abort();
	}, { interval: 20, timeout: 2000 });
	expect(performance.now() - start).toBeLessThan(2000);
}

/**
 * What both idempotency stores do with a slot after an interruption. `store`
 * reaches its backend through `proxy`, `reader` reaches it directly.
 *
 * @param {() => { store: any, reader: any, proxy: any }} fixture
 */
export function slotRelease(fixture) {
	it('frees a slot whose acquire() reply was lost', async () => {
		const { store, reader, proxy } = fixture();
		proxy.loseRepliesTo('lost-acquire');
		await expect(store.acquire('lost-acquire')).rejects.toThrow();
		expect(proxy.lost).toBe(1);
		expect((await reader.acquire('lost-acquire')).pending).toBe(true);
		proxy.restore();
		await freed(reader, 'lost-acquire');
	});

	it('frees a slot whose abort() failed, after one more second offline', async () => {
		const { store, reader, proxy } = fixture();
		const slot = await store.acquire('cut', 0);
		proxy.cut();
		const start = performance.now();
		await expect(slot.abort()).rejects.toThrow();
		expect(performance.now() - start).toBeLessThan(500);
		await wait(1000);
		expect((await reader.acquire('cut')).pending).toBe(true);
		proxy.restore();
		await freed(reader, 'cut', start + 1000);
	});

	it('leaves a successor, a stored result and a failed commit alone', async () => {
		const { store, reader, proxy } = fixture();
		const slots = {};
		for (const key of ['replaced', 'stored', 'failed', 'discarded', 'control']) slots[key] = await store.acquire(key, key === 'discarded' ? 0 : 60);
		await slots.stored.commit('result');
		proxy.cut();
		await expect(slots.failed.commit('done')).rejects.toThrow();
		await expect(slots.discarded.commit('done')).rejects.toThrow();
		for (const slot of Object.values(slots)) await expect(slot.abort()).rejects.toThrow();
		await reader.purge('replaced');
		const successor = await reader.acquire('replaced');
		proxy.restore();
		await freed(reader, 'control');
		// The repeats were scheduled together, so the others have run as well.
		await wait(100);
		await successor.commit('new');
		expect((await reader.acquire('replaced')).result).toBe('new');
		expect((await reader.acquire('stored')).result).toBe('result');
		expect((await reader.acquire('failed')).pending).toBe(true);
		expect((await reader.acquire('discarded')).pending).toBe(true);
	});

	it('keeps the result when the commit() reply was lost', async () => {
		const { store, reader, proxy } = fixture();
		const slot = await store.acquire('lost-commit');
		proxy.loseRepliesTo('lost-commit');
		await expect(slot.commit('done')).rejects.toThrow();
		proxy.restore();
		await slot.abort().catch(() => {});
		await wait(500);
		expect((await reader.acquire('lost-commit')).result).toBe('done');
	});
}

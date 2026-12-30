import { expect, it } from 'vitest';

export function checkPendingRenewal(open, wait) {
	it('renews only the live owner and keeps a renewed result erasable', async () => {
		const store = open();
		const owner = await store.acquire('slow', 1, { user: 'alice' });
		expect(owner.renewAfterMs).toBeGreaterThan(0);
		expect(owner.renewAfterMs).toBeLessThan(1000);
		for (let i = 0; i < 4; i++) {
			await wait(550);
			expect(await owner.renew()).toBe(true);
			expect((await store.acquire('slow')).pending).toBe(true);
		}
		// The initial pending and result lifetimes combined have elapsed.
		await owner.commit('finished');
		expect(await owner.renew()).toBe(false);
		expect((await store.acquire('slow')).result).toBe('finished');
		expect(await store.purgeUser(null, 'alice')).toBe(1);
		const successor = await store.acquire('slow', 1, { user: 'bob' });
		expect(successor.acquired).toBe(true);
		expect(await owner.renew()).toBe(false);
		await successor.abort();
		expect(await successor.renew()).toBe(false);
	});

	it('keeps the durable claim after a local zero-retention waiter times out', async () => {
		const store = open();
		const owner = await store.acquire('short', 0);
		const waiting = store.acquire('short', 0);
		await wait(600);
		expect(await owner.renew()).toBe(true);
		expect((await waiting).pending).toBe(true);
		expect((await store.acquire('short', 1)).pending).toBe(true);
		await owner.commit('only once');
		expect(await owner.renew()).toBe(false);
		const next = await store.acquire('short', 0);
		expect(next.acquired).toBe(true);
		await next.abort();
	});

	it('cannot recreate a key after purge or clear', async () => {
		const store = open();
		const one = await store.acquire('one', 5);
		const two = await store.acquire('two', 5, { user: 'alice' });
		await store.purge('one');
		expect(await one.renew()).toBe(false);
		await store.clear();
		expect(await two.renew()).toBe(false);
	});

	it('cannot renew an erased or expired claim even before takeover', async () => {
		const store = open();
		const erased = await store.acquire('erase', 1, { user: 'alice' });
		expect(await store.purgeUser(null, 'alice')).toBe(1);
		expect(await erased.renew()).toBe(false);
		const expired = await store.acquire('expired', 1);
		await expect(expired.commit({ count: 10n })).rejects.toThrow(TypeError);
		await wait(1100);
		expect(await expired.renew()).toBe(false);
		await expect(expired.commit('late')).rejects.toMatchObject({ name: 'IdempotencyLeaseLostError' });
		const next = await store.acquire('expired', 1);
		expect(await expired.renew()).toBe(false);
		expect(await next.renew()).toBe(true);
		await next.commit('new');
		expect((await store.acquire('expired')).result).toBe('new');
	});
}

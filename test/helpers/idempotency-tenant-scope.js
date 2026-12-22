import { expect } from 'vitest';

/** A missing tenant erases nothing; every other tenant matches only itself. */
export async function expectExactTenantErasure(store) {
	const put = async (key, tenant) => (await store.acquire(key, 60, { user: 'ann', tenant })).commit(key);
	const kept = async () => {
		const keys = [];
		for (const key of ['a', 'none', 'empty', 'number', 'slash']) {
			const slot = await store.acquire(key);
			if (slot.acquired) await slot.abort();
			else keys.push(slot.result);
		}
		return keys;
	};
	await put('a', 'a');
	await put('none', null);
	await put('empty', '');
	await put('number', 7);
	await put('slash', 'a/b');
	const owner = await store.acquire('running', 0, { user: 'ann', tenant: null });
	const waiter = store.acquire('running', 0, { user: 'ann', tenant: null });

	for (const missing of [undefined, '']) {
		for (const user of ['ann', '']) {
			await expect(store.purgeUser(missing, user)).rejects.toThrow(TypeError);
		}
	}
	await owner.commit('delivered');
	expect(await waiter).toEqual({ acquired: false, result: 'delivered' });
	expect(await kept()).toEqual(['a', 'none', 'empty', 'number', 'slash']);

	expect(await store.purgeUser('a', 'ann')).toBe(1);
	expect(await kept()).toEqual(['none', 'empty', 'number', 'slash']);
	expect(await store.purgeUser(7, 'ann')).toBe(1);
	expect(await kept()).toEqual(['none', 'empty', 'slash']);
	expect(await store.purgeUser('a/b', 'ann')).toBe(1);
	expect(await kept()).toEqual(['none', 'empty']);
	expect(await store.purgeUser(null, 'ann')).toBe(2);
	expect(await kept()).toEqual([]);
}

/** A numeric user is stored as the text purgeUser takes. */
export async function expectNumericUserErasure(store) {
	const put = async (key, user) => (await store.acquire(key, 60, { user })).commit(key);
	await put('number', 42);
	await put('bigint', 42n);
	await put('text', '42');
	await put('longer', 420);
	await put('nobody', NaN);
	expect(await store.purgeUser(null, 'NaN')).toBe(0);
	expect(await store.purgeUser(null, '42')).toBe(3);
	expect(await store.acquire('longer')).toEqual({ acquired: false, result: 'longer' });
	expect(await store.acquire('nobody')).toEqual({ acquired: false, result: 'nobody' });
}

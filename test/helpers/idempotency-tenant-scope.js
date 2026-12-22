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

import { describe, it, expect } from 'vitest';
import { mockPgClient } from '../../src/testing/mock-pg.js';
import { createIdempotencyStore } from '../../src/postgres/idempotency.js';
import { expectExactTenantErasure, expectNumericUserErasure } from '../helpers/idempotency-tenant-scope.js';

describe('Postgres idempotency erasure', () => {
	it('removes only the matching user and tenant, including a null tenant', async () => {
		const client = mockPgClient();
		const store = createIdempotencyStore(client, { cleanupInterval: 0 });
		try {
			for (const [key, user, tenant] of [['a', 'one', 'team'], ['b', 'two', 'team'], ['c', 'one', null], ['d', 'one', 'other']]) {
				const slot = await store.acquire(key, undefined, { user, tenant });
				await slot.commit(key);
			}
			expect(await store.purgeUser('team', 'one')).toBe(1);
			expect((await store.acquire('a')).acquired).toBe(true);
			expect(await store.acquire('b')).toEqual({ acquired: false, result: 'b' });
			expect(await store.acquire('c')).toEqual({ acquired: false, result: 'c' });
			expect(await store.purgeUser(null, 'one')).toBe(1);
			expect((await store.acquire('c')).acquired).toBe(true);
			expect(await store.acquire('d')).toEqual({ acquired: false, result: 'd' });
		} finally { store.destroy(); }
	});

	it('a lost owner cannot change which user may erase its successor', async () => {
		const client = mockPgClient();
		const store = createIdempotencyStore(client, { cleanupInterval: 0 });
		try {
			const old = await store.acquire('key', undefined, { user: 'old', tenant: 'team' });
			client._getIdemRows().get('key').expires_at = 0;
			const next = await store.acquire('key', undefined, { user: 'next', tenant: 'team' });
			await expect(old.commit('stale')).rejects.toMatchObject({ code: 'IDEMPOTENCY_LEASE_LOST' });
			expect(await store.purgeUser('team', 'old')).toBe(0);
			await next.commit('fresh');
			expect(await store.acquire('key')).toEqual({ acquired: false, result: 'fresh' });
			expect(await store.purgeUser('team', 'next')).toBe(1);
		} finally { store.destroy(); }
	});

	it('coerces non-string meta.tenant values identically to Redis so erasure never misses', async () => {
		const client = mockPgClient();
		const store = createIdempotencyStore(client, { cleanupInterval: 0 });
		try {
			const numericSlot = await store.acquire('num-tenant', undefined, { user: 'alice', tenant: 42 });
			await numericSlot.commit('forty-two');
			const boolSlot = await store.acquire('bool-tenant', undefined, { user: 'alice', tenant: true });
			await boolSlot.commit('truthy');
			const nullSlot = await store.acquire('null-tenant', undefined, { user: 'alice', tenant: null });
			await nullSlot.commit('untenanted');

			// Non-string tenant must not land in the NULL (untenanted) scope.
			expect(await store.purgeUser(null, 'alice')).toBe(1);
			expect(await store.acquire('num-tenant')).toEqual({ acquired: false, result: 'forty-two' });
			expect(await store.acquire('bool-tenant')).toEqual({ acquired: false, result: 'truthy' });

			// Erasing with either string or raw non-string tenant removes the row.
			expect(await store.purgeUser('42', 'alice')).toBe(1);
			expect((await store.acquire('num-tenant')).acquired).toBe(true);
			expect(await store.purgeUser(true, 'alice')).toBe(1);
			expect((await store.acquire('bool-tenant')).acquired).toBe(true);
		} finally { store.destroy(); }
	});

	it('refuses a missing tenant and matches every other one exactly', async () => {
		const store = createIdempotencyStore(mockPgClient(), { cleanupInterval: 0 });
		try { await expectExactTenantErasure(store); } finally { store.destroy(); }
	});

	it('finds the results of a numeric user', async () => {
		const store = createIdempotencyStore(mockPgClient(), { cleanupInterval: 0 });
		try { await expectNumericUserErasure(store); } finally { store.destroy(); }
	});

	it('removes an older row with an empty tenant from the untenanted scope only', async () => {
		const client = mockPgClient();
		const store = createIdempotencyStore(client, { cleanupInterval: 0 });
		try {
			await (await store.acquire('old', 60, { user: 'ann', tenant: null })).commit('old');
			client._getIdemRows().get('old').tenant_id = '';
			expect(await store.purgeUser('a', 'ann')).toBe(0);
			expect(await store.purgeUser(null, 'ann')).toBe(1);
		} finally { store.destroy(); }
	});
});

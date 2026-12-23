import { randomUUID } from 'node:crypto';
import { expect, it, vi } from 'vitest';
import { createForgetClusterStore } from 'svelte-adapter-uws-extensions/postgres/forget-jobs';

const options = { namespace: 'main', workers: ['right', 'left'] };

it('freezes a canonical roster and refuses malformed namespaces, slots or bounds', () => {
	const client = { connect: vi.fn() };
	const make = extra => createForgetClusterStore(client, { ...options, ...extra });
	for (const workers of [[], ['same', 'same'], [''], ['a.b'], ['a'.repeat(65)], Array.from({ length: 129 }, (_, i) => String(i))]) {
		expect(() => make({ workers })).toThrow(/roster/);
	}
	for (const namespace of ['', 'a:b', '{}', 'a'.repeat(65)]) expect(() => make({ namespace })).toThrow(/namespace/);
	for (const extra of [{ maxPending: 0 }, { receiptTtlSeconds: 1.5 }, { receiptTtlSeconds: 2 ** 53 }, { autoMigrate: 1 }, { table: 'a.b' }]) {
		expect(() => make(extra)).toThrow();
	}
	const workers = [...options.workers];
	const store = make({ workers });
	workers.length = 0;
	expect(store.workers).toEqual(['left', 'right']);
	expect(Object.isFrozen(store.workers)).toBe(true);
	expect(Object.isFrozen(store)).toBe(true);
	expect(client.connect).not.toHaveBeenCalled();
});

it('refuses forged identities, altered serialized payloads and invalid counts before querying', async () => {
	const client = { connect: vi.fn(), query: vi.fn() };
	const store = createForgetClusterStore(client, options);
	const a = randomUUID(), id = randomUUID();
	const intent = { id, origin: 'left', shared: [], run: { userId: 'private', tenantId: null, cascade: true } };
	await expect(store.join('unknown', a)).rejects.toThrow(/worker/);
	await expect(store.join('left', '')).rejects.toThrow(/incarnation/);
	await expect(store.join('left', a, true)).rejects.toThrow(/previous/);
	await expect(store.begin('right', a, intent)).rejects.toThrow(/origin/);
	await expect(store.begin('left', a, { ...intent, id: 'secret' })).rejects.toThrow();
	await expect(store.begin('left', a, { ...intent, toJSON: () => ({ ...intent, origin: 'right' }) })).rejects.toThrow();
	await expect(store.pending('left', a, 0)).rejects.toThrow(/limit/);
	await expect(store.get('secret')).rejects.toThrow(/id/);
	for (const invalid of [{ status: 'pending' }, { rowsAffected: -1 }, { surfaces: [] }, { surfaces: { holder: 'private' } }]) {
		await expect(store.record('left', a, id, { status: 'completed', rowsAffected: 1, surfaces: {}, ...invalid })).rejects.toThrow();
	}
	const digest = 'a'.repeat(43), times = { at: 1, until: 2 };
	for (const digests of [undefined, digest, ['private-doc'], [digest, digest + 'a'], [1]]) {
		await expect(store.markErased(digests, times)).rejects.toThrow('invalid document erasure');
	}
	for (const wrong of [undefined, null, { at: 1 }, { at: 1.5, until: 2 }, { at: 1, until: -1 }, { at: '1', until: 2 }]) {
		await expect(store.markErased([digest], wrong)).rejects.toThrow('invalid document erasure');
	}
	await expect(store.erasure('private-doc')).rejects.toThrow('invalid document digest');
	expect(client.connect).not.toHaveBeenCalled();
	expect(client.query).not.toHaveBeenCalled();
});

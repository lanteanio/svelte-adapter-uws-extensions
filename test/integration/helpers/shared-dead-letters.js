import { existsSync } from 'node:fs';
import { afterEach, expect, it } from 'vitest';
import { monotonicNow } from '../../../src/shared/runtime.js';
import { server } from './forget-cluster-workers.js';

const options = {
	forgetUserId: ({ data }) => data.user,
	forgetTenantId: ({ data }) => data.tenant
};
const record = (user, tenant, extra = {}) => ({
	webhookId: 'hook', topic: '@s/orders', event: 'changed', data: { user, tenant },
	attempts: 2, error: 'failed', failedAt: Date.now(), ...extra
});

export function sharedDeadLetters(create) {
	const stores = [];
	function open(config = options) {
		const store = create(config);
		stores.push(store);
		return store;
	}
	afterEach(() => {
		for (const store of stores.splice(0)) store.destroy();
	});

	it('requires both extractors for shared capture and leaves ordinary capture available', async () => {
		expect(() => open({ forgetTenantId: 1 })).toThrow(/forgetTenantId/);
		for (const config of [{}, { forgetTenantId: options.forgetTenantId }, { forgetUserId: options.forgetUserId }]) {
			const store = open(config);
			expect(store.sharedParticipantKeys).toBe(false);
			expect(() => store.add(record('1', 'a'))).toThrow(/forgetUserId and forgetTenantId/);
			expect(await store.add(record('1', 'a', { topic: 'orders' }))).toBeTruthy();
		}
	});

	it('rejects invalid participants and extractor failures before storing anything', async () => {
		const store = open();
		expect(store.sharedParticipantKeys).toBe(true);
		for (const value of [undefined, '', false, {}, NaN, Infinity]) {
			expect(() => store.add(record(value, 'a'))).toThrow(/forgetUserId/);
		}
		for (const value of [undefined, '', false, NaN, Infinity, 'a/b', 'a.b', 'a:b', 'a'.repeat(65)]) {
			expect(() => store.add(record('1', value))).toThrow(/tenant/i);
		}
		for (const name of Object.keys(options)) {
			const broken = open({ ...options, [name]() { throw new Error('extractor failure'); } });
			expect(() => broken.add(record('1', 'a', { key: 'invalid' }))).toThrow('extractor failure');
		}
		expect(await store.count()).toBe(0);
		const anonymous = open({ ...options, forgetTenantId() { throw new Error('unexpected'); } });
		expect(await anonymous.add(record(null, undefined))).toBeTruthy();
	});

	it('finds a numeric user id by its text', async () => {
		const store = open();
		for (const tenant of ['a', 'b']) await store.add(record(42, tenant));
		expect(await store.purgeUser('a', '42')).toBe(1);
		expect((await store.list()).map(({ data }) => data.tenant)).toEqual(['b']);
	});

	it('retains the participant across a restart, independently of the current extractors', async () => {
		const store = open();
		const ids = [];
		for (const [user, tenant] of [['1', 'acme'], ['1', 'other'], ['1', null], ['@t/acme/1', null],
			['anon', null], ['__auth_anon', null], ['__guest_1', 'acme'], ['__auth___guest_1', 'acme'], [null, null]]) {
			ids.push(await store.add(record(user, tenant)));
		}
		stores.pop().destroy();
		const reopened = open({ forgetUserId: () => 'changed', forgetTenantId: () => 'changed' });
		await reopened.ready();
		for (const [tenant, user, index] of [[null, '@t/acme/1', 3], ['acme', '1', 0], [null, '1', 2],
			[null, 'anon', 4], ['acme', '__guest_1', 6]]) {
			expect(await reopened.purgeUser(tenant, user)).toBe(1);
			expect(await reopened.get(ids[index])).toBeNull();
		}
		expect((await reopened.list()).map(r => r.id).sort()).toEqual([1, 5, 7, 8].map(i => ids[i]).sort());
		expect((await reopened.page({})).records).toEqual(await reopened.list());
		expect(await reopened.get(ids[1])).not.toHaveProperty('sharedParticipant');
	});

	it('takes ownership from the captured data and keeps a separate shared receipt scope', async () => {
		const seen = [];
		const store = open({
			forgetUserId(input) { seen.push(structuredClone(input)); return input.data.user; },
			forgetTenantId(input) { seen.push(structuredClone(input)); return input.data.tenant; }
		});
		const rec = record('1', 'acme', { key: 'same' });
		const captured = store.add(rec);
		rec.data.tenant = 'other';
		const id = await captured;
		expect(seen).toEqual(Array(2).fill({ topic: rec.topic, event: 'changed', data: { user: '1', tenant: 'acme' } }));
		expect((await store.get(id)).data.tenant).toBe('acme');
		expect(await store.add(rec)).toBe(id);
		const plain = await store.add({ ...rec, topic: 'orders' });
		expect(plain).not.toBe(id);
		expect(await store.purgeUser(null, '1')).toBe(1);
		expect(await store.get(plain)).toBeNull();
		expect(await store.purgeUser('acme', '1')).toBe(1);
		expect(await store.add(rec)).not.toBe(id);
	});

	it.each([null, 'acme'])('fences old deliveries and erases ordinary and shared records for %s', async tenant => {
		const store = open();
		const startedAt = monotonicNow() - 1000;
		const other = tenant === null ? 'acme' : null;
		const ordinary = tenant === null ? 'room' : '@t/acme/room';
		await store.add(record('1', tenant, { topic: ordinary }));
		await store.add(record('1', tenant));
		expect(await store.purgeUser(tenant, '1')).toBe(2);
		expect(await store.purgeUser(tenant, '2')).toBe(0);
		for (const user of ['1', '2']) {
			for (const key of [null, 'k-' + user]) {
				expect(await store.add(record(user, tenant, { key, startedAt }))).toBeNull();
				expect(await store.add(record(user, other, { key, startedAt }))).toBeTruthy();
			}
		}
	});

	it.skipIf(!existsSync(server))('registers shared outbound webhooks with a durable store', async () => {
		const { live, configureWebhooks, __registerWebhookOut } = await import(/* @vite-ignore */ server.href);
		const outbound = live.webhooks.outbound(['outbound-only'], { scope: 'shared', url: 'https://example.com/hook' });
		try {
			configureWebhooks({ deadLetter: open({ forgetUserId: options.forgetUserId }) });
			expect(() => __registerWebhookOut('wh/out', outbound)).toThrow(/forgetTenantId/);
			configureWebhooks({ deadLetter: open() });
			__registerWebhookOut('wh/out', outbound);
			expect(outbound.__webhookOutSources).toEqual(['@s/outbound-only']);
		} finally { configureWebhooks({ deadLetter: false }); }
	});
}

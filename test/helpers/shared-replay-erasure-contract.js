import { describe, expect, it } from 'vitest';
import { createForgetStore } from '../../src/shared/forget-store.js';
import { subscribedWs } from './mock-ws.js';

const user = ({ data }) => data?.author;
const tenant = ({ data }) => data?.tenant;
const both = { forgetUserId: user, forgetTenantId: tenant };

/**
 * Erasure on topics that every tenant shares.
 * @param {string} name
 * @param {{ create: (options: object) => any, platform: () => any }} backend
 *   `create` opens a store on the same empty storage within one test.
 */
export function sharedReplayErasureContract(name, { create, platform: getPlatform }) {
	describe(`${name}: shared topic erasure`, () => {
		const post = (store, id, author, owner, topic = '@s/gallery') =>
			store.publish(getPlatform(), topic, 'created', { id, author, ...(owner === undefined ? {} : { tenant: owner }) });
		const left = async (store, topic = '@s/gallery') => (await store.since(topic, 0)).map(event => event.data.id);
		const incomplete = removed => ({ code: 'ERASURE_INCOMPLETE', erasureIncomplete: true, legacyResidue: true, removed });

		it('erases exactly the named tenant user', async () => {
			const store = create(both);
			expect(store.sharedParticipantKeys).toBe(true);
			await post(store, 'a-ann', 'ann', 'a');
			await post(store, 'b-ann', 'ann', 'b');
			await post(store, 'b-bob', 'bob', 'b');
			await post(store, 'ann', 'ann', null);
			await post(store, 'tricky', '["a","ann"]', null);
			await post(store, 'system', null);
			await post(store, 'a-note', 'ann', undefined, '@t/a/notes');
			await post(store, 'b-note', 'ann', undefined, '@t/b/notes');
			await post(store, 'lobby', 'ann', undefined, 'lobby');

			const forget = createForgetStore({ replay: store });
			expect(await forget.purgeUser('a', 'ann')).toEqual({ replay: 2 });
			expect(await left(store)).toEqual(['b-ann', 'b-bob', 'ann', 'tricky', 'system']);
			expect(await left(store, '@t/a/notes')).toEqual([]);
			expect(await left(store, '@t/b/notes')).toEqual(['b-note']);
			expect(await left(store, 'lobby')).toEqual(['lobby']);

			expect(await forget.purgeUser(null, 'ann')).toEqual({ replay: 2 });
			expect(await left(store)).toEqual(['b-ann', 'b-bob', 'tricky', 'system']);
			expect(await left(store, '@t/b/notes')).toEqual(['b-note']);

			const platform = getPlatform();
			platform.reset();
			await store.replay(subscribedWs('@s/gallery'), '@s/gallery', 0, platform);
			expect(platform.sent.map(frame => frame.event)).toContain('truncated');

			expect(await store.purgeUser(null, '["a","ann"]')).toBe(1);
			expect(await store.purgeUser('b', 'ann')).toBe(2);
			expect(await left(store)).toEqual(['b-bob', 'system']);
		});

		it('keeps an id that looks like a stored pair or a stored id apart', async () => {
			const store = create(both), plain = create({ forgetUserId: user });
			const ids = ['["a","ann"]', '[null,"ann"]', '["a","ann"', '"', '"a\\u0000b"', 'a\0b', '"a\\u0000b', '"\\"x"', '"x'];
			await post(store, 'pair', 'ann', 'a');
			await post(store, 'pair of none', 'ann', null);
			for (const id of ids) {
				await post(store, 'shared ' + id, id, null);
				await post(store, 'own ' + id, id, undefined, 'notes');
			}
			for (let i = 0; i < ids.length; i++) {
				// A store that has no tenant extractor knows shared rows of others by the pair only.
				expect(await (i % 2 && name.includes('postgres') ? plain : store).purgeUser(null, ids[i])).toBe(2);
				const rest = ids.slice(i + 1);
				expect(await left(store)).toEqual(['pair', 'pair of none', ...rest.map(id => 'shared ' + id)]);
				expect(await left(store, 'notes')).toEqual(rest.map(id => 'own ' + id));
			}
			expect(await store.purgeUser('a', 'ann')).toBe(1);
			expect(await store.purgeUser(null, 'ann')).toBe(1);
			expect(await left(store)).toEqual([]);
		});

		it('finds numeric ids and ids with special characters', async () => {
			const store = create(both);
			const odd = 'a"b\\c:d/e*f?[g]\'h%_\u0000';
			await post(store, 'number', 42, 'a');
			await post(store, 'text', '42', 'b');
			await post(store, 'odd', odd, 'acme.com');
			await post(store, 'near', odd + 'x', 'acme.com');
			expect(await store.purgeUser('a', '42')).toBe(1);
			expect(await store.purgeUser('acme.com', odd)).toBe(1);
			expect(await left(store)).toEqual(['text', 'near']);
		});

		it('refuses to store a shared event it could not attribute', async () => {
			const store = create({ ...both, localFanoutOnStorageFailure: true });
			const platform = getPlatform();
			platform.reset();
			const publishes = (topic, data) => [
				() => store.publish(platform, topic, 'created', data),
				...(store.publishBatch ? [() => store.publishBatch(platform, [{ topic, event: 'created', data }])] : []),
				...(store.publishIdempotent ? [() => store.publishIdempotent(platform, topic, 'created', data, { producerId: 'p', requestId: 'r' })] : [])
			];
			for (const data of [{ author: 'ann' }, { author: 'ann', tenant: '' }, { author: 'ann', tenant: 'a/b' }, { author: 'ann', tenant: 7 }, { author: { id: 'ann' }, tenant: 'a' }]) {
				for (const publish of publishes('@s/gallery', data)) {
					const error = await publish().then(() => null, reason => reason);
					expect(error).toBeInstanceOf(TypeError);
					expect(error.message).not.toContain('ann');
				}
			}
			expect(platform.published).toEqual([]);
			expect(await left(store)).toEqual([]);
			for (const publish of publishes('@t/a/notes', { id: 'n', author: 'ann' })) await publish();
			expect((await left(store, '@t/a/notes')).length).toBeGreaterThan(0);
		});

		it('keeps plain ids without tenants and reports what a tenant erasure cannot tell', async () => {
			const store = create({ forgetUserId: user });
			expect(store.sharedParticipantKeys).toBe(false);
			await post(store, 'ann', 'ann');
			await post(store, 'bob', 'bob');
			await post(store, 'a-note', 'ann', undefined, '@t/a/notes');
			const error = await store.purgeUser('a', 'ann').then(() => null, reason => reason);
			expect(error).toMatchObject(incomplete(1));
			expect(error.message).not.toContain('ann');
			expect(await left(store)).toEqual(['ann', 'bob']);
			expect(await left(store, '@t/a/notes')).toEqual([]);
			expect(await store.purgeUser('a', 'cara')).toBe(0);
			expect(await store.purgeUser(null, 'ann')).toBe(1);
			expect(await left(store)).toEqual(['bob']);
		});

		it('keeps and reports events stored before the tenant extractor was set', async () => {
			const before = create({ forgetUserId: user });
			await post(before, 'old-ann', 'ann');
			await post(before, 'old-bob', 'bob');
			const store = create(both);
			await post(store, 'new-ann', 'ann', 'a');
			await post(store, 'new-cara', 'cara', 'a');
			expect(await store.purgeUser('a', 'cara')).toBe(1);
			await expect(store.purgeUser('a', 'ann')).rejects.toMatchObject(incomplete(1));
			await expect(store.purgeUser(null, 'ann')).rejects.toMatchObject(incomplete(0));
			await expect(store.purgeUser('a', 'ann')).rejects.toMatchObject(incomplete(0));
			expect(await left(store)).toEqual(['old-ann', 'old-bob']);
			await store.clearTopic('@s/gallery');
			expect(await store.purgeUser('a', 'ann')).toBe(0);
		});
	});
}

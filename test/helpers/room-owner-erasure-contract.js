import { describe, expect, it } from 'vitest';
import { createForgetStore } from '../../src/shared/forget-store.js';
import { subscribedWs } from './mock-ws.js';

const broken = () => { throw new TypeError('no author in this event'); };
const extractors = {
	'without an extractor': {},
	'with an extractor that cannot read owner entries': { forgetUserId: broken },
	'with both extractors': { forgetUserId: broken, forgetTenantId: broken }
};

/**
 * Erasure of the entries svelte-realtime writes when a room changes its owner.
 * @param {string} name
 * @param {{ create: (options: object) => any, platform: () => any }} backend
 *   `create` opens a store on the same empty storage within one test.
 */
export function roomOwnerErasureContract(name, { create, platform: getPlatform }) {
	const announce = (store, room, key, reason = 'claimed') => store.publish(getPlatform(), room + ':owner', 'set', { key, reason });
	const keys = async (store, room) => (await store.since(room + ':owner', 0)).map(event => event.data.key);

	for (const [kind, options] of Object.entries(extractors)) {
		describe(`${name}: room owner entries ${kind}`, () => {
			it('erases every entry that names the user and no other', async () => {
				const store = create(options);
				await announce(store, 'room:1', 'ann');
				await announce(store, 'room:1', 'bob', 'succeeded');
				await announce(store, 'room:1', null, 'vacated');
				await announce(store, 'room:2', 'bob');
				await announce(store, 'room:2', 'ann', 'transferred');
				await announce(store, 'room:3', 'ann', null);
				await announce(store, 'room:3', 'ann2');
				const forget = createForgetStore({ replay: store });
				expect(await forget.purgeUser(null, 'ann')).toEqual({ replay: 3 });
				expect(await keys(store, 'room:1')).toEqual(['bob', null]);
				expect(await keys(store, 'room:2')).toEqual(['bob']);
				expect(await keys(store, 'room:3')).toEqual(['ann2']);
				expect(await forget.purgeUser(null, 'ann')).toEqual({ replay: 0 });
			});

			it('keeps the same id of another tenant', async () => {
				const store = create(options);
				const rooms = ['@t/a/room', '@t/b/room', '@t/ab/room', 'room'];
				for (const room of rooms) await announce(store, room, 'ann');
				const shared = ['@t/a/ann', '@t/b/ann', '@t/ab/ann', 'ann', '__auth_@t/a/ann'];
				for (const key of shared) await announce(store, '@s/hall', key);
				expect(await store.purgeUser('a', 'ann')).toBe(2);
				expect((await Promise.all(rooms.map(room => keys(store, room)))).flat().length).toBe(3);
				expect(await keys(store, '@t/a/room')).toEqual([]);
				expect(await keys(store, '@s/hall')).toEqual(shared.slice(1));
				expect(await store.purgeUser(null, 'ann')).toBe(2);
				expect(await keys(store, 'room')).toEqual([]);
				expect(await keys(store, '@s/hall')).toEqual(['@t/b/ann', '@t/ab/ann', '__auth_@t/a/ann']);
				expect(await store.purgeUser(null, '@t/a/ann')).toBe(1);
				expect(await keys(store, '@s/hall')).toEqual(['@t/b/ann', '@t/ab/ann']);
				expect(await keys(store, '@t/b/room')).toEqual(['ann']);
			});

			it('keeps visitors and ids that look like theirs apart', async () => {
				const store = create(options);
				const own = ['anon', '__guest_1', '__auth_anon', '__auth___guest_1', '__auth___auth_anon'];
				for (const key of own) await announce(store, 'room', key);
				const shared = ['anon', '@t/a/anon', '__auth_anon', '@t/a/__auth_anon', '__auth_@x', '__auth___auth_@x'];
				for (const key of shared) await announce(store, '@s/hall', key);
				expect(await store.purgeUser(null, 'anon')).toBe(2);
				expect(await store.purgeUser(null, '__guest_1')).toBe(1);
				expect(await store.purgeUser(null, '__auth_anon')).toBe(1);
				expect(await store.purgeUser('a', 'anon')).toBe(1);
				expect(await store.purgeUser(null, '@x')).toBe(1);
				expect(await store.purgeUser(null, '__auth_@x')).toBe(1);
				expect(await keys(store, 'room')).toEqual(['anon', '__guest_1']);
				expect(await keys(store, '@s/hall')).toEqual(['anon', '@t/a/anon']);
			});

			it('finds ids with special characters', async () => {
				const store = create(options);
				const ids = ['a"b\\c:d/e*f?[g]\'h%_', 'nul\0', 'x\ud800', 'x\ufffd', '{"svti:json":"v1:1"}'];
				for (const id of ids) await announce(store, '@s/hall', id);
				for (const id of ids) await announce(store, 'room', id);
				for (let i = 0; i < ids.length; i++) {
					expect(await store.purgeUser(null, ids[i])).toBe(2);
					expect(await keys(store, 'room')).toEqual(ids.slice(i + 1));
				}
				expect(await keys(store, '@s/hall')).toEqual([]);
			});
		});
	}

	describe(`${name}: room owner entries and other events`, () => {
		it('erases entries that another store wrote', async () => {
			await announce(create({}), 'room', 'ann');
			await announce(create({ forgetUserId: ({ data }) => data.key }), '@s/hall', '@t/a/ann');
			await announce(create({ forgetUserId: ({ data }) => data.key }), '@s/hall', 'ann');
			const store = create({ forgetUserId: broken, forgetTenantId: broken });
			expect(await store.purgeUser(null, 'ann')).toBe(2);
			expect(await store.purgeUser('a', 'ann')).toBe(1);
		});

		it('truncates a returning client and never sends it the erased id', async () => {
			const store = create({});
			await announce(store, 'room', 'bob');
			await announce(store, 'room', 'ann', 'transferred');
			await announce(store, 'room', 'cara', 'succeeded');
			await store.purgeUser(null, 'ann');
			const platform = getPlatform();
			platform.reset();
			await store.replay(subscribedWs('room:owner'), 'room:owner', 1, platform);
			expect(platform.sent.map(frame => frame.event)).toContain('truncated');
			expect(JSON.stringify(platform.sent)).not.toContain('ann');
			expect(JSON.stringify(platform.sent)).toContain('cara');
		});

		it('leaves events of another shape to the extractor', async () => {
			const asked = [];
			const events = [
				['set', { key: 'ann' }], ['set', { key: 'ann', reason: 'claimed', at: 1 }], ['set', { key: 7, reason: null }],
				['set', ['ann', 'claimed']], ['set', null], ['set', 'ann'], ['updated', { key: 'ann', reason: 'claimed' }]
			];
			const plain = create({});
			for (const [event, data] of events) await plain.publish(getPlatform(), 'app:owner', event, data);
			await plain.publish(getPlatform(), 'app', 'set', { key: 'ann', reason: 'claimed' });
			expect(await plain.purgeUser(null, 'ann')).toBe(0);
			await plain.clear();

			const store = create({ forgetUserId: message => { asked.push(message); return message.data?.key; } });
			for (const [event, data] of events) await store.publish(getPlatform(), 'app:owner', event, data);
			await store.publish(getPlatform(), 'app', 'set', { key: 'ann', reason: 'claimed' });
			await announce(store, 'app', 'ann');
			expect(await store.purgeUser(null, 'ann')).toBe(5);
			expect(new Set(asked.map(({ topic, event }) => topic + ' ' + event))).toEqual(new Set(['app:owner set', 'app:owner updated', 'app set']));
			for (const [event, data] of events) expect(asked).toContainEqual({ topic: 'app:owner', event, data });
			expect(asked).not.toContainEqual({ topic: 'app:owner', event: 'set', data: { key: 'ann', reason: 'claimed' } });
		});

		it('raises the floor of a caller-numbered topic', async () => {
			const store = create({});
			const set = (key, seq) => store.publish(getPlatform(), 'room:owner', 'set', { key, reason: 'claimed' }, { seq });
			await set('bob', 10);
			await set('ann', 20);
			expect(await store.purgeUser(null, 'ann')).toBe(1);
			expect(await store.read('room:owner', 10)).toMatchObject({ complete: false });
			expect(await store.read('room:owner', 20)).toMatchObject({ complete: true });
		});

		it('still refuses an invalid tenant without an extractor', async () => {
			const store = create({});
			for (const tenant of ['', 'a/b', undefined, 7]) await expect(store.purgeUser(tenant, 'ann')).rejects.toThrow(TypeError);
			expect(await store.purgeUser(null, '')).toBe(0);
		});
	});
}

import { beforeEach, describe, expect, it } from 'vitest';
import { createReplay } from '../../src/redis/replay.js';
import { createReplay as createPgReplay } from '../../src/postgres/replay.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPgClient } from '../helpers/mock-pg.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { sharedReplayErasureContract } from '../helpers/shared-replay-erasure-contract.js';

const user = ({ data }) => data?.author;
let redis, pg, platform;
beforeEach(() => {
	redis = mockRedisClient('shared:');
	pg = mockPgClient();
	platform = mockPlatform();
});
const stores = {
	'redis sorted set': options => createReplay(redis, options),
	'redis stream': options => createReplay(redis, { storage: 'stream', ...options }),
	postgres: options => createPgReplay(pg, { cleanupInterval: 0, ...options })
};

for (const [name, create] of Object.entries(stores)) {
	sharedReplayErasureContract(name, { create, platform: () => platform });

	describe(`${name}: tenant extractor option`, () => {
		it('checks the event as it is stored', async () => {
			const store = create({ forgetUserId: user, forgetTenantId: ({ data }) => data?.tenant });
			const data = { author: 'ann', tenant: 'a', toJSON: () => ({ author: 'ann' }) };
			await expect(store.publish(platform, '@s/gallery', 'created', data)).rejects.toThrow(TypeError);
		});

		it('needs both extractors', () => {
			expect(() => create({ forgetUserId: user, forgetTenantId: 'a' })).toThrow('forgetTenantId must be a function');
			expect(create({}).sharedParticipantKeys).toBe(false);
			expect(create({ forgetTenantId: () => null }).sharedParticipantKeys).toBe(false);
		});
	});
}

for (const name of ['redis sorted set', 'redis stream']) {
	describe(`${name}: stored form`, () => {
		it('fails an erasure whose tenant extractor throws', async () => {
			let broken = false;
			const store = stores[name]({ forgetUserId: user, forgetTenantId: ({ data }) => { if (broken) throw new Error('broken'); return data.tenant; } });
			await store.publish(platform, '@s/gallery', 'created', { author: 'ann', tenant: 'a' });
			broken = true;
			const error = await store.purgeUser('a', 'ann').then(() => null, reason => reason);
			expect(error).toMatchObject({ code: 'ERASURE_INCOMPLETE', removed: 0 });
			expect(error.legacyResidue).toBeUndefined();
		});
	});
}

describe('postgres: a store without the tenant extractor beside one with it', () => {
	it('erases exactly the pairs the other one stored', async () => {
		const paired = stores.postgres({ forgetUserId: user, forgetTenantId: ({ data }) => data.tenant });
		for (const tenant of ['a', 'b', null]) await paired.publish(platform, '@s/gallery', 'created', { author: 'ann', tenant });
		const plain = stores.postgres({ forgetUserId: user });
		expect(await plain.purgeUser('b', 'ann')).toBe(1);
		expect(await plain.purgeUser(null, 'ann')).toBe(1);
		expect((await plain.since('@s/gallery', 0)).map(event => event.data.tenant)).toEqual(['a']);
	});
});

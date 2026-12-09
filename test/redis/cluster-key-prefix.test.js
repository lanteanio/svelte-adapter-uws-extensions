import { describe, expect, it } from 'vitest';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { createAlarmStore } from '../../src/redis/alarm-store.js';
import { createCompositeRateLimit } from '../../src/redis/composite-ratelimit.js';
import { createDeadLetter } from '../../src/redis/dead-letter.js';
import { createForgetJobStore } from '../../src/redis/forget-jobs.js';
import { createGroup } from '../../src/redis/groups.js';
import { makeKeys } from '../../src/redis/presence/keys.js';
import { createWebhookAdmission, createRetryBudget } from '../../src/redis/webhook-controls.js';

function clusterClient(applicationPrefix, driverPrefix) {
	const client = mockRedisClient(applicationPrefix);
	client.redis.options = { keyPrefix: driverPrefix };
	client.redis.nodes = () => [];
	return client;
}

const dimensions = {
	ip: { points: 2, interval: 1000, keyBy: 'ip' },
	user: { points: 4, interval: 1000, keyBy: () => 'user' }
};

describe('physical Redis Cluster key prefixes', () => {
	it.each([
		createAlarmStore, createDeadLetter, createForgetJobStore, createWebhookAdmission, createRetryBudget,
		client => createCompositeRateLimit(client, { dimensions })
	])('rejects unusable tags before creating a multi-key store', factory => {
		for (const [application, driver] of [['app:', 'outer{}:'], ['app{', 'outer:']]) {
			expect(() => factory(clusterClient(application, driver))).toThrow(/hash tag/);
		}
	});

	it('requires the group or presence topic to supply a tag unless the prefix already does', () => {
		const dynamic = clusterClient('app:', '');
		expect(() => createGroup(dynamic, '}room')).toThrow(/nonempty hash tag/);
		expect(() => makeKeys(dynamic).topicHashKey('}room')).toThrow(/nonempty hash tag/);
		const fixed = clusterClient('app:', '{tenant}:');
		expect(makeKeys(fixed).topicHashKey('}room')).toBe('app:presence:topic:{}room}');
	});
});

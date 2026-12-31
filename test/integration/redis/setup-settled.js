// A PUBLISH reaches the nodes of a Cluster at different times. A subscriber on
// a slower node could still hear the test before its own, which used the same
// rooms and users. Each test ends when every node has passed on what was sent.
import { afterAll, afterEach, beforeAll } from 'vitest';
import { clusterClient } from '../helpers/cluster-client.js';
import { publishesDelivered } from '../helpers/subscriber-gap.js';

let redis;
beforeAll(async () => {
	redis = clusterClient();
	redis.on('error', () => {});
	await redis.ping();
});
afterEach(() => publishesDelivered(redis));
afterAll(() => redis.disconnect());

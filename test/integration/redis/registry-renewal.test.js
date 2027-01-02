import { afterAll, beforeAll, beforeEach, expect, it } from 'vitest';
import { createBackendClient, isClusterBackend, resetBackendKeys } from '../helpers/backend.js';
import { crowdedRegistry, registryRenewalContract } from '../../helpers/registry-renewal-contract.js';

let client;
beforeAll(() => { client = createBackendClient({ keyPrefix: 'inttest-registry-renewal:' }); });
beforeEach(async () => { await resetBackendKeys(client); });
afterAll(async () => { await client.quit(); });
registryRenewalContract(() => client);

it.skipIf(isClusterBackend())('renews 200 rows with four commands', async () => {
	const { redis } = client, { row, session, tick, end } = await crowdedRegistry(client, 100);
	const send = redis.sendCommand, sent = [];
	try {
		await redis.pexpire(session(99), 20_000);
		redis.sendCommand = function (command, ...rest) { sent.push(command.name); return send.call(this, command, ...rest); };
		tick();
		await expect.poll(() => redis.pttl(session(99))).toBeGreaterThan(60_000);
		expect(sent.filter((name) => name.startsWith('eval'))).toHaveLength(4);
		expect(await redis.pttl(row(0))).toBeGreaterThan(60_000);
	} finally { redis.sendCommand = send; await end(); }
});

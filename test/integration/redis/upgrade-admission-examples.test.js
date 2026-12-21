// The upgrade hooks printed in the docs, run on real adapter servers.
import { randomUUID } from 'node:crypto';
import { describe, expect, it, onTestFinished } from 'vitest';
import { WebSocket } from 'ws';
import { createTestServer } from 'svelte-adapter-uws/testing';
import * as upgradeBucket from '../../../src/redis/upgrade-bucket.js';
import { capabilityCookie } from '../../../src/capability-cookie.js';
import * as admission from '../../../src/shared/admission.js';
import { loadDocExample } from '../../helpers/doc-example.js';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { nativeTestServer } from '../helpers/capabilities.js';

const page = 'docs/extensions/upgrade-admission.md';

async function serve(hooks) {
	const server = await createTestServer({ handler: hooks });
	onTestFinished(() => server.close());
	return server;
}

/** The HTTP status that answers one upgrade request. */
function upgradeStatus(server, headers = {}) {
	return new Promise((resolve, reject) => {
		const socket = new WebSocket(server.wsUrl, { headers });
		socket.once('open', () => { socket.close(); resolve(101); });
		socket.once('unexpected-response', (_request, response) => { response.resume(); resolve(response.statusCode); });
		socket.once('error', reject);
	});
}

describe.runIf(nativeTestServer)('documented upgrade hooks', () => {
	it('share one budget per address across servers and follow the live posture', async () => {
		const redis = createBackendClient({ keyPrefix: 'inttest-upgrade-docs:' + randomUUID() + ':' });
		onTestFinished(async () => {
			try { await resetBackendKeys(redis); } finally { await redis.quit(); }
		});
		const { bucket } = await loadDocExample(page, 'createUpgradeBucket(redis', { modules: {
			'./redis.js': { redis }, 'svelte-adapter-uws-extensions/redis/upgrade-bucket': upgradeBucket
		} });
		const load = () => loadDocExample(page, 'bucket.admit(', { modules: { '#lib/server/upgrade-bucket.js': { bucket } } });
		const servers = [await serve(await load()), await serve(await load())];
		const spend = async count => {
			for (let i = 0; i < count; i++) expect(await upgradeStatus(servers[i % 2])).toBe(101);
			expect(await upgradeStatus(servers[0])).toBe(401);
			expect(await upgradeStatus(servers[1])).toBe(401);
		};

		await spend(60);
		await bucket.clear();
		for (const server of servers) server.platform.__setProtection('elevated');
		await spend(20);
		await bucket.clear();
		// The adapter answers for its own siege posture, not the hook.
		servers[0].platform.__setProtection('siege');
		expect(await upgradeStatus(servers[0])).toBe(503);
	}, 60_000);

	it('refuse a forged cookie always and a missing one only under pressure', async () => {
		const cap = capabilityCookie({ secret: randomUUID() + randomUUID(), ttlSeconds: 300 });
		const server = await serve(await loadDocExample(page, 'cap.verify(', { modules: { '#lib/server/cap.js': { cap } } }));
		const response = new Response();
		cap.issue({}, response);
		const issued = { cookie: response.headers.get('set-cookie').split(';')[0] };
		const forged = { cookie: issued.cookie.slice(0, -4) + 'AAAA' };

		expect(await upgradeStatus(server)).toBe(101);
		expect(await upgradeStatus(server, issued)).toBe(101);
		expect(await upgradeStatus(server, forged)).toBe(401);
		server.platform.__setProtection('elevated');
		expect(await upgradeStatus(server)).toBe(401);
		expect(await upgradeStatus(server, issued)).toBe(101);
		expect(await upgradeStatus(server, forged)).toBe(401);
	});

	it('refuse upgrades while the clock is tripped', async () => {
		let tripped = false;
		const server = await serve(await loadDocExample('docs/extensions/clock.md', 'createAdmissionControl({', {
			modules: { 'svelte-adapter-uws-extensions/admission': admission },
			globals: { clock: { tripped: () => tripped } }
		}));
		expect(await upgradeStatus(server)).toBe(101);
		tripped = true;
		expect(await upgradeStatus(server)).toBe(401);
	});
});

/**
 * Integration tests for subscriber connections whose server stops answering,
 * against a real Redis server and, with INTEGRATION_BACKEND=cluster, a real
 * Redis Cluster.
 *
 * CLIENT PAUSE ... ALL makes a server hold every command it receives while
 * its connections stay open, which is what a subscriber sees of a host that
 * died without closing its sockets: nothing arrives, and nothing says so.
 * These tests pin that the subscriber notices within the PING timeout,
 * reports it, and delivers again: on a cluster from another node while the
 * paused one still holds everything, on a standalone server once it answers.
 *
 * The PING rounds run on demand through the runtime seam; the 10 second
 * timeout is real.
 */
import { randomUUID } from 'node:crypto';
import { namedDuplicates, namedPubsubClients, pubsubServers } from '../helpers/named-pubsub.js';
import { describe, it, expect, beforeAll, afterAll, beforeEach, afterEach, vi } from 'vitest';
import { createBackendClient, isClusterBackend } from '../helpers/backend.js';
import { createPubSubBus } from '../../../src/redis/pubsub.js';
import { setRuntimeEnv, resetRuntimeEnv } from '../../../src/shared/runtime.js';
import { setOperationalEventSink } from '../../../src/shared/diagnostic.js';
import { mockPlatform } from '../../helpers/mock-platform.js';

function wait(ms) {
	return new Promise((r) => setTimeout(r, ms));
}

async function waitFor(fn, timeoutMs = 5000) {
	const start = Date.now();
	while (Date.now() - start < timeoutMs) {
		if (await fn()) return;
		await wait(50);
	}
	throw new Error(`waitFor timed out after ${timeoutMs}ms`);
}

// Longer than the PING timeout, so the subscriber gives up while the server
// still holds its commands.
const PAUSE_MS = 14000;

describe('subscriber connections whose server stops answering (integration)', () => {
	let admin, servers;
	/** @type {Array<() => Promise<unknown>>} */
	const cleanups = [];
	let stopSink;
	const unhandled = vi.fn();
	/** @type {Array<{ cb: () => unknown, cleared: boolean }>} */
	let intervals = [];

	/** One PING round of every subscriber, as its 30 second interval would run it. */
	const pingRound = () => {
		for (const t of intervals) if (!t.cleared) t.cb();
	};

	beforeAll(() => {
		admin = createBackendClient({ keyPrefix: 'inttest-live:' });
		servers = pubsubServers(admin);
		process.on('unhandledRejection', unhandled);
	});

	beforeEach(() => {
		intervals = [];
		setRuntimeEnv({ timers: {
			setInterval: (cb, ms) => { const t = { cb, ms, cleared: false, unref() {} }; intervals.push(t); return t; },
			clearInterval: (t) => { if (t) t.cleared = true; }
		} });
	});

	afterEach(async () => {
		stopSink?.();
		while (cleanups.length > 0) await cleanups.shift()().catch(() => {});
		resetRuntimeEnv();
	});

	afterAll(async () => {
		process.off('unhandledRejection', unhandled);
		for (const server of servers ?? []) if (server !== admin?.redis) server.disconnect();
		await admin.quit();
	});

	it('pub/sub bus: a subscriber whose server stops answering is reported and delivers again', async () => {
		const firstSilence = Promise.withResolvers();
		const silences = [];
		stopSink = setOperationalEventSink((record) => {
			if (record.event === 'redis.subscriber.silent') {
				silences.push(record);
				firstSilence.resolve(record);
			}
		});
		const channel = 'inttest-live:pubsub:' + randomUUID();
		const unrelatedChannel = channel + ':other';
		const otherServer = servers[0];
		const other = otherServer.duplicate({ lazyConnect: true });
		cleanups.push(() => other.quit().catch(() => other.disconnect()));
		await other.connect();
		const otherId = await other.call('CLIENT', 'ID');
		const messages = [];
		other.on('message', (name, value) => { if (name === unrelatedChannel) messages.push(value); });
		await other.subscribe(unrelatedChannel);
		await otherServer.publish(unrelatedChannel, 'before');
		await waitFor(() => messages.includes('before'));
		// Exercise the PING watchdog after the shorter command deadline, without
		// the independent socket deadline closing the connection first.
		const client = createBackendClient({ keyPrefix: 'inttest-live:', options: { socketTimeout: undefined } });
		cleanups.push(() => client.quit());
		const platform = mockPlatform();
		const bus = createPubSubBus(namedDuplicates(client, channel), { channel });
		cleanups.push(() => bus.deactivate());
		await bus.activate(platform);
		const initial = await namedPubsubClients(servers, channel);
		expect(initial).toHaveLength(1);
		const [{ server: holder, id: before }] = initial;
		// A real PING on a second connection is the end of the silence. It
		// must be connected before PAUSE, which would also hold its handshake.
		const patient = holder.duplicate({ lazyConnect: true, commandTimeout: PAUSE_MS + 10000, socketTimeout: undefined });
		cleanups.push(() => patient.quit().catch(() => patient.disconnect()));
		await patient.connect();
		const publisher = isClusterBackend() ? servers.find(server => server !== holder) : patient;

		await holder.call('CLIENT', 'PAUSE', String(PAUSE_MS), 'ALL');
		let resumed = false;
		const serverAnswered = patient.ping().then(() => { resumed = true; });
		cleanups.unshift(() => serverAnswered);
		pingRound();
		// The production timer gives the socket a turn to report pending data.
		// A polling deadline can expire before that turn when the worker stalls.
		const silence = await Promise.race([
			firstSilence.promise,
			serverAnswered.then(() => { throw new Error('the paused server answered before the subscriber reported silence'); })
		]);
		expect(silence.attributes).toEqual({ owner: 'pubsub', timeoutMs: 10000 });

		// On a cluster another node takes the channel while the paused one still
		// holds every command; a standalone server delivers again once it answers.
		const envelope = JSON.stringify({ instanceId: 'remote', topic: 'chat', event: 'back', data: 1 });
		await waitFor(async () => {
			await publisher.publish(channel, envelope);
			return platform.published.some((p) => p.event === 'back');
		}, PAUSE_MS + 5000);
		if (isClusterBackend()) {
			const replacements = await namedPubsubClients(servers.filter(server => server !== holder), channel);
			expect(replacements).toHaveLength(1);
			expect(resumed).toBe(false);
		} else {
			const replacements = await namedPubsubClients([holder], channel);
			expect(replacements).toHaveLength(1);
			expect(replacements[0].id).not.toBe(before);
		}
		await serverAnswered;
		await otherServer.publish(unrelatedChannel, 'after');
		await waitFor(() => messages.includes('after'));
		await other.unsubscribe(unrelatedChannel);
		expect(await other.call('CLIENT', 'ID')).toBe(otherId);
		expect(silences).toHaveLength(1);
		expect(unhandled).not.toHaveBeenCalled();
	}, 45000);
});

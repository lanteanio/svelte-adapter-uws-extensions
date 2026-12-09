import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { createHash } from 'node:crypto';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { hashFieldTtl } from '../helpers/capabilities.js';
import { createPresence } from '../../../src/redis/presence.js';
import { UPDATE_SCRIPT } from '../../../src/redis/presence/lua.js';
import { mockWs } from '../../helpers/mock-ws.js';
import { mockPlatform } from '../../helpers/mock-platform.js';

// Park one actual broker delivery at the selected receiver. Other workers and
// later frames continue over real connections while the earlier frame waits.
function parkFrame(client, matches) {
	const seen = Promise.withResolvers();
	let held = false;
	const duplicate = client.duplicate.bind(client);
	client.duplicate = (...args) => {
		const sub = duplicate(...args), listen = sub.on;
		sub.on = function(event, listener) {
			if (event !== 'message') return listen.call(this, event, listener);
			return listen.call(this, event, (channel, raw) => {
				if (!held && matches(JSON.parse(raw))) {
					held = true;
					seen.resolve(() => listener(channel, raw));
				} else listener(channel, raw);
			});
		};
		return sub;
	};
	return seen.promise;
}

describe.skipIf(!hashFieldTtl)('presence relay commit order across workers', () => {
	const clients = [], trackers = [];
	let admin;
	function connection() {
		const client = createBackendClient({ keyPrefix: 'inttest-presence-order:' });
		clients.push(client);
		return client;
	}
	function worker(client = connection()) {
		const tracker = createPresence(client, {
			key: 'id', binary: false, heartbeat: 50, transient: ['typing'], select: ud => ({ id: ud.id, name: ud.name })
		});
		trackers.push(tracker);
		return { tracker, platform: mockPlatform() };
	}
	function join({ tracker, platform }, id, name) {
		const ws = mockWs({ id, name });
		return tracker.join(ws, 'room', platform).then(() => ws);
	}
	const heartbeat = (worker) => worker.platform.published.findLast(frame => frame.event === 'heartbeat')?.data.alice;
	const row = async () => JSON.parse(await admin.redis.hget(admin.key('presence:topic:{room}'), 'alice'));
	beforeEach(async () => { admin = connection(); await resetBackendKeys(admin); });
	afterEach(async () => {
		for (const tracker of trackers.splice(0)) tracker.destroy();
		await resetBackendKeys(admin);
		await Promise.all(clients.splice(0).map(client => client.quit()));
	});

	it('keeps the newer committed identity after an earlier relay reaches its owner late', async () => {
		const reader = connection(), held = parkFrame(reader, frame => frame.payload?.data?.name === 'Recent');
		const a = worker(), b = worker(reader);
		await join(b, 'observer', 'Observer');
		await join(a, 'alice', 'Recent');
		const release = await held;
		await join(b, 'alice', 'Newest');
		await expect.poll(() => heartbeat(b)?.name).toBe('Newest');
		b.platform.reset();
		release();
		await expect.poll(() => b.platform.published.filter(frame => frame.event === 'heartbeat').length).toBeGreaterThan(1);
		expect((await row()).data.name).toBe('Newest');
		expect(heartbeat(b).name).toBe('Newest');
	});

	it('retains independent fields while discarding an older value for the same field', async () => {
		const reader = connection(), held = parkFrame(reader, frame => frame.payload?.durable?.color === 'red');
		const a = worker(), b = worker(), c = worker(reader);
		const first = await join(a, 'alice', 'Alice'), second = await join(b, 'alice', 'Alice');
		await join(c, 'alice', 'Alice');
		await a.tracker.update(first, 'room', { color: 'red', shape: 'circle' }, a.platform);
		const release = await held;
		await b.tracker.update(second, 'room', { color: 'blue' }, b.platform);
		await expect.poll(() => heartbeat(c)?.color).toBe('blue');
		release();
		const expected = { id: 'alice', name: 'Alice', color: 'blue', shape: 'circle' };
		await expect.poll(() => heartbeat(c)).toEqual(expected);
		expect((await row()).fields).toEqual({ color: 'blue', shape: 'circle' });
	});

	it('discards a prior incarnation field relay across a complete leave and rejoin', async () => {
		const reader = connection(), held = parkFrame(reader, frame => frame.payload?.durable?.color === 'red');
		const a = worker(), b = worker(reader);
		await join(b, 'observer', 'Observer');
		const first = await join(a, 'alice', 'Old');
		await a.tracker.update(first, 'room', { color: 'red', typing: true }, a.platform);
		const release = await held;
		await a.tracker.leave(first, a.platform);
		const next = await join(b, 'alice', 'New');
		b.platform.reset();
		release();
		await expect.poll(() => heartbeat(b)?.name).toBe('New');
		expect(heartbeat(b)).not.toHaveProperty('color');
		await b.tracker.update(next, 'room', { color: 'red' }, b.platform);
		expect((await row()).fields).toEqual({ color: 'red' });
	});

	it('fences a durable Redis write that executes after its membership ended', async () => {
		const client = connection(), a = worker(client), b = worker();
		const first = await join(a, 'alice', 'Old');
		const send = client.redis.sendCommand, blocked = Promise.withResolvers(), proceed = Promise.withResolvers();
		const sha = createHash('sha1').update(UPDATE_SCRIPT).digest('hex');
		client.redis.sendCommand = function(cmd, ...args) {
			if ([UPDATE_SCRIPT, sha].includes(String(cmd.args[0]))) {
				blocked.resolve();
				return proceed.promise.then(() => send.call(this, cmd, ...args));
			}
			return send.call(this, cmd, ...args);
		};
		const pending = a.tracker.update(first, 'room', { color: 'red' }, a.platform);
		try {
			await blocked.promise;
			await a.tracker.leave(first, a.platform);
			await join(b, 'alice', 'New');
			proceed.resolve();
			await pending;
			expect((await row()).fields).toBeUndefined();
			await expect.poll(() => heartbeat(b)).toEqual({ id: 'alice', name: 'New' });
		} finally { proceed.resolve(); client.redis.sendCommand = send; await pending; }
	});

	it('updates a legacy row and accepts an unversioned field envelope', async () => {
		const a = worker();
		const ws = await join(a, 'alice', 'Alice');
		const b = worker();
		await join(b, 'alice', 'Alice');
		await a.tracker.update(ws, 'room', { color: 'blue' }, a.platform);
		await expect.poll(() => heartbeat(b)?.color).toBe('blue');
		const legacy = await row();
		await admin.redis.hset(admin.key('presence:topic:{room}'), 'alice', JSON.stringify({ data: legacy.data, fields: legacy.fields, ts: legacy.ts }));
		await a.tracker.update(ws, 'room', { color: 'red' }, a.platform);
		expect((await row()).fields).toEqual({ color: 'red' });
		await expect.poll(() => heartbeat(b)?.color).toBe('red');
		await admin.redis.publish(admin.key('presence:events:room'), JSON.stringify({
			instanceId: 'legacy', topic: 'room', event: 'fields', payload: { key: 'alice', durable: { color: 'green' }, transient: {} }
		}));
		await expect.poll(() => heartbeat(a)?.color).toBe('green');
	});
});

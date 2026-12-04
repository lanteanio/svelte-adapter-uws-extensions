import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { setImmediate } from 'node:timers/promises';
import * as smoothRuntime from 'svelte-adapter-uws/plugins/smooth';
import { createRedisClient } from 'svelte-adapter-uws-extensions/redis';
import { createSmoothCluster } from 'svelte-adapter-uws-extensions/redis/smooth';
import { _prepareHmr, _resetSmooth, _setSmoothRuntime, live } from 'svelte-realtime/server';
import { createTestEnv } from 'svelte-realtime/testing';

const url = new URL(process.env.INTEGRATION_REDIS_URL);
assert.ok(['redis:', 'rediss:'].includes(url.protocol) && ['127.0.0.1', 'localhost', '[::1]'].includes(url.hostname),
	'INTEGRATION_REDIS_URL must name an isolated loopback Redis service');

// Realtime's ownership timers are driven by its clock seam. Redis keeps its
// native clock, transport, leases and Lua execution throughout the fixture.
const server = import.meta.resolve('svelte-realtime/server');
const { setRuntimeEnv, resetRuntimeEnv } = await import(new URL('./shared/runtime.js', server));

function clock() {
	let time = 0;
	const wall = Date.now();
	const pending = new Map();
	setRuntimeEnv({
		clock: { now: () => wall + time, wallEpoch: () => wall + time, monotonic: () => time },
		timers: {
			set(callback, delay, ...args) {
				const handle = { unref() {} };
				pending.set(handle, { at: time + delay, callback: () => callback(...args) });
				return handle;
			},
			clear: handle => pending.delete(handle)
		}
	});
	return async function fireNext() {
		const next = [...pending].sort((a, b) => a[1].at - b[1].at)[0];
		assert.ok(next, 'Realtime must schedule its smooth tick');
		const [handle, timer] = next;
		pending.delete(handle);
		time = timer.at;
		timer.callback();
		await setImmediate();
	};
}

const client = createRedisClient({ url: url.href, keyPrefix: 'packed-smooth:' + randomUUID() + ':', autoShutdown: false });

async function check(mode) {
	const fireNext = clock();
	const topic = 'smooth-' + mode;
	const wire = '__smooth:' + topic;
	const storageKeys = ['lease', 'epoch', 'snap'].map(kind => client.key(`smooth:${kind}:{${wire}}`));
	const coordinator = createSmoothCluster(client, { leaseMs: 60_000 });
	const acquisitions = [];
	let failedRenewal = false;
	let droppedRelease = false;
	const env = createTestEnv();
	env.platform.smooth = {
		...coordinator,
		async acquireOwner(name, heldEpoch) {
			const grant = await coordinator.acquireOwner(name, heldEpoch);
			acquisitions.push({ name, heldEpoch, epoch: grant?.epoch });
			return grant;
		},
		async renewOwner(name, epoch) {
			if (mode !== 'renewal') return coordinator.renewOwner(name, epoch);
			failedRenewal = true;
			throw new Error('Coordinator renewal failed');
		},
		async releaseOwner(name, epoch) {
			if (mode !== 'disconnect' && mode !== 'reload') return coordinator.releaseOwner(name, epoch);
			droppedRelease = true;
			return false;
		}
	};
	const declare = () => {
		const shape = live.smooth({ topic, tickMs: 20, initial: { x: 0, y: 0 },
			apply(state, command) { return { ...state, x: state.x + command.dx }; } });
		env.register(topic, { sync: shape.__smoothSync, command: shape.__smoothCommand });
	};
	const leaseEpoch = async () => (await client.redis.get(storageKeys[0]))?.split(' ')[0];
	const sync = async player => {
		assert.equal((await player.call(topic + '/sync')).topic, topic);
	};
	try {
		declare();
		const first = env.connect({ id: 'first' });
		await sync(first);
		assert.equal(acquisitions.length, 1);
		const { epoch } = acquisitions[0];
		assert.match(epoch, /^[1-9]\d*$/);
		assert.equal(await leaseEpoch(), epoch);

		if (mode === 'renewal') {
			await first.call(topic + '/command', [{ id: 1, cmd: { dx: 6 } }]);
			for (let i = 0; i < 10 && !failedRenewal; i++) await fireNext();
			assert.ok(failedRenewal);
		} else if (mode === 'disconnect') {
			first.disconnect();
			await setImmediate();
			assert.ok(droppedRelease);
		} else if (mode === 'reload') {
			_prepareHmr();
			declare();
			await setImmediate();
			assert.ok(droppedRelease);
		}

		assert.equal(await leaseEpoch(), epoch, 'The previous Redis lease must still be live when realtime syncs again');
		await sync(mode === 'renewal' ? first : env.connect({ id: 'second' }));
		assert.deepEqual(acquisitions.map(entry => entry.name), [wire, wire]);
		assert.deepEqual(acquisitions.map(entry => entry.heldEpoch), [null, mode === 'continue' ? epoch : null]);
		const next = acquisitions[1].epoch;
		if (mode === 'continue') assert.equal(next, epoch);
		else assert.ok(BigInt(next) > BigInt(epoch), 'A newly acquired tenure must fence its predecessor');
		assert.equal(await leaseEpoch(), next);
	} finally {
		_resetSmooth();
		env.cleanup();
		resetRuntimeEnv();
		coordinator.destroy();
		await client.redis.unlink(...storageKeys);
	}
}

try {
	await client.redis.ping();
	_setSmoothRuntime(smoothRuntime);
	for (const mode of ['continue', 'renewal', 'disconnect', 'reload']) await check(mode);
	console.log('Packed smooth ownership contract passed: continuation, renewal failure, disconnect and reload');
} finally {
	_setSmoothRuntime(null);
	await client.quit();
}

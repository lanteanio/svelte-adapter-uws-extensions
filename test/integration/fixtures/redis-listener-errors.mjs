// Relays input that makes a handler fail to workers whose `onError` rejects,
// then checks that both listeners still deliver the next frame.
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import { createCrdtCluster } from '../../../src/redis/crdt.js';
import { createSmoothCluster } from '../../../src/redis/smooth-cluster.js';
import { setOperationalEventSink } from '../../../src/shared/diagnostic.js';
import { createBackendClient } from '../helpers/backend.js';

const client = createBackendClient({
	keyPrefix: 'relay-errors:' + randomUUID() + ':',
	// The driver's socket timer would keep the finished process open.
	options: { socketTimeout: undefined }
});
const room = '__smooth:track';
const seen = new Set();
const errors = [];
const events = [];
setOperationalEventSink((record) => events.push(record.event));

async function onError(error) {
	errors.push(error.message);
	throw new Error('onError failed');
}

async function relayUntil(send, condition, message) {
	const end = Date.now() + 5000;
	while (!condition()) {
		assert.ok(Date.now() < end, message);
		send();
		await delay(10);
	}
}

const author = createCrdtCluster(client);
const documents = createCrdtCluster(client, { onError });
const owner = createSmoothCluster(client);
const rooms = createSmoothCluster(client, { onError });
try {
	documents.onMessage({
		onUpdate(_declKey, topic) {
			if (topic === 'bad') throw new Error('update failed');
			seen.add(topic);
		}
	});
	rooms.onMessage({
		async onBroadcast(_topic, event) {
			if (event === 'bad') throw new Error('broadcast failed');
			seen.add(event);
		}
	});
	const { epoch } = await owner.acquireOwner(room);
	let seq = 0;
	const update = (topic) => author.relayUpdate('decl', topic, new Uint8Array([1]));
	const broadcast = (event) => owner.relayBroadcast(room, event, {}, undefined, ++seq, epoch);

	await relayUntil(() => update('ready'), () => seen.has('ready'), 'the document listener did not attach');
	await relayUntil(() => broadcast('open'), () => seen.has('open'), 'the room listener did not attach');
	update('bad');
	broadcast('bad');
	await relayUntil(() => {}, () => errors.length === 2, 'a handler failure was not reported');
	await relayUntil(() => update('after'), () => seen.has('after'), 'the document listener stopped');
	await relayUntil(() => broadcast('move'), () => seen.has('move'), 'the room listener stopped');
	assert.deepEqual(errors.sort(), ['broadcast failed', 'update failed']);
	assert.deepEqual(events.sort(), ['redis.crdt.handler.failed', 'redis.smooth.handler.failed']);
} finally {
	await Promise.all([author.destroy(), documents.destroy(), owner.destroy(), rooms.destroy()]);
	await client.quit();
}

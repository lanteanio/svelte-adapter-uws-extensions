import { parentPort, workerData } from 'node:worker_threads';
import { createBackendClient } from '../helpers/backend.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { createPubSubBus } from '../../../src/redis/pubsub.js';
import { createShardedBus } from '../../../src/redis/sharded-pubsub.js';

const { sharded, channel, processId } = workerData;
const client = createBackendClient();
const bus = sharded ? createShardedBus(client, { channelPrefix: channel }) : createPubSubBus(client, { channel });
const platform = mockPlatform();
platform.processId = processId;

// Model an adapter delivery that reached both workers before the Redis echo.
platform.deliverReceived('room', 'local', 1, { seq: false });
const receive = platform.deliverReceived;
const finished = new Promise(resolve => {
	platform.deliverReceived = (...args) => {
		const result = receive(...args);
		if (args[1] === 'remote') resolve();
		return result;
	};
});
try {
	await bus.activate(platform);
	if (sharded) await bus.follow('room');
	parentPort.postMessage('ready');
	await finished;
} finally {
	await bus.deactivate();
	await client.quit();
}
parentPort.postMessage(platform.published.map(entry => entry.event));

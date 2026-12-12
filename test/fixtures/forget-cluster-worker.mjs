import { createBackendClient } from '../integration/helpers/backend.js';
import { createForgetStore } from '../../src/shared/forget-store.js';

const [server, namespace, roster, worker] = process.argv.slice(2);
const { configureForget, createRedisForgetClusterStore, live, pushHooks, startForgetCluster } = await import(server);
const client = createBackendClient({ keyPrefix: 'inttest-forget:' + namespace + ':' });
await client.redis.ping();
const store = createRedisForgetClusterStore(client.redis, { namespace, workers: JSON.parse(roster) });
configureForget({ store: createForgetStore({
	profile: {
		async purgeUser(_tenant, id) {
			await client.redis.incr(client.key('purges'));
			return client.redis.del(client.key('profile:' + id));
		}
	}
}) });

// Model local state already present when a consumer starts or is restored.
// Use the public push route to prove that erasure removed only the target.
for (const userId of ['target', 'control']) {
	pushHooks.open({ getUserData: () => ({ userId }) }, {
		platform: { authorizeWireSubscribe: () => 'strict', request: async () => worker }
	});
}

async function probe(userId) {
	try { return await live.push({ userId }, 'probe', {}); }
	catch (err) {
		if (err.code === 'NOT_FOUND') return null;
		throw err;
	}
}

let consumer, held;
const commands = {
	async start({ replace, holdReceipt = false } = {}) {
		// Interrupt the real consumer after local work, before its Redis receipt.
		const gated = holdReceipt ? { ...store, record(slot, incarnation, job, receipt) {
			held = { slot, incarnation, job, receipt };
			return new Promise(() => {});
		} } : store;
		consumer = await startForgetCluster({
			worker, store: gated, replace, pollIntervalMs: holdReceipt ? 50 : 60000,
			timeoutMs: worker === 'origin' ? 3000 : 10000
		});
		return { incarnation: consumer.incarnation, target: await probe('target') };
	},
	async pause() { await consumer.close(); consumer = undefined; },
	async state() { return { target: await probe('target'), control: await probe('control'), held }; },
	forget: () => live.forget('target', { tenantId: null }),
	status: job => consumer.status(job),
	async stop() { if (!held) await consumer?.close(); await client.quit(); }
};

process.on('disconnect', () => process.exit(1));
process.on('message', async ({ op, arg }) => {
	try {
		const result = await commands[op](arg);
		process.send({ result }, () => { if (op === 'stop') process.exit(0); });
	} catch ({ message, code, job, workers }) {
		process.send({ error: { message, code, job, workers } });
	}
});
process.send({ ready: true });

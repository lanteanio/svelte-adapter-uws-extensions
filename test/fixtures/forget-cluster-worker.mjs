import { createForgetStore } from '../../src/shared/forget-store.js';

const [server, config, worker] = process.argv.slice(2);
const { namespace, workers, table, backend } = JSON.parse(config);
const { configureForget, createRedisForgetClusterStore, live, pushHooks, startForgetCluster } = await import(server);

async function postgres() {
	const { createPgClient } = await import('svelte-adapter-uws-extensions/postgres');
	const { createForgetClusterStore } = await import('svelte-adapter-uws-extensions/postgres/forget-jobs');
	const client = createPgClient({ connectionString: process.env.INTEGRATION_POSTGRES_URL, autoShutdown: false });
	const store = createForgetClusterStore(client, { namespace, workers, table, autoMigrate: false });
	await store.ready();
	return {
		store, close: () => client.end(),
		async purgeUser(_tenant, id) {
			await client.query(`UPDATE ${table}_profiles SET purges=purges+1 WHERE id='control'`);
			return (await client.query(`DELETE FROM ${table}_profiles WHERE id=$1`, [id])).rowCount;
		}
	};
}

async function redis() {
	const { createBackendClient } = await import('../integration/helpers/backend.js');
	const client = createBackendClient({ keyPrefix: 'inttest-forget:' + namespace + ':' });
	await client.redis.ping();
	return {
		store: createRedisForgetClusterStore(client.redis, { namespace, workers }),
		close: () => client.quit(),
		async purgeUser(_tenant, id) {
			await client.redis.incr(client.key('purges'));
			return client.redis.del(client.key('profile:' + id));
		}
	};
}

const { store, close, purgeUser } = await (backend === 'postgres' ? postgres() : redis());
configureForget({ store: createForgetStore({ profile: { purgeUser } }) });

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
		// Interrupt the real consumer after local work, before its durable receipt.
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
	async stop() { if (!held) await consumer?.close(); await close(); }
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

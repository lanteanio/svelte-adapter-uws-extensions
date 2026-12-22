import { createForgetStore } from '../../src/shared/forget-store.js';
import { createBackendClient } from '../integration/helpers/backend.js';

const [server, keyPrefix] = process.argv.slice(2);
const { configureForget, live, realtime } = await import(server);
const { createTestEnv } = await import(new URL('./testing.js', server).href);

const client = createBackendClient({ keyPrefix });
await client.redis.ping();
const env = createTestEnv();
env.platform.redis = client;
const owners = [];
const publish = env.platform.publish;
env.platform.publish = function (topic, event, data, options) {
	if (topic.endsWith(':owner')) owners.push([topic, data]);
	return publish.call(this, topic, event, data, options);
};
realtime({ tenant: user => user?.tenant ?? null });
configureForget({ store: createForgetStore({}, { redis: client }), platform: env.platform });
for (const scope of ['shared', 'tenant']) {
	env.register(scope, { room: live.room({
		...(scope === 'shared' && { scope }), topic: () => 'hall', init: () => [],
		presence: ctx => ({ name: ctx.user.id }), owner: true
	}) });
}

const commands = {
	async join({ scope, ...user }) {
		const stream = env.connect(user).subscribe(scope + '/room/__data');
		const deadline = Date.now() + 5000;
		while (stream.value === undefined && !stream.error && Date.now() < deadline) await new Promise(r => setTimeout(r, 5));
		if (stream.error || stream.value === undefined) throw stream.error ?? new Error('no answer to the join');
	},
	forget: ({ id, tenant }) => live.forget(id, { tenantId: tenant }),
	owners: () => owners.splice(0),
	stop: () => client.quit()
};

process.on('disconnect', () => process.exit(1));
process.on('message', async ({ op, arg }) => {
	try {
		const result = await commands[op](arg);
		process.send({ result }, () => { if (op === 'stop') process.exit(0); });
	} catch ({ message, code }) {
		process.send({ error: { message, code } });
	}
});
process.send({ ready: true });

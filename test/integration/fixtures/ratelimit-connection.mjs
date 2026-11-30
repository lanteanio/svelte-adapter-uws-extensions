// Child process for the connection-bucket test in ratelimit.test.js. One
// process stands for one instance or worker: it builds its own limiters, so
// it numbers its connections from 1 like every other process, spends on its
// first connection what its role says, and prints the verdicts as one JSON line.
import { createBackendClient } from '../helpers/backend.js';
import { createRateLimit, createCompositeRateLimit } from '../../../src/redis/ratelimit.js';

const [prefix, role] = process.argv.slice(2);
const client = createBackendClient({ keyPrefix: prefix });
const limiter = createRateLimit(client, {
	points: 3, interval: 60_000, blockDuration: 30_000, keyBy: 'connection'
});
const composite = createCompositeRateLimit(client, {
	dimensions: {
		conn: { points: 3, interval: 60_000, blockDuration: 30_000, keyBy: 'connection' },
		wide: { points: 1000, interval: 60_000, keyBy: () => 'shared' }
	}
});

const ws = { getUserData: () => ({}) };
const calls = role === 'exhaust' ? 4 : 1;
const verdicts = { single: [], composite: [] };
for (let i = 0; i < calls; i++) verdicts.single.push(await limiter.consume(ws));
for (let i = 0; i < calls; i++) verdicts.composite.push(await composite.consume(ws));

await client.quit();
process.stdout.write(JSON.stringify(verdicts) + '\n', () => process.exit(0));

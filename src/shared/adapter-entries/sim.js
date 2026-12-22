import { preload } from '../adapter-sync.js';

await preload('connection', 'platform-contract', 'subscriptions', 'plugins/presence');
export const {
	DEFAULT_PG_SEED, DEFAULT_REDIS_SEED, mockPgClient, mockRedisClient,
	replayPgSim, replayRedisSim, runPgSim, runPgSimSwarm, runRedisSim, runRedisSimSwarm
} = await import('../../sim.js');

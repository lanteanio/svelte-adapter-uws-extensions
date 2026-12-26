import { setTimeout as delay } from 'node:timers/promises';
import { afterEach, describe } from 'vitest';
import { createPgClient } from '../../../src/postgres/index.js';
import { createReplay } from '../../../src/postgres/replay.js';
import { replayLossCases } from '../../helpers/replay-loss.js';

describe('events lost by a PostgreSQL replay store', () => {
	const ends = [];
	async function open() {
		const connectionString = process.env.INTEGRATION_POSTGRES_URL, table = 'svti_replay_loss';
		// Every connection of the first server becomes read-only and back.
		const client = createPgClient({ connectionString, autoShutdown: false, options: { max: 1 } });
		const second = createPgClient({ connectionString, autoShutdown: false });
		const [writer, sender, other] = [[client, {}], [client, { localFanoutOnStorageFailure: true }], [second, {}]]
			.map(([pg, options]) => createReplay(pg, { table, cleanupInterval: 0, ...options }));
		await writer.clear();
		await sender.ready();
		let readOnly = 'off';
		const set = () => `SET default_transaction_read_only = ${readOnly}`;
		client.pool.on('connect', connection => { void connection.query(set()); });
		ends.push(async () => {
			for (const store of [writer, sender, other]) store.destroy();
			await client.end();
			await second.end();
		});
		return { writer, sender, other, refuse: on => { readOnly = on ? 'on' : 'off'; return client.query(set()); } };
	}
	afterEach(async () => { for (const end of ends.splice(0)) await end(); });
	replayLossCases(open, delay);
});

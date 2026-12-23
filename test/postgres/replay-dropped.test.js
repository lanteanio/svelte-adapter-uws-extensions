import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { mockPgClient } from '../helpers/mock-pg.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { replayDroppedCases } from '../helpers/replay-dropped.js';
import { createReplay } from '../../src/postgres/replay.js';
import { resetRuntimeEnv, setRuntimeEnv } from '../../src/shared/runtime.js';
import { EXTENSIONS_ERROR_IDS } from '../../src/error-registry.js';

describe('topics dropped by postgres replay', () => {
	let clock, client, platform, ticks;
	beforeEach(() => {
		clock = 1_700_000_000_000;
		ticks = [];
		const now = () => clock++;
		setRuntimeEnv({ clock: { now, wallEpoch: now, monotonic: now }, timers: { set(cb, ms) { const handle = { cb, ms }; ticks.push(handle); return handle; }, clear() {} } });
		client = mockPgClient();
		platform = mockPlatform();
	});
	afterEach(() => resetRuntimeEnv());
	let tick;
	function create(options) {
		const replay = createReplay(client, { cleanupInterval: 0, ...options });
		tick = ticks.at(-1)?.cb;
		return replay;
	}

	replayDroppedCases(() => ({
		create: options => create(options.ttlSeconds ? { ...options, cleanupInterval: 1000, forgetUserId: () => null } : options),
		platform, warning: EXTENSIONS_ERROR_IDS.POSTGRES_REPLAY_DROPPED_TOPICS_IN_USE,
		async expireRecords() { clock += 86_400_000; },
		async expireEvents() { clock += 61_000; await tick(); }
	}));

	it('goes on with the numbers in a batch', async () => {
		const replay = create({ maxTopics: 1 });
		await replay.publish(platform, 'room', 'said', 1);
		const { epoch } = platform.published.at(-1).options;
		await replay.publish(platform, 'other', 'said', 1);
		await replay.publishBatch(platform, [{ topic: 'room', event: 'said', data: 2 }, { topic: 'room', event: 'said', data: 3 }]);
		expect((await replay.read('room', 1, epoch))).toMatchObject({ seq: 3, epoch, complete: true, events: [{ seq: 2 }, { seq: 3 }] });
		expect(await replay.since('other', 0)).toEqual([]);
	});
});

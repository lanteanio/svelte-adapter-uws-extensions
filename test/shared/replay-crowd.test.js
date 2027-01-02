import { expect, it } from 'vitest';
import { createReplay } from '../../src/redis/replay.js';
import { createStreamReplay } from '../../src/redis/replay-stream.js';
import { createReplay as createPgReplay } from '../../src/postgres/replay.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPgClient } from '../helpers/mock-pg.js';
import { mockPlatform } from '../helpers/mock-platform.js';

const CLIENTS = 500;

// Everybody who asks before the first read is sent shares it, the others share the next.
const AT_MOST = 2;

/** Counts the reads of entries that go to a mock. */
function countScripts({ redis }) {
	let reads = 0;
	const { pipeline } = redis;
	const count = args => { if (args.some(arg => typeof arg === 'string' && /REPLAY_(STREAM_)?READ_V1/.test(arg))) reads++; };
	for (const name of ['eval', 'evalsha']) {
		const run = redis[name];
		redis[name] = function (...args) { count(args); return run.apply(this, args); };
	}
	redis.pipeline = function (...args) {
		const pipe = pipeline.apply(this, args);
		const run = pipe.eval;
		pipe.eval = function (...rest) { count(rest); return run.apply(this, rest); };
		return pipe;
	};
	return () => reads;
}

const STORES = {
	'sorted set': () => {
		const client = mockRedisClient('crowd:');
		const reads = countScripts(client);
		return { replay: createReplay(client), reads };
	},
	stream: () => {
		const client = mockRedisClient('crowd:');
		const reads = countScripts(client);
		return { replay: createStreamReplay(client), reads };
	},
	PostgreSQL: () => {
		const client = mockPgClient();
		let reads = 0;
		const { query } = client;
		client.query = function (statement, ...rest) {
			if (statement?.text?.includes('SELECT c.current_seq')) reads++;
			return query.call(this, statement, ...rest);
		};
		return { replay: createPgReplay(client, { cleanupInterval: 0 }), reads: () => reads };
	}
};

for (const [name, open] of Object.entries(STORES)) {
	it(`${name}: clients that come back together share their reads and each gets its own part`, async () => {
		const { replay, reads } = open();
		const platform = mockPlatform();
		try {
			for (let i = 1; i <= 5; i++) await replay.publish(platform, 'room', 'msg', { i });
			const epoch = await replay.currentEpoch('room');
			const hook = replay.resumeHook();
			platform.reset();
			const before = reads();
			const clients = Array.from({ length: CLIENTS }, (_, i) => ({ since: i % 6 }));
			const covered = await Promise.all(clients.map(ws => hook(ws, { lastSeenSeqs: { room: ws.since }, lastSeenEpochs: { room: epoch }, platform })));
			expect(reads() - before).toBeLessThanOrEqual(AT_MOST);
			expect(covered.every(topics => topics.room === 5)).toBe(true);
			const received = new Map(clients.map(ws => [ws, []]));
			for (const frame of platform.sent) if (frame.event === 'msg') received.get(frame.ws).push(frame.data.data.i);
			for (const [ws, got] of received) expect(got).toEqual([1, 2, 3, 4, 5].slice(ws.since));
			expect(platform.sent.filter(frame => frame.event === 'end')).toHaveLength(CLIENTS);
		} finally { replay.destroy?.(); }
	});

	it(`${name}: a client with an old epoch loads again and leaves the others alone`, async () => {
		const { replay, reads } = open();
		const platform = mockPlatform();
		try {
			await replay.publish(platform, 'room', 'msg', { i: 1 });
			const epoch = await replay.currentEpoch('room');
			const hook = replay.resumeHook();
			platform.reset();
			const before = reads();
			const resume = presented => hook({ presented }, { lastSeenSeqs: { room: 0 }, lastSeenEpochs: { room: presented }, platform, reqId: 'r' });
			const [same, old] = await Promise.all([resume(epoch), resume(epoch + 1)]);
			expect(reads() - before).toBe(2);
			expect([{ ...same }, { ...old }]).toEqual([{ room: 1 }, {}]);
			expect(platform.sent.filter(frame => frame.ws.presented !== epoch).map(({ event, data }) => ({ event, data }))).toEqual([{ event: 'rehydrate', data: { epoch } }]);
		} finally { replay.destroy?.(); }
	});

	it(`${name}: readers that ask together can each change what they got`, async () => {
		const { replay, reads } = open();
		const platform = mockPlatform();
		try {
			for (let i = 1; i <= 3; i++) await replay.publish(platform, 'room', 'msg', { i });
			const epoch = await replay.currentEpoch('room');
			const before = reads();
			const answers = await Promise.all(Array.from({ length: 50 }, async () => {
				const read = await replay.read('room', 1, epoch);
				for (const event of read.events) event.data.i += 10;
				return read;
			}));
			expect(reads() - before).toBeLessThanOrEqual(AT_MOST);
			for (const read of answers) expect(read).toMatchObject({ seq: 3, epoch, complete: true, events: [{ seq: 2, data: { i: 12 } }, { seq: 3, data: { i: 13 } }] });
			const since = await Promise.all(Array.from({ length: 50 }, () => replay.since('room', 2, epoch)));
			for (const events of since) expect(events).toEqual([expect.objectContaining({ seq: 3, data: { i: 3 } })]);
			expect(reads() - before).toBeLessThanOrEqual(2 * AT_MOST);
		} finally { replay.destroy?.(); }
	});
}

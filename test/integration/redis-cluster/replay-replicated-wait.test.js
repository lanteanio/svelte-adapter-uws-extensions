/**
 * `durability: 'replicated'` on a Redis Cluster confirms each publish with a
 * WAIT on the master that took the write.
 *
 * WAIT counts only the writes made before it on its own connection, and a
 * keyless WAIT sent to some other node answers with that node's replica count
 * at once. Two checks pin that the confirmation comes from the right node:
 * every master that takes a replicated write runs exactly one WAIT for it and
 * no other master runs any, and while one master's replica cannot acknowledge
 * (CLIENT PAUSE WRITE on the replica holds back the replication stream it
 * applies), publishes to that master are refused and a publish to another
 * master is confirmed.
 */
import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import { finishSlotMigration, importSlotKeys } from '../helpers/cluster-reshard.js';
import { checkReplayOrder } from '../helpers/replay-call-order.js';
import { clusterClient } from '../helpers/cluster-client.js';
import { createReplay, ReplicationTimeoutError } from '../../../src/redis/replay.js';
import { keySlot } from '../../../src/shared/cluster.js';
import { scanAndUnlink } from '../../../src/shared/redis-scan.js';
import { mockPlatform } from '../../helpers/mock-platform.js';

const prefix = 'inttest-replicated-wait:';
const TIMEOUT_MS = 400;
const PAUSE_MS = 4000;

function clusterReplayClient(cluster) {
	const duplicates = [];
	return {
		redis: cluster,
		keyPrefix: prefix,
		key: (k) => prefix + k,
		duplicate: (o) => {
			const conn = clusterClient(o);
			duplicates.push(conn);
			return conn;
		},
		async quit() {
			for (const conn of duplicates) await conn.quit().catch(() => conn.disconnect());
			await cluster.quit().catch(() => cluster.disconnect());
		}
	};
}

/** @param {any} node */
async function waitCalls(node) {
	const info = await node.info('commandstats');
	return Number(info.match(/cmdstat_wait:calls=(\d+)/)?.[1] ?? 0);
}

/** Resolve once `replica` has applied everything its master has sent. */
async function caughtUp(master, timeoutMs = 10000) {
	const start = Date.now();
	while (Date.now() - start < timeoutMs) {
		const info = await master.info('replication');
		const sent = Number(info.match(/master_repl_offset:(\d+)/)?.[1] ?? -1);
		const acked = [...info.matchAll(/slave\d+:[^\r\n]*offset=(\d+)/g)].map((m) => Number(m[1]));
		if (acked.length > 0 && acked.every((o) => o >= sent)) return;
		await new Promise((r) => setTimeout(r, 50));
	}
	throw new Error('replica did not catch up');
}

describe.each([
	['sorted-set', {}],
	['stream', { storage: 'stream' }]
])('replicated durability on a Redis Cluster (%s)', (name, storage) => {
	/** @type {import('ioredis').Cluster} */
	let ctrl;
	let client;
	let platform;
	let replay;
	/** @type {Array<{ id: string, node: any, replica: any, topic: string }>} */
	let masters;

	beforeAll(async () => {
		ctrl = clusterClient();
		// A fresh Cluster can accept traffic before every replica appears in
		// CLUSTER SLOTS and ioredis's node pool. WAIT tests require both views.
		const deadline = Date.now() + 15000;
		let slots, byId;
		do {
			slots = await ctrl.cluster('SLOTS');
			await new Promise((resolve) => ctrl.refreshSlotsCache(resolve));
			byId = new Map();
			for (const node of ctrl.nodes('all')) byId.set(await node.cluster('MYID'), node);
			if (slots.length && slots.every((s) => s[3] && byId.has(s[2][2]) && byId.has(s[3][2]))) break;
			await new Promise((resolve) => setTimeout(resolve, 50));
		} while (Date.now() < deadline);
		masters = [];
		for (const entry of slots) {
			const id = entry[2][2];
			if (masters.some((m) => m.id === id)) continue;
			const owns = (slot) => slots.some((e) => e[2][2] === id && slot >= e[0] && slot <= e[1]);
			let topic = null;
			for (let i = 0; topic === null; i++) {
				// The keys carry the topic as their hash tag, so the topic picks the slot.
				if (owns(keySlot(name + '-' + i))) topic = name + '-' + i;
			}
			masters.push({ id, node: byId.get(id), replica: byId.get(entry[3]?.[2]), topic });
		}
		expect(masters.length).toBeGreaterThan(1);
		for (const m of masters) expect(m.replica).toBeTruthy();

		await scanAndUnlink(ctrl, prefix + '*');
		client = clusterReplayClient(clusterClient());
		platform = mockPlatform();
		replay = createReplay(client, { ...storage, durability: 'replicated', minReplicas: 1, replicationTimeoutMs: TIMEOUT_MS });
		// Create every topic's seq space and load the scripts on every master,
		// so each publish below is one write with one WAIT behind it.
		for (const m of masters) {
			await replay.publish(platform, m.topic, 'created', { warm: 1 });
			await replay.publish(platform, m.topic, 'created', { warm: 2 });
		}
	});

	afterAll(async () => {
		for (const m of masters ?? []) await m.replica?.call('CLIENT', 'UNPAUSE').catch(() => {});
		if (ctrl) await scanAndUnlink(ctrl, prefix + '*').catch(() => {});
		if (client) await client.quit();
		if (ctrl) await ctrl.quit().catch(() => ctrl.disconnect());
	});

	it('runs the WAIT for each write on the master that took it, and on no other master', async () => {
		for (const target of masters) {
			for (let round = 0; round < 3; round++) {
				const before = await Promise.all(masters.map((m) => waitCalls(m.node)));
				await replay.publish(platform, target.topic, 'created', { round });
				const after = await Promise.all(masters.map((m) => waitCalls(m.node)));
				for (let i = 0; i < masters.length; i++) {
					expect(after[i] - before[i], `WAIT calls on ${masters[i] === target ? 'the writing' : 'another'} master`)
						.toBe(masters[i] === target ? 1 : 0);
				}
			}
		}
	});

	it('does not repeat a non-idempotent publish when its successful pipeline replies are lost', async () => {
		const cluster = clusterClient();
		const probe = clusterReplayClient(cluster);
		const duplicate = cluster.duplicate.bind(cluster);
		let dropping = false;
		const lost = [];
		// Let Redis execute both commands. Replace only the first two replies at
		// the input of ioredis's real Pipeline.fillResult, which decides whether
		// to resend the pipeline on failover. A retry sees the real server reply.
		cluster.duplicate = (...args) => {
			const owned = duplicate(...args);
			const pipeline = owned.pipeline.bind(owned);
			owned.pipeline = (...parts) => {
				const pipe = pipeline(...parts);
				const fill = pipe.fillResult.bind(pipe);
				pipe.fillResult = (reply, position) => {
					if (dropping && !reply[0]) {
						lost.push(pipe._queue[position].name);
						if (lost.length === 2) dropping = false;
						return fill([new Error('Connection is closed.')], position);
					}
					return fill(reply, position);
				};
				return pipe;
			};
			return owned;
		};
		try {
			const store = createReplay(probe, { ...storage, durability: 'replicated', minReplicas: 1, replicationTimeoutMs: TIMEOUT_MS });
			const topic = name + '-lost-reply';
			const local = mockPlatform();
			await store.publish(local, topic, 'event', { warm: true });
			const before = await store.seq(topic);
			dropping = true;
			const result = await store.publish(local, topic, 'event', { applied: true });
			expect(lost).toEqual(['evalsha', 'wait']);
			expect(await store.seq(topic)).toBe(before + 1);
			expect((await store.since(topic, before)).map((item) => item.data)).toEqual([{ applied: true }]);
			expect(result).toMatchObject({ outcome: 'indeterminate', persisted: null, broadcasted: false });
			expect(result.error.message).toContain('Connection is closed.');
			expect(local.published).toHaveLength(1);
		} finally {
			await probe.quit();
		}
	});

	it('refuses a write whose master has no acknowledging replica, and confirms one on another master', async () => {
		const [stalled, healthy] = masters;
		await caughtUp(stalled.node);
		await stalled.replica.call('CLIENT', 'PAUSE', String(PAUSE_MS), 'WRITE');
		const refused = [];
		let confirmed;
		try {
			for (let i = 0; i < 3; i++) {
				refused.push(await replay.publish(platform, stalled.topic, 'created', { i }));
			}
			confirmed = await replay.publish(platform, healthy.topic, 'created', { ok: true });
		} finally {
			await stalled.replica.call('CLIENT', 'UNPAUSE');
		}
		for (const result of refused) {
			expect(result).toMatchObject({ outcome: 'indeterminate', persisted: true, broadcasted: false, error: expect.any(ReplicationTimeoutError) });
			expect(result.error.ack).toBe(0);
		}
		expect(confirmed.outcome).toBe('committed');
		// The refused writes are stored on the master all the same.
		await caughtUp(stalled.node);
		const stored = await replay.since(stalled.topic, 0);
		expect(stored.slice(-3).map((e) => e.data)).toEqual([{ i: 0 }, { i: 1 }, { i: 2 }]);
	}, 30000);

	if (name === 'stream') {
		it('confirms a retry from another connection only once replicas hold the stored entry', async () => {
			// The second store's connection has written nothing yet, so a WAIT on
			// it alone would answer at once. The retry writes the seq counter back
			// unchanged first, and the WAIT behind that write waits for the replica.
			const [m] = masters;
			const ids = { producerId: 'producer-a', requestId: 'write-back' };
			const options = { ...storage, durability: 'replicated', minReplicas: 1, replicationTimeoutMs: TIMEOUT_MS };
			const first = createReplay(client, options);
			const stored = await first.publishIdempotent(platform, m.topic, 'created', { n: 1 }, ids);
			const second = createReplay(client, options);
			await caughtUp(m.node);
			await m.replica.call('CLIENT', 'PAUSE', String(PAUSE_MS), 'WRITE');
			let refused;
			try {
				refused = await second.publishIdempotent(platform, m.topic, 'created', { n: 1 }, ids).then(() => null, (err) => err);
			} finally {
				await m.replica.call('CLIENT', 'UNPAUSE');
			}
			expect(refused).toBeInstanceOf(ReplicationTimeoutError);
			await caughtUp(m.node);
			expect(await second.publishIdempotent(platform, m.topic, 'created', { n: 1 }, ids)).toEqual({ seq: stored.seq, isDuplicate: true });
		}, 30000);

		it('keeps producer braces on the topic master and confirms retried entries once', async () => {
			const [m] = masters;
			const ids = { producerId: 'p{elsewhere}', requestId: 'braced' };
			const first = await replay.publishIdempotent(platform, m.topic, 'created', { n: 1 }, ids);
			expect(first.isDuplicate).toBe(false);
			expect(await replay.publishIdempotent(platform, m.topic, 'created', { n: 1 }, ids))
				.toEqual({ seq: first.seq, isDuplicate: true });
		});

		it('refuses an idempotent publish whose keys span slots alone, and sends the others', async ({ onTestFinished }) => {
			const [m, other] = masters;
			// A brace in a producer name is a supported case. Deliberately
			// misroute one dedup key through the client to exercise the guard.
			const misrouted = createReplay({
				...client, key: (key) => client.key(key.startsWith('replay:idmp:misrouted:') ? 'bad:{' + other.topic + '}' : key)
			}, { ...storage, durability: 'replicated', minReplicas: 1, replicationTimeoutMs: TIMEOUT_MS });
			onTestFinished(() => misrouted.destroy());
			const [bad, good] = await Promise.allSettled([
				misrouted.publishIdempotent(platform, m.topic, 'created', { n: 1 }, { producerId: 'misrouted', requestId: 'cross' }),
				misrouted.publishIdempotent(platform, m.topic, 'created', { n: 2 }, { producerId: 'p', requestId: 'same' })
			]);
			expect(bad.status).toBe('rejected');
			expect(bad.reason.message).toContain('CROSSSLOT');
			expect(good.status).toBe('fulfilled');
			expect(good.value.isDuplicate).toBe(false);
		});
	}

	if (name === 'sorted-set') {
		it('hands CLUSTERDOWN from ioredis to the writer for a new pipeline', async () => {
			const cluster = clusterClient();
			const probe = clusterReplayClient(cluster);
			const duplicate = cluster.duplicate.bind(cluster);
			let pipelines = 0;
			let inject = false;
			const refused = [];
			cluster.duplicate = (...args) => {
				const owned = duplicate(...args);
				const pipeline = owned.pipeline.bind(owned);
				owned.pipeline = (...parts) => { pipelines++; return pipeline(...parts); };
				const sendCommand = owned.sendCommand.bind(owned);
				owned.sendCommand = (command, stream, route) => {
					if (inject && stream?.isPipeline && refused.length < 2) {
						refused.push(command.name);
						command.reject(new Error('CLUSTERDOWN The cluster is down'));
						return command.promise;
					}
					return sendCommand(command, stream, route);
				};
				return owned;
			};
			try {
				const store = createReplay(probe, { ...storage, durability: 'replicated', replicationTimeoutMs: TIMEOUT_MS });
				const topic = name + '-cluster-down', local = mockPlatform();
				await store.publish(local, topic, 'event', { warm: true });
				const before = await store.seq(topic), oldPipelines = pipelines;
				inject = true;
				await store.publish(local, topic, 'event', { recovered: true });
				expect(refused).toEqual(['evalsha', 'wait']);
				expect(pipelines - oldPipelines).toBe(2);
				expect((await store.since(topic, before)).map(event => event.data)).toEqual([{ recovered: true }]);
			} finally { await probe.quit(); }
		});
	}

	// Run last for each store because this changes the slot owner.
	it('follows an ASK redirect while the topic slot moves to another master', async () => {
		const [src, dst] = masters;
		const slot = keySlot(src.topic);
		const nodes = new Map(masters.map(master => [master.id, master.node]));
		// A counter and a caller-numbered topic move in the same slot.
		let callerTopic;
		for (let i = 0; ; i++) {
			callerTopic = 'caller-ask-' + i;
			if (keySlot(callerTopic) === slot) break;
		}
		await replay.publish(platform, callerTopic, 'created', 'before', { seq: 10 });
		const callerEpoch = await replay.currentEpoch(callerTopic);
		const ids = { producerId: 'reshard', requestId: 'retry' };
		const original = name === 'stream' ? await replay.publishIdempotent(platform, src.topic, 'created', { once: true }, ids) : null;
		const initialSeq = await replay.seq(src.topic);
		expect(await importSlotKeys(nodes, slot, src.id, dst.id)).toBeGreaterThan(0);
		try {
			// All topic keys have moved. The source answers ASK and can still
			// satisfy WAIT. Its reply must never confirm the importer's write.
			await caughtUp(dst.node);
			await dst.replica.call('CLIENT', 'PAUSE', String(PAUSE_MS), 'WRITE');
			try {
				await expect(replay.publish(platform, src.topic, 'created', { held: true }))
					.resolves.toMatchObject({ outcome: 'indeterminate', persisted: true, broadcasted: false, error: expect.any(ReplicationTimeoutError) });
			} finally {
				await dst.replica.call('CLIENT', 'UNPAUSE');
			}
			await caughtUp(dst.node);
			const before = await waitCalls(dst.node);
			await replay.publish(platform, src.topic, 'created', { asked: true });
			expect(await waitCalls(dst.node) - before).toBe(1);
			if (original) {
				expect(await replay.publishIdempotent(platform, src.topic, 'created', { once: true }, ids))
					.toEqual({ seq: original.seq, isDuplicate: true });
			}
			await replay.publish(platform, callerTopic, 'created', 'after', { seq: 17 });
			expect(await replay.read(callerTopic, 9, callerEpoch)).toMatchObject({
				seq: 17, epoch: callerEpoch, complete: true, events: [{ seq: 10 }, { seq: 17 }]
			});
		} finally {
			await finishSlotMigration(nodes, slot, src.id, dst.id);
		}
		// The slot now returns MOVED to the writer's old route. Its next
		// write must also wait on the new master and append only once.
		const confirmed = await waitCalls(dst.node);
		await replay.publish(platform, src.topic, 'created', { moved: true });
		expect(await waitCalls(dst.node) - confirmed).toBe(1);
		const stored = await replay.since(src.topic, initialSeq);
		expect(stored.map(event => event.data)).toEqual([{ held: true }, { asked: true }, { moved: true }]);
	}, 30000);

	it('keeps quick replicated appends in call order past the default cap', async () => {
		await checkReplayOrder(replay, platform, { topics: 200, events: 2, gapMs: 1 });
	}, 60000);
});

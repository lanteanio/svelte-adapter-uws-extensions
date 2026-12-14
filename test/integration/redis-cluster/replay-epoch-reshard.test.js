/**
 * A topic's replay epoch survives a clean slot migration and only changes when
 * the seq space actually resets.
 *
 * The epoch key shares the topic's `{hash-tag}` with seq:/buf:, so a CLUSTER
 * SETSLOT handover MIGRATEs them together: the seq counter and its buffer
 * arrive contiguous on the new owner and the epoch is unchanged, so a resume
 * gap-fills as before. The dangerous case is a handover that drops the keys
 * (the new owner starts seq at 1): the publish Lua sets a new epoch
 * atomically with re-populating the space, so a client holding the pre-reset
 * epoch is cold-rehydrated instead of being served the new shard's seq numbering
 * (1, 2, ...) as if it continued the old one.
 *
 * Mirrors the CLUSTER SETSLOT migration drive in sharded-pubsub-reshard.test.js.
 */
import { describe, it, expect, beforeAll, afterAll } from 'vitest';
import { finishSlotMigration, importSlotKeys, slotOwner } from '../helpers/cluster-reshard.js';
import { clusterClient } from '../helpers/cluster-client.js';
import { createReplay } from '../../../src/redis/replay.js';
import { keySlot } from '../../../src/shared/cluster.js';
import { mockPlatform } from '../../helpers/mock-platform.js';
import { mockWs, subscribedWs } from '../../helpers/mock-ws.js';

// RedisClient-shaped wrapper around a raw cluster client, prefixed so this
// suite's keys are isolated. The replay tracker only needs `redis` + `key`;
// the migration drive talks to the cluster nodes directly.
function clusterReplayClient(cluster, keyPrefix) {
	return {
		redis: cluster,
		keyPrefix,
		key: (k) => keyPrefix + k,
		duplicate: (o) => clusterClient(o),
		async quit() {
			await cluster.quit().catch(() => cluster.disconnect());
		}
	};
}

const wait = (ms) => new Promise((r) => setTimeout(r, ms));
async function waitFor(fn, timeoutMs = 10000) {
	const start = Date.now();
	while (Date.now() - start < timeoutMs) {
		if (await fn()) return;
		await wait(25);
	}
	throw new Error('waitFor timed out after ' + timeoutMs + 'ms');
}

describe('replay epoch across a topic slot migration (cluster)', () => {
	/** @type {import('ioredis').Cluster} */
	let ctrl;
	/** @type {Map<string, import('ioredis').Redis>} */
	let mastersById;
	let client;
	let platform;
	let replay;

	const prefix = 'inttest-epoch-reshard:';

	beforeAll(async () => {
		ctrl = clusterClient();
		await ctrl.cluster('info');
		mastersById = new Map();
		for (const node of ctrl.nodes('master')) {
			mastersById.set(await node.cluster('MYID'), node);
		}
		client = clusterReplayClient(clusterClient(), prefix);
		platform = mockPlatform();
		replay = createReplay(client, { size: 50 });
	});

	afterAll(async () => {
		if (client) await client.quit();
		if (ctrl) await ctrl.quit().catch(() => ctrl.disconnect());
	});

	it('leaves the epoch unchanged when a clean migration carries the seq space', async () => {
		const topic = 'lobby';
		const epochKey = client.key('replay:epoch:{' + topic + '}');
		const slot = keySlot(epochKey);
		// The counter-mode marker was added after the original migration fixture.
		const stateKey = client.key('replay:vacant:{' + topic + '}');

		await replay.publish(platform, topic, 'created', { id: 1 });
		await replay.publish(platform, topic, 'created', { id: 2 });
		const epochBefore = await replay.currentEpoch(topic);
		expect(epochBefore).toBeGreaterThan(0);

		const fromId = slotOwner(await ctrl.cluster('SLOTS'), slot);
		const toId = [...mastersById.keys()].find((id) => id !== fromId);
		expect(fromId).toBeTruthy();
		expect(toId).toBeTruthy();
		expect(await importSlotKeys(mastersById, slot, fromId, toId)).toBeGreaterThan(0);
		await finishSlotMigration(mastersById, slot, fromId, toId);

		// A clean migration relocates seq:/buf:/epoch: intact. The seq space is
		// contiguous on the new owner and the epoch is unchanged, so a resume
		// presenting the pre-migration epoch gap-fills rather than rehydrating.
		expect(await client.redis.get(stateKey)).toBe('c');
		const epochAfter = await replay.currentEpoch(topic);
		expect(epochAfter).toBe(epochBefore);

		platform.reset();
		const ws = mockWs({});
		const hook = replay.resumeHook();
		await hook(ws, {
			lastSeenSeqs: { [topic]: 1 },
			lastSeenEpochs: { [topic]: epochBefore },
			platform
		});

		const gap = platform.sent.find((s) => s.topic === '__replay:' + topic && s.event === 'msg');
		const rehydrate = platform.sent.find((s) => s.topic === '__replay:' + topic && s.event === 'rehydrate');
		expect(gap).toBeTruthy();
		expect(gap.data.seq).toBe(2);
		expect(rehydrate).toBeFalsy();
	}, 30000);

	it('cold-rehydrates a stale-epoch resume after the seq space is dropped and restarted', async () => {
		const topic = 'board';
		const epochKey = client.key('replay:epoch:{' + topic + '}');
		const seqKey = client.key('replay:seq:{' + topic + '}');
		const bufKey = client.key('replay:buf:{' + topic + '}');

		// A client reaches seq 3 under the pre-reset epoch.
		await replay.publish(platform, topic, 'created', { id: 1 });
		await replay.publish(platform, topic, 'created', { id: 2 });
		await replay.publish(platform, topic, 'created', { id: 3 });
		const staleEpoch = await replay.currentEpoch(topic);
		expect(staleEpoch).toBeGreaterThan(0);

		// Model a lossy handover: the seq + buffer keys are lost (an operator
		// clears the sequence and buffer during recovery). The epoch
		// key is NOT dropped here, mirroring a real reshard where only the data
		// keys went missing - the point under test is that the next publish on
		// the empty seq space restarts at 1 under a new epoch, set in the
		// same script as the first write.
		await client.redis.unlink(seqKey, bufKey);

		// New owner issues seq 1, 2 for the same topic. Their seq numbers sit
		// BELOW the client's lastSeenSeq of 3, so a naive gap-fill would skip
		// them and the client would silently lose state. The new epoch on
		// the fresh seq space is what forces a cold rehydrate instead.
		await replay.publish(platform, topic, 'created', { id: 4 });
		await replay.publish(platform, topic, 'created', { id: 5 });
		await waitFor(async () => (await replay.currentEpoch(topic)) !== staleEpoch);
		const freshEpoch = await replay.currentEpoch(topic);
		expect(freshEpoch).not.toBe(staleEpoch);
		expect(await replay.seq(topic)).toBe(2);

		platform.reset();
		const ws = mockWs({});
		const hook = replay.resumeHook();
		await hook(ws, {
			lastSeenSeqs: { [topic]: 3 },
			lastSeenEpochs: { [topic]: staleEpoch },
			platform
		});

		const rehydrate = platform.sent.find((s) => s.topic === '__replay:' + topic && s.event === 'rehydrate');
		const gap = platform.sent.find((s) => s.topic === '__replay:' + topic && s.event === 'msg');
		// Stale epoch: rehydrate, never serve the restarted seq space as contiguous.
		expect(rehydrate).toBeTruthy();
		expect(gap).toBeFalsy();
	}, 30000);

	it('co-locates the epoch key with seq:/buf: on one slot', async () => {
		const topic = 'room';
		const epochKey = client.key('replay:epoch:{' + topic + '}');
		const seqKey = client.key('replay:seq:{' + topic + '}');
		const bufKey = client.key('replay:buf:{' + topic + '}');
		// The shared {topic} hash tag is what lets the publish eval touch all
		// three keys in one slot under Cluster and what makes them migrate
		// together on a reshard.
		expect(keySlot(epochKey)).toBe(keySlot(seqKey));
		expect(keySlot(epochKey)).toBe(keySlot(bufKey));
	});

	it('truncates a nonzero offset against a vacant generation and rehydrates absent topics with null epoch on Cluster', async () => {
		const vacantTopic = 'vacant-cluster';
		const vacantEpoch = await replay.currentEpoch(vacantTopic);
		expect(vacantEpoch).toBeGreaterThan(0);

		platform.reset();
		const wm = await replay.replay(subscribedWs(vacantTopic), vacantTopic, 5, platform, 'cl-vac', vacantEpoch);
		expect(wm).toBeUndefined();
		expect(platform.sent.map(({ event, data }) => ({ event, data }))).toEqual([
			{ event: 'truncated', data: null },
			{ event: 'end', data: { reqId: 'cl-vac', truncated: true } }
		]);

		platform.reset();
		const hook = replay.resumeHook();
		const covered = await hook(subscribedWs('absent-cluster'), {
			lastSeenSeqs: { 'absent-cluster': 2 },
			lastSeenEpochs: { 'absent-cluster': 12345 },
			platform
		});
		expect(covered).toEqual({});
		expect(platform.sent.map(({ topic, event, data }) => ({ topic, event, data }))).toEqual([
			{ topic: '__replay:absent-cluster', event: 'rehydrate', data: { epoch: null } }
		]);
	}, 30000);
});

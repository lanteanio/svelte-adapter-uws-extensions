import { describe, it, expect, vi } from 'vitest';
import { runPgSim, replayPgSim } from '../../src/sim.js';

const ticksOn = (result, instance, topic = 'room', event = 'tick') =>
	result.clusterFrames[instance].clients.flat().filter((f) => f && f.event === event && f.topic === topic);

describe('runPgSim - cross-instance LISTEN/NOTIFY convergence', () => {
	it("fans a pg_notify out to subscribed clients on every instance ('all' mode)", async () => {
		const r = await runPgSim({ instances: 3, clients: 2, topics: ['room'], seed: 'pg-conv' });
		expect(r.invariantViolations).toEqual([]);
		// 3 notifies, each instance has 2 clients => 6 tick frames per instance.
		for (let i = 0; i < 3; i++) expect(ticksOn(r, i).length).toBe(6);
	});

	it('reproduces a clean run and a run under NOTIFY drop + reorder faults', async () => {
		const clean = await runPgSim({ instances: 3, seed: 'pg-clean' });
		expect((await replayPgSim(clean)).reproduced).toBe(true);
		const faulted = await runPgSim({ instances: 4, seed: 'pg-faults', relayFaults: { drop: 0.3, reorder: 0.6, duplicate: 0.2, maxJitterMs: 30 } });
		expect((await replayPgSim(faulted)).reproduced).toBe(true);
	});

	it('drops only faulted NOTIFY frames; a seed sweep stays reproducible', async () => {
		for (const seed of ['p0', 'p1', 'p2', 'p3']) {
			const r = await runPgSim({ instances: 3, seed, relayFaults: { drop: 0.25, reorder: 0.5, maxJitterMs: 25 } });
			expect((await replayPgSim(r)).reproduced).toBe(true);
		}
	});
});

describe('runPgSim - replay (cross-instance resume over the shared durable ring)', () => {
	async function replayScenario(api) {
		for (let n = 0; n < 5; n++) await api.instance(0).replay.publish(api.instance(0).platform, 'room', 'tick', { n });
		await api.advance();
		const epoch = await api.instance(1).replay.currentEpoch('room');
		const late = api.instance(1).connect();
		await api.advance();
		late.subscribe('room');
		await api.advance();
		late.send({ type: 'resume', sessionId: 's1', lastSeenSeqs: { room: 0 }, lastSeenEpochs: { room: epoch } });
		await api.advance();
	}

	it('gap-fills a resume on instance B from rows instance A persisted, with no gaps', async () => {
		const r = await runPgSim({ instances: 2, clients: 0, topics: ['room'], plugins: ['replay'], seed: 'pg-replay-conv', scenario: replayScenario });
		const frames = r.clusterFrames[1].clients[0];
		const seqs = frames.filter((f) => f && f.topic === '__replay:room' && f.event === 'msg').map((f) => f.data.seq);
		expect(seqs).toEqual([1, 2, 3, 4, 5]);
		expect(frames.some((f) => f && f.topic === '__replay:room' && f.event === 'end')).toBe(true);
	});

	it('reproduces the pg replay run bit-for-bit', async () => {
		const original = await runPgSim({ instances: 2, clients: 0, topics: ['room'], plugins: ['replay'], seed: 'pg-replay-repro', scenario: replayScenario });
		expect((await replayPgSim(original)).reproduced).toBe(true);
	});

	it('tells the client to load again when the store fails during its resume', async () => {
		const result = await runPgSim({
			instances: 1, clients: 0, topics: ['room'], plugins: ['replay'], seed: 'pg-resume-fail',
			scenario: async (api) => {
				const late = api.instance(0).connect();
				await api.advance();
				late.subscribe('room');
				await api.advance();
				const origQuery = api.client.query.bind(api.client);
				api.client.query = (sql, params, opts) => {
					const text = typeof sql === 'string' ? sql : sql?.text || '';
					if (text.includes('svti_replay_seq')) {
						return Promise.reject(new Error('pg read failed'));
					}
					return origQuery(sql, params, opts);
				};
				late.send({ type: 'resume', sessionId: 's1', lastSeenSeqs: { room: 0 }, lastSeenEpochs: { room: 1 } });
				await api.advance();
			}
		});
		expect(result.invariantViolations).toEqual([]);
		expect(result.clusterFrames[0].clients[0]).toContainEqual(expect.objectContaining({ topic: '__replay:room', event: 'end', data: { truncated: true } }));
		expect((await replayPgSim(result)).reproduced).toBe(true);
	});
});

describe('runPgSim - advisory-lock leader election (cross-instance contention)', () => {
	// N instances each take a dedicated connection off the ONE shared mock-pg and
	// contend for the same advisory lock; exactly one wins, deterministically.
	async function leaderScenario(api, winners) {
		const conns = [];
		for (let i = 0; i < api.instances; i++) { const c = api.client.createClient(); await c.connect(); conns.push(c); }
		const results = await Promise.all(conns.map((c) => c.query('SELECT pg_try_advisory_lock($1) AS acquired', [42])));
		winners.count = results.filter((res) => res.rows[0].acquired === true).length;
		winners.holder = api.client._getAdvisoryLocks().get(42);
		await api.advance();
		for (const c of conns) await c.end();
	}

	it('elects exactly one leader across the cohort', async () => {
		const winners = {};
		await runPgSim({ instances: 5, clients: 0, seed: 'leader-1', scenario: (api) => leaderScenario(api, winners) });
		expect(winners.count).toBe(1);
		expect(typeof winners.holder).toBe('number');
	});

	it('elects the same leader bit-for-bit across two runs of a seed', async () => {
		const a = {}, b = {};
		await runPgSim({ instances: 5, clients: 0, seed: 'leader-2', scenario: (api) => leaderScenario(api, a) });
		await runPgSim({ instances: 5, clients: 0, seed: 'leader-2', scenario: (api) => leaderScenario(api, b) });
		expect(b.holder).toBe(a.holder);
		expect(b.count).toBe(1);
	});
});

describe('runPgSim - cross-instance convergence invariant', () => {
	it('a clean multi-instance run converges (no divergence reported)', async () => {
		const r = await runPgSim({ instances: 4, clients: 2, topics: ['room'], seed: 'pg-converge-clean' });
		// Every instance LISTENing on the shared channel fanned out the same notify run,
		// so the per-instance delivered-seq projections agree and the check is silent.
		expect(r.invariantViolations).toEqual([]);
		expect((await replayPgSim(r)).reproduced).toBe(true);
	});

	it('detects and reproduces a real divergence when a partial NOTIFY drop shorts one instance', async () => {
		const r = await runPgSim({ instances: 4, clients: 1, topics: ['room'], seed: 'pgcv4', relayFaults: { drop: 0.4, maxJitterMs: 20 } });
		const divs = r.invariantViolations.filter((v) => v.category === 'cluster.state-divergence');
		expect(divs).toHaveLength(1);
		expect(divs[0].context.topics).toEqual(['room']);
		expect(divs[0].context.instances).toEqual([2]);
		expect(divs[0].context.expectedHash).not.toBe(divs[0].context.divergentHash);
		const replay = await replayPgSim(r);
		expect(replay.reproduced).toBe(true);
		expect(replay.invariantViolations).toEqual(r.invariantViolations);
	});

	it('a clean pg replay run never reports a replay seq-regression', async () => {
		async function replayScenario(api) {
			for (let n = 0; n < 5; n++) await api.instance(0).replay.publish(api.instance(0).platform, 'room', 'tick', { n });
			await api.advance();
			const epoch = await api.instance(1).replay.currentEpoch('room');
			const late = api.instance(1).connect();
			await api.advance();
			late.subscribe('room');
			await api.advance();
			late.send({ type: 'resume', sessionId: 's1', lastSeenSeqs: { room: 0 }, lastSeenEpochs: { room: epoch } });
			await api.advance();
		}
		const r = await runPgSim({ instances: 2, clients: 0, topics: ['room'], plugins: ['replay'], seed: 'pg-seq-clean', scenario: replayScenario });
		expect(r.invariantViolations.filter((v) => v.category === 'redis.replay.seq-regression')).toEqual([]);
		expect((await replayPgSim(r)).reproduced).toBe(true);
	});
});

describe('runPgSim - teardown on scenario throw', () => {
	for (const instances of [1, 3]) {
		it(`tears down plugins, bridges, and servers when scenario() throws (${instances} instance${instances === 1 ? '' : 's'})`, async () => {
			const destroyReplaySpies = [];
			const closeServerSpies = [];
			let sharedClient = null;
			const scenarioError = new Error(`boom-pg-${instances}`);

			await expect(runPgSim({
				instances,
				clients: 0,
				topics: ['room'],
				plugins: ['replay'],
				channel: 'sim_changes',
				seed: `pg-throw-${instances}`,
				scenario: async (api) => {
					sharedClient = api.client;
					expect(sharedClient._getChannelListeners().get('sim_changes').size).toBe(instances);
					for (let i = 0; i < instances; i++) {
						const inst = api.instance(i);
						destroyReplaySpies.push(vi.spyOn(inst.replay, 'destroy'));
						closeServerSpies.push(vi.spyOn(inst.server, 'close'));
						inst.connect();
					}
					await api.advance();
					throw scenarioError;
				}
			})).rejects.toBe(scenarioError);

			expect(destroyReplaySpies).toHaveLength(instances);
			expect(closeServerSpies).toHaveLength(instances);
			for (const spy of destroyReplaySpies) expect(spy).toHaveBeenCalledTimes(1);
			for (const spy of closeServerSpies) expect(spy).toHaveBeenCalledTimes(1);
			expect(sharedClient._getChannelListeners().get('sim_changes')?.size ?? 0).toBe(0);

			// Runtime seams were reset cleanly so a subsequent run succeeds.
			const followUp = await runPgSim({ instances: 2, clients: 1, topics: ['room'], seed: `pg-after-throw-${instances}` });
			expect(followUp.invariantViolations).toEqual([]);
		});
	}

	it('preserves the original scenario error when teardown throws', async () => {
		const scenarioError = new Error('original-pg-scenario-error');
		const secondClose = [];

		await expect(runPgSim({
			instances: 2,
			clients: 0,
			topics: ['room'],
			plugins: ['replay'],
			seed: 'pg-teardown-throw',
			scenario: async (api) => {
				vi.spyOn(api.instance(0).replay, 'destroy').mockImplementation(() => {
					throw new Error('secondary-replay-error');
				});
				vi.spyOn(api.instance(0).server, 'close').mockRejectedValue(new Error('secondary-close-error'));
				secondClose.push(vi.spyOn(api.instance(1).server, 'close'));
				throw scenarioError;
			}
		})).rejects.toBe(scenarioError);

		expect(secondClose[0]).toHaveBeenCalledTimes(1);
	});

	it('cleans up partial construction and resets seams when setup throws', async () => {
		await expect(runPgSim({
			instances: 2,
			plugins: ['replay'],
			pluginOptions: {
				replay: { size: -1 }
			},
			seed: 'pg-partial-setup'
		})).rejects.toThrow();

		const followUp = await runPgSim({ instances: 2, clients: 1, topics: ['room'], seed: 'pg-after-partial' });
		expect(followUp.invariantViolations).toEqual([]);
	});
});

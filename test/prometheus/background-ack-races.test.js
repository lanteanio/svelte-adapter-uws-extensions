import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { createMetrics } from '../../src/prometheus/index.js';
import { createJobQueue } from '../../src/postgres/jobs.js';
import { createTaskRunner } from '../../src/postgres/tasks.js';
import { createDeadLetter } from '../../src/postgres/dead-letter.js';
import { createPgClient } from '../../src/postgres/index.js';
import { mockPgClient } from '../helpers/mock-pg.js';
import { setRuntimeEnv, resetRuntimeEnv } from '../../src/shared/runtime.js';

const PREFIX = 'svelte_realtime_background_';
const flush = async () => { for (let i = 0; i < 100; i++) await Promise.resolve(); };
function metric(m, suffix, result) {
	const label = result === undefined ? '{kind="job"}' : `{kind="job",result="${result}"}`;
	const prefix = PREFIX + suffix + label + ' ';
	const line = m.serialize().split('\n').find(line => line.startsWith(prefix));
	return line ? Number(line.slice(prefix.length)) : 0;
}
function delayedResult(client, method, rowCount, reject = false) {
	const query = client.query.bind(client);
	let ready, resume;
	const entered = new Promise(resolve => { ready = resolve; });
	let held = false;
	client.query = async (input, values) => {
		const result = await query(input, values);
		if (!held && typeof input === 'object' && input.name?.startsWith(`jobs_ack_${method[0]}`) && result.rowCount === rowCount) {
			held = true;
			return new Promise((resolve, fail) => {
				resume = () => reject ? fail(new Error('result delivery failed')) : resolve(result);
				ready();
			});
		}
		return result;
	};
	return { entered, resume: () => resume() };
}

describe('background acknowledgement result races', () => {
	let clock, queues;
	beforeEach(() => {
		clock = 100000; queues = [];
		vi.useFakeTimers({ toFake: ['setTimeout','clearTimeout','setInterval','clearInterval'] });
		setRuntimeEnv({ clock: { now: () => clock, wallEpoch: () => clock, monotonic: () => clock } });
	});
	afterEach(async () => {
		for (const queue of queues) queue.destroy();
		await flush(); vi.clearAllTimers(); vi.useRealTimers(); resetRuntimeEnv();
	});
	function queue(client, metrics, timeout = 100) {
		const jobs = createJobQueue(client, { metrics, visibilityTimeout: timeout }); queues.push(jobs); return jobs;
	}
	async function tick(ms) { clock += ms; await vi.advanceTimersByTimeAsync(ms); await flush(); }

	for (const [winnerMethod, loserMethod] of [['complete','complete'],['complete','fail'],['fail','complete'],['fail','fail']]) {
		for (const late of ['winner','loser']) {
			it(`records one ${winnerMethod} outcome when ${loserMethod} loses and ${late} resolves last`, async () => {
				const client = mockPgClient(), m = createMetrics();
				const jobs = queue(client,m,5000);
				await jobs.enqueue('work',1);
				const [job] = await jobs.claim('work');
				const alias = { id: String(job.id).padStart(5,'0'), claimToken: job.claimToken.toUpperCase() };
				const gate = delayedResult(client, late === 'winner' ? winnerMethod : loserMethod, late === 'winner' ? 1 : 0);
				// Each public call begins before either result can settle its observation.
				const winner = jobs[winnerMethod]([job,alias]);
				const loser = jobs[loserMethod]([alias,job]);
				await gate.entered;
				if (winnerMethod === 'complete') expect(client._getJobRows().size).toBe(0);
				else expect([...client._getJobRows().values()][0].claim_token).toBeNull();
				if (late === 'winner') {
					expect(await loser).toBe(0); await flush();
					expect(metric(m,'inflight')).toBe(1);
					expect(metric(m,'total','ok') + metric(m,'total','error')).toBe(0);
				} else {
					expect(await winner).toBe(1); await flush();
					expect(metric(m,'inflight')).toBe(0);
				}
				clock += 25;
				gate.resume();
				expect(await winner).toBe(1); expect(await loser).toBe(0); await flush();
				const result = winnerMethod === 'complete' ? 'ok' : 'error';
				expect(metric(m,'inflight')).toBe(0);
				expect(metric(m,'total',result)).toBe(1);
				expect(metric(m,'total',result === 'ok' ? 'error' : 'ok')).toBe(0);
				expect(metric(m,'duration_seconds_count',result)).toBe(1);
				await tick(6000);
				expect(metric(m,'total','timeout')).toBe(0);
				jobs.destroy(); await flush(); expect(vi.getTimerCount()).toBe(0);
			});
		}
	}

	it('releases a zero-only stale acknowledgement without inventing an outcome', async () => {
		const client = mockPgClient(), m = createMetrics();
		const local = queue(client,m), remote = queue(client,undefined);
		await local.enqueue('work',1); const [job] = await local.claim('work');
		expect(await remote.complete(job)).toBe(1);
		expect(await local.complete(job)).toBe(0); await flush();
		expect(metric(m,'inflight')).toBe(0);
		await tick(101);
		expect(metric(m,'total','timeout') + metric(m,'total','ok') + metric(m,'total','error')).toBe(0);
	});

	it('expires once while a successful result and duplicate acknowledgement overlap', async () => {
		const client = mockPgClient(), m = createMetrics(); const jobs = queue(client,m);
		await jobs.enqueue('work',1); const [job] = await jobs.claim('work');
		const gate = delayedResult(client,'complete',1);
		const winner = jobs.complete(job); await gate.entered;
		expect(client._getJobRows().size).toBe(0);
		expect(await jobs.fail(job)).toBe(0);
		await tick(101);
		expect(metric(m,'inflight')).toBe(0); expect(metric(m,'total','timeout')).toBe(1);
		gate.resume(); expect(await winner).toBe(1); await flush();
		expect(metric(m,'total','timeout')).toBe(1); expect(metric(m,'total','ok')).toBe(0);
		expect(metric(m,'duration_seconds_count','timeout')).toBe(0);
	});

	it('does not let an old delayed result consume a reclaimed generation observation', async () => {
		const client = mockPgClient(), m = createMetrics(); const jobs = queue(client,m);
		await jobs.enqueue('work',1); const [old] = await jobs.claim('work');
		const gate = delayedResult(client,'fail',1);
		const first = jobs.fail(old); await gate.entered;
		const [current] = await jobs.claim('work'); expect(current.claimToken).not.toBe(old.claimToken);
		expect(await jobs.complete(old)).toBe(0);
		expect(await jobs.complete(current)).toBe(1);
		gate.resume(); expect(await first).toBe(1); await flush();
		expect(metric(m,'inflight')).toBe(0); expect(metric(m,'total','ok')).toBe(1); expect(metric(m,'total','error')).toBe(1);
		await tick(101); expect(metric(m,'total','timeout')).toBe(0);
	});

	it('releases a stale observation after the remaining in-flight result rejects', async () => {
		const client = mockPgClient(), m = createMetrics(); const jobs = queue(client,m);
		await jobs.enqueue('work',1); const [job] = await jobs.claim('work');
		const gate = delayedResult(client,'complete',1,true);
		const pending = jobs.complete(job); const rejected = expect(pending).rejects.toThrow('result delivery failed');
		await gate.entered; expect(await jobs.complete(job)).toBe(0);
		gate.resume(); await rejected; await flush();
		expect(metric(m,'inflight')).toBe(0);
		await tick(101); expect(metric(m,'total','timeout') + metric(m,'total','ok')).toBe(0);
	});

	it.each(['clear','destroy'])('ignores a delayed successful outcome after %s releases it', async action => {
		const client = mockPgClient(), m = createMetrics(); const jobs = queue(client,m);
		await jobs.enqueue('work',1); const [job] = await jobs.claim('work');
		const gate = delayedResult(client,'complete',1); const pending = jobs.complete(job); await gate.entered;
		if (action === 'clear') await jobs.clear(); else jobs.destroy();
		gate.resume(); expect(await pending).toBe(1); await flush();
		expect(metric(m,'inflight')).toBe(0); expect(metric(m,'total','ok')).toBe(0);
		await tick(101); expect(metric(m,'total','timeout')).toBe(0);
	});

	it.each(['jobs','tasks','dead-letter'])('rejects %s construction on an ended owned client before registering metrics or timers', async kind => {
		const client = createPgClient({ connectionString:'postgresql://127.0.0.1:1/never-connect', autoShutdown:false });
		const poolQuery = vi.spyOn(client.pool,'query'), poolConnect = vi.spyOn(client.pool,'connect');
		await client.end();
		const m = createMetrics(); const counter = vi.spyOn(m,'counter'), gauge = vi.spyOn(m,'gauge'), histogram = vi.spyOn(m,'histogram');
		const construct = () => kind === 'jobs' ? createJobQueue(client,{metrics:m})
			: kind === 'tasks' ? createTaskRunner(client,{metrics:m}) : createDeadLetter(client,{metrics:m,ttlMs:1000});
		const before = vi.getTimerCount();
		expect(construct).toThrow(expect.objectContaining({code:'PG_CLIENT_CLOSING'}));
		await flush();
		expect(vi.getTimerCount()).toBe(before);
		expect(counter).not.toHaveBeenCalled(); expect(gauge).not.toHaveBeenCalled(); expect(histogram).not.toHaveBeenCalled();
		expect(poolQuery).not.toHaveBeenCalled(); expect(poolConnect).not.toHaveBeenCalled();
	});
});

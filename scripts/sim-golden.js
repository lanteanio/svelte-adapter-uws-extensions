// Run fixed seeds twice against the installed adapter and check what every
// subscriber received. No trace is stored: the adapter owns the wire format
// and the fault schedule, and both can change between compatible versions.
import { runRedisSim, runRedisSimSwarm, runPgSim, runPgSimSwarm } from '../src/sim.js';
import { isMain } from './is-main.js';

const seeds = Array.from({ length: 12 }, (_, i) => String(i + 1));
const base = { instances: 3 };
// Faults that delay, reorder and repeat relay messages but never lose one.
const faultProfile = { reorder: 0.6, duplicate: 0.3, maxJitterMs: 30 };

export const stores = [
	['redis', runRedisSimSwarm, runRedisSim],
	['postgres', runPgSimSwarm, runPgSim]
];

/** The tick numbers each client received, in delivery order. */
function ticksOf(result) {
	return result.clusterFrames.flatMap(({ clients }) => clients.map(frames => frames
		.filter(frame => frame?.topic === 'room' && frame.event === 'tick')
		.map(frame => frame.data.n)));
}

/**
 * Problems found while running every seed on one store, empty when all pass.
 *
 * @param {typeof runRedisSimSwarm} runSwarm
 * @param {typeof runRedisSim} runOne
 */
export async function checkSeeds(runSwarm, runOne) {
	const { summary, runs } = await runSwarm({
		seeds, base, faultMode: 'random', faultProbability: 0.5, faultProfile, checkRatio: 1
	});
	const problems = [];
	let reordered = false, repeated = false;
	if (runs.length !== seeds.length) problems.push(`expected ${seeds.length} runs, got ${runs.length}`);
	if (!summary.ok) problems.push(`the swarm failed: ${JSON.stringify(summary)}`);
	for (const { seed, faulted, violations, reproduced } of runs) {
		if (violations !== 0) problems.push(`seed ${seed}: ${violations} invariant violation(s)`);
		if (reproduced !== true) problems.push(`seed ${seed}: not reproducible`);
		// The swarm reports no frames, so read them from the same run on its own.
		const ticks = ticksOf(await runOne({ ...base, seed, relayFaults: faulted ? faultProfile : {} }));
		const complete = ticks.length === base.instances && ticks.every(received => faulted
			? String([...new Set(received)].sort()) === '0,1,2'
			: String(received) === '0,1,2');
		if (!complete) problems.push(`seed ${seed}: subscribers received ${JSON.stringify(ticks)}`);
		if (!faulted) continue;
		reordered ||= ticks.some(received => received.some((n, i) => n < received[i - 1]));
		repeated ||= ticks.some(received => new Set(received).size < received.length);
	}
	if (!runs.some(run => !run.faulted)) problems.push('no seed ran without faults');
	if (!reordered) problems.push('no fault changed the delivery order');
	if (!repeated) problems.push('no fault repeated a delivery');
	return problems;
}

if (isMain(import.meta)) {
	for (const [name, runSwarm, runOne] of stores) {
		const problems = await checkSeeds(runSwarm, runOne);
		if (problems.length > 0) {
			console.error(`sim-golden ${name}:\n  ${problems.join('\n  ')}`);
			process.exitCode = 1;
		} else {
			console.log(`sim-golden ${name}: ${seeds.length} seeds delivered every tick and reproduced.`);
		}
	}
}

import { describe, it, expect } from 'vitest';
import { checkSeeds, stores } from '../../scripts/sim-golden.js';

describe.each(stores)('fixed simulation seeds on %s', (_name, runSwarm, runOne) => {
	it('delivers every tick, applies the faults and reproduces', async () => {
		expect(await checkSeeds(runSwarm, runOne)).toEqual([]);
	}, 60_000);

	it('reports faults that never reach a subscriber', async () => {
		expect(await checkSeeds(runSwarm, config => runOne({ ...config, relayFaults: {} }))).toEqual([
			'no fault changed the delivery order', 'no fault repeated a delivery'
		]);
	}, 60_000);

	it('reports missing subscribers and lost messages', async () => {
		const silent = await checkSeeds(runSwarm, config => runOne({ ...config, clients: 0 }));
		expect(silent).toContain('seed 1: subscribers received []');
		const lossy = await checkSeeds(runSwarm, config => runOne({ ...config, relayFaults: { drop: 1 } }));
		expect(lossy).toContainEqual(expect.stringMatching(/^seed 1: subscribers received .*\[\]/));
	}, 60_000);

	it('reports missing, violating and irreproducible runs', async () => {
		const altered = change => checkSeeds(async config => {
			const { summary, runs } = await runSwarm(config);
			return { summary, runs: change(runs) };
		}, runOne);
		expect(await altered(runs => runs.slice(1))).toEqual(['expected 12 runs, got 11']);
		expect(await altered(([first, ...rest]) => [{ ...first, violations: 1, reproduced: null }, ...rest])).toEqual([
			'seed 1: 1 invariant violation(s)', 'seed 1: not reproducible'
		]);
	}, 60_000);
});

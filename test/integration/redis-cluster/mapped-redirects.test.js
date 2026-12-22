import { expect, it, onTestFinished, vi } from 'vitest';
import { keySlot } from '../../../src/shared/cluster.js';
import { clusterClient } from '../helpers/cluster-client.js';

const key = 'inttest-mapped-redirect';
const slot = keySlot(key);

it.each([
	['a command', (cluster) => cluster],
	['a command on a duplicate', (cluster) => cluster.duplicate()],
	['a pipeline', (cluster) => cluster, true]
])('follows one MOVED to a mapped address for %s', async (_, pick, pipelined) => {
	const root = clusterClient();
	const client = pick(root);
	onTestFinished(() => { client.disconnect(); root.disconnect(); });
	await client.set(key, 'value', 'EX', 60);

	// Fifty stale routes: a random master is the right one every third time.
	const errors = vi.spyOn(client, 'handleError');
	const other = client.slots.find((route) => route[0] !== client.slots[slot][0]);
	for (let i = 1; i <= 50; i++) {
		client.slots[slot] = [...other];
		if (pipelined) expect(await client.pipeline().get(key).get(key).exec()).toEqual([[null, 'value'], [null, 'value']]);
		else expect(await client.get(key)).toBe('value');
		expect(errors).toHaveBeenCalledTimes(i);
	}
	expect(errors.mock.calls[0][0].message).toMatch(new RegExp('^MOVED ' + slot + ' '));
});

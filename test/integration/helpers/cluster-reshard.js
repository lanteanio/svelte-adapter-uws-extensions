import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';
import { migrateSlotKeys } from './cluster-client.js';

export function slotOwner(slots, slot) {
	return slots.find(([first, last]) => first <= slot && slot <= last)?.[2][2];
}

// Import every physical key. Other stores or another test prefix can share
// this hash slot, and a store may add keys without changing its public API.
export async function importSlotKeys(masters, slot, fromId, toId) {
	const source = masters.get(fromId);
	const destination = masters.get(toId);
	const slots = await source.cluster('SLOTS');
	assert.deepEqual(new Set(masters.keys()), new Set(slots.map(range => range[2][2])), 'missing cluster masters');
	assert.equal(slotOwner(slots, slot), fromId, 'source must currently own slot ' + slot);
	const [host, port] = slots.find(range => range[2][2] === toId)[2];
	assert.equal(await destination.cluster('SETSLOT', slot, 'IMPORTING', fromId), 'OK');
	assert.equal(await source.cluster('SETSLOT', slot, 'MIGRATING', toId), 'OK');
	let moved = 0;
	for (;;) {
		const keys = await source.clusterBuffer('GETKEYSINSLOT', slot, 128);
		if (!keys.length) return moved;
		assert.equal(await migrateSlotKeys(source, destination, { host, port }, keys), 'OK');
		moved += keys.length;
	}
}

export async function finishSlotMigration(masters, slot, fromId, toId) {
	assert.equal(Number(await masters.get(fromId).cluster('COUNTKEYSINSLOT', slot)), 0,
		'source still has keys in slot ' + slot);
	const order = [toId, fromId, ...[...masters.keys()].filter(id => id !== toId && id !== fromId)];
	for (const id of order) {
		assert.equal(await masters.get(id).cluster('SETSLOT', slot, 'NODE', toId), 'OK');
	}

	const deadline = Date.now() + 5000;
	let owners;
	do {
		owners = await Promise.all([...masters.values()].map(async node => slotOwner(await node.cluster('SLOTS'), slot)));
		if (owners.every(owner => owner === toId)) return;
		await delay(25);
	} while (Date.now() < deadline);
	throw new Error('cluster masters disagree on owner of slot ' + slot + ': ' + JSON.stringify(owners) + ', expected ' + toId);
}

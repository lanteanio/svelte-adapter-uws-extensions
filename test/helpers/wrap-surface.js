import { PLATFORM_KEYS } from '../../src/testing/mock-platform.js';

/**
 * Members a bus wrap has whatever its source platform has, and why. Every
 * other forwarded member reads undefined on a wrap whose source lacks it.
 */
export const PROVIDED_ANYWAY = Object.freeze({
	publish: 'the member the bus relays',
	relayCoalesced: 'the bus relays the latest value to other instances itself',
	topic: 'built on the wrap\'s own publish, so a topic helper relays too',
	now: 'falls back to the runtime clock',
	monotonic: 'falls back to the runtime clock',
	random: 'falls back to the runtime RNG',
	hlc: 'falls back to a process-local HLC',
	protection: 'reads \'normal\'',
	closedWsAborts: 'reads 0',
	traceContext: 'reads null'
});

/**
 * What an adapter keeps on its platform besides the contract and a bus wrap
 * leaves out, and why. Symbols are named by their description. Anything else
 * that turns up there has to be passed on by both wraps or get a line here.
 */
export const LEFT_OUT = Object.freeze({
	relayPublishWire: 'how the adapter delivers a wire frame of a sibling worker',
	'adapter-uws.platform.revoked-unsubscribe': 'read from the connection\'s own platform',
	'adapter-uws.platform.release-membership': 'read from the connection\'s own platform',
	'adapter-uws.platform.cohort-join': 'read from the connection\'s own platform',
	'adapter-uws.platform.cohort-leave': 'read from the connection\'s own platform',
	'svelte-adapter-uws.platform.cursor-move-dispatch': 'read from the connection\'s own platform',
	'adapter-uws.platform.replay-authority': 'the in-memory replay buffer binds to the server its frame reaches',
	'adapter-uws.platform.sync-topic-epoch': 'the in-memory replay buffer binds to the server its frame reaches'
});

/**
 * The names on `platform` that are not in the adapter contract, that `wrapped`
 * does not pass on, and that LEFT_OUT does not explain. The controls of the
 * adapter's test server start with two underscores and are not counted.
 *
 * @param {any} platform
 * @param {any} wrapped
 * @returns {string[]}
 */
export function hiddenMembers(platform, wrapped) {
	const hidden = new Set();
	for (let object = platform; object && object !== Object.prototype; object = Object.getPrototypeOf(object)) {
		for (const key of Reflect.ownKeys(object)) {
			const name = typeof key === 'symbol' ? key.description ?? '' : key;
			if (FORWARDED.includes(key) || name.startsWith('__') || Object.hasOwn(LEFT_OUT, name)) continue;
			if (platform[key] !== undefined && wrapped[key] === undefined) hidden.add(name);
		}
	}
	return [...hidden];
}

/** Every member of the installed adapter contract participates in the drift gate. */
export const FORWARDED = PLATFORM_KEYS;

/**
 * The forwarded members whose kind differs between a platform and its wrap,
 * given each as `{ member: kind }` (a kind is what `typeof` reads, or 'null';
 * a member missing from the map reads 'undefined'). A member in
 * PROVIDED_ANYWAY that the platform lacks is the wrap's own and not compared.
 *
 * @param {Record<string, string>} platformKinds
 * @param {Record<string, string>} wrapKinds
 * @returns {string[]} one line per mismatch
 */
export function wrapMismatches(platformKinds, wrapKinds) {
	const wrong = [];
	for (const key of FORWARDED) {
		const source = platformKinds[key] ?? 'undefined';
		const forwarded = wrapKinds[key] ?? 'undefined';
		if (source === 'undefined' && Object.hasOwn(PROVIDED_ANYWAY, key)) continue;
		if (forwarded !== source) wrong.push(key + ': platform ' + source + ', wrap ' + forwarded);
	}
	return wrong;
}

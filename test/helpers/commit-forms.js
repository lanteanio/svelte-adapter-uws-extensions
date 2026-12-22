const codec = (shared) => ({ capability: shared ? 'demo' : 'state', schemaVersion: 1, shared, encode: () => new Uint8Array([1]) });

/**
 * Every way to publish with an onCommit callback, by name. `receipt(name)`
 * returns the options that carry the callback of that form. The local forms
 * skip the relay.
 */
export function commitForms(platform, receipt) {
	const entry = (options) => [{ topic: 'room', event: 'ping', data: {}, options }];
	const local = (name) => ({ ...receipt(name), relay: false });
	return {
		publish: () => platform.publish('room', 'ping', {}, receipt('publish')),
		'local publish': () => platform.publish('room', 'ping', {}, local('local publish')),
		'batch entry': () => platform.batch(entry(receipt('batch entry'))),
		'local batch entry': () => platform.batch(entry(local('local batch entry'))),
		'batch call': () => platform.batch(entry(), receipt('batch call')),
		'publishBatched entry': () => platform.publishBatched(entry(receipt('publishBatched entry'))),
		'local publishBatched entry': () => platform.publishBatched(entry(local('local publishBatched entry'))),
		'publishBatched call': () => platform.publishBatched(entry(), receipt('publishBatched call')),
		publishWire: () => platform.publishWire('room', 'ping', {}, codec(true), receipt('publishWire')),
		'stateful publishWire': () => platform.publishWire('room', 'ping', {}, codec(false), receipt('stateful publishWire')),
		publishWireBatch: () => platform.publishWireBatch('room', 'ping', [{ data: {} }], codec(false), receipt('publishWireBatch'))
	};
}

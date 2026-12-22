import { execFile } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import { describe, expect, it, vi } from 'vitest';
import { handleRejection, notify, synchronous, synchronousMapper } from '../../src/shared/callbacks.js';

const run = promisify(execFile);
const fixture = fileURLToPath(new URL('../fixtures/async-callbacks.mjs', import.meta.url));

// Every callback an application can pass, by the module that calls it. Each one
// rejects in a child process that ends on the first unhandled rejection.
const callbacks = {
	clock: ['isLeader', 'onDrift', 'onError', 'onSample', 'onTrip', 'onWarn'],
	'clock-skew': ['onError', 'onFence', 'onSkew', 'onTrip', 'onWarn'],
	leader: ['mapKey', 'onError'],
	'topic-broadcast': ['onError', 'request handler'],
	breaker: ['observer failure', 'observer success', 'onStateChange', 'subscribe'],
	'custom breaker': [
		'cursor', 'dead-letter', 'groups', 'guard', 'idempotency', 'lock', 'pg replay', 'presence', 'pubsub',
		'ratelimit', 'registry', 'replay', 'sharded', 'topic-broadcast', 'withBreaker'
	],
	pubsub: ['mitigation', 'onDegraded', 'onRecovered', 'policy.onDegraded', 'policy.onRecovered', 'recovery'],
	'sharded-pubsub': ['shardKey', 'subscribersOf'],
	'commit receipts': ['pubsub', 'sharded'].flatMap((bus) => [
		'batch call', 'batch entry', 'local batch entry', 'local publish', 'local publishBatched entry', 'publish', 'publishBatched call',
		'publishBatched entry', 'publishWire', 'publishWireBatch', 'stateful publishWire'
	].map((form) => bus + ' ' + form)),
	presence: ['onChange', 'select'],
	cursor: ['position', 'select', 'viewport position'],
	'publish-rate': ['onPublishRate', 'subjects'],
	groups: ['mapTopic', 'onClose', 'onFull', 'onJoin', 'onLeave'],
	ratelimit: ['composite tenant', 'dimension keyBy', 'keyBy', 'tenant'],
	lock: ['mapKey'],
	registry: ['attributes', 'identify', 'identifyIdentity', 'sessionIdentify'],
	revocation: ['heldIdentities', 'key'],
	session: ['forgetIdentity', 'forgetUserId', 'identify'],
	'redis stores': ['dead letters', 'replay', 'shared tenant', 'shared user', 'stream replay'],
	'postgres stores': ['dead letters', 'replay', 'shared tenant', 'shared user'],
	tasks: ['backoff', 'forgetIdentity', 'forgetUserId', 'mapTask', 'on', 'onStateChange'],
	jobs: ['mapQueue'],
	notify: ['parse'],
	crdt: ['hasTopic', 'onSyncReply', 'onSyncRequest', 'onUpdate'],
	admission: ['class rule', 'rateOf', 'tripped'],
	prometheus: ['cluster mapTopic', 'collect', 'mapTopic', 'wired mapTopic'],
	diagnostics: ['sink'],
	sim: ['onResult']
};

describe('application callbacks that reject', () => {
	it.each(Object.entries(callbacks))('%s survives them', async (module, expected) => {
		const { stdout } = await run(process.execPath, ['--unhandled-rejections=strict', fixture, module], { timeout: 30_000 });
		expect(JSON.parse(stdout.trim().split(/\r?\n/).at(-1))).toEqual(expected);
	}, 35_000);
});

describe('callback helpers', () => {
	it('notify calls the callback before it returns and contains a throw', () => {
		const calls = [];
		notify((...args) => { calls.push(args); throw new Error('failed'); }, 1, 'two');
		expect(calls).toEqual([[1, 'two']]);
	});

	it('handleRejection reports a rejection once and leaves other values alone', async () => {
		const report = vi.fn();
		for (const value of [undefined, null, 0, 'text', {}, Promise.resolve(1)]) handleRejection(value, report);
		const error = new Error('failed');
		handleRejection(Promise.reject(error), report);
		await new Promise((resolve) => setImmediate(resolve));
		expect(report.mock.calls).toEqual([[error]]);
	});

	it('synchronous keeps arguments, receiver, result and throws', () => {
		const wrapped = synchronous(function (...args) { return [this, args]; });
		const receiver = { wrapped };
		expect(receiver.wrapped('a', undefined)).toEqual([receiver, ['a', undefined]]);
		expect(receiver.wrapped()).toEqual([receiver, []]);
		expect(() => synchronous(() => { throw new Error('failed'); })()).toThrow('failed');
		expect(synchronous(undefined)).toBe(undefined);
		expect(synchronous('ip')).toBe('ip');
	});

	it('synchronousMapper keeps the topic, result and throws', () => {
		expect(synchronousMapper((topic) => topic + '!')('room')).toBe('room!');
		expect(synchronousMapper(() => null)('room')).toBe(null);
		expect(() => synchronousMapper(() => { throw new Error('failed'); })('room')).toThrow('failed');
		expect(synchronousMapper(undefined)).toBe(undefined);
	});
});

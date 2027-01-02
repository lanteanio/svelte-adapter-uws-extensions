// V8 makes a function that is written on the right side of an assignment to a
// property an old object at once. What it refers to then stays until a full
// collection, which for a function of one call is a payload of each call.

import { setFlagsFromString } from 'node:v8';
import { expect, it } from 'vitest';
import { createPoolOperations } from '../../src/postgres/_pool-operations.js';
import { createPubSubBus } from '../../src/redis/pubsub.js';
import { createShardedBus } from '../../src/redis/sharded-pubsub.js';
import { ANSWERED_WITH_ERROR, ScriptWrite } from '../../src/shared/script-write.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { mockRedisClient } from '../helpers/mock-redis.js';

setFlagsFromString('--allow-natives-syntax');
const isYoung = new Function('value', 'return %InYoungGeneration(value)');
setFlagsFromString('--no-allow-natives-syntax');

it('tells the two forms apart', () => {
	const target = {};
	target.assigned = () => target;
	const named = () => target;
	target.named = named;
	expect([isYoung(target.assigned), isYoung(target.named)]).toEqual([false, true]);
});

it('a script that writes', () => {
	const command = { toWritable() { return ''; } };
	new ScriptWrite().follow(command);
	expect([command.toWritable, command[ANSWERED_WITH_ERROR]].map(isYoung)).toEqual([true, true]);
});

it('a connection that is checked out of the PostgreSQL pool', async () => {
	const connection = { on() {}, removeListener() {}, release() {} };
	const pool = { connect: async () => connection };
	const checkedOut = await createPoolOperations(pool, 10, undefined, error => error).connect();
	expect(isYoung(checkedOut.release)).toBe(true);
});

it.each([['pub/sub', createPubSubBus], ['sharded', createShardedBus]])('a %s publish that reports its commit', (_, create) => {
	const platform = mockPlatform();
	let handed;
	platform.publish = (topic, event, data, options) => { handed = options.onCommit; return true; };
	const bus = create(mockRedisClient());
	try {
		bus.wrap(platform).publish('room', 'msg', { text: 'hi' }, { onCommit() {} });
		expect(isYoung(handed)).toBe(true);
	} finally { bus.deactivate?.(); }
});

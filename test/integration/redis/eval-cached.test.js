// Two copies of this package on one ioredis client, as two server bundles that
// were given the same connection. The query string loads the second copy.
import { expect, it, vi } from 'vitest';
import { createBackendClient } from '../helpers/backend.js';
import { countRedisIO } from '../../helpers/redis-io-counter.js';
import { CONSUME_SCRIPT } from '../../../src/redis/token-bucket-script.js';
import * as A from '../../../src/shared/eval-cached.js';
import * as B from '../../../src/shared/eval-cached.js?copy=2';
import * as writesA from '../../../src/shared/script-write.js';
import * as writesB from '../../../src/shared/script-write.js?copy=2';

const prefix = 'cached:';
const key = '{shared}:counter';

async function connect(onTestFinished) {
	const client = createBackendClient({ options: { keyPrefix: prefix } });
	onTestFinished(() => client.quit());
	await client.redis.ping();
	await client.redis.del(key);
	return client.redis;
}

async function flushScripts(redis) {
	await Promise.all((redis.isCluster ? redis.nodes('master') : [redis]).map((node) => node.script('FLUSH')));
}

for (const [order, first, second] of [['A then B', A, B], ['B then A', B, A]]) {
	it(`runs each copy's own script, directly and in a pipeline, also after NOSCRIPT (${order})`, async ({ onTestFinished }) => {
		expect(first.evalCachedName).not.toBe(second.evalCachedName);
		const redis = await connect(onTestFinished);
		const define = vi.spyOn(redis, 'defineCommand');
		const left = 'return {17, KEYS[1], #KEYS, ARGV[1]}';
		const right = 'return {23, KEYS[1], #KEYS, ARGV[1]}';
		const a = [17, prefix + key, 1, 'value'];
		const b = [23, prefix + key, 1, 'value'];
		const direct = async () => {
			expect(await first.evalCached(redis, left, 1, key, 'value')).toEqual(a);
			expect(await second.evalCached(redis, right, 1, key, 'value')).toEqual(b);
			expect(await first.evalCached(redis, left, 2, key, '{shared}:other', 'next')).toEqual([17, prefix + key, 2, 'next']);
		};
		await direct();
		await flushScripts(redis);
		await direct();
		await flushScripts(redis);
		const x = first.evalCachedName(redis, left);
		const y = second.evalCachedName(redis, right);
		expect(await redis.pipeline()[x](1, key, 'value')[y](1, key, 'value')[x](1, key, 'value').exec())
			.toEqual([[null, a], [null, b], [null, a]]);
		expect(define).toHaveBeenCalledTimes(2);
	});

	it(`gives the last point to the first caller after SCRIPT FLUSH (${order})`, async ({ onTestFinished }) => {
		const redis = await connect(onTestFinished);
		const view = countRedisIO({ redis }).client.redis;
		const args = [1, key, 2, 60000, 1, 0];
		expect((await first.evalCached(redis, CONSUME_SCRIPT, ...args)).slice(0, 2)).toEqual([1, 1]);
		await flushScripts(redis);
		// The second copy loads now, on a proxy of the same client.
		const x = first.evalCachedName(redis, CONSUME_SCRIPT);
		const y = second.evalCachedName(view, CONSUME_SCRIPT);
		const replies = await redis.pipeline()[x](...args)[y](...args).exec();
		expect(replies.map(([error, reply]) => error ?? reply[0])).toEqual([1, 0]);
	});
}

it('leaves the commands of the application and of older copies alone', async ({ onTestFinished }) => {
	const redis = await connect(onTestFinished);
	redis.defineCommand('ecmd0', { lua: 'return "before"' });
	const name = A.evalCachedName(redis, 'return "cached"');
	redis.defineCommand('ecmd1', { lua: 'return "after"' });
	expect(await redis.pipeline().ecmd0(1, key)[name](1, key).ecmd1(1, key).exec())
		.toEqual([[null, 'before'], [null, 'cached'], [null, 'after']]);
});

it('follows the writes of both copies on a shared definition', async ({ onTestFinished }) => {
	const redis = await connect(onTestFinished);
	const script = 'return {redis.call("INCR", KEYS[1]), #ARGV}';
	let count = 0;
	for (const copy of [writesA, writesB, writesA, writesB]) {
		await flushScripts(redis);
		const write = new copy.ScriptWrite();
		const sent = vi.spyOn(write, 'sent');
		expect(await copy.evalWrite(redis, write, script, 1, key)).toEqual([++count, 0]);
		expect(sent).toHaveBeenCalledTimes(count === 1 ? 1 : 2); // EVAL, later EVALSHA then EVAL
		expect(write.failedUnapplied(new Error('lost reply'))).toBe(false);
	}
	await redis.set(key, 'text');
	for (const copy of [writesA, writesB]) {
		const write = new copy.ScriptWrite();
		const error = await copy.evalWrite(redis, write, script, 1, key).catch((e) => e);
		expect(error.message).toMatch(/not an integer/);
		expect(write.failedUnapplied(error)).toBe(true);
	}
});

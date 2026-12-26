import { afterEach, expect, it } from 'vitest';
import { mockRedisClient } from '../../src/testing/mock-redis.js';
import { createDeadLetter } from '../../src/redis/dead-letter.js';
import { createDistributedSession } from '../../src/redis/session.js';
import { createReplayTopics } from '../../src/redis/_replay-topics.js';
import { COUNT_SCRIPT, FINALIZE_JOIN_SCRIPT, JOIN_SCRIPT, LEAVE_SCRIPT, UPDATE_SCRIPT } from '../../src/redis/presence/lua.js';
import { LEASE_RENEW_SCRIPT, LEASE_RELEASE_SCRIPT } from '../../src/shared/lease-scripts.js';
import { OWNERSHIP_SCRIPT } from '../../src/redis/_idempotency-ownership.js';
import { resetRuntimeEnv, setRuntimeEnv } from '../../src/shared/runtime.js';

afterEach(() => resetRuntimeEnv());

it('matches Redis cjson precision and surrogate handling in keys and values', async () => {
	const { redis } = mockRedisClient();
	const roundTrip = data => redis.eval('return cjson.encode(cjson.decode(ARGV[1]))', 0, JSON.stringify(data));
	for (const bad of [{ a: ['\ud83d'] }, { ['\ude00']: true }]) {
		await expect(roundTrip(bad)).rejects.toThrow('invalid unicode escape');
	}
	const good = { name: '\ud83d\ude00', escaped: '\\ud83d', nul: '\0' };
	expect(JSON.parse(await roundTrip({ ...good, n: Number.MAX_SAFE_INTEGER, d: 0.1234567890123456, a: [] })))
		.toEqual({ ...good, n: 9007199254741000, d: 0.12345678901235, a: {} });
});

it('answers redis.sha1hex like the server', async () => {
	const { redis } = mockRedisClient();
	expect(await redis.eval('return redis.sha1hex(ARGV[1])', 0, 'abc')).toBe('a9993e364706816aba3e25717850c26c9cd0d89d');
});

it('executes a changed Lua body through EVAL, EVALSHA and a defined command', async () => {
	const { redis } = mockRedisClient();
	const script = "local n = tonumber(ARGV[1]) * 2; redis.call('SET', KEYS[1], n); return n";
	const digest = await redis.script('LOAD', script);
	expect(await redis.script('EXISTS', digest)).toEqual([1]);
	expect(await redis.evalsha(digest, 1, 'n', '12')).toBe(24);
	expect(await redis.get('n')).toBe('24');
	const changed = script.replace('* 2', '* 3');
	redis.defineCommand('triple', { lua: changed });
	expect(await redis.triple(1, 'n', '12')).toBe(36);
	await redis.script('FLUSH');
	await expect(redis.evalsha(digest, 1, 'n', '1')).rejects.toThrow('NOSCRIPT');
});

it('distinguishes live HKEYS from expired, unreclaimed HLEN fields in the production presence scripts', async () => {
	let time = 100;
	setRuntimeEnv({ clock: { wallEpoch: () => time } }, { force: true });
	for (const mutant of [false, true]) {
		const { redis } = mockRedisClient();
		await redis.hset('instances', 'departed', 1, 'stale', 1);
		await redis.hpexpire('instances', 1, 'FIELDS', 1, 'stale');
		await redis.hset('roster', 'user', 'row');
		time += 2;
		const count = mutant ? COUNT_SCRIPT.replace("#redis.call('HKEYS'", "redis.call('HLEN'") : COUNT_SCRIPT;
		expect(await redis.eval(count, 1, 'instances')).toBe(mutant ? 2 : 1);
		const leave = mutant ? LEAVE_SCRIPT.replace("#redis.call('HKEYS'", "redis.call('HLEN'") : LEAVE_SCRIPT;
		expect(await redis.eval(leave, 2, 'instances', 'roster', 'departed', 'user')).toBe(mutant ? 0 : 1);
	}
});

it('executes the ownership cleanup and both lease guards from their actual Lua', async () => {
	let time = 100;
	setRuntimeEnv({ clock: { wallEpoch: () => time } }, { force: true });
	for (const mutant of [false, true]) {
		const { redis } = mockRedisClient();
		await redis.hset('index', '@unarmed', '1', '@expires', '10000', 'owner', 'uprimary', 'stale', 'aother');
		await redis.hpexpire('index', 1, 'FIELDS', 1, 'stale');
		time += 2;
		const ownership = mutant ? OWNERSHIP_SCRIPT.replace("return fields.err ~= nil or #fields > 2", "return count > 2") : OWNERSHIP_SCRIPT;
		expect(await redis.eval(ownership, 1, 'index', 'drop', 'owner', 'primary')).toBe(1);
		expect(await redis.exists('index')).toBe(mutant ? 1 : 0);
		await redis.set('lease', 'winner', 'PX', 10);
		const guard = body => mutant ? body.replace('v == ARGV[1]', 'true') : body;
		expect(await redis.eval(guard(LEASE_RENEW_SCRIPT), 1, 'lease', 'stale', 1000)).toBe(mutant ? 1 : 0);
		expect(await redis.pttl('lease')).toBe(mutant ? 1000 : 10);
		expect(await redis.eval(guard(LEASE_RELEASE_SCRIPT), 1, 'lease', 'stale')).toBe(mutant ? 1 : 0);
		expect(await redis.get('lease')).toBe(mutant ? null : 'winner');
	}
});

it('examines up to 32 physical ownership fields and defers larger hashes to their deadline', async () => {
	let time = 100;
	setRuntimeEnv({ clock: { wallEpoch: () => time } }, { force: true });
	const extended = OWNERSHIP_SCRIPT.replace('if count > 32 then return true end', 'if count > 33 then return true end');
	expect(extended).not.toBe(OWNERSHIP_SCRIPT);
	for (const [script, threshold] of [[OWNERSHIP_SCRIPT, 32], [extended, 33]]) {
		for (const count of [32, 33, 34]) {
			const { redis } = mockRedisClient();
			const stale = Array.from({ length: count - 2 }, (_, i) => 'expired-' + i);
			await redis.hset('index', '@unarmed', '1', '@expires', '10000', 'owner', 'uprimary', ...stale.flatMap(field => [field, 'aold']));
			await redis.hpexpire('index', 1, 'FIELDS', stale.length, ...stale);
			time += 2;
			expect(await redis.eval(script, 1, 'index', 'drop', 'owner', 'primary')).toBe(1);
			expect(await redis.exists('index')).toBe(count > threshold ? 1 : 0);
			if (count > threshold) expect(await redis.pttl('index')).toBe(10000 - time);
		}
	}
});

it('executes a loaded library against the same keyspace and preserves it when replacement fails', async () => {
	const { redis } = mockRedisClient();
	const lib = "#!lua name=counter\nlocal increment=2\nredis.register_function('next', function(keys,args) return redis.call('SET', keys[1], tonumber(args[1])+increment) end)";
	expect(await redis.function('LOAD', lib)).toBe('counter');
	expect(await redis.fcall('next', 1, 'key', 5)).toBe('OK');
	expect(await redis.get('key')).toBe('7');
	await expect(redis.function('LOAD', 'REPLACE', lib + '\nerror("invalid library")')).rejects.toThrow('invalid library');
	await redis.fcall('next', 1, 'key', 8);
	expect(await redis.get('key')).toBe('10');
	await redis.function('DELETE', 'counter');
	await expect(redis.fcall('next', 1, 'key', 1)).rejects.toThrow('Function not found');
});

// Capture scripts through the same registration/evaluation paths as the stores.
function capture(client) {
	const calls = [];
	const evalScript = client.redis.eval;
	client.redis.eval = (source, ...args) => { calls.push([source, ...args]); return evalScript(source, ...args); };
	return marker => {
		const call = calls.find(([source]) => source.includes('-- ' + marker));
		expect(call, marker).toBeDefined();
		return call;
	};
}

it('executes the dead-letter capture and removal bodies', async () => {
	const client = mockRedisClient();
	const script = capture(client);
	const store = createDeadLetter(client, { ttlMs: 10000 });
	const id = await store.add({ webhookId: 'w', topic: 'room' });
	await store.remove(id);
	const [add, ...addArgs] = script('DLQ_ADD');
	const [drop, ...dropArgs] = script('DLQ_DROP');
	const recordsKey = addArgs[2]; // KEYS[2], after numKeys and the sequence key
	for (const mutant of [false, true]) {
		const { redis } = mockRedisClient();
		const changed = add.replace("redis.call('INCR', KEYS[1])", "if true then return {'skipped', 0, 0} end");
		expect(await redis.eval(mutant ? changed : add, ...addArgs)).toEqual(mutant ? ['skipped', 0, 0] : ['1', 0, 1]);
		expect(await redis.hlen(recordsKey)).toBe(mutant ? 0 : 1);
		const [victim] = await redis.eval(add, ...addArgs);
		const changedDrop = drop.replace('removed = removed + drop(ARGV[i])', 'removed = removed + 0');
		expect(await redis.eval(mutant ? changedDrop : drop, ...dropArgs.slice(0, -1), victim)).toBe(mutant ? 0 : 1);
		expect(await redis.hexists(recordsKey, victim)).toBe(mutant ? 1 : 0);
	}
});

it('executes the session adoption guard that protects a replacement record', async () => {
	const client = mockRedisClient();
	const script = capture(client);
	const legacy = createDistributedSession(client);
	await legacy.set('session', { tenantId: 'tenant', userId: 'user' });
	const qualified = createDistributedSession(client, { forgetIdentity: value => value });
	await qualified.touch('session');
	const [adopt] = script('SESSION_SWAP_RECORD');
	for (const mutant of [false, true]) {
		const { redis } = mockRedisClient();
		await redis.set('record', 'replacement');
		const changed = adopt.replace("redis.call('GET', KEYS[1]) == ARGV[1]", 'true');
		expect(await redis.eval(mutant ? changed : adopt, 1, 'record', 'earlier', 'adopted', 3000)).toBe(mutant ? 1 : 0);
		expect(await redis.get('record')).toBe(mutant ? 'adopted' : 'replacement');
	}
});

it('executes registry reserve, guarded eviction and orphan probe from the production replay path', async () => {
	const client = mockRedisClient();
	const script = capture(client);
	const topics = createReplayTopics(client, { maxTopics: 1 });
	await client.redis.set(topics.keys.seq('prior'), '1');
	await topics.register('first');
	await new Promise(resolve => setImmediate(resolve));
	await topics.register('second');
	const [reserve] = script('REPLAY_TOPIC_RESERVE');
	const [evict] = script('REPLAY_TOPIC_EVICT');
	const [probe] = script('REPLAY_SEED_PROBE');
	for (const mutant of [false, true]) {
		const { redis } = mockRedisClient();
		const changedReserve = reserve.replace("redis.call('zadd', registryKey, nowMs, topic)", "redis.call('zadd', registryKey, nowMs, 'other')");
		await redis.eval(mutant ? changedReserve : reserve, 3, 'seed', 'registry', 'dropped', 'topic', '10', '2');
		expect(await redis.zrange('registry', 0, -1)).toEqual([mutant ? 'other' : 'topic']);
		await redis.set('used', '100');
		const changedEvict = evict.replace('if used > seen then', 'if false then');
		const keys = ['seq', 'buf', 'stream', 'epoch', 'used', 'state'];
		expect(await redis.eval(mutant ? changedEvict : evict, keys.length, ...keys, '50')).toEqual(mutant ? [0, 1, ''] : [1, 100]);
		await redis.set('buf', 'residue');
		const changedProbe = probe.replace("if redis.call('exists', KEYS[1]) == 0 then", 'if false then');
		expect(await redis.eval(mutant ? changedProbe : probe, keys.length, ...keys)).toBe(mutant ? -1 : -2);
		expect(await redis.get('buf')).toBe(mutant ? 'residue' : null);
	}
});

it('PERSIST cannot resurrect an expired scalar or collection', async () => {
	let time = 100;
	setRuntimeEnv({ clock: { wallEpoch: () => time } }, { force: true });
	const { redis } = mockRedisClient();
	await redis.set('scalar', 'old', 'PX', 10);
	await redis.hset('hash', 'field', 'old');
	await redis.pexpire('hash', 10);
	time += 20;
	expect(await redis.eval("return redis.call('PERSIST', KEYS[1])", 1, 'scalar')).toBe(0);
	expect(await redis.persist('hash')).toBe(0);
	expect(await redis.get('scalar')).toBeNull();
	expect(await redis.hkeys('hash')).toEqual([]);
});

it('refuses Redis commands during library registration and keeps the previous functions and data', async () => {
	const { redis } = mockRedisClient();
	await redis.function('LOAD', "#!lua name=first\nredis.register_function('get_value',function() return 7 end)");
	const failed = "#!lua name=first\nredis.call('SET','side-effect','value'); error('replacement failed')";
	await expect(redis.function('LOAD', 'REPLACE', failed)).rejects.toThrow('unavailable during library registration');
	expect(await redis.get('side-effect')).toBeNull();
	expect(await redis.fcall('get_value', 0)).toBe(7);
});

it.each(['eval', 'fcall'])('%s publishes after all its writes, including writes before an error', async mode => {
	const client = mockRedisClient();
	const { redis } = client;
	const sub = client.duplicate();
	const observations = [];
	sub.on('message', () => observations.push(redis.get('state')));
	await sub.subscribe('events');
	const body = "redis.call('PUBLISH', 'events', 'refresh'); redis.call('SET', 'state', ARGV[1]); if ARGV[2] == 'fail' then error('script failed') end";
	if (mode === 'fcall') await redis.function('LOAD', "#!lua name=atomic\nredis.register_function('atomic_write', function(KEYS, ARGV) " + body + ' end)');
	const invoke = (...args) => mode === 'eval' ? redis.eval(body, 0, ...args) : redis.fcall('atomic_write', 0, ...args);
	await invoke('committed', 'ok');
	await expect(invoke('written before error', 'fail')).rejects.toThrow('script failed');
	expect(await Promise.all(observations)).toEqual(['committed', 'written before error']);
});

it('rejects malformed, trailing and non-object patches in UPDATE_SCRIPT without writing', async () => {
	const { redis } = mockRedisClient();
	const topic = 'presence:topic:{room}';
	const pending = 'presence:pending:{room}';
	const badPatches = [
		'{"x":1',
		'{"x":1} trailing',
		'[1,2]',
		'{"x":1,}',
		'{"x":bad}',
		'{"x":01}',
		'{"x":[1,]}',
		'{"x":"\\z"}',
		'{"x":"\u0001"}',
		'"scalar"',
		'123',
		'null',
		''
	];
	for (const initial of [
		JSON.stringify({ data: { id: 'alice' }, ts: 10 }),
		JSON.stringify({ data: { id: 'alice' }, ts: 10, fields: { keep: 'ok' } })
	]) {
		await redis.hset(topic, 'alice', initial);
		await redis.hset(pending, 'alice', JSON.stringify({ epoch: 'e1', version: 1, committedVersion: 1, ts: 10, identity: '{"id":"alice"}', revision: 1 }));
		for (const patch of badPatches) {
			expect(await redis.eval(UPDATE_SCRIPT, 1, topic, 'alice', patch, '20', '60000', '0'), patch).toBe(0);
			expect(await redis.hget(topic, 'alice')).toBe(initial);
			expect(await redis.eval(UPDATE_SCRIPT, 2, topic, pending, 'alice', patch, '20', '60000', '0', 'e1'), patch).toBe(0);
			expect(await redis.hget(topic, 'alice')).toBe(initial);
			expect(JSON.parse(await redis.hget(pending, 'alice')).revision).toBe(1);
		}
	}
	// Valid edge-case patches (lone surrogate, DEL byte, empty array/object, outer whitespace) still merge cleanly.
	const good = ' {"tag":"a\\ud83d\x7f","arr":[],"obj":{}} ';
	expect(await redis.eval(UPDATE_SCRIPT, 2, topic, pending, 'alice', good, '30', '60000', '0', 'e1')).toBe(30);
	expect(JSON.parse(await redis.hget(topic, 'alice')).fields).toEqual({ keep: 'ok', tag: 'a\ud83d\x7f', arr: [], obj: {} });

	// Duplicate keys and escaped keys in existing fields cannot shadow a subsequent single-key update.
	await redis.hset(topic, 'alice', JSON.stringify({ data: { id: 'alice' }, ts: 30 }));
	expect(await redis.eval(UPDATE_SCRIPT, 1, topic, 'alice', '{"a":1,"a":2}', '31', '60000', '0')).toBe(1);
	expect(await redis.eval(UPDATE_SCRIPT, 1, topic, 'alice', '{"a":"updated"}', '32', '60000', '0')).toBe(1);
	expect(JSON.parse(await redis.hget(topic, 'alice')).fields).toEqual({ a: 'updated' });

	await redis.hset(topic, 'alice', '{"data":{"id":"alice"},"ts":32,"fields":{"a":1,"a" : 2}}');
	expect(await redis.eval(UPDATE_SCRIPT, 1, topic, 'alice', '{"a":"spaced"}', '33', '60000', '0')).toBe(1);
	expect(JSON.parse(await redis.hget(topic, 'alice')).fields).toEqual({ a: 'spaced' });

	await redis.hset(topic, 'alice', '{"data":{"id":"alice"},"ts":32,"fields":{"a":1,"\\u0061":2}}');
	expect(await redis.eval(UPDATE_SCRIPT, 1, topic, 'alice', '{"a":"fresh"}', '33', '60000', '0')).toBe(1);
	expect(JSON.parse(await redis.hget(topic, 'alice')).fields).toEqual({ a: 'fresh' });

	// DEL (\x7f) and \u007f canonicalize to the same key and string value in both UPDATE_SCRIPT and sameIdentity.
	await redis.hset(topic, 'alice', '{"data":{"id":"alice"},"ts":33,"fields":{"k\\u007f":1}}');
	expect(await redis.eval(UPDATE_SCRIPT, 1, topic, 'alice', '{"k\x7f":2}', '34', '60000', '0')).toBe(1);
	const rawDel = await redis.hget(topic, 'alice');
	expect(rawDel).not.toContain('k\\u007f');
	expect(JSON.parse(rawDel).fields).toEqual({ 'k\x7f': 2 });
});

it('compares deeply nested legacy identities in JOIN_SCRIPT and FINALIZE_JOIN_SCRIPT without quadratic work', async () => {
	const nest = (depth, leaf) => '{"id":"alice","n":' + '{"a":'.repeat(depth) + leaf + '}'.repeat(depth) + '}';
	const { redis } = mockRedisClient();
	const keys = ['presence:user:{room}:alice', 'presence:topic:{room}', 'presence:pending:{room}'];
	for (const depth of [250, 500, 750]) {
		const sameA = nest(depth, '{"x":1,"y":[]}');
		const sameB = nest(depth, '{"y":[],"x":1}');
		const diff = nest(depth, '{"x":2,"y":[]}');
		await redis.del(...keys);
		await redis.hset(keys[0], 'inst', 'tok0');
		await redis.hset(keys[1], 'alice', JSON.stringify({ data: JSON.parse(sameB), ts: 10 }));
		await redis.hset(keys[2], 'alice', JSON.stringify({ epoch: 'e1', version: 1, committedVersion: 1, ts: 10, identity: sameA, revision: 1 }));
		const sameJoin = await redis.eval(JOIN_SCRIPT, 3, ...keys, 'inst', 'alice', '{"data":' + sameA + ',"ts":20}', '20', '60000', 'tok1', '0', '');
		expect(sameJoin[6]).toBe(1); // Equivalent reordered identity: revision not bumped by legacy fence.
		const sameFin = await redis.eval(FINALIZE_JOIN_SCRIPT, 3, ...keys, 'inst', 'alice', 'tok1', 'e1', '2', sameA, '20', '60000', '0');
		expect(sameFin[4]).toBe(20);

		await redis.hset(keys[1], 'alice', '{"data":' + diff + ',"ts":20}');
		const diffJoin = await redis.eval(JOIN_SCRIPT, 3, ...keys, 'inst', 'alice', '{"data":' + sameA + ',"ts":30}', '30', '60000', 'tok2', '0', '');
		expect(diffJoin[6]).toBe(21); // Mutated leaf detected and fenced cleanly.
	}
	// Beyond the 1000-level cap, comparison bails out boundedly and fences instead of stalling.
	const deepA = nest(1100, '1');
	const deepB = nest(1100, ' 1 ');
	await redis.del(...keys);
	await redis.hset(keys[0], 'inst', 'tok0');
	await redis.hset(keys[1], 'alice', '{"data":' + deepB + ',"ts":10}');
	await redis.hset(keys[2], 'alice', JSON.stringify({ epoch: 'e1', version: 1, committedVersion: 1, ts: 10, identity: deepA, revision: 1 }));
	const cappedJoin = await redis.eval(JOIN_SCRIPT, 3, ...keys, 'inst', 'alice', '{"data":' + deepA + ',"ts":20}', '20', '60000', 'tok1', '0', '');
	expect(cappedJoin[6]).toBe(2);
});

// How the commands of one turn leave: in how many writes, in which order, and when.

import { createServer } from 'node:net';
import { afterEach, expect, it } from 'vitest';
import { createRedisClient } from '../../src/redis/index.js';
import { inOneWrite } from '../../src/shared/redis-writes.js';

const cleanup = [];
afterEach(async () => { while (cleanup.length) await cleanup.pop()(); });

/** A server that notes each command and answers it with its last argument. */
async function peer() {
	const state = { commands: [], sockets: new Set() };
	const server = createServer((socket) => {
		state.sockets.add(socket);
		socket.on('close', () => state.sockets.delete(socket));
		socket.on('error', () => {});
		let text = '';
		socket.on('data', (chunk) => {
			text += chunk;
			for (let match; (match = /^\*(\d+)\r\n((?:\$\d+\r\n[^\r]*\r\n)*)/.exec(text));) {
				const parts = match[2].split('\r\n').filter((_, i) => i % 2 === 1);
				if (parts.length < Number(match[1])) break;
				text = text.slice(match[0].length);
				state.commands.push(parts.join(' '));
				socket.write(`+${parts.at(-1)}\r\n`);
			}
		});
	});
	await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve));
	cleanup.push(async () => {
		for (const socket of state.sockets) socket.destroy();
		await new Promise((resolve) => server.close(resolve));
	});
	return { state, url: 'redis://127.0.0.1:' + server.address().port };
}

/** A connection with the writes that reach the operating system. */
async function connected(options) {
	const { url, state } = await peer();
	const { redis } = createRedisClient({ url, autoShutdown: false, options: { enableReadyCheck: false, disableClientInfo: true, retryStrategy: () => 5, ...options } });
	redis.on('error', () => {});
	cleanup.push(() => { redis.disconnect(); });
	await redis.get('first');
	state.commands.length = 0;
	const writes = [];
	const { stream } = redis;
	const { _write, _writev } = stream;
	stream._write = function (chunk, ...rest) { writes.push(1); return _write.call(this, chunk, ...rest); };
	stream._writev = function (chunks, ...rest) { writes.push(chunks.length); return _writev.call(this, chunks, ...rest); };
	return { redis, state, writes };
}
const numbers = (count) => Array.from({ length: count }, (_, i) => String(i));

it('writes the commands of one turn together and in their order', async () => {
	const { redis, state, writes } = await connected();
	const keys = numbers(100);
	const replies = keys.map((key) => redis.get(key));
	expect(writes).toEqual([1, 1]);
	expect(await Promise.all(replies)).toEqual(keys);
	expect(state.commands).toEqual(keys.map((key) => 'get ' + key));
	expect(writes).toEqual([1, 1, 98]);
});

it('holds nothing back of a command that is the first of its turn', async () => {
	const { redis, writes } = await connected();
	const replies = [];
	for (let i = 0; i < 5; i++) {
		replies.push(redis.get(String(i)));
		// Written before the caller goes on, and the next one in another turn.
		expect(writes).toHaveLength(i + 1);
		await new Promise(process.nextTick);
	}
	expect(await Promise.all(replies)).toEqual(numbers(5));
});

it('collects what the code after an await sends in the same turn', async () => {
	const { redis, writes } = await connected();
	await Promise.all(numbers(50).map(async (key) => { for (let i = 0; i < 4; i++) expect(await redis.get(key + i)).toBe(key + i); }));
	expect(writes.reduce((sum, commands) => sum + commands, 0)).toBe(200);
	expect(writes.length).toBeLessThan(40);
});

it('keeps pipelines and transactions in their place between single commands', async () => {
	const { redis, state, writes } = await connected();
	const all = [redis.get('a'), redis.get('b'), redis.get('c'), redis.pipeline().get('d').get('e').exec(), redis.multi().get('f').exec(), redis.pipeline().get('g').exec(), redis.get('h')];
	await Promise.all(all);
	expect(state.commands).toEqual(['get a', 'get b', 'get c', 'get d', 'get e', 'multi', 'get f', 'exec', 'get g', 'get h']);
	expect(writes).toEqual([1, 1, 5]);
});

it('writes a pipeline that is alone before its caller goes on', async () => {
	const { redis, writes } = await connected();
	const pipeline = redis.pipeline();
	for (const key of numbers(20)) pipeline.get(key);
	const replies = pipeline.exec();
	expect(writes).toEqual([1]);
	expect((await replies).map(([, value]) => value)).toEqual(numbers(20));
});

it('writes commands that belong together at once, before their caller goes on', async () => {
	const { redis, state, writes } = await connected();
	const replies = inOneWrite(redis, () => ['a', 'b', 'c'].map((key) => redis.get(key)));
	expect(writes).toEqual([3]);
	const later = inOneWrite(redis, () => ['d', 'e'].map((key) => redis.get(key)));
	expect(writes).toEqual([3, 2]);
	// In a turn that holds its commands back they wait behind the others.
	const held = ['f', 'g'].map((key) => redis.get(key)), last = inOneWrite(redis, () => ['h', 'i'].map((key) => redis.get(key)));
	expect(writes).toEqual([3, 2, 1]);
	expect(await Promise.all([...replies, ...later, ...held, ...last])).toEqual([...'abcdefghi']);
	expect(state.commands).toEqual([...'abcdefghi'].map((key) => 'get ' + key));
	expect(writes).toEqual([3, 2, 1, 3]);
	expect(() => inOneWrite(redis, () => { throw new Error('refused'); })).toThrow('refused');
	expect(await redis.get('j')).toBe('j');
});

it('sends what was queued while offline together as well', async () => {
	const { redis, state } = await connected();
	const closed = new Promise((resolve) => redis.once('close', resolve));
	for (const socket of state.sockets) socket.destroy();
	await closed;
	state.commands.length = 0;
	redis.options.enableOfflineQueue = true;
	const keys = numbers(30);
	expect(await Promise.all(keys.map((key) => redis.get(key)))).toEqual(keys);
	expect(state.commands.filter((command) => command.startsWith('get'))).toEqual(keys.map((key) => 'get ' + key));
});

it('delivers everything of a turn that ends with disconnect()', async () => {
	const { redis, state } = await connected();
	const replies = numbers(10).map((key) => redis.get(key).catch((error) => error));
	const ended = new Promise((resolve) => { for (const socket of state.sockets) socket.on('end', resolve); });
	redis.disconnect();
	await ended;
	expect(state.commands).toHaveLength(10);
	await Promise.all(replies);
});

it('rejects the commands of a turn in which the connection breaks', async () => {
	const { redis } = await connected({ autoResendUnfulfilledCommands: false });
	const replies = numbers(10).map((key) => redis.get(key).catch((error) => error.code));
	redis.stream.destroy();
	expect(await Promise.all(replies)).toEqual(new Array(10).fill('CONNECTION_FAILED'));
	redis.options.enableOfflineQueue = true;
	const again = numbers(10).map((key) => redis.get(key));
	expect(await Promise.all(again)).toEqual(numbers(10));
});

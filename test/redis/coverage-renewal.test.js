import { EventEmitter } from 'node:events';
import { createServer } from 'node:net';
import Redis from 'ioredis';
import { describe, it, expect, vi } from 'vitest';
import { createRedisClient } from '../../src/redis/index.js';
import { EXTENSIONS_ERROR_IDS } from '../../src/error-registry.js';
import { captureRegistered } from '../helpers/diagnostic-line.js';
import { renewCoverageWithoutGT } from '../../src/shared/redis-coverage.js';
import { keySlot } from '../../src/shared/cluster.js';

function fixture({ left = 10, replies = [[null, 1]], watchError, connectError } = {}) {
	const connection = new EventEmitter();
	Object.assign(connection, {
		connect: vi.fn(async () => { if (connectError) throw connectError; }),
		disconnect: vi.fn(),
		watch: vi.fn(async () => { if (watchError) throw watchError; }),
		pttl: vi.fn(async () => left)
	});
	const transaction = { set: vi.fn(), pexpire: vi.fn(), exec: vi.fn(async () => replies) };
	connection.multi = vi.fn(() => transaction);
	const redis = new EventEmitter();
	const client = { redis, duplicate: vi.fn(() => connection) };
	return { client, connection, transaction, run: () => renewCoverageWithoutGT(client, 'coverage', 'value', 100) };
}

describe('coverage renewal without conditional expiry', () => {
	it.each([-1, 100, 1_000])('keeps existing coverage with TTL %i', async left => {
		const f = fixture({ left });
		await f.run();
		expect(f.connection.multi).not.toHaveBeenCalled();
		expect(f.connection.disconnect).toHaveBeenCalledOnce();
		expect(f.client.redis.listenerCount('end')).toBe(0);
	});

	it('extends a short TTL without replacing its value', async () => {
		const f = fixture();
		await f.run();
		expect(f.transaction.pexpire).toHaveBeenCalledWith('coverage', 100);
		expect(f.transaction.set).not.toHaveBeenCalled();
		expect(f.client.duplicate).toHaveBeenCalledWith(expect.objectContaining({
			lazyConnect: true, enableOfflineQueue: false, retryStrategy: null,
			reconnectOnError: null, autoResendUnfulfilledCommands: false,
			connectTimeout: 1_000, commandTimeout: 1_000, maxRetriesPerRequest: 0,
			sentinelRetryStrategy: null, sentinelReconnectStrategy: null,
			sentinelCommandTimeout: 1_000, failoverDetector: false, updateSentinels: false
		}));
	});

	it('recreates an absent key inside its watched transaction', async () => {
		const f = fixture({ left: -2, replies: [[null, 'OK']] });
		await f.run();
		expect(f.transaction.set).toHaveBeenCalledWith('coverage', 'value', 'NX', 'PX', 100);
		expect(f.transaction.pexpire).not.toHaveBeenCalled();
	});

	it('rechecks a competing extension after EXEC aborts', async () => {
		const f = fixture({ replies: null });
		f.connection.pttl.mockResolvedValueOnce(10).mockResolvedValueOnce(200);
		await f.run();
		expect(f.connection.watch).toHaveBeenCalledTimes(2);
		expect(f.transaction.exec).toHaveBeenCalledOnce();
	});

	it('bounds conflicting transactions and closes the connection', async () => {
		const f = fixture({ replies: null });
		await expect(f.run()).rejects.toThrow('coverage renewal contention');
		expect(f.transaction.exec).toHaveBeenCalledTimes(8);
		expect(f.connection.disconnect).toHaveBeenCalledOnce();
	});

	it.each(['NOPERM', 'READONLY', 'MOVED 123 127.0.0.1:6379', 'ASK 123 127.0.0.1:6379'])('does not replay a transaction error: %s', async message => {
		const f = fixture({ replies: [[new Error(message), null]] });
		await expect(f.run()).rejects.toThrow(message);
		expect(f.transaction.exec).toHaveBeenCalledOnce();
		expect(f.connection.disconnect).toHaveBeenCalledOnce();
	});

	it.each(['watchError', 'connectError'])('closes on %s without EXEC', async field => {
		const f = fixture({ [field]: new Error('Connection is closed') });
		await expect(f.run()).rejects.toThrow('Connection is closed');
		expect(f.transaction.exec).not.toHaveBeenCalled();
		expect(f.connection.disconnect).toHaveBeenCalledOnce();
	});

	it('pins the prefixed Cluster slot to its mapped master', async () => {
		const f = fixture();
		const owner = { options: { host: '127.0.0.1', port: 59001 }, duplicate: vi.fn(() => f.connection) };
		f.client.redis.options = { keyPrefix: 'wire:' };
		f.client.redis.slots = [];
		f.client.redis.slots[keySlot('wire:coverage')] = ['127.0.0.1:59001'];
		f.client.redis.nodes = () => [{ options: { host: '127.0.0.1', port: 59000 } }, owner];
		await f.run();
		expect(owner.duplicate).toHaveBeenCalledWith(expect.objectContaining({ keyPrefix: 'wire:' }));
		expect(f.client.duplicate).not.toHaveBeenCalled();
	});

	it.each(['standalone', 'Cluster'])('sends nothing behind refused AUTH on the private %s connection', async mode => {
		const wire = [];
		const server = createServer(socket => {
			socket.on('error', () => {});
			socket.on('data', chunk => {
				wire.push(chunk);
				socket.write('-WRONGPASS authentication refused\r\n');
			});
		});
		await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
		const port = server.address().port;
		const url = 'redis://127.0.0.1:' + port;
		const options = { lazyConnect: true, password: 'private-test', protocol: 2 };
		const master = new Redis(url, options);
		const client = mode === 'standalone'
			? createRedisClient({ url, options, autoShutdown: false })
			: { redis: {
				slots: { [keySlot('coverage')]: ['127.0.0.1:' + port] },
				nodes: () => [master]
			} };
		const sink = captureRegistered();
		const log = vi.spyOn(console, 'error').mockImplementation(() => {});
		try {
			await expect(renewCoverageWithoutGT(client, 'coverage', 'value', 100)).rejects.toThrow();
			await new Promise(resolve => server.close(resolve));
			expect(Buffer.concat(wire).toString().toLowerCase()).toBe('*2\r\n$4\r\nauth\r\n$12\r\nprivate-test\r\n');
			expect(sink.ids()).toContain(EXTENSIONS_ERROR_IDS.REDIS_CLIENT);
			expect(JSON.stringify(sink.records)).not.toContain('private-test');
			expect(log).not.toHaveBeenCalled();
		} finally {
			sink.stop();
			log.mockRestore();
			master.disconnect();
			client.redis.disconnect?.();
			if (server.listening) await new Promise(resolve => server.close(resolve));
		}
	});

	it('fails closed when the Cluster slot owner is unavailable', async () => {
		const f = fixture();
		f.client.redis.nodes = () => [];
		await expect(f.run()).rejects.toThrow('coverage owner unavailable');
		expect(f.client.duplicate).not.toHaveBeenCalled();
	});

	it('closes the isolated connection when its owner ends', async () => {
		const f = fixture();
		f.connection.pttl.mockImplementation(async () => { f.client.redis.emit('end'); throw new Error('Connection is closed'); });
		await expect(f.run()).rejects.toThrow('Connection is closed');
		expect(f.connection.disconnect).toHaveBeenCalledTimes(2);
		expect(f.client.redis.listenerCount('end')).toBe(0);
	});
});


it('bounds the entire cold connection even when its connector never settles', async () => {
	const f = fixture();
	f.connection.connect.mockReturnValue(new Promise(() => {}));
	await expect(f.run()).rejects.toThrow('coverage connection timed out');
	expect(f.connection.disconnect).toHaveBeenCalledTimes(2);
	expect(f.connection.watch).not.toHaveBeenCalled();
	expect(f.client.redis.listenerCount('end')).toBe(0);
});

it('bounds real Sentinel discovery and closes a silent Sentinel socket', async () => {
	const sockets = new Set();
	const server = createServer(socket => {
		sockets.add(socket);
		socket.on('data', () => { /* accept commands without answering */ });
		socket.on('error', () => {});
		socket.on('close', () => sockets.delete(socket));
	});
	await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
	const connections = [];
	const client = {
		redis: new EventEmitter(),
		duplicate: options => {
			const connection = new Redis({
				sentinels: [{ host: '127.0.0.1', port: server.address().port }], name: 'coverage',
				sentinelRetryStrategy: () => 1, failoverDetector: true, ...options
			});
			connections.push(connection);
			return connection;
		}
	};
	try {
		await expect(renewCoverageWithoutGT(client, 'coverage', 'value', 100)).rejects.toThrow();
		await expect.poll(() => sockets.size, { timeout: 3_000 }).toBe(0);
		expect(connections).toHaveLength(1);
		expect(client.redis.listenerCount('end')).toBe(0);
	} finally {
		for (const connection of connections) connection.disconnect();
		for (const socket of sockets) socket.destroy();
		await new Promise(resolve => server.close(resolve));
	}
});

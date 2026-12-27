// How a pooled connection whose statement missed query_timeout ends, seen from
// the server: with a TCP reset (ECONNRESET), which drops what was not delivered
// yet, or in the orderly way ('end'), which still delivers it. The real driver
// runs against a server that speaks enough of the protocol to log in and answer.
import dns from 'node:dns';
import { EventEmitter } from 'node:events';
import { mkdtemp, rm } from 'node:fs/promises';
import { createServer, Socket } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { TLSSocket } from 'node:tls';
import pg from 'pg';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { createPgClient } from '../../src/postgres/index.js';
import { withTransaction } from '../../src/shared/pg-tx.js';

// A shared key instead of a certificate.
const PSK = Buffer.from('0123456789abcdef');
const PSK_TLS = { ciphers: 'PSK-AES128-GCM-SHA256', maxVersion: 'TLSv1.2' };
const CLIENT_TLS = { ...PSK_TLS, pskCallback: () => ({ psk: PSK, identity: 'test' }), checkServerIdentity: () => undefined };
const SSL_REQUEST = 80877103;
const KEEPALIVE = expect.stringContaining('tcp_keepalives_idle');

const cleanup = [];
afterEach(async () => { while (cleanup.length) await cleanup.pop()(); });

function message(type, ...parts) {
	const body = Buffer.concat(parts.map((part) => (typeof part === 'string' ? Buffer.from(part + '\0') : part)));
	const head = Buffer.alloc(5);
	head.write(type);
	head.writeInt32BE(body.length + 4, 1);
	return Buffer.concat([head, body]);
}
const failure = (code, severity = 'ERROR') => message('E', 'S' + severity, 'V' + severity, 'C' + code, 'Mrefused', Buffer.from([0]));

/**
 * `statements` holds what arrived ('X' for the driver's goodbye), `ends` how
 * each connection ended. A statement naming `silent` gets no answer, one
 * naming `refused` an error, and the first one naming `fatal` ends its session.
 * The first answer to `last`, a statement or 'login', carries the end of the
 * session with it, so that the driver reads both in one turn.
 */
async function fakePostgres({ secure = false, listen = { port: 0, host: '127.0.0.1' }, silent = 'silent', refused = 'refused', fatal, login, last } = {}) {
	const sockets = new Set();
	const statements = [];
	const ends = [];
	function answer(socket, text, ...parts) {
		if (last === undefined || !text.includes(last)) return socket.write(Buffer.concat(parts));
		last = undefined;
		socket.end(Buffer.concat([...parts, failure('57P01', 'FATAL')]));
	}
	function serve(raw) {
		sockets.add(raw);
		let end;
		let status = 'I';
		let started = false;
		let buffered = Buffer.alloc(0);
		raw.on('close', () => { sockets.delete(raw); ends.push(end); });
		function read(socket) {
			socket.on('error', (error) => { end ??= error.code; });
			socket.on('end', () => { end ??= 'end'; });
			socket.on('data', function data(chunk) {
				buffered = Buffer.concat([buffered, chunk]);
				for (;;) {
					const at = started ? 1 : 0;
					if (buffered.length < at + 4) return;
					const length = at + buffered.readInt32BE(at);
					if (buffered.length < length) return;
					const type = started ? String.fromCharCode(buffered[0]) : '';
					const body = buffered.subarray(at + 4, length);
					buffered = buffered.subarray(length);
					if (!started && body.readInt32BE(0) === SSL_REQUEST) {
						raw.removeListener('data', data);
						raw.write('S');
						read(new TLSSocket(raw, { isServer: true, ...PSK_TLS, pskCallback: () => PSK }));
						return;
					}
					if (!started) {
						started = true;
						const welcome = () => answer(socket, 'login', message('R', Buffer.alloc(4)), message('Z', Buffer.from('I')));
						if (login) login.then(welcome);
						else welcome();
						continue;
					}
					if (type === 'X') statements.push('X');
					if (type !== 'Q') continue;
					const text = body.toString('utf8', 0, body.length - 1);
					statements.push(text);
					if (text.includes(silent)) continue;
					if (fatal && text.includes(fatal)) {
						fatal = undefined;
						socket.end(failure('57P01', 'FATAL'));
						continue;
					}
					const failed = text.includes(refused);
					if (/^BEGIN/.test(text)) status = 'T';
					if (/^(COMMIT|ROLLBACK)/.test(text)) status = 'I';
					answer(socket, text, failed ? failure('23505') : message('C', 'OK 0'), message('Z', Buffer.from(status)));
				}
			});
		}
		read(raw);
	}
	const server = createServer(serve);
	await new Promise((resolve) => server.listen(listen, resolve));
	cleanup.push(async () => {
		const closed = new Promise((resolve) => server.close(resolve));
		for (const socket of sockets) socket.destroy();
		await closed;
	});
	return { port: server.address().port, statements, ends };
}

function open(port, { options, host = '127.0.0.1', search = '', ...rest } = {}) {
	const client = createPgClient({
		connectionString: 'postgres://test:test@' + host + ':' + port + '/test' + search,
		autoShutdown: false,
		options: { max: 1, query_timeout: 100, ...options },
		...rest
	});
	cleanup.push(() => client.end().catch(() => {}));
	return client;
}

const timedOut = { name: 'TimeoutError', code: 'OPERATION_TIMEOUT', cause: { message: 'Query read timeout' } };
const transports = [{ name: 'TCP', secure: false }, { name: 'TLS', secure: true }];

describe.each(transports)('a pooled connection over $name', ({ secure }) => {
	const connectTo = (server, extra) => open(server.port, { ...extra, options: { ...(secure && { ssl: CLIENT_TLS }), ...extra?.options } });

	it('is reset when a statement misses query_timeout, and the pool goes on', async () => {
		const server = await fakePostgres({ secure });
		const client = connectTo(server);
		await client.query('UPDATE ok');
		await expect(client.query('UPDATE silent')).rejects.toMatchObject(timedOut);
		await vi.waitFor(() => expect(server.ends).toEqual(['ECONNRESET']));
		await client.query('UPDATE ok');
		expect(server.statements.filter((text) => text === 'UPDATE ok')).toHaveLength(2);
	});

	it('is reset when a checkout is returned with that error', async () => {
		const server = await fakePostgres({ secure });
		const checkout = await connectTo(server).connect();
		const error = await checkout.query('UPDATE silent').catch((reason) => reason);
		expect(error).toMatchObject(timedOut);
		checkout.release(error);
		await vi.waitFor(() => expect(server.ends).toEqual(['ECONNRESET']));
	});

	it('closes as before inside a transaction, and never sends its COMMIT', async () => {
		const server = await fakePostgres({ secure });
		const client = connectTo(server);
		await expect(withTransaction(client, (tx) => tx.query('UPDATE silent'))).rejects.toMatchObject(timedOut);
		await vi.waitFor(() => expect(server.ends).toEqual(['end']));
		expect(server.statements).not.toContain('COMMIT');
	});

	it('closes as before when a statement fails for another reason', async () => {
		const server = await fakePostgres({ secure });
		await expect(connectTo(server).query('UPDATE refused')).rejects.toHaveProperty('code', '23505');
		await vi.waitFor(() => expect(server.ends).toEqual(['end']));
	});

	it('closes as before when a checkout is released with true, and on end()', async () => {
		const server = await fakePostgres({ secure });
		const client = connectTo(server);
		const checkout = await client.connect();
		await checkout.query('UPDATE silent').catch(() => {});
		checkout.release(true);
		await vi.waitFor(() => expect(server.ends).toEqual(['end']));
		await client.query('UPDATE ok');
		await client.end();
		await vi.waitFor(() => expect(server.ends).toEqual(['end', 'end']));
		expect(server.statements.slice(-2)).toEqual(['UPDATE ok', 'X']);
	});
});

it.skipIf(process.platform === 'win32')('keeps the ordinary close on a Unix socket', async () => {
	const host = await mkdtemp(join(tmpdir(), 'pg-'));
	cleanup.push(() => rm(host, { recursive: true, force: true }));
	const server = await fakePostgres({ listen: { path: join(host, '.s.PGSQL.5432') } });
	const client = createPgClient({ connectionString: 'postgres://test:test@/test?host=' + host, autoShutdown: false, options: { max: 1, query_timeout: 100 } });
	cleanup.push(() => client.end());
	await expect(client.query('UPDATE silent')).rejects.toMatchObject(timedOut);
	await vi.waitFor(() => expect(server.ends).toEqual(['end']));
	await client.query('UPDATE ok');
	expect(server.statements).toEqual(['UPDATE silent', 'UPDATE ok']);
});

describe('keepalive settings of a new connection', () => {
	it('go out before the onConnect hook of the application and the first statement', async () => {
		const server = await fakePostgres();
		let pool;
		const client = open(server.port, { options: { async onConnect(connection) { pool = this; await connection.query('hook'); } } });
		await client.query('UPDATE ok');
		await client.query('UPDATE ok');
		expect(server.statements).toEqual([KEEPALIVE, 'hook', 'UPDATE ok', 'UPDATE ok']);
		expect(pool).toBe(client.pool.options);
	});

	it('do not fail the connection when the server refuses them', async () => {
		const server = await fakePostgres({ refused: 'tcp_keepalives' });
		const client = open(server.port);
		await client.query('UPDATE ok');
		await expect(client.query('UPDATE silent')).rejects.toMatchObject(timedOut);
		await vi.waitFor(() => expect(server.ends).toEqual(['ECONNRESET']));
	});

	it('are bounded by connectionTimeoutMillis', async () => {
		const login = Promise.withResolvers();
		const server = await fakePostgres({ silent: 'tcp_keepalives', login: login.promise });
		const client = open(server.port, { options: { query_timeout: 5000, connectionTimeoutMillis: 400 } });
		vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] });
		cleanup.push(() => vi.useRealTimers());
		let error;
		client.query('UPDATE ok').catch((reason) => { error = reason; });
		vi.advanceTimersByTime(300);
		login.resolve();
		while (!server.statements.length) await new Promise(setImmediate);
		// One limit for the login and the settings together.
		vi.advanceTimersByTime(99);
		await new Promise(setImmediate);
		expect(error).toBeUndefined();
		vi.advanceTimersByTime(1);
		vi.useRealTimers();
		await vi.waitFor(() => expect(error).toMatchObject({ code: 'OPERATION_TIMEOUT' }));
		expect(error.message).not.toContain('hook');
		await vi.waitFor(() => expect(server.ends).toHaveLength(1));
		expect(client.pool.totalCount).toBe(0);
	});

	it('end with an error when the server does not answer within query_timeout and no other limit is set', async () => {
		const server = await fakePostgres({ silent: 'tcp_keepalives' });
		const client = open(server.port, { options: { connectionTimeoutMillis: 0 } });
		await expect(client.query('UPDATE ok')).rejects.toMatchObject(timedOut);
		await vi.waitFor(() => expect(server.ends).toHaveLength(1));
		expect(client.pool.totalCount).toBe(0);
	});

	it('fail the connection when the server ends the session over them', async () => {
		const server = await fakePostgres({ fatal: 'tcp_keepalives' });
		const client = open(server.port);
		const poolError = vi.fn();
		client.pool.on('error', poolError);
		await expect(client.connect()).rejects.toMatchObject({ cause: { code: '57P01' } });
		expect(client.pool.totalCount).toBe(0);
		const checkout = await client.connect();
		await checkout.query('UPDATE ok');
		checkout.release();
		expect(poolError).not.toHaveBeenCalled();
	});

	it.each([
		['with pgbouncer=true', { search: '?pgbouncer=true' }],
		['named in options.connectionString', (port) => ({ options: { connectionString: 'postgres://test:test@127.0.0.1:' + port + '/test?pgbouncer=true' } })],
		['with preparedStatements: false', { preparedStatements: false }]
	])('stay away from the shared connections of a pooler %s, which is still reset', async (_name, extra) => {
		const server = await fakePostgres();
		const client = open(server.port, typeof extra === 'function' ? extra(server.port) : extra);
		await expect(client.query('UPDATE silent')).rejects.toMatchObject(timedOut);
		await vi.waitFor(() => expect(server.ends).toEqual(['ECONNRESET']));
		expect(server.statements).toEqual(['UPDATE silent']);
	});

	it.each([
		['not to', 'app.proxy-c1a2b3.eu-central-1.rds.amazonaws.com', []],
		['not to', 'app-reader.endpoint.proxy-c1a2b3.cn-north-1.rds.amazonaws.com.cn', []],
		['to', 'app.c1a2b3.eu-central-1.rds.amazonaws.com', [KEEPALIVE]]
	])('go %s %s', async (_go, host, settings) => {
		const lookup = vi.spyOn(dns, 'lookup').mockImplementation((_host, options, callback) => {
			if (options.all) callback(null, [{ address: '127.0.0.1', family: 4 }]);
			else callback(null, '127.0.0.1', 4);
		});
		cleanup.push(() => lookup.mockRestore());
		const server = await fakePostgres();
		await open(server.port, { host }).query('UPDATE ok');
		expect(server.statements).toEqual([...settings, 'UPDATE ok']);
	});

	it.each([
		['options', { options: { options: '-c tcp_keepalives_count=9' } }],
		['the connection string', { search: '?options=--tcp-keepalives-idle%3D300' }]
	])('are left to an application that names one in %s', async (_name, extra) => {
		const server = await fakePostgres();
		await open(server.port, extra).query('UPDATE ok');
		expect(server.statements).toEqual(['UPDATE ok']);
	});
});

describe('keeps the ordinary close', () => {
	class Own extends pg.Client {}
	it.each([
		['with a Client of the application', { Client: Own }],
		['with a stream of the application', { stream: () => new Socket() }]
	])('%s', async (_name, options) => {
		const server = await fakePostgres();
		const client = open(server.port, { options });
		await expect(client.query('UPDATE silent')).rejects.toMatchObject(timedOut);
		await vi.waitFor(() => expect(server.ends).toEqual(['end']));
		expect(server.statements).toEqual(['UPDATE silent']);
		if (options.Client) expect(client.pool.Client).toBe(Own);
	});

	it('for a pool that is handed in', async () => {
		const server = await fakePostgres();
		const pool = new pg.Pool({ connectionString: 'postgres://test:test@127.0.0.1:' + server.port + '/test', max: 1, query_timeout: 100 });
		cleanup.push(() => pool.end());
		await expect(createPgClient({ pool }).query('UPDATE silent')).rejects.toMatchObject(timedOut);
		await vi.waitFor(() => expect(server.ends).toEqual(['end']));
		expect(server.statements).toEqual(['UPDATE silent']);
	});
});

it('hands out a connection that looks like one of pg', async () => {
	const server = await fakePostgres();
	const checkout = await open(server.port).pool.connect();
	const pool = new pg.Pool({ connectionString: 'postgres://test:test@127.0.0.1:' + server.port + '/test' });
	cleanup.push(() => pool.end());
	const original = await pool.connect();
	checkout.release();
	original.release();
	expect(checkout.constructor.name).toBe(original.constructor.name);
	expect(checkout).toBeInstanceOf(pg.Client);
	for (const name of ['connect', 'end', 'query', 'release']) expect(checkout[name].length, name).toBe(original[name].length);
});

it('leaves release on the connection itself, for a wrapper that spreads a checkout', async () => {
	const server = await fakePostgres();
	const client = open(server.port);
	const checkout = await client.pool.connect();
	const { release } = { ...checkout };
	release();
	expect(client.pool.idleCount).toBe(1);
	await client.query('UPDATE ok');
});

it('needs neither the release event nor the transaction status of newer drivers', async () => {
	const server = await fakePostgres();
	const client = open(server.port);
	const emit = client.pool.emit;
	client.pool.emit = function (event, ...args) { return event !== 'release' && emit.call(this, event, ...args); };
	client.pool.on('connect', (connection) => { connection.getTransactionStatus = undefined; });
	await expect(client.query('UPDATE silent')).rejects.toMatchObject(timedOut);
	await vi.waitFor(() => expect(server.ends).toEqual(['ECONNRESET']));
	expect(server.statements).toEqual([KEEPALIVE, 'UPDATE silent']);
});

it('returns a connection of the native driver, which has no socket, the way it always did', async () => {
	class NativeClient extends EventEmitter {
		connect(callback) { callback(); }
	}
	vi.resetModules();
	vi.doMock('pg', () => ({ default: { Client: NativeClient } }));
	try {
		const { createPoolClient } = await import('../../src/postgres/_pool-client.js');
		const connection = new (createPoolClient(true))({});
		const connected = vi.fn();
		connection.connect(connected);
		expect(connected).toHaveBeenCalledExactlyOnceWith();
		const release = vi.fn();
		connection.release = release;
		const error = new Error('Query read timeout');
		connection.release(error);
		expect(release).toHaveBeenCalledExactlyOnceWith(error);
	} finally {
		vi.doUnmock('pg');
		vi.resetModules();
	}
});

describe('a connection that PostgreSQL ends', () => {
	const ended = { name: 'ConnectionError', code: 'CONNECTION_FAILED', cause: { code: '57P01' } };
	function appPool(port) {
		const pool = new pg.Pool({ connectionString: 'postgres://test:test@127.0.0.1:' + port + '/test', max: 1 });
		pool.on('error', () => {});
		cleanup.push(() => pool.end());
		return pool;
	}
	const clients = {
		'its own pool': { last: 'tcp_keepalives_idle', open },
		'a pool of the application': { last: 'login', open: (port) => createPgClient({ pool: appPool(port) }) }
	};

	describe.each(Object.keys(clients))('of %s', (kind) => {
		it.each(['connect', 'transaction'])('before the caller has it rejects the %s, and the next one works', async (use) => {
			const { last, open } = clients[kind];
			const server = await fakePostgres({ last });
			const client = open(server.port);
			const run = use === 'connect'
				? async () => (await client.connect()).release()
				: () => withTransaction(client, (tx) => tx.query('UPDATE ok'));
			await expect(run()).rejects.toMatchObject(ended);
			expect(server.statements.filter((text) => !text.includes('tcp_keepalives_idle'))).toEqual([]);
			await run();
			expect(client.pool.totalCount).toBe(1);
		});

		it('between two statements rejects the next one with the reason', async () => {
			const server = await fakePostgres({ last: 'first' });
			const client = clients[kind].open(server.port);
			const checkout = await client.connect();
			await checkout.query('UPDATE first');
			await vi.waitFor(() => expect(server.ends).toHaveLength(1));
			await expect(checkout.query('UPDATE ok')).rejects.toMatchObject(ended);
			checkout.release();
			await client.query('UPDATE ok');
		});
	});

	describe('of a wrapper around a pool', () => {
		const wrappers = {
			'that has only query and connect': (pool) => ({ connect: () => pool.connect() }),
			'that uses the connection before it returns it': (pool) => ({
				async connect(...args) {
					const connection = await pool.connect(...args);
					connection.tag = 'x';
					return connection;
				}
			}),
			'that answers a callback and a promise': (pool) => ({
				async connect(callback) {
					const connection = await pool.connect();
					callback?.(undefined, connection);
					return connection;
				}
			})
		};

		it.each(Object.keys(wrappers))('%s rejects the next statement and gives every connection back', async (name) => {
			const server = await fakePostgres({ last: 'first' });
			const pool = appPool(server.port);
			const client = createPgClient({ pool: { query: (...args) => pool.query(...args), ...wrappers[name](pool) } });
			const checkout = await client.connect();
			await checkout.query('UPDATE first');
			await vi.waitFor(() => expect(server.ends).toHaveLength(1));
			await expect(checkout.query('UPDATE ok')).rejects.toMatchObject(ended);
			checkout.release();
			let connection;
			for (let i = 0; i < 3; i++) {
				connection = await client.connect();
				connection.release();
			}
			expect(pool.idleCount).toBe(1);
			expect(connection.listenerCount('error')).toBe(1);
		});
	});

	it('listens only while a caller of this package has the connection', async () => {
		const server = await fakePostgres();
		const pool = appPool(server.port);
		const client = createPgClient({ pool });
		const ours = await client.connect();
		expect(ours.listenerCount('error')).toBe(1);
		ours.release();
		const theirs = await pool.connect();
		expect(theirs).toBe(ours);
		expect(theirs.listenerCount('error')).toBe(0);
		theirs.release();
	});
});

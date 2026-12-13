import { describe, it, expect, vi } from 'vitest';

// Mock pg module
vi.mock('pg', () => {
	const MockPool = vi.fn(function () {
		this.query = vi.fn(() => Promise.resolve({ rows: [], rowCount: 0 }));
		this.end = vi.fn(() => Promise.resolve());
		this.on = vi.fn();
	});
	const MockClient = vi.fn(function () {
		this.connect = vi.fn(() => Promise.resolve());
		this.query = vi.fn(() => Promise.resolve({ rows: [], rowCount: 0 }));
		this._rawQuery = this.query;
		this.end = vi.fn(() => Promise.resolve());
		this.on = vi.fn();
		this.once = vi.fn();
		this.removeListener = vi.fn();
	});
	return { default: { Pool: MockPool, Client: MockClient } };
});

const { createPgClient } = await import('../../src/postgres/index.js');

describe('createPgClient', () => {
	it.each(['150012', 'malformed', undefined])('refuses an unsupported or malformed server identity %s', async version => {
		const pool = { query: vi.fn(async () => ({ rows: [{ server_version_num: version }] })), end: vi.fn(), on: vi.fn() };
		await expect(createPgClient({ pool }).check()).rejects.toThrow('PostgreSQL 16 or newer');
	});
	it('checks supported servers read-only with an explicit finite deadline', async () => {
		const pool = { query: vi.fn(async () => ({ rows: [{ server_version_num: '160015' }] })), end: vi.fn(), on: vi.fn() };
		const client = createPgClient({ pool });
		await expect(client.check({ timeoutMs: 1234 })).resolves.toEqual({ serverVersionNum: 160015 });
		expect(pool.query.mock.calls[0][0]).toMatchObject({ text: 'SHOW server_version_num', query_timeout: 1234 });
		await expect(client.check({ timeoutMs: 0 })).rejects.toThrow('positive');
	});
	it('returns a client with the expected API', () => {
		const client = createPgClient({ connectionString: 'postgres://localhost/test' });
		expect(client.pool).toBeDefined();
		expect(typeof client.query).toBe('function');
		expect(typeof client.end).toBe('function');
	});

	it('throws if neither connectionString nor pool is provided', () => {
		expect(() => createPgClient()).toThrow('connectionString or pool is required');
		expect(() => createPgClient({})).toThrow('connectionString or pool is required');
		expect(() => createPgClient({ connectionString: undefined })).toThrow('connectionString or pool is required');
	});

	it('wraps an externally-provided pool', () => {
		const externalPool = {
			query: vi.fn(() => Promise.resolve({ rows: [], rowCount: 0 })),
			end: vi.fn(() => Promise.resolve()),
			on: vi.fn()
		};
		const client = createPgClient({ pool: externalPool });
		expect(client.pool).toBe(externalPool);
	});

	it('end() never closes a pool that was provided externally', async () => {
		const externalPool = {
			query: vi.fn(() => Promise.resolve({ rows: [], rowCount: 0 })),
			end: vi.fn(() => Promise.resolve()),
			on: vi.fn()
		};
		const client = createPgClient({ pool: externalPool });
		await client.end();
		await client.end();
		expect(externalPool.end).not.toHaveBeenCalled();
	});

	it('createClient() throws when only a pool was provided', () => {
		const externalPool = {
			query: vi.fn(() => Promise.resolve({ rows: [], rowCount: 0 })),
			end: vi.fn(() => Promise.resolve()),
			on: vi.fn()
		};
		const client = createPgClient({ pool: externalPool });
		expect(() => client.createClient()).toThrow('createClient() requires connectionString');
	});

	it('rejects a non-Pool value passed as pool', () => {
		expect(() => createPgClient({ pool: 'not-a-pool' })).toThrow('pool must be a pg.Pool instance');
		expect(() => createPgClient({ pool: { query: 'not a function' } })).toThrow('pool must be a pg.Pool instance');
	});

	it('query delegates to pool.query', async () => {
		const client = createPgClient({ connectionString: 'postgres://localhost/test' });
		await client.query('SELECT 1');
		expect(client.pool.query).toHaveBeenCalledWith('SELECT 1', undefined);
	});

	it('end is idempotent', async () => {
		const client = createPgClient({ connectionString: 'postgres://localhost/test' });
		await client.end();
		await client.end();
		expect(client.pool.end).toHaveBeenCalledTimes(1);
	});

	it('end() removes its sveltekit:shutdown listener', async () => {
		const before = process.listenerCount('sveltekit:shutdown');
		const clients = Array.from({ length: 3 }, () => createPgClient({ connectionString: 'postgres://localhost/test' }));
		expect(process.listenerCount('sveltekit:shutdown')).toBe(before + 3);
		await Promise.all(clients.map((client) => client.end()));
		expect(process.listenerCount('sveltekit:shutdown')).toBe(before);
	});

	it('end() removes the listener of a wrapped pool without closing it', async () => {
		const externalPool = {
			query: vi.fn(() => Promise.resolve({ rows: [], rowCount: 0 })),
			end: vi.fn(() => Promise.resolve()),
			on: vi.fn()
		};
		const before = process.listenerCount('sveltekit:shutdown');
		const client = createPgClient({ pool: externalPool, autoShutdown: true });
		expect(process.listenerCount('sveltekit:shutdown')).toBe(before + 1);
		await client.end();
		expect(process.listenerCount('sveltekit:shutdown')).toBe(before);
		expect(externalPool.end).not.toHaveBeenCalled();
	});

	it('pool error handler redacts DSN-shaped substrings in err.message before logging', () => {
		// Regression: pg embeds the connection DSN in some failure-mode
		// message strings (auth failed, host unreachable, SSL mismatch).
		// The pool 'error' listener must pipe err.message through
		// redactConnectionUrl so the password segment never reaches
		// stderr / log aggregators.
		const errSpy = vi.spyOn(console, 'error').mockImplementation(() => {});
		const client = createPgClient({ connectionString: 'postgres://localhost/test' });
		// Capture the 'error' handler the factory registered on the pool.
		const onCalls = /** @type {any} */ (client.pool.on).mock.calls;
		const errorHandlerEntry = onCalls.find((call) => call[0] === 'error');
		expect(errorHandlerEntry).toBeDefined();
		const errorHandler = errorHandlerEntry[1];

		errorHandler(new Error('connect ECONNREFUSED postgres://app:hunter2@db.internal:5432/main'));
		const logged = errSpy.mock.calls[0].join(' ');
		expect(logged).toContain('event=postgres.pool.idle-client.failed');
		expect(logged).toContain('postgres://app:***@db.internal:5432/main');
		expect(logged).not.toContain('hunter2');
		errSpy.mockRestore();
	});

	it('pool error handler is defensive against non-string err.message', () => {
		const errSpy = vi.spyOn(console, 'error').mockImplementation(() => {});
		const client = createPgClient({ connectionString: 'postgres://localhost/test' });
		const errorHandlerEntry = /** @type {any} */ (client.pool.on).mock.calls.find((call) => call[0] === 'error');
		const errorHandler = errorHandlerEntry[1];

		// Object without a string message - the handler falls back to String(err).
		errorHandler({ code: 'ECONNRESET' });
		const line = errSpy.mock.calls[0][0];
		expect(line).toContain('event=postgres.pool.idle-client.failed');
		expect(JSON.parse(line.slice(line.indexOf('{'))).attributes.error).toEqual({
			name: 'Error', code: 'ECONNRESET', message: '[object Object]'
		});
		errSpy.mockRestore();
	});

	it('strips prepared statement names on standalone createClient() connections when preparedStatements is false', async () => {
		const pgClient = createPgClient({
			connectionString: 'postgres://localhost/test',
			autoShutdown: false,
			preparedStatements: false
		});
		expect(pgClient.preparedStatements).toBe(false);
		const standalone = pgClient.createClient();
		const cfg = Object.freeze({ name: 'standalone_stmt', text: 'SELECT $1', values: [7] });
		await standalone.query(cfg);
		expect(standalone._rawQuery).toHaveBeenCalledTimes(1);
		const passed = standalone._rawQuery.mock.calls[0][0];
		expect(passed).toEqual({ text: 'SELECT $1', values: [7] });
		expect('name' in passed).toBe(false);
		expect(cfg.name).toBe('standalone_stmt');
		await pgClient.end();
	});
});

import { afterEach, describe, expect, it, vi } from 'vitest';
import pg from 'pg';
import Redis from 'ioredis';
import { inspect } from 'node:util';
import { redactConnectionUrl } from '../../src/shared/sensitive.js';
import { withoutCommandData } from '../../src/shared/command-errors.js';
import { describeValue } from '../../src/shared/options.js';
import { createPgClient } from '../../src/postgres/index.js';
import { createRedisClient } from '../../src/redis/index.js';
import { ReplayStorageError } from '../../src/shared/replay-helpers.js';
import { setOperationalEventSink } from '../../src/shared/diagnostic.js';
import { ioredis510 } from '../helpers/ioredis-version.js';

// ioredis 5.10 reads some of these addresses in another way: it ends a password
// at '#' or a bracket, for example. What the driver makes of an address is
// checked from 5.11 on, the masking of the same addresses with every version.
function redisPassword(dsn) {
	const driver = new Redis(dsn, { lazyConnect: true });
	try { return driver.options.password; }
	finally { driver.disconnect(); }
}

function expectRedisPassword(dsn, password) {
	if (!ioredis510) expect(redisPassword(dsn)).toBe(password);
}

function parsedPassword(dsn) {
	const url = new URL(dsn);
	return url.searchParams.get('password') ?? decodeURIComponent(url.password);
}

// Keep only values the installed driver parses as the whole password.
function acceptedPasswords(protocol, query) {
	const accepted = [];
	for (const code of [9, 10, 11, 12, 13, ...Array.from({ length: 95 }, (_, index) => index + 32)]) {
		const password = 'credential' + String.fromCharCode(code) + 'suffix';
		const dsn = query
			? `${protocol}://host/app?password=${password}&application_name=check`
			: `${protocol}://user:${password}@host/app`;
		let parsed;
		try {
			if (protocol === 'postgres') parsed = new pg.Client(dsn).connectionParameters.password;
			else parsed = ioredis510 ? parsedPassword(dsn) : redisPassword(dsn);
		} catch { continue; }
		if (parsed === password.replace(/[\t\n\r]/g, '')) accepted.push({ password, dsn });
	}
	return accepted;
}

const corpus = ['postgres', 'redis'].flatMap(protocol =>
	[false, true].flatMap(query => acceptedPasswords(protocol, query)));

const redisAddresses = [
	['//user:credential[tail@[::1]:6379/2', '//user:***@[::1]:6379/2', 'credential[tail'],
	['user:credential @tail@localhost:6379', 'user:***@localhost:6379', 'credential @tail'],
	['Error: credential@cache.example', 'Error:***@cache.example', ' credential'],
	['user: credential suffix@host', 'user:***@host', ' credential suffix'],
	[':credential@localhost', ':***@localhost', 'credential'],
	['//host:6379/2?password=credential suffix&db=2', '//host:6379/2?password=***&db=2', 'credential suffix'],
	['cache:6379?db=2&%70assword=credential suffix#fragment', 'cache:6379?db=2&%70assword=***#fragment', 'credential suffix'],
	['cache:?password=credential&db=2', 'cache:?password=***&db=2', 'credential'],
	['user@group:credential@cache', 'user@group:***@cache', 'credential'],
	['cache?password=credential&db=2', 'cache?password=***&db=2', 'credential'],
	['[::1]:6379?password=credential&db=2', '[::1]:6379?password=***&db=2', 'credential'],
	['/run/redis.sock?db=2&password=credential#suffix&x=1', '/run/redis.sock?db=2&password=***&x=1', 'credential#suffix'],
	['/tmp/with space/redis.sock?db=2&password=credential#suffix', '/tmp/with space/redis.sock?db=2&password=***', 'credential#suffix'],
	['/tmp/socket?db=example?arg=1#data&password=credential#suffix', '/tmp/socket?db=example?arg=1#data&password=***', 'credential#suffix'],
	['/tmp/a#b?first=x#y&pass%77ord=credential suffix', '/tmp/a#b?first=x#y&pass%77ord=***', 'credential suffix']
];
for (const [dsn] of redisAddresses) corpus.push({ dsn });

// Wrappers belong to diagnostics, outside the value parsed by the driver.
const prefixedAddresses = [
	['//user:credential@cache.internal', '//user:***@cache.internal'],
	['/run/redis.sock?db=2&password=credential#suffix&x=1', '/run/redis.sock?db=2&password=***&x=1'],
	['postgres:app?host=db&password=credential&x=1', 'postgres:app?host=db&password=***&x=1'],
	['postgresql:app?password=credential&x=1', 'postgresql:app?password=***&x=1'],
	['pg:app?password=credential&x=1', 'pg:app?password=***&x=1'],
	['db:main?host=db&password=credential&x=1', 'db:main?host=db&password=***&x=1']
];
const diagnosticPrefixes = ['*', '_', '~', '\x1b[31m', '\x1b[1;33m', '\u00ab', '\u300c', '\u2060', '!', '+', '^', '$', '%', ')', ']', '}', '.', '-'];
for (const prefix of diagnosticPrefixes) {
	for (const [dsn] of prefixedAddresses) corpus.push({ dsn: prefix + dsn });
}

afterEach(() => {
	setOperationalEventSink(null);
	vi.restoreAllMocks();
});

describe('connection password delimiters', () => {
	it.each(prefixedAddresses)('masks driver credentials after diagnostic formatting in %s', (dsn, safe) => {
		if (dsn.startsWith('/')) expectRedisPassword(dsn, dsn.includes('#') ? 'credential#suffix' : 'credential');
		else {
			expect(new pg.Client(dsn).connectionParameters.password).toBe('credential');
		}
		for (const prefix of diagnosticPrefixes) {
			const detail = 'connect to ' + prefix + dsn;
			expect(redactConnectionUrl(detail)).toBe('connect to ' + prefix + safe);
			expect(withoutCommandData(new Error(detail)).message).not.toMatch(/credential|suffix/);
			expect(describeValue(detail)).not.toMatch(/credential|suffix/);
		}
	});

	it('retains the fragment on a network path after a bracketed host or trailing DNS dot', () => {
		for (const url of ['redis://[::1]/0', '//[::1]/0', 'postgres://host./app']) {
			expect(redactConnectionUrl(url + '?password=credential#fragment')).toBe(url + '?password=***#fragment');
			expect(redactConnectionUrl(url + '#anchor?password=label')).toBe(url + '#anchor?password=label');
		}
	});

	it('masks addresses in quoted diagnostic text while retaining adjacent fields', () => {
		const network = 'demo:credential@cache.internal';
		const safeNetwork = 'demo:***@cache.internal';
		const pgDsn = 'postgres:app?host=db&password=credential&application_name=check';
		const safePg = 'postgres:app?host=db&password=***&application_name=check';
		const socket = '/run/redis.sock?db=2&password=credential#suffix&x=1';
		const safeSocket = '/run/redis.sock?db=2&password=***&x=1';
		for (const [open, close] of [['\x60', '\x60'], ['\u201c', '\u201d']]) {
			for (const [dsn, expected] of [['//' + network, '//' + safeNetwork], [pgDsn, safePg], [socket, safeSocket]]) {
				expect(redactConnectionUrl('connect to ' + open + dsn + close + ' failed'))
					.toBe('connect to ' + open + expected + close + ' failed');
			}
		}
		for (const tail of [' @ retry', ' @', ' @/tmp/retry']) {
			expect(redactConnectionUrl('connect to ' + network + tail)).toBe('connect to ' + safeNetwork + tail);
		}
	});

	it('recognizes the network addresses and socket query strings the Redis driver accepts', () => {
		for (const [dsn, expected, password] of redisAddresses) {
			expectRedisPassword(dsn, password);
			expect(redactConnectionUrl('connection failed ' + dsn)).toBe('connection failed ' + expected);
			expect(JSON.parse(redactConnectionUrl(JSON.stringify({ dsn, status: 'failed' })))).toEqual({ dsn: expected, status: 'failed' });
		}
		for (const other of ['connection failed; please email ops@example.org', 'retry localhost:6379 after 2 seconds',
			'could not read /run/redis.sock', 'password=public label', 'how? password=an example', 'retry? pass=disabled']) {
			expect(redactConnectionUrl(other)).toBe(other);
		}
	});

	it('removes every printable delimiter accepted by each driver', () => {
		for (const protocol of ['postgres', 'redis']) {
			for (const query of [false, true]) {
				const accepted = acceptedPasswords(protocol, query);
				expect(accepted.length).toBeGreaterThan(70);
				for (const punctuation of ['[', ']', String.fromCharCode(92), '"', '{', '}', '|', '^', '<', '>', '`']) {
					expect(accepted.some(({ password }) => password === 'credential' + punctuation + 'suffix')).toBe(true);
				}
				for (const { dsn } of accepted) {
					expect(redactConnectionUrl(dsn), dsn).toBe(query
						? `${protocol}://host/app?password=***&application_name=check`
						: `${protocol}://user:***@host/app`);
				}
			}
		}
	});

	it('masks the options and the encoded colon the Redis driver reads', () => {
		for (const [dsn, expected] of [
			['redis://host/0?sentinelPassword=credential&db=2', 'redis://host/0?sentinelPassword=***&db=2'],
			['/run/redis.sock?sentinel%50assword=credential', '/run/redis.sock?sentinel%50assword=***'],
			// A user name in front of the host, without a scheme or a password.
			['user@cache?password=credential&db=2', 'user@cache?password=***&db=2'],
			['@10.0.0.1:6379/0?password=credential', '@10.0.0.1:6379/0?password=***'],
			// ioredis 5.10 takes what follows as the password, 5.11 as part of the name.
			['redis://user%3Acredential@host', 'redis://user%3A***@host'],
			['%3acredential@cache/0', '%3a***@cache/0']
		]) {
			expect(redactConnectionUrl(dsn)).toBe(expected);
			expect(redactConnectionUrl('connect to ' + dsn)).toBe('connect to ' + expected);
			expect(redactConnectionUrl(JSON.stringify({ dsn }))).toBe(JSON.stringify({ dsn: expected }));
		}
		for (const other of ['ops@example.org', 'ratio 3%3A4 at noon', 'see https://example.org/a%3Ab?x=1', 'mail ops@example.org? yes',
			'GET /login?next=https%3A%2F%2Fapp.example.org 500 for ann@example.org', 'ERR no such key user%3A42 requested by ann@example.org',
			'GET /login?next=https%3A%2F%2Fapp.example.org%2Fhome&email=ann@example.org 404']) {
			expect(redactConnectionUrl(other)).toBe(other);
		}
		// Far more ranges than a call can take as arguments.
		expect(redactConnectionUrl('x%3Ay ' + 'a:b@c/ '.repeat(150_000))).not.toContain('a:b@');
	});

	it('hides every password a driver takes from a generated address', () => {
		let state = 7;
		const pick = list => {
			state = (state + 0x6D2B79F5) | 0;
			let t = Math.imul(state ^ (state >>> 15), 1 | state);
			t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
			return list[((t ^ (t >>> 14)) >>> 0) % list.length];
		};
		const inside = ['', '', '@', ':', '%3A', '%40', '%', '[', ']', '\\', '"', ' ', '\t', '\n', '+', '&', '=', '#', '?', '/', '%2F', '|', '<', ',', ';', '\u00e4'];
		let count = 0, taken = 0;
		const secret = () => { const n = count++; return 'Qa' + n + 'z' + pick(inside) + pick(['', 'Qm' + n + 'z' + pick(inside)]) + 'Qe' + n + 'z'; };
		const query = () => '?' + pick(['', 'db=0&', 'x=' + secret() + '&']) + pick(['password', 'sentinelPassword', 'sslpassword', 'pass%77ord', 'PASSWORD']) + '=' + secret() + pick(['', '&x=1', '#end']);
		for (let i = 0; i < 3000; i++) {
			count = 0;
			const dsn = pick(['redis://', 'rediss://', 'REDIS://', 'postgres://', 'postgresql://', '//', '', '', '/run/x.sock'])
				+ pick(['', 'user', 'us er', 'a@b']) + pick(['', ':', ':', ':', '%3A', '::']) + pick([secret(), secret(), ''])
				+ pick(['@', '@', '@', '']) + pick(['host', '[::1]', '10.0.0.1', 'h_x']) + pick(['', ':6379', ':']) + pick(['', '/0', '/']) + pick(['', query()]);
			let options;
			try {
				if (dsn.startsWith('postgres')) options = new pg.Client(dsn).connectionParameters;
				else {
					const { redis } = createRedisClient({ url: dsn, options: { lazyConnect: true }, autoShutdown: false });
					options = redis.options;
					redis.disconnect();
				}
			} catch { continue; }
			const parts = [options.password, options.sentinelPassword].flatMap(value => String(value ?? '').match(/Q[ame]\d+z/g) ?? []);
			// Left readable, so that ordinary text with an encoded colon stays as it is.
			const prose = /^(?!\w+:\/\/|\/)[^:]*%3A.*\s.*@/i.test(dsn);
			if (parts.length === 0 || prose) continue;
			taken++;
			for (const text of [dsn, 'connect to ' + dsn, 'connect to ' + dsn + ' failed for ann@example.org']) {
				const shown = redactConnectionUrl(text);
				expect(parts.filter(part => shown.includes(part)), text).toEqual([]);
			}
		}
		expect(taken).toBeGreaterThan(700);
	});

	it('uses decoded parameter names and preserves valid JSON fields and escapes', () => {
		for (const key of ['password', 'pass', 'pwd', '%70assword', 'pass%77ord', 'PASSWORD']) {
			const dsn = `postgres://host/app?${key}=credential[tail&sslmode=require`;
			expect(redactConnectionUrl(dsn)).toBe(`postgres://host/app?${key}=***&sslmode=require`);
		}
		for (const { dsn } of corpus) {
			const input = JSON.stringify({ dsn, user: 'unchanged' }, null, 2);
			const output = redactConnectionUrl(input);
			expect(JSON.parse(output)).toEqual({ dsn: redactConnectionUrl(dsn), user: 'unchanged' });
			expect(output).toContain('\n  "user": "unchanged"\n');
		}
		const dsn = 'postgres://user:credential[tail@host/app';
		for (const slash of [String.fromCharCode(92) + '/', String.fromCharCode(92) + 'u002f']) {
			const input = JSON.stringify({ dsn, ok: true }).replaceAll('/', slash);
			expect(JSON.parse(redactConnectionUrl(input))).toEqual({ dsn: 'postgres://user:***@host/app', ok: true });
		}
	});

	it('keeps an apparent URL inside a query credential in the redacted region', () => {
		for (const suffix of ['redis://suffix', 'postgres://user:extra@host/db']) {
			const dsn = `postgres://host/app?password=credential[${suffix}&x=1`;
			expect(new pg.Client(dsn).connectionParameters.password).toBe('credential[' + suffix);
			expect(redactConnectionUrl(dsn)).toBe('postgres://host/app?password=***&x=1');
		}
		const input = 'postgres://host/app?password=credential[redis://suffix&replica=redis://user:second@host';
		expect(redactConnectionUrl(input)).toBe('postgres://host/app?password=***&replica=redis://user:***@host');
		const adjacent = 'postgres://h/db?password=first,redis://u:credential&suffix@host/db';
		const safe = redactConnectionUrl(adjacent);
		expect(safe).not.toContain('credential');
		expect(safe).not.toContain('suffix');
	});

	it('finds every query password before any earlier credential removes its scheme', () => {
		for (const protocol of ['postgres', 'redis']) {
			for (const separator of [',', ' ', '\n']) {
				const second = `${protocol}://host/app?x=1&password=credential suffix&z=2`;
				const input = 'postgres://host/app?password=first' + separator + second;
				const output = redactConnectionUrl(input);
				expect(output).toContain('password=***');
				expect(output).not.toContain('credential');
				expect(output).not.toContain('suffix');
			}
			for (const inner of ['redis://suffix', 'redis://suffix/path', 'redis://user:earlier@host']) {
				for (const key of ['application_name', 'password']) {
					const dsn = `${protocol}://host/app?${key}=${inner}&password=credential suffix&z=2`;
					const output = redactConnectionUrl(dsn);
					expect(output).not.toContain('credential');
					expect(output).not.toContain('suffix&z');
					if (protocol === 'postgres') expect(new pg.Client(dsn).connectionParameters.password).toBe('credential suffix');
					else expectRedisPassword(dsn, 'credential suffix');
				}
			}
		}
	});

	it('matches query keys and schemes normalized by the Redis parser', () => {
		for (const control of ['\t', '\n', '\r']) {
			for (let position = 0; position <= 'password'.length; position++) {
				const key = 'password'.slice(0, position) + control + 'password'.slice(position);
				const dsn = `redis://host/app?${key}=credential suffix&x=1`;
				expectRedisPassword(dsn, 'credential suffix');
				expect(redactConnectionUrl(dsn)).toBe(`redis://host/app?${key}=***&x=1`);
			}
			const dsn = `postgres:/${control}/user:credential@host/app`;
			expect(new pg.Client(dsn).connectionParameters.password).toBe('credential');
			expect(redactConnectionUrl(dsn)).toBe(`postgres:/${control}/user:***@host/app`);
		}
	});

	it('cleans registered Postgres and Redis listeners before sink projection or console output', async () => {
		const postgres = createPgClient({ connectionString: 'postgres://host/app', autoShutdown: false });
		const redis = createRedisClient({ options: { lazyConnect: true }, autoShutdown: false });
		const records = [];
		const stop = setOperationalEventSink(record => { records.push(record); });
		const error = vi.spyOn(console, 'error').mockImplementation(() => {});
		try {
			for (const { dsn } of corpus) {
				const failure = new Error('connection failed ' + dsn);
				postgres.pool.emit('error', failure);
				redis.redis.emit('error', failure);
			}
			expect(records).toHaveLength(corpus.length * 2);
			for (const record of records) {
				expect(record.attributes.error.message).toContain('***');
				expect(record.attributes.error.message).not.toContain('credential');
				expect(record.attributes.error.message).not.toContain('suffix');
				expect(record.attributes.error.message.length).toBeLessThanOrEqual(512);
			}
			stop();
			for (const { dsn } of corpus) postgres.pool.emit('error', new Error('connection failed ' + dsn));
			expect(error).toHaveBeenCalledTimes(corpus.length);
			expect(inspect(error.mock.calls)).not.toContain('credential');
			expect(inspect(error.mock.calls)).not.toContain('suffix');
		} finally {
			stop();
			await postgres.end();
			await redis.quit();
		}
	});

	it('retains the text before an address or an email in registered connection diagnostics', async () => {
		const redis = createRedisClient({ options: { lazyConnect: true }, autoShutdown: false });
		const messages = [];
		const stop = setOperationalEventSink(record => { messages.push(record.attributes.error.message); });
		try {
			const ordinary = 'retry failed: operation was routed to ops@example.org';
			redis.redis.emit('error', new Error(ordinary));
			redis.redis.emit('error', new Error('Error: connecting to user:credential@cache'));
			redis.redis.emit('error', new Error('Error: connecting to user:credential@cache @ retry'));
			expect(messages).toEqual([ordinary, 'Error: connecting to user:***@cache', 'Error: connecting to user:***@cache @ retry']);
		} finally {
			stop();
			await redis.quit();
		}
	});

	it('treats a known connection field as an address even when the username resembles a log label', () => {
		const dsn = 'Error: credential suffix@cache.example';
		const safe = 'Error:***@cache.example';
		const driver = new Redis(dsn, { lazyConnect: true });
		try { expect(driver.options.password).toBe(' credential suffix'); }
		finally { driver.disconnect(); }
		const fields = { dsn, url: dsn, connectionString: dsn, redisUrl: dsn, address: dsn };
		const text = JSON.stringify({ nested: fields, message: 'Error: connecting to ops@example.org' }, null, 2);
		expect(JSON.parse(redactConnectionUrl(text))).toEqual({ nested: Object.fromEntries(Object.keys(fields).map(k => [k, safe])), message: 'Error: connecting to ops@example.org' });
		const cause = Object.assign(new Error('connection refused'), fields);
		const copy = new ReplayStorageError('read', cause).cause;
		for (const key of Object.keys(fields)) expect(copy[key]).toBe(safe);
	});

	it('redacts known addresses on a rejected query and in its nested driver details', async () => {
		const dsn = 'Error: credential suffix@cache.example';
		const safe = 'Error:***@cache.example';
		const failure = Object.assign(new Error('checkout failed'), { address: dsn, detail: { dsn } });
		Object.defineProperty(failure, 'redisUrl', { get: () => dsn });
		const client = createPgClient({ pool: {
			query: async () => { throw failure; }, connect: async () => { throw failure; },
			end: async () => {}, on: () => {}
		} });
		for (const call of [() => client.query('SELECT 1'), () => client.connect()]) {
			const error = await call().catch(reason => reason);
			expect(error.address).toBe(safe);
			expect(error.redisUrl).toBe(safe);
			expect(error.detail.dsn).toBe(safe);
			expect(inspect(error)).not.toContain('credential');
		}
	});

	it('cleans driver input even when the replay cause message and stack are already safe', () => {
		const cause = Object.assign(new Error('connection refused'), { address: 'cache:?password=credential&db=2' });
		const copy = new ReplayStorageError('read', cause).cause;
		expect(copy.address).toBe('cache:?password=***&db=2');
		expect(cause.address).toContain('credential');
		const invalid = Object.assign(new TypeError('Invalid URL'), { code: 'ERR_INVALID_URL', input: 'redis://app:credential#suffix@host' });
		expect(inspect(new ReplayStorageError('read', invalid), { depth: 4 })).not.toContain('credential');
		const clean = Object.assign(new Error('connection refused'), { address: 'cache:6379' });
		expect(new ReplayStorageError('read', clean).cause).toBe(clean);
	});

	it('cleans returned query and checkout errors and replay causes', async () => {
		for (const { dsn } of corpus) {
			const cause = Object.assign(new Error('connection failed ' + dsn), { code: 'ECONNREFUSED' });
			const client = createPgClient({ pool: {
				query: async () => { throw cause; },
				connect: async () => { throw cause; },
				end: async () => {},
				on: () => {}
			} });
			for (const operation of [() => client.query('SELECT 1'), () => client.connect()]) {
				const error = await operation().catch(failure => failure);
				expect(error.code).toBe('CONNECTION_FAILED');
				expect(error.cause.code).toBe('ECONNREFUSED');
				expect(error.cause.message).toContain('***');
				expect(inspect(error)).not.toContain('credential');
				expect(inspect(error)).not.toContain('suffix');
			}
			const replay = new ReplayStorageError('read', cause);
			expect(inspect(replay)).not.toContain('credential');
			expect(inspect(replay)).not.toContain('suffix');
		}
	});
});

it('preserves Redis Lua source locations while scrubbing credentials inside the reported detail', () => {
	const sha = 'c'.repeat(40);
	const source = ' script: ' + sha + ', on @user_script:12.';
	const ordinary = 'ERR user_script:12: inconsistent generation authority' + source;
	expect(redactConnectionUrl(ordinary)).toBe(ordinary);
	const detail = 'ERR user_script:12: connection failed for worker:credential@cache.internal';
	const safe = 'ERR user_script:12: connection failed for worker:***@cache.internal';
	expect(redactConnectionUrl(detail + source)).toBe(safe + source);
	expect(redactConnectionUrl('ReplyError: ' + detail + source + '\n    at connect (redis://worker:credential@cache/0)'))
		.toBe('ReplyError: ' + safe + source + '\n    at connect (redis://worker:***@cache/0)');

	// Redis 6.2 EVAL/EVALSHA runtime error format.
	const legacyHead = `ERR Error running script (call to f_${sha}): @user_script:1: `;
	expect(redactConnectionUrl(legacyHead + 'user_script:1: attempt to index nil')).toBe(legacyHead + 'user_script:1: attempt to index nil');
	expect(redactConnectionUrl(legacyHead + 'user_script:1: contact ops@example.org')).toBe(legacyHead + 'user_script:1: contact ops@example.org');
	expect(redactConnectionUrl('ReplyError: ' + legacyHead + 'attempt to index nil')).toBe('ReplyError: ' + legacyHead + 'attempt to index nil');
	const legacyWithCred = redactConnectionUrl('ReplyError: ' + legacyHead + 'connect redis://worker:credential@cache.internal/0\n    at eval (redis://app:secret@cache/0)');
	expect(legacyWithCred).toContain(legacyHead);
	expect(legacyWithCred).not.toContain('credential');
	expect(legacyWithCred).not.toContain('secret');

	// Redis 7+ / Valkey EVAL/FCALL runtime, redis.call(), cross-chunk and compile error formats.
	for (const fnErr of [
		'ERR mylib:12: bad argument script: my_fn, on @mylib:12.',
		'ERR @mylib:12: bad argument script: my_fn, on @mylib:12.',
		'ERR @mylib:1: contact ops@example.org',
		'ERR user_function:7: invalid state script: run_task, on @user_function:7.',
		'ReplyError: ERR @mylib:12: bad argument',
		`ERR wrong number of arguments for 'set' command script: ${sha}, on @user_script:1.`,
		`ReplyError: ERR wrong number of arguments for 'set' command script: ${sha}, on @user_script:1.`,
		`ERR user_script:1: exhausted allocation script: ${sha}, on @user_script:1.`,
		`ERR value is not an integer or out of range script: ${sha}, on @user_script:1.`,
		'ERR user_script:1: exhausted allocation script: on @user_script:1.',
		'ERR value is not an integer or out of range script: on @user_script:1.',
		'ReplyError: ERR user_script:1: exhausted allocation script: on @user_script:1.',
		'ReplyError: ERR value is not an integer or out of range script: on @user_script:1.',
		`WRONGTYPE Operation against a key holding the wrong kind of value script: ${sha}, on @user_script:1.`,
		`ReplyError: WRONGTYPE Operation against a key holding the wrong kind of value script: ${sha}, on @user_script:1.`,
		`NOPERM this user has no permissions to run the 'set' command script: my_fn, on @user_function:3.`,
		`ERR boom script: ${sha}, on @user_script:1.`,
		`ERR user_script:12: attempt to access undeclared variable script: ${sha}, on @enable_strict_lua:8.`,
		'ERR user_function:5: bad argument script: my_fn, on @mylib:5.',
		"ERR Error compiling function: @user_function:3: unexpected symbol near '='",
		"ERR Error compiling script (new function): user_script:1: unexpected symbol near '@'",
		"ReplyError: ERR Error compiling script (new function): user_script:1: unexpected symbol near '@'",
		"ReplyError: ERR Error compiling script (new function): user_script:1: unexpected symbol near '@'\n    at parseError (file:///app/index.js:10:5)",
		"ERR Error compiling function: user_function:3: unexpected symbol near '@'"
	]) {
		expect(redactConnectionUrl(fnErr), fnErr).toBe(fnErr);
	}
	const fnWithCred = redactConnectionUrl('ReplyError: ERR @mylib:12: connect redis://worker:credential@cache.internal/0 script: my_fn, on @mylib:12.');
	expect(fnWithCred).toBe('ReplyError: ERR @mylib:12: connect redis://worker:***@cache.internal/0 script: my_fn, on @mylib:12.');
	expect(redactConnectionUrl('ERR user_script:1: connect redis://worker:credential@cache.internal/0 script: on @user_script:1.'))
		.toBe('ERR user_script:1: connect redis://worker:***@cache.internal/0 script: on @user_script:1.');
	expect(redactConnectionUrl('ERR connect worker:credential@cache.internal script: on @user_script:1.'))
		.toBe('ERR connect worker:***@cache.internal script: on @user_script:1.');
	expect(redactConnectionUrl('ERR user_script:1: {"dsn":"redis:\\/\\/user:credential@host"} script: on @user_script:1.'))
		.toBe('ERR user_script:1: {"dsn":"redis://user:***@host"} script: on @user_script:1.');
	expect(redactConnectionUrl('ERR redis://app:credential script: on @user_script:1.')).not.toContain('credential');
	expect(redactConnectionUrl('ERR worker:credential script: on @user_script:1.')).not.toContain('credential');
	expect(redactConnectionUrl('ERR user_script:1: ?password=credential script: on @user_script:1.')).not.toContain('credential');
	const jsonDetail = `ERR user_script:1: {"dsn":"redis:\\/\\/user:credential@host"} script: ${sha}, on @user_script:1.`;
	expect(redactConnectionUrl(jsonDetail)).toBe(`ERR user_script:1: {"dsn":"redis://user:***@host"} script: ${sha}, on @user_script:1.`);
	const jsonQueryDetail = `ERR user_script:1: {"dsn":"redis:\\/\\/host\\/0?password=credential"} script: ${sha}, on @user_script:1.`;
	expect(redactConnectionUrl(jsonQueryDetail)).toBe(`ERR user_script:1: {"dsn":"redis://host/0?password=***"} script: ${sha}, on @user_script:1.`);
	// Wrapped prose addresses, IPv6 hosts, and prose emails stay preserved.
	expect(redactConnectionUrl('Error: connecting to (user:credential@cache.example/0)')).toBe('Error: connecting to (user:***@cache.example/0)');
	expect(redactConnectionUrl('Error: connecting to user:credential@[::1]:6379')).toBe('Error: connecting to user:***@[::1]:6379');
	expect(redactConnectionUrl('Error: (contact ops@example.org)')).toBe('Error: (contact ops@example.org)');
	expect(redactConnectionUrl('Error: contact (ops@example.org).')).toBe('Error: contact (ops@example.org).');
	expect(redactConnectionUrl('Error: contact <ops@example.org>,')).toBe('Error: contact <ops@example.org>,');

	// Lua framing must never allow credential smuggling across authority, query, header or newline boundaries.
	for (const smuggled of [
		'ERR @mylib:1: redis://user:credential\nsuffix@host/app',
		`ERR Error running script (call to f_${sha}): @user_script:1: redis://user:credential\nsuffix@host/app`,
		'ERR @mylib:1: redis://host/app?pass\nword=credential suffix&x=1',
		'ERR @mylib:1: postgres:/\n/user:credential@host/app',
		'ERR @mylib:1: redis://host/app?password=credential\nsuffix&x=1',
		'ERR redis://app:credential script: suffix, on @localhost:6379.',
		'ERR redis://host/app?password=credential script: suffix, on @localhost:6379.',
		`ERR user_script:1: redis://app:credential script: ${sha}, on @user_script:1.\n@cache.internal/0`,
		`ERR user_script:1: redis:/\t/app:credential script: ${sha}, on @user_script:1.`,
		`ERR user_script:1: redis://host/app?password=credential script: suffix, on @user_script:1.`,
		`ERR Error running script (call to f_${sha}): @user_script:1: redis://app:credential script: suffix, on @localhost:6379.`,
		// Bare user:pass / :pass, @ in password, bracket/tab/non-RFC scheme open authorities.
		'ERR user_script:1: app:credential script: suffix, on @user_script:1.',
		'ERR user_script:1: :credential script: suffix, on @user_script:1.',
		'ERR @mylib:1: app:credential script: suffix, on @mylib:1.',
		'ERR user_script:1: redis://user:p@credential script: suffix, on @user_script:1.',
		'ERR user_script:1: //user:p@credential script: suffix, on @user_script:1.',
		'ERR user_script:1: postgres://user:p@credential script: suffix, on @user_script:1.',
		'ERR user_script:1: [//user:credential script: suffix, on @user_script:1.',
		'ERR user_script:1: foo\t[//user:credential script: suffix, on @user_script:1.',
		'ERR user_script:1: connect:\tredis://user:credential script: suffix, on @user_script:1.',
		'ERR user_script:1: [redis://user:credential script: suffix, on @user_script:1.',
		'ERR user_script:1: foo:redis://user:credential script: suffix, on @user_script:1.',
		'ERR user_script:1: ://user:credential script: suffix, on @user_script:1.',
		'ERR user_script:1: my_proto://user:credential script: suffix, on @user_script:1.',
		// Cross-newline credentials and query passwords anchored by frame[3].
		'ERR user_script:1: ok script: credential, on @user_script:1.\n@cache.internal/0',
		'ERR user_script:1: ok script: credential, on @user_script:1.\r\n@cache.internal/0',
		'ERR user_script:1: credential@cache.example script: suffix, on @user_script:1.\n@cache.internal/0',
		'ERR user_script:1: ok script: abc, on @user_script:1.\n@cache.internal/0?password=credential&x=1',
		'ERR user_script:1:  script: abc, on @user_script:1.\n?password=credential&x=1',
		'ERR user_script:1: failed  script: abc, on @user_script:1.\n?password=credential&x=1',
		'ERR user_script:1: x@y script: abc, on @user_script:1.\n?password=credential&x=1',
		'ERR user_script:1: redis://host/app#frag script: abc, on @user_script:1.\n?password=credential&x=1',
		// Immediate bare credentials and query passwords after colon-bearing Lua headers.
		'ERR @mylib:1: credential@cache.example',
		'ERR Error compiling function: @user_function:3: credential@cache.example',
		`ERR Error running script (call to f_${sha}): @user_script:1: credential@cache.example`,
		'ERR Error compiling script (new function): @user_script:1: credential@cache.example',
		'ERR @mylib:1: @cache.internal/0?password=credential&x=1',
		`ERR Error running script (call to f_${sha}): @user_script:1: @cache.internal/0?password=credential&x=1`,
		'ERR Error compiling function: @user_function:3: @cache.internal/0?password=credential&x=1',
		'ERR Error compiling script (new function): user_script:1: failed \n@cache.internal/0?password=credential&x=1',
		'ERR user_script:1: worker:p@credential script: suffix, on @user_script:1.',
		'ERR user_script:1: credential@cache.example script: suffix, on @user_script:1.',
		// Multi-@, JSON-colon, head-activated query, and multiline compile smuggling.
		'ERR @mylib:1: fail credential@x\n@cache.internal/0',
		'ERR @mylib:1: fail credential@pass@cache.internal/0',
		`ERR Error running script (call to f_${sha}): @user_script:1: fail credential@x\n@cache.internal/0`,
		'ERR Error compiling script (new function): user_script:1: fail credential@x\n@cache.internal/0',
		'ERR user_script:1: fail credential@x@cache.internal/0 script: my_fn, on @user_script:1.',
		"ERR @mylib:1: credential near '@'\n@cache.internal/0",
		'ERR @mylib:1: {"a":"credential@cache.example"}',
		'ERR @mylib:1: ["a:","credential@cache.example"]',
		`ERR Error running script (call to f_${sha}): @user_script:1: {"a":"credential@cache.example"}`,
		'ERR Error compiling script (new function): user_script:1: {"a":"credential@cache.example"}',
		'ERR user_script:1: {"a":"credential@cache.example/0"} script: my_fn, on @user_script:1.',
		'ReplyError: ERR {"a":"credential@cache.example/0"} script: my_fn, on @user_script:1.',
		'ERR {"a":"credential@cache.example/0"} script: my_fn, on @user_script:1.',
		'WRONGTYPE {"a":"credential@cache.example/0"} script: my_fn, on @user_script:1.',
		'ERR {"a":"credential","b":"@"} script: my_fn, on @user_script:1.',
		'ERR {"a":"credential","b":"@cache.example"} script: my_fn, on @user_script:1.',
		'ReplyError: ERR @mylib:1: {"a":"?password=credential"}',
		'ReplyError: ERR @mylib:1: {"a":"?password=","b":"credential"}',
		'ReplyError: ERR @mylib:1: {"a":"?a=1","b":"&password=credential"}',
		`ERR Error running script (call to f_${sha}): @user_script:1: {"a":"?password=credential"}`,
		'ERR Error compiling function: @user_function:3: {"a":"?password=credential"}',
		'ReplyError: ERR @mylib:1: ?a=1 script: my_fn, on @mylib:1.\n&password=credential',
		'ReplyError: ERR @mylib:1: ?a=1 script: my_fn, on @mylib:1.\n&%70assword=credential',
		'ReplyError: ERR @mylib:1: ?a=1 script: my_fn, on @mylib:1.\n&pass\tword=credential',
		'ERR user_script:1: contact ops@example.org?a=1 script: my_fn, on @user_script:1.\n&password=credential',
		'ReplyError: ERR @mylib:1: ?password= script: credential, on @mylib:1.',
		'ReplyError: ERR @mylib:1: ?password= script: my_fn, on @mylib:1.\ncredential',
		'ERR user_script:1: contact ops@example.org?password= script: credential, on @user_script:1.',
		"ERR Error compiling script (new function): user_script:1: credential\n near '@'",
		"ERR Error compiling script (new function): user_script:1: credential near '@'",
		// Open query params, literal '***', JSON escape desync, socket-path, trailing '@', and label multi-'@' smuggling.
		'ReplyError: ERR @mylib:1: ["?a=1","&password=","credential"]',
		'ReplyError: ERR @mylib:1: ["?a=1","&%70assword=","credential"]',
		'ERR @mylib:1: {"a":"redis://h/0?a=1","b":"&password=","c":"credential"}',
		`ERR Error running script (call to f_${sha}): @user_script:1: {"a":"?a=1","b":"&password=","c":"credential"}`,
		'ERR Error compiling function: @user_function:3: {"a":"?a=1","b":"&password=","c":"credential"}',
		'ReplyError: ERR @mylib:1: ["?a=1","&password=","credential","#"] script: my_fn, on @mylib:1.',
		'ReplyError: ERR @mylib:1: ["?password=***","credential"]',
		'ReplyError: ERR @mylib:1: ["?a=1","&password=***","credential"]',
		'ReplyError: ERR @mylib:1: ["?password=***","credential","#"] script: my_fn, on @mylib:1.',
		'ERR {"a":"credential","b":"@\\/"} script: my_fn, on @user_script:1.',
		'ERR {"a":"credential","b":"@\\u0020/x"} script: my_fn, on @user_script:1.',
		'ERR {"a":"credential","b":"@\\n/x"} script: my_fn, on @user_script:1.',
		'ERR @mylib:1: {"x":"/","a":"credential","b":"@\\/"}',
		'ERR Error compiling function: @user_function:3: {"x":"/","a":"credential","b":"@\\/"}',
		'ERR @mylib:1: "/ x:credential@\\/y"',
		'ERR {"a":"credential","b":"\\u002f@host/0"} script: my_fn, on @user_script:1.',
		'ERR @mylib:1: {"x":"/","a":"credential","b":"\\u002f@host/0"}',
		'ERR {"secret":"credential","dsn":"redis:\\u002f\\u002fuser:p@host/0"} script: my_fn, on @user_script:1.',
		'ERR @mylib:1: {"a":"\\u0023?password=credential"}',
		'ReplyError: ERR @mylib:1: {"a":"?a=1","b":"\\u0023&password=credential"}',
		'ERR {"a":"\\u0023?password=credential","b":"#"} script: my_fn, on @user_script:1.',
		'ERR @mylib:1: {"a":"/tmp/s","b":"#?password=credential"}',
		'ERR @mylib:1: {"a":"/tmp/s?x=1","b":"#&password=credential"}',
		'ERR Error compiling function: @user_function:3: {"a":"/tmp/s","b":"#?password=credential"}',
		'ERR user_script:1: "credential@ " script: my_fn, on @user_script:1.',
		'ERR user_script:1: credential@cache.example @ script: suffix, on @user_script:1.',
		'ERR user_script:1: credential@cache.example @ x script: my_fn, on @user_script:1.',
		'ERR @mylib:1: credential@cache.example @ script: my_fn, on @mylib:1.',
		'ERR user_script:1: fail credential@x@cache.internal @ script: my_fn, on @user_script:1.',
		'ERR /a script: my_fn, on @user_script:1.\n//x#?password=credential',
		'ERR /a script: my_fn, on @user_script:1.\n//x?a=1#&password=credential',
		'ERR user_script:1: /a script: my_fn, on @user_script:1.\r\n//x#?password=credential',
		`ERR Error: credential@x ops@example.org script: ${sha}, on @user_script:1.`,
		`ERR Error: credential@x worker:p@cache.internal script: ${sha}, on @user_script:1.`,
		`ERR user_script:1: /a Error: credential@x ops@example.org script: ${sha}, on @user_script:1.`,
		'ERR @mylib:1: credential :@cache.example',
		'ERR @mylib:1: credential foo:@cache.example',
		// Empty local-part / space-after-colon label bypasses, token-delimiter & newline fusion smuggling.
		`ERR Error: credential @cache.example script: ${sha}, on @user_script:1.`,
		`ERR Error: credential foo: @cache.example script: ${sha}, on @user_script:1.`,
		`ERR Error: credential : @cache.example script: ${sha}, on @user_script:1.`,
		`ERR user_script:1: /a Error: credential @cache.example script: ${sha}, on @user_script:1.`,
		'Error: credential @cache.example',
		'Error: credential foo: @cache.example',
		'Error: credential : @cache.example',
		'ERR @mylib:1: credential(:x@cache.example)',
		'ERR @mylib:1: credential=foo:x@cache.example',
		`ERR Error running script (call to f_${sha}): @user_script:1: credential(:x@cache.example)`,
		'ERR Error compiling script (new function): user_script:1: credential(:x@cache.example)',
		'ERR Error compiling function: @user_function:3: credential(:x@cache.example)',
		`ERR user_script:1: credential(:x@cache.example script: ${sha}, on @user_script:1.`,
		`ERR Error: credential(:x@cache.example script: ${sha}, on @user_script:1.`,
		'ERR @mylib:1: credential\n:x@cache.example',
		'ERR @mylib:1: "credential"\n{"a":"credential","b":"@\\/"}',
		'Error: credential(:x@cache.example)',
		'Error: credential\n:x@cache.example',
		'ERR @mylib:1: fail credential(ops@example.org)',
		'ERR @mylib:1: fail credential\nops@example.org',
		'Error: fail credential(ops@example.org)',
		// Post-@ control fusion, tab-fused SHA host, trailing-dot host, and asymmetric delimiter smuggling.
		'Error: fail credential@\nexample.org',
		'Error: fail credential@host\n.example',
		'Error: fail credential@\texample.org',
		'Error: fail credential@host\t.example',
		'ERR @mylib:1: fail credential@\nexample.org',
		'ERR @mylib:1: fail credential@host\n.example',
		'ERR @mylib:1: fail credential@\texample.org',
		`ERR Error running script (call to f_${sha}): @user_script:1: fail credential@\nexample.org`,
		'ERR Error compiling function: @user_function:3: fail credential@\nexample.org',
		'ERR Error compiling script (new function): user_script:1: fail credential@\nexample.org',
		`ERR Error: fail credential@\texample.org script: ${sha}, on @user_script:1.`,
		`ERR user_script:1: fail credential@host\t.example script: ${sha}, on @user_script:1.`,
		'ReplyError: ERR fail credential@\texample.org script: my_fn, on @user_script:1.',
		`ERR foo:x@cache.example\tcredential script: ${sha}, on @user_script:1.`,
		`ERR user_script:1: foo:x@cache.example\tcredential script: ${sha}, on @user_script:1.`,
		`ERR foo:x@a.\tcredential script: ${sha}, on @user_script:1.`,
		`ERR foo:x@cache.example\tcredential\tsuffix script: ${sha}, on @user_script:1.`,
		'Error: auth failed credential@redis.',
		'Error: auth failed credential@redis. retrying',
		'ERR @mylib:1: auth failed credential@redis.',
		'ERR @mylib:1: auth failed credential@redis. retrying',
		`ERR Error running script (call to f_${sha}): @user_script:1: auth failed credential@redis. retrying`,
		'ReplyError: ERR auth failed credential@redis. retrying script: my_fn, on @user_script:1.',
		'Error: credential )@cache.example',
		'Error: credential ]@cache.example',
		'Error: credential }@cache.example',
		'Error: credential [@cache.example',
		'Error: credential \\@cache.example',
		'Error: credential !@cache.example',
		'ERR @mylib:1: credential )@cache.example',
		`ERR Error: credential )@cache.example script: ${sha}, on @user_script:1.`,
		'ERR @mylib:1: fail (credential)ops@example.org',
		'Error: fail (credential)ops@example.org',
		'ERR @mylib:1: fail [credential]ops@example.org',
		'Error: fail [credential]ops@example.org',
		'ERR @mylib:1: (credential):x@cache.example',
		'ERR @mylib:1: [credential]:x@cache.example',
		'ERR @mylib:1: {credential}:x@cache.example',
		// Post-@ control fusion in separateAddress, unvalidated separateAddress hosts, unanchored mailHost suffixes, and asymmetric leading delimiters.
		'Error: credential foo:x@\nexample.org',
		'Error: credential foo:x@\texample.org',
		'Error: credential foo:x@host\n.example',
		'Error: credential foo:x@host\t.example',
		'Error: credential :x@\nexample.org',
		'ERR @mylib:1: credential foo:x@\nexample.org',
		'ERR @mylib:1: credential :x@\texample.org',
		'ERR @mylib:1: credential foo:x@host\t.example',
		`ERR Error running script (call to f_${sha}): @user_script:1: credential foo:x@\nexample.org`,
		'ERR Error compiling function: @user_function:3: credential foo:x@\nexample.org',
		'ERR Error compiling script (new function): user_script:1: credential foo:x@\nexample.org',
		`ERR user_script:1: Error: credential foo:x@\texample.org/0 script: ${sha}, on @user_script:1.`,
		'Error: credential :x@)',
		'Error: credential :x@!',
		'Error: credential :x@.',
		'Error: credential :x@redis.',
		'Error: credential :x@\x01',
		'ERR @mylib:1: credential :x@)',
		'ERR @mylib:1: credential :x@\\',
		'ERR @mylib:1: credential :x@\x01',
		'ERR @mylib:1: credential :x@redis.',
		`ERR Error: credential u:x@a.. script: ${sha}, on @user_script:1.`,
		'Error: fail credential@a.b\x01x',
		'Error: fail credential@a.b"x',
		'Error: fail credential@a.b=x',
		'Error: fail credential@a.b..',
		'Error: fail credential@a.b\x00x',
		'Error: fail credential@a.b\\x',
		'Error: fail credential@a.b[x',
		'Error: fail credential@a.b:secret',
		'ERR @mylib:1: fail credential@a.b\x01x',
		'ERR @mylib:1: fail credential@a.b\\x',
		'ERR @mylib:1: fail credential@a.b[x',
		'ERR @mylib:1: fail credential@a.b:secret',
		'Error: credential >:x@cache.example',
		'ERR @mylib:1: credential >:x@cache.example',
		'ERR @mylib:1: credential |:x@cache.example',
		'ERR @mylib:1: credential !:x@cache.example',
		// mailHost URL-tail smuggling, C0/Unicode whitespace word splitting, pre-delimiter wrappers/controls, and bogus IPv6 brackets.
		'Error: fail ops@example.org?password=credential',
		'Error: fail ops@example.org/0?password=credential',
		'Error: fail ops@example.org? &password=credential',
		'Error: fail credential@cache.example?password=suffix',
		'Warning: contact ops@example.org/0?password=credential',
		`ERR Error: fail ops@example.org/0?password=credential script: ${sha}, on @user_script:1.`,
		'Error: fail credential@cache.example/0',
		'Error: fail credential@cache.example#frag',
		'Error: fail credential@cache.example?db=0',
		'ERR @mylib:1: fail credential@cache.example/0',
		'ERR @mylib:1: fail credential@cache.example#frag',
		'ERR @mylib:1: fail credential@cache.example?db=0',
		`ERR user_script:1: fail credential@cache.example/0 script: ${sha}, on @user_script:1.`,
		`ERR Error running script (call to f_${sha}): @user_script:1: fail credential@cache.example/0`,
		'ERR Error compiling function: @user_function:3: fail credential@cache.example/0',
		'Error: fail credential@a.b\x0bx',
		'ERR @mylib:1: fail credential@a.b\x0bx',
		'ERR @mylib:1: credential :x@a.b\x0bx',
		'Error: credential\x0b:x@cache.example',
		'ERR @mylib:1: credential\x0b:x@cache.example',
		'ERR @mylib:1: fail\x0bcredential@cache.example',
		'Error:\x0bcredential :x@cache.example',
		'Error:\x0bfail credential@cache.example',
		'Error: credential :x@a.b)/0',
		'Error: credential :x@a.b./0',
		'Error: credential :x@a.b,/0',
		'ERR @mylib:1: credential :x@a.b)/0',
		'Error: credential :x@a.b\t/0',
		'Error: credential :x@a.b\n/0',
		'ERR @mylib:1: credential :x@a.b\t/0',
		'ERR @mylib:1: credential :x@a.b\n/0',
		'Error: credential :x@[.]',
		'Error: credential :x@[..]',
		'Error: credential :x@[a]',
		'Error: credential :x@[:::]',
		'ERR @mylib:1: credential :x@[.]',
		`ERR Error: credential u:x@[.] script: ${sha}, on @user_script:1.`,
		`ERR Error: credential u:x@[..] script: ${sha}, on @user_script:1.`,
		`ERR Error: credential u:x@[a] script: ${sha}, on @user_script:1.`,
		// Non-space Unicode/C0 whitespace before/after '@' and '?', plus unbounded ports.
		'Error: \x0b credential@cache.example',
		'Error: \ufeff credential@cache.example',
		'Error: \u00a0 credential@cache.example',
		'Error: \x01 credential@cache.example',
		'ERR @mylib:1: \x0b credential@cache.example',
		'ERR @mylib:1: \ufeff credential@cache.example',
		`ERR Error running script (call to f_${sha}): @user_script:1: \x0b credential@cache.example`,
		'ERR Error compiling function: @user_function:3: \x0b credential@cache.example',
		`ERR user_script:1: \x0b credential@cache.example script: ${sha}, on @user_script:1.`,
		'user:credential@\x0bhost',
		'user:credential@\u00a0host',
		'user:credential@\ufeffhost',
		'ERR @mylib:1: credential@\x0bhost/0',
		'host\x0b?password=credential',
		'host\ufeff?password=credential',
		'host/\x0b?password=credential',
		`ERR Error: credential u:x@a.b:99999999 script: ${sha}, on @user_script:1.`,
		// Leading C0/Unicode-ws protocol-relative URLs, C1/Cf invisible prose prefixes, and Unix socket '??' queries.
		'\x0b//user:credential@host/app',
		'\x0c//user:credential@host/app',
		'\x01//user:credential@host/app',
		'\ufeff//user:credential@host/app',
		'ERR user_script:1: a/b\x0b//user:credential script: suffix, on @user_script:1.',
		'Error: \u0085 credential@cache.example',
		'Error: \u200b credential@cache.example',
		'Error: ! credential@cache.example',
		'ERR @mylib:1: \u0085 credential@cache.example',
		'ERR @mylib:1: \u200b credential@cache.example',
		`ERR Error running script (call to f_${sha}): @user_script:1: \u0085 credential@cache.example`,
		'ERR Error compiling function: @user_function:3: \u0085 credential@cache.example',
		`ERR user_script:1: \u0085 credential@cache.example script: ${sha}, on @user_script:1.`,
		'/tmp/redis.sock??password=credential#suffix',
		'/tmp/redis.sock??password=credential&db=2',
		// Unix socket paths containing C0/ws/[ + '//', '://', '/\t/', Lua '\n\x0b//', and Hangul filler prose prefixes.
		'/tmp/s\x0b//x?a=1#&password=credential',
		'/tmp/s\x0b//x?password=credential#suffix',
		'/tmp/s\x0b//x#?password=credential',
		'/tmp/s\ufeff//x?a=1#&password=credential',
		'/tmp/s\x0b//x??password=credential#suffix',
		'{"dsn":"/tmp/s\\u000b//x?a=1#&password=credential"}',
		'ERR /a script: my_fn, on @user_script:1.\n\x0b//x#?password=credential',
		'ERR /a script: my_fn, on @user_script:1.\n\x0b//x?a=1#&password=credential',
		'ERR user_script:1: /a\x0b//x#?password=credential script: suffix, on @user_script:1.',
		'/tmp/s //x?a=1#&password=credential',
		'/tmp/s[//x?a=1#&password=credential',
		'/tmp/s://x?a=1#&password=credential',
		'/tmp/s //x??password=credential#suffix',
		'/tmp/s://x??password=credential#suffix',
		'/\t/tmp/s?a=1#&password=credential',
		'/\t/tmp/s?password=credential#suffix',
		'/\t/tmp/s??password=credential#suffix',
		'Error: \u3164 credential@cache.example',
		'ERR @mylib:1: \u3164 credential@cache.example',
		// Embedded /\t/ and bare/invalid '://' socket-path queries in free text and Lua trailers.
		'connection failed /\t/tmp/s?a=1#&password=credential',
		'connection failed /\t/tmp/s?password=credential#suffix',
		'connection failed /\t/tmp/s??password=credential#suffix',
		'connection failed /\n/tmp/s?a=1#&password=credential',
		'ERR @mylib:1: fail /\t/tmp/s?a=1#&password=credential',
		'ERR user_script:1: /\t/a?password=credential#x script: suffix, on @user_script:1.',
		'ERR user_script:1: /\t/a#?password=credential script: suffix, on @user_script:1.',
		'ERR user_script:1: /\t/a?a=1#frag script: my_fn, on @user_script:1.\n&password=credential',
		'connection failed /tmp/s ://x?a=1#&password=credential',
		'connection failed /tmp/s ://x?password=credential#suffix',
		'connection failed /tmp/s ://x??password=credential#suffix',
		'connection failed /tmp/s(://x?a=1#&password=credential',
		'ERR /a script: my_fn, on @user_script:1.\n://x#?password=credential',
		'ERR @mylib:1: {"a":"/tmp/s ://x","b":"#?password=credential"}',
		'ERR user_script:1: /a ://x?password=credential#x script: suffix, on @user_script:1.',
		'ERR user_script:1: /a ://x?a=1#frag script: my_fn, on @user_script:1.\n&password=credential',
		// Multiline/tab/bracket/C0 embedded socket paths, relative URLs, IPv6 query hosts, and bare credentials.
		'connection failed\n/run/redis.sock?a=1#&password=credential',
		'connection failed\n/tmp/redis.sock??password=credential#suffix',
		'connection failed\n/run/redis.sock?db=2&password=credential#suffix&x=1',
		'connection failed\n/\t/tmp/s?a=1#&password=credential',
		'connection failed\t/tmp/s?a=1#&password=credential',
		'Error:\n/tmp/s?a=1#&password=credential',
		'ERR @mylib:1: fail\n/tmp/s?a=1#&password=credential',
		'ERR user_script:1: fail\t/tmp/s?a=1#frag script: my_fn, on @user_script:1.\n&password=credential',
		'ERR user_script:1: fail\t/tmp/s?a=1#&password=credential script: suffix, on @user_script:1.',
		'connection failed [/tmp/s?a=1#&password=credential]',
		'connection failed [/tmp/redis.sock??password=credential#suffix]',
		'connection failed [/run/redis.sock?db=2&password=credential#suffix]',
		'connection failed\x0b/tmp/s?a=1#&password=credential',
		'ERR user_script:1: [/a?a=1#frag] script: my_fn, on @user_script:1.\n&password=credential',
		'ERR user_script:1: \x0b/a?a=1#frag script: my_fn, on @user_script:1.\n&password=credential',
		'connection failed\n//user:credential@host/app',
		'connection failed\t//user:credential@host/app',
		'connection failed\r\n//user:credential@host/app',
		'ERR @mylib:1: fail\n//user:credential@host/app',
		'ERR user_script:1: fail\t//user:credential script: suffix, on @user_script:1.',
		'connection failed\n[::1]:6379?password=credential&db=2',
		'connection failed\t[::1]:6379?password=credential&db=2',
		'connection failed [[::1]:6379?password=credential&db=2]',
		'Error at /app/index.js\nuser:credential@host',
		'Error at /app/index.js:10:5\nuser:credential@host',
		'status:ok/1\nuser:credential@host',
		// Multi-control rawToken clobbering, unspaced [ipv6]/[hex], and non-scheme control-split slashes.
		'connection failed\n[::1]:6379\t?password=credential&db=2',
		'connection failed\n[::1]:6379\n?password=credential&db=2',
		'connection failed\n[\t::1]:6379?password=credential&db=2',
		'connection failed [[::1]:6379\t?password=credential&db=2]',
		'connection failed\n[::1]/\x0b?password=credential&db=2',
		'connection failed\n[::1]/a[?password=credential&db=2',
		'status:ok\nfoo/bar\n?password=credential',
		'status:ok\ncache:6379\t?password=credential&db=2',
		'status:ok\nhost/\x0b?password=credential&db=2',
		'status:ok/1[::1]:6379?password=credential&db=2',
		'status:ok/1[dead]:credential@host',
		'ERR user_script:1: fail\t[::1]:6379\t?a=1 script: my_fn, on @user_script:1.\n&password=credential',
		'ERR user_script:1: fail\t[::1]/\x0b?a=1 script: my_fn, on @user_script:1.\n&password=credential',
		'ERR user_script:1: status:ok\tcache:6379\t?a=1 script: my_fn, on @user_script:1.\n&password=credential',
		'ERR user_script:1: status:ok/1[dead]:credential script: suffix, on @user_script:1.',
		'Error: https://example.com/a//\n/run/redis.sock?a=1#&password=credential',
		'Error: https://example.com/a//\n/tmp/redis.sock??password=credential#suffix',
		'Error: https://example.com/a//\n/run/redis.sock?db=2&password=credential#suffix&x=1',
		'Error: https://example.com/a//\n/\t/tmp/s?a=1#&password=credential',
		'foo//\n/run/redis.sock?a=1#&password=credential',
		'Error: :/\n/run/redis.sock?a=1#&password=credential',
		'Error: 123:/\n/run/redis.sock?a=1#&password=credential',
		'Error: foo_bar:/\n/run/redis.sock?a=1#&password=credential',
		'ERR user_script:1: https://example.com/a//\t/tmp/s?a=1#frag script: my_fn, on @user_script:1.\n&password=credential',
		'ERR user_script:1: foo//\t/tmp/s?a=1#frag script: my_fn, on @user_script:1.\n&password=credential',
		'ERR user_script:1: :/\t/tmp/s?a=1#frag script: my_fn, on @user_script:1.\n&password=credential',
		'ERR user_script:1: 123:/\t/tmp/s?a=1#frag script: my_fn, on @user_script:1.\n&password=credential',
		// Embedded Unix socket paths after Windows drives, truncated schemes, // comments, and mixed rawToken prefixes.
		'Error: 123\tfoo:/\n/run/redis.sock?a=1#&password=credential',
		'Error: foo_bar\tbaz:/\n/run/redis.sock?a=1#&password=credential',
		'Error: 123[a:/\n/run/redis.sock?a=1#&password=credential',
		'Error: foo_bar[baz:/\n/run/redis.sock?a=1#&password=credential',
		'ERR user_script:1: 123[a:/\t/tmp/s?a=1#frag script: my_fn, on @user_script:1.\n&password=credential',
		'ERR user_script:1: 123\tfoo:/\t/tmp/s?a=1#frag script: my_fn, on @user_script:1.\n&password=credential',
		'Error: //\n/run/redis.sock?a=1#&password=credential',
		'//\n/run/redis.sock?a=1#&password=credential',
		'Error: //\n/tmp/redis.sock??password=credential#suffix',
		'Error: //\n/run/redis.sock?db=2&password=credential#suffix&x=1',
		'Error: //\t/run/redis.sock?a=1#&password=credential',
		'ERR user_script:1: //\t/tmp/s?a=1#frag script: my_fn, on @user_script:1.\n&password=credential',
		'ERR user_script:1: //\t/tmp/s script: my_fn, on @user_script:1.\n?a=1#&password=credential',
		'Error: C:/\n/run/redis.sock?a=1#&password=credential',
		'Error: C:/\n/tmp/redis.sock??password=credential#suffix',
		'Error: C:/\n/run/redis.sock?db=2&password=credential#suffix&x=1',
		'Error: https:/\n/run/redis.sock?a=1#&password=credential',
		'Error: file:/\n/run/redis.sock?a=1#&password=credential',
		'ERR user_script:1: C:/\t/tmp/s?a=1#frag script: my_fn, on @user_script:1.\n&password=credential',
		'ERR user_script:1: C:/\t/tmp/s script: my_fn, on @user_script:1.\n?a=1#&password=credential'
	]) {
		const out = redactConnectionUrl(smuggled);
		expect(out, smuggled).not.toContain('credential');
		expect(out, smuggled).not.toContain('suffix');
	}
	for (const dsnSmuggled of [
		'user:credential@\x0bhost',
		'Error: fail credential@\x0bcache.example',
		'host\x0b?password=credential',
		'\x0b//user:credential@host/app',
		'/tmp/redis.sock??password=credential#suffix',
		'/tmp/s\x0b//x?a=1#&password=credential',
		'/tmp/s\x0b//x?password=credential#suffix',
		'/tmp/s\x0b//x??password=credential#suffix',
		'/tmp/s //x?a=1#&password=credential',
		'/tmp/s://x?a=1#&password=credential',
		'/\t/tmp/s?password=credential#suffix',
		'/\t/tmp/s??password=credential#suffix',
		'host/0 ?password=credential',
		'host/a=?password=credential',
		'?password=credential'
	]) {
		const out = redactConnectionUrl(dsnSmuggled, 'dsn');
		expect(out, dsnSmuggled).not.toContain('credential');
		expect(out, dsnSmuggled).not.toContain('suffix');
	}

	// pg-connection-string query-only and scheme-without-slashes forms, plus
	// JSON strings with escaped slashes embedded inside free text.
	for (const pgDsn of [
		'postgres:app?host=h&password=credential',
		'postgresql:app?host=h&password=credential&sslmode=require',
		'?host=h&password=credential',
		'?password=credential&host=h'
	]) {
		expect(new pg.Client(pgDsn).connectionParameters.password, pgDsn).toBe('credential');
		for (const sample of [pgDsn, 'connect failed: ' + pgDsn, 'connect failed "' + pgDsn + '"']) {
			const out = redactConnectionUrl(sample);
			expect(out, sample).toContain('password=***');
			expect(out, sample).not.toContain('credential');
		}
	}
	for (const embeddedJson of [
		'connect failed: {"url":"postgres:\\/\\/user:credential@host\\/app"}',
		'connect failed: {"url":"postgres:\\/\\/host\\/app?password=credential&sslmode=require"}',
		'connect failed: {"url":"redis:\\/\\/user:credential@host:6379\\/0"}',
		'connect failed: {"url":"redis:\\u002f\\u002fhost\\u002f0?password=credential&db=1"}',
		'connect failed: {"url":"\\/run\\/redis.sock?password=credential&db=2"}',
		`ERR user_script:1: "redis:\\/\\/user:credential script: suffix, on @user_script:1.`,
		// Escaped-slash JSON smuggling across Lua headers, trailers, and newlines.
		'ERR @mylib:1: {"a":"redis:\\/\\/h\\/0?a=1","b":"&password=","c":"credential"}',
		'ERR @mylib:1: {"a":"redis:\\u002f\\u002fh\\u002f0?a=1","b":"&password=","c":"credential"}',
		'ERR @mylib:1: {"a":"\\/tmp\\/s","b":"#?password=credential"}',
		'ERR @mylib:1: {"a":"\\u002ftmp\\u002fs","b":"#?password=credential"}',
		'ERR @mylib:1: {"a":"\\/tmp\\/s?x=1","b":"#&password=credential"}',
		'ERR Error compiling function: @user_function:3: {"a":"\\/tmp\\/s","b":"#?password=credential"}',
		'ERR @mylib:1: {"a":"\\/tmp\\/s :\\/\\/x","b":"#?password=credential"}',
		`ERR Error running script (call to f_${sha}): @user_script:1: {"a":"\\/tmp\\/s","b":"?a=1#&password=credential"}`,
		'ERR @mylib:1: {"a":"redis:\\/\\/u:p@h\\u0023?password=credential"}',
		'ERR @mylib:1: {"a":"redis:\\/\\/u:p@h\\/0?a=1","b":"redis:\\/\\/u:p@h&password=credential"}',
		'ERR user_script:1: "redis:\\/\\/user:credential" script: suffix, on @user_script:1.',
		'ERR user_script:1: {"dsn":"redis:\\/\\/user:credential"} script: suffix, on @user_script:1.',
		'ERR user_script:1: "\\/run\\/redis.sock?a=1#frag" script: my_fn, on @user_script:1.\n&password=credential',
		'ERR user_script:1: "\\u002frun\\u002fredis.sock?a=1#frag" script: my_fn, on @user_script:1.\n&password=credential',
		'ERR user_script:1: {"a":"\\/tmp\\/s","b":"?a=1#frag"} script: my_fn, on @user_script:1.\n&password=credential',
		`ERR user_script:1: {"dsn":"redis:\\/\\/host\\/0?password=credential"} script: ${sha}, on @user_script:1.\n&password=suffix`,
		`ERR user_script:1: {"dsn":"redis:\\/\\/user:p@host","x":"credential"} script: ${sha}, on @user_script:1.`,
		// Cross-token JSON escape desyncs combining escaped slashes with \u0023 / \u003a / \u0040.
		'ERR @mylib:1: {"a":"redis:\\/\\/u:p\\u0040h\\/0?a=1\\u0023","b":"&password=credential"}',
		`ERR Error running script (call to f_${sha}): @user_script:1: {"x":"#","a":"redis:\\/\\/u:p\\u0040h\\/0?a=1\\u0023","b":"&password=credential"}`,
		`ERR @mylib:1: ["redis:\\/\\/u:p\\u0040h\\/0?a=1\\u0023","&password=credential"] script: ${sha}, on @user_script:1.`,
		'ERR user_script:1: {"a":"redis:\\/\\/u:p\\u0040h\\/0?a=1\\u0023","b":"&password=credential#"} script: my_fn, on @user_script:1.',
		'ERR @mylib:1: {"a":"\\/tmp\\/s","b":"redis\\u003a\\/\\/u:p\\u0040h\\/0","c":"#?password=credential"}',
		'ERR @mylib:1: {"a":"\\/tmp\\/s","b":"redis\\u003a//u:p\\u0040h/0","c":"#?password=credential"}',
		// Lua chunk names `postgres` / `postgresql` activate pgScheme in raw scanning.
		'ERR Error compiling function: postgres:1: {"a":"&?password=credential"}',
		'ERR Error compiling script (new function): postgresql:1: {"a":"? &password=credential"}',
		'ERR postgres:1: {"a":"&?password=credential"} script: my_fn, on @postgres:1.',
		'ERR postgres:1: ? a=1 script: my_fn, on @postgres:1.\n&password=credential',
		'ReplyError: ERR postgresql:1: &?a=1 script: my_fn, on @postgresql:1.\n&password=credential',
		'ERR Error compiling function: postgres:1: {"a":"credential@/0"}',
		'ERR Error compiling function: postgres:1: credential@/db',
		'ERR Error compiling function: postgres:1: credential@',
		'foo\npostgres:app?host=h&password=credential',
		'foo\npost\tgres:app?host=h&password=credential',
		'foo\npostgres\t:app?host=h&password=credential',
		'foo\tpost\ngresql:app?host=h&password=credential',
		'foo[post\tgres:app?host=h&password=credential',
		'ERR user_script:1: foo\tpost\tgres:app?a=1 script: my_fn, on @user_script:1.\n&password=credential',
		'ERR user_script:1: foo\tpostgres\t:app?a=1 script: my_fn, on @user_script:1.\n&password=credential'
	]) {
		const out = redactConnectionUrl(embeddedJson);
		expect(out, embeddedJson).not.toContain('credential');
		expect(out, embeddedJson).not.toContain('suffix');
	}
});

import { describe, it, expect, vi } from 'vitest';
import { redactConnectionUrl, stripInternal, createSensitiveWarner, SENSITIVE_STRIP_RE, SENSITIVE_WARN_RE } from '../../src/shared/sensitive.js';

describe('shared/sensitive: redactConnectionUrl', () => {
	it('replaces the password segment with *** for redis URLs', () => {
		expect(redactConnectionUrl('redis://:s3cret@redis.internal:6379'))
			.toBe('redis://:***@redis.internal:6379');
	});

	it('replaces the password segment for user:password URLs', () => {
		expect(redactConnectionUrl('redis://alice:hunter2@10.0.0.1:6379'))
			.toBe('redis://alice:***@10.0.0.1:6379');
	});

	it('replaces the password segment for postgres URLs', () => {
		expect(redactConnectionUrl('postgres://app:long-rotating-password@db.internal:5432/main'))
			.toBe('postgres://app:***@db.internal:5432/main');
	});

	it('preserves URLs with no userinfo segment', () => {
		expect(redactConnectionUrl('redis://redis.internal:6379'))
			.toBe('redis://redis.internal:6379');
		expect(redactConnectionUrl('redis://localhost'))
			.toBe('redis://localhost');
	});

	it('preserves URLs with userinfo but no password (user-only)', () => {
		// Postgres allows `postgres://user@host` - no password to redact.
		expect(redactConnectionUrl('postgres://app@db.internal:5432/main'))
			.toBe('postgres://app@db.internal:5432/main');
	});

	it('does not match `:password@` outside the host:port segment', () => {
		// A path-segment colon must not trigger the redaction regex.
		// rediss://host:6379/path:with:colons - preserved verbatim.
		expect(redactConnectionUrl('rediss://host:6379/path:with:colons'))
			.toBe('rediss://host:6379/path:with:colons');
	});

	it('preserves a trailing query string with `@` characters', () => {
		expect(redactConnectionUrl('postgres://app:secret@db:5432/main?application_name=foo@svc'))
			.toBe('postgres://app:***@db:5432/main?application_name=foo@svc');
	});

	it('returns "undefined" / "null" / "" string for non-string input (defensive)', () => {
		expect(redactConnectionUrl(undefined)).toBe('undefined');
		expect(redactConnectionUrl(null)).toBe('null');
		expect(redactConnectionUrl('')).toBe('');
		expect(redactConnectionUrl(42)).toBe('42');
	});

	it('does not modify URLs with embedded `@` in the password segment matched by the regex once', () => {
		// The standard URL-encoded form for `@` in password is `%40`. Plain
		// `@` characters in password segments are technically illegal, but
		// libraries commonly accept them by greedy matching to the last `@`.
		// Our regex stops at the first `@` after the userinfo separator, so
		// this collapses to `:***@host`.
		const out = redactConnectionUrl('redis://:weird%40pass@host:6379');
		expect(out).toBe('redis://:***@host:6379');
	});

	it('redacts passwords containing unescaped `@` (walks to last @ in authority)', () => {
		// pg / libpq accept unescaped `@` in passwords by greedy-matching to
		// the last `@` before the path. The old regex stopped at the first
		// `@` and leaked the tail of the password into the "host" segment.
		expect(redactConnectionUrl('postgres://user:p@ssword@db.internal:5432/main'))
			.toBe('postgres://user:***@db.internal:5432/main');
		expect(redactConnectionUrl('redis://:p@ss@host:6379'))
			.toBe('redis://:***@host:6379');
	});

	it('redacts passwords for IPv6 hosts (skips authority-terminator detection inside brackets)', () => {
		expect(redactConnectionUrl('redis://:secret@[::1]:6379'))
			.toBe('redis://:***@[::1]:6379');
		expect(redactConnectionUrl('redis://user:secret@[2001:db8::1]:6379'))
			.toBe('redis://user:***@[2001:db8::1]:6379');
		// IPv6 host with no userinfo passes through unchanged.
		expect(redactConnectionUrl('redis://[::1]:6379'))
			.toBe('redis://[::1]:6379');
	});

	it('redacts password-with-@ AND IPv6 host together', () => {
		expect(redactConnectionUrl('postgres://app:p@ss@word@[2001:db8::1]:5432/main'))
			.toBe('postgres://app:***@[2001:db8::1]:5432/main');
	});

	it('redacts `password=` query string parameters (case-insensitive)', () => {
		expect(redactConnectionUrl('postgres://host/db?password=hunter2'))
			.toBe('postgres://host/db?password=***');
		expect(redactConnectionUrl('postgres://host/db?PASSWORD=hunter2'))
			.toBe('postgres://host/db?PASSWORD=***');
	});

	it('redacts `pass=` and `pwd=` query parameters (alternate names libpq tolerates)', () => {
		expect(redactConnectionUrl('postgres://host/db?pass=hunter2'))
			.toBe('postgres://host/db?pass=***');
		expect(redactConnectionUrl('postgres://host/db?pwd=hunter2'))
			.toBe('postgres://host/db?pwd=***');
	});

	it('redacts password query param while preserving sibling params', () => {
		expect(redactConnectionUrl('postgres://host/db?sslmode=require&password=hunter2&application_name=foo'))
			.toBe('postgres://host/db?sslmode=require&password=***&application_name=foo');
	});

	it('redacts BOTH userinfo password and query-string password in the same URL', () => {
		expect(redactConnectionUrl('postgres://user:userpw@host:5432/db?password=querypw'))
			.toBe('postgres://user:***@host:5432/db?password=***');
	});

	it('does not match `password` as a substring of a non-password param', () => {
		// `application_name` and `oauth_password_grant` contain `password` /
		// `pass` but not as a top-level query key, so leave them alone.
		expect(redactConnectionUrl('postgres://host/db?application_name=foo'))
			.toBe('postgres://host/db?application_name=foo');
		// A param whose key STARTS with `pass` but is not exactly `pass` /
		// `password` should also be left alone (e.g. `passthrough=1`).
		expect(redactConnectionUrl('postgres://host/db?passthrough=1'))
			.toBe('postgres://host/db?passthrough=1');
	});

	it('does not redact `user:@host` (empty password)', () => {
		expect(redactConnectionUrl('redis://user:@host:6379'))
			.toBe('redis://user:@host:6379');
	});

	it('preserves fragment / hash after authority', () => {
		expect(redactConnectionUrl('redis://user:secret@host:6379/path#frag'))
			.toBe('redis://user:***@host:6379/path#frag');
	});

	it('does not match `?password=` inside a fragment (after #)', () => {
		// `#` ends the query region; `password=` inside the fragment is
		// not a query param and should not be touched.
		expect(redactConnectionUrl('redis://host/path#anchor?password=notreallyaparam'))
			.toBe('redis://host/path#anchor?password=notreallyaparam');
	});

	it('redacts EVERY url in the string, not only the first', () => {
		// Callers pass whole messages and whole stacks, which carry the DSN
		// more than once. Stopping at the first leaks the rest.
		expect(redactConnectionUrl('primary postgres://u:s3cret@a/db failed, retrying postgres://u:s3cret@b/db'))
			.toBe('primary postgres://u:***@a/db failed, retrying postgres://u:***@b/db');
	});

	it('redacts every url across the lines of a stack trace', () => {
		const stack = [
			'Error: connect ECONNREFUSED postgres://u:hunter2@db1:5432/app',
			'    at Pool.connect (/app/node_modules/pg/lib/pool.js:1:1)',
			'    at retry (/app/src/db.js:9:9) postgres://u:hunter2@db2:5432/app'
		].join('\n');
		const out = redactConnectionUrl(stack);
		expect(out).not.toContain('hunter2');
		expect(out.split('\n')).toHaveLength(3);
		expect(out).toContain('at Pool.connect (/app/node_modules/pg/lib/pool.js:1:1)');
	});

	it('removes ambiguous trailing text that a driver can read as a query password', () => {
		const stack = 'Error: postgres://db/app?password=hunter2\n    at foo (/app/a.js:1:1)\n    at bar (/app/b.js:2:2)';
		const out = redactConnectionUrl(stack);
		expect(out).toBe('Error: postgres://db/app?password=***');
	});

	it('still redacts a quoted url without eating the closing quote', () => {
		expect(redactConnectionUrl('connectionString: "postgres://u:s3cret@h/db", ssl: true'))
			.toBe('connectionString: "postgres://u:***@h/db", ssl: true');
	});

	it('redacts passwords containing legal sub-delimiter characters', () => {
		// RFC 3986 permits !$&'()*+,;= unescaped in userinfo, and pg parses
		// such a DSN fine. Treating any of them as the end of the URL token
		// cuts the scan before the authority `@`, so the password segment is
		// never located and the entire credential survives verbatim.
		for (const pw of ["Xy'9-hunter2", 'a$b!c', 'p(w)d', 'x,y;z=1', 'q*r+s']) {
			const out = redactConnectionUrl(`postgres://app:${pw}@db.internal:5432/main`);
			expect(out).toBe('postgres://app:***@db.internal:5432/main');
			expect(out).not.toContain(pw);
		}
	});

	it('redacts every url when nothing separates them but punctuation', () => {
		// A compact JSON config or log line is the ordinary carrier. With only
		// whitespace ending a url, the whole run is ONE token: one authority is
		// found, the scan resumes past both, and every later credential is
		// re-emitted verbatim.
		const out = redactConnectionUrl('{"primary":"postgres://u:p1@a/db","replica":"redis://u:S3CRET@b"}');
		expect(out).not.toContain('S3CRET');
		expect(out).not.toContain(':p1@');
		for (const sep of ['"', '`', '<', '>', ',', ';', ')', ']', '}', '|', '&', "'"]) {
			const r = redactConnectionUrl(`a${sep}postgres://u:AAA@h1/db${sep}redis://u:BBB@h2${sep}z`);
			expect(r).not.toContain('AAA');
			expect(r).not.toContain('BBB');
		}
	});

	it('preserves JSON boundaries and fails closed for ambiguous unstructured context', () => {
		const json = redactConnectionUrl('{"dsn":"postgres://h/db?password=hunter2","user":"bob"}');
		expect(json).not.toContain('hunter2');
		expect(json).toContain('"user":"bob"');

		const cfg = redactConnectionUrl('connectionString: "postgres://h/db?password=hunter2", ssl: true');
		expect(cfg).toBe('connectionString: "postgres://h/db?password=***');
	});

	it('redacts the complete query password including raw quote characters', () => {
		expect(redactConnectionUrl('postgres://h/db?password=s3c"ret&x=1'))
			.toBe('postgres://h/db?password=***&x=1');
		expect(redactConnectionUrl("postgres://h/db?password=s3c'ret&x=1"))
			.toBe('postgres://h/db?password=***&x=1');
		expect(redactConnectionUrl('postgres://h/db?password=s3cret&x=1'))
			.toBe('postgres://h/db?password=***&x=1');
	});

	it('keeps IPv6 hosts intact when scanning multiple urls', () => {
		expect(redactConnectionUrl('a redis://:s1@[::1]:6379 b redis://:s2@[::2]:6380'))
			.toBe('a redis://:***@[::1]:6379 b redis://:***@[::2]:6380');
	});

	it('redacts `sslpassword=` query parameter (case-insensitive and percent-encoded)', () => {
		expect(redactConnectionUrl('postgres://host/db?sslmode=require&sslpassword=tls-secret&application_name=app'))
			.toBe('postgres://host/db?sslmode=require&sslpassword=***&application_name=app');
		expect(redactConnectionUrl('postgres://host/db?SSLPASSWORD=tls-secret'))
			.toBe('postgres://host/db?SSLPASSWORD=***');
		expect(redactConnectionUrl('postgres://host/db?%73slpassword=tls-secret&x=1'))
			.toBe('postgres://host/db?%73slpassword=***&x=1');
		expect(redactConnectionUrl('/run/pg.sock?sslpassword=tls-secret&db=app'))
			.toBe('/run/pg.sock?sslpassword=***&db=app');
		expect(redactConnectionUrl('postgres://host/db?sslpasswordfile=/etc/pg/pass'))
			.toBe('postgres://host/db?sslpasswordfile=/etc/pg/pass');
	});

	it('caps JSON unwrapping recursion depth while still redacting credentials', () => {
		const parseSpy = vi.spyOn(JSON, 'parse');
		try {
			// Depth 3 unwrapping decodes cleanly.
			let nested3 = 'redis://user:s3cret@host:6379';
			for (let i = 0; i < 3; i++) nested3 = JSON.stringify({ dsn: nested3 });
			const out3 = redactConnectionUrl(nested3);
			expect(out3).not.toContain('s3cret');
			expect(out3).toContain('***');

			// Deeply nested JSON (12 layers) stops unwrapping at the depth cap
			// rather than calling JSON.parse for every layer: two parses for
			// each of the 8 decoded layers, and the value past them is masked.
			parseSpy.mockClear();
			let deep = 'redis://user:deepsecret@host:6379';
			for (let i = 0; i < 12; i++) deep = JSON.stringify(deep);
			const outDeep = redactConnectionUrl(deep);
			expect(parseSpy.mock.calls.length).toBe(16);
			parseSpy.mockRestore();
			expect(outDeep).not.toContain('deepsecret');
			let decoded = outDeep;
			for (let i = 0; i < 8; i++) decoded = JSON.parse(decoded);
			expect(decoded).toBe('***');

			// Alternating Lua framing and JSON cannot reset or bypass the depth cap.
			const altSpy = vi.spyOn(JSON, 'parse');
			let alternating = 'redis://user:altsecret@host:6379';
			for (let i = 0; i < 12; i++) alternating = JSON.stringify('ERR @mylib:1: ' + alternating);
			const outAlt = redactConnectionUrl(alternating);
			expect(altSpy.mock.calls.length).toBeGreaterThan(0);
			expect(altSpy.mock.calls.length).toBeLessThanOrEqual(24);
			altSpy.mockRestore();
			expect(outAlt).not.toContain('altsecret');
		} finally {
			parseSpy.mockRestore();
		}
	});

	describe('JSON nested past the decoding bound', () => {
		const SECRET = 'Zq8SecretPw';
		/** @param {string} inner @param {number} levels @param {(text: string) => string} wrap */
		const nest = (inner, levels, wrap) => {
			let text = inner;
			for (let i = 0; i < levels; i++) text = wrap(text);
			return text;
		};
		const escapedObject = (text) => JSON.stringify({ url: text }).replaceAll('/', '\\/');
		const escapedString = (text) => JSON.stringify(text).replaceAll('/', '\\/');

		it.each([6, 7])('redacts a password wrapped %i times as an object field with escaped slashes', (levels) => {
			const out = redactConnectionUrl(nest('redis://user:' + SECRET + '@cache.internal/0', levels, escapedObject));
			expect(out).not.toContain(SECRET);
			let value = out;
			for (let i = 0; i < levels; i++) value = JSON.parse(value).url;
			expect(value).toBe('redis://user:***@cache.internal/0');
		});

		it('masks JSON escape layers embedded in diagnostic text and Lua errors', () => {
			for (const slash of ['\\/', '\\u002f']) {
				const wrap = value => JSON.stringify({ message: value }).replaceAll('/', slash);
				for (const prefix of ['connect failed ', 'ERR @mylib:1: ']) {
					let detail = 'redis://user:' + SECRET + '@cache.internal/0';
					for (let depth = 1; depth <= 12; depth++) {
						detail = prefix + wrap(detail);
						for (const message of [detail, wrap(detail)]) {
							const safe = redactConnectionUrl(message);
							expect(safe, prefix + depth).not.toContain(SECRET);
							expect(safe).toContain('cache.internal');
						}
					}
				}
			}
		});

		it('never returns a nested password at any depth', () => {
			for (const wrap of [escapedObject, escapedString, (text) => JSON.stringify({ url: text }), JSON.stringify]) {
				for (const inner of ['redis://user:' + SECRET + '@cache.internal/0', 'postgres://cache.internal/db?password=' + SECRET]) {
					for (let levels = 1; levels <= 12; levels++) {
						expect(redactConnectionUrl(nest(inner, levels, wrap)), wrap.name + ' ' + levels).not.toContain(SECRET);
					}
				}
			}
		});

		it('masks a value past the bound whole, keeping the layers above it', () => {
			const out = redactConnectionUrl(nest('redis://user:' + SECRET + '@cache.internal/0', 10, escapedObject));
			let value = out;
			for (let i = 0; i < 8; i++) value = JSON.parse(value).url;
			expect(value).toBe('***');
		});

		it('masks a value past the bound whose credential only appears after a \\u escape decodes', () => {
			// The `@` exists only as `@` from the second layer outward, so
			// the masked value holds no raw `@` or `?`.
			const inner = JSON.stringify('redis://user:' + SECRET + '@cache.internal/0').replace('@', '\\u0040');
			const text = nest(inner, 11, JSON.stringify);
			let probe = text;
			for (let i = 0; i < 8; i++) probe = JSON.parse(probe);
			expect(probe).not.toMatch(/[@?]/);
			expect(redactConnectionUrl(text)).not.toContain(SECRET);
		});

		it('keeps text past the bound that cannot hold a credential', () => {
			const text = nest(JSON.stringify({ note: 'plain words, no address' }), 12, JSON.stringify);
			expect(redactConnectionUrl(text)).toBe(text);
		});

		// One input for each credential form the scanner, the query parser, the
		// Unix socket parser, the Lua framing and the named JSON fields mask.
		const sha = 'a'.repeat(40);
		const maskedForms = [
			['scheme userinfo', 'redis://user:' + SECRET + '@cache.internal:6379/0'],
			['password-only userinfo', 'redis://:' + SECRET + '@cache.internal:6379'],
			['userinfo password containing @', 'redis://user:p@' + SECRET + '@cache.internal'],
			['userinfo before an IPv6 host', 'redis://user:' + SECRET + '@[::1]:6379'],
			['escaped-slash scheme', 'redis:\\/\\/user:' + SECRET + '@cache.internal'],
			['u002f-escaped scheme', 'redis:\\u002f\\u002fuser:' + SECRET + '@cache.internal'],
			['protocol-relative userinfo', '//user:' + SECRET + '@cache.internal:6379/2'],
			['bare userinfo', 'user:' + SECRET + '@cache.internal:6379'],
			['bare password-only userinfo', ':' + SECRET + '@localhost'],
			['bare userinfo after a log label', 'Error: ' + SECRET + '@cache.example'],
			['scheme-only Postgres query', 'postgres:app?host=db&password=' + SECRET + '&application_name=check'],
			...['password', 'pass', 'pwd', 'sslpassword', 'PASSWORD', '%70assword', 'pass%77ord', 'ssl%70assword']
				.map((key) => ['query ' + key, 'postgres://db/app?sslmode=require&' + key + '=' + SECRET + '&x=1']),
			['leading query-only DSN', '?host=db&password=' + SECRET],
			['bare host query', 'cache?password=' + SECRET + '&db=2'],
			['host and port query', 'cache:6379?db=2&password=' + SECRET],
			['IPv6 host query', '[::1]:6379?password=' + SECRET + '&db=2'],
			['Unix socket query', '/run/redis.sock?db=2&password=' + SECRET + '#suffix&x=1'],
			['Lua script error', 'ERR Error running script (call to f_' + sha + '): @user_script:1: user_script:1: redis://u:' + SECRET + '@h:6379'],
			['Lua compile error', 'ERR Error compiling script (new function): user_script:1: postgres://h/db?password=' + SECRET],
			['Lua function error', 'ERR @mylib:1: redis://u:' + SECRET + '@h'],
			['Lua error with a script trailer', 'ERR user_script:12: connection failed for worker:' + SECRET + '@cache.internal script: ' + sha + ', on @user_script:12.'],
			['named connection field', JSON.stringify({ dsn: 'Error: ' + SECRET + ' suffix@cache.example', status: 'failed' })],
			['address in free text', 'connect failed for redis://u:' + SECRET + '@h, retrying']
		];
		const wrappers = [
			['string', JSON.stringify, JSON.parse],
			['escaped-slash string', escapedString, JSON.parse],
			['escaped-slash object field', escapedObject, (text) => JSON.parse(text).url]
		];

		it.each(maskedForms)('masks the %s form wrapped past the bound', (_label, form) => {
			// The form carries what the fail-closed rule looks for, and is masked unwrapped.
			expect(form).toMatch(/[@?]|\\u/);
			expect(redactConnectionUrl(form)).not.toContain(SECRET);
			for (const [name, wrap, unwrap] of wrappers) {
				const out = redactConnectionUrl(nest(form, 9, wrap));
				expect(out, name).not.toContain(SECRET);
				let value = out;
				for (let i = 0; i < 8; i++) value = unwrap(value);
				expect(value, name).toBe('***');
			}
		});

		it('redacts nothing from text without an @, a ? or a \\u escape', () => {
			const tokens = ['redis://', 'rediss://', 'postgres:', 'postgresql://', '//', '/', ':', '::', '[', ']', '&', '#', '=',
				'password=', 'pass=', 'pwd=', 'sslpassword=', '%70assword=', '%40', '%3F', 'user', 'cache.internal', '6379',
				' ', '\t', '\n', '\\/', '\\', '"', "'", '{', '}', ',', ';', '(', ')', '<', '>', '|', '`', '.', '-', '_',
				'ERR ', 'Error: ', ' script: ', ', on ', 'user_script:1: ', 'Error compiling script (new function): ', SECRET];
			let seed = 0x2884;
			const pick = () => {
				seed = (Math.imul(seed, 1103515245) + 12345) >>> 0;
				return tokens[seed % tokens.length];
			};
			let checked = 0;
			for (let i = 0; i < 4000; i++) {
				let text = '';
				for (let length = 1 + (seed % 24); length > 0; length--) text += pick();
				for (const input of [text, JSON.stringify(text), JSON.stringify({ dsn: text, url: text, password: text })]) {
					if (/[@?]|\\u/.test(input)) continue;
					checked++;
					expect(redactConnectionUrl(input)).toBe(input);
				}
			}
			expect(checked).toBeGreaterThan(10000);
		});
	});
});

describe('shared/sensitive: stripInternal still works (regression check)', () => {
	it('strips obvious credential keys', () => {
		const out = stripInternal({ id: 'u', token: 'abc', password: 'p', name: 'Alice' });
		expect(out).toEqual({ id: 'u', name: 'Alice' });
	});

	it('drops __proto__ keys (own property from JSON.parse) so Object.assign cannot trigger setPrototypeOf', () => {
		// JSON.parse exposes `__proto__` as an own enumerable property,
		// unlike object literals where it is a setter on Object.prototype.
		const tainted = JSON.parse('{"id":"u","__proto__":{"polluted":true}}');
		const out = stripInternal(tainted);
		expect(out).toEqual({ id: 'u' });
		// Spreading the result into a fresh target must not pollute the
		// shared prototype: defensive smoke check on the chain.
		const target = {};
		Object.assign(target, out);
		expect(/** @type {any} */ ({}).polluted).toBeUndefined();
	});

	it('drops constructor and prototype keys (defense-in-depth)', () => {
		const tainted = { id: 'u', constructor: 'forged', prototype: 'forged' };
		expect(stripInternal(tainted)).toEqual({ id: 'u' });
	});

	it('replaces Buffer with a "[bytes: N]" placeholder instead of leaking each byte', () => {
		// Without the binary-view branch, Object.keys(Buffer) returns the
		// stringified numeric indices and JSON.stringify would emit
		// `{"0":106,"1":119,"2":116,...}` - raw bytes leaking into logs.
		const tokenBytes = Buffer.from('jwt-token-bytes', 'utf8');
		const out = stripInternal({ id: 'u', payload: tokenBytes });
		expect(out).toEqual({ id: 'u', payload: '[bytes: 15]' });
	});

	it('replaces Uint8Array with the same placeholder', () => {
		const view = new Uint8Array([1, 2, 3, 4]);
		expect(stripInternal(view)).toBe('[bytes: 4]');
	});

	it('replaces other typed-array views (Int32Array, Float64Array)', () => {
		expect(stripInternal(new Int32Array([0, 1, 2]))).toBe('[bytes: 12]');
		expect(stripInternal(new Float64Array([1.5, 2.5]))).toBe('[bytes: 16]');
	});

	it('replaces DataView with the placeholder (also a binary view)', () => {
		const buf = new ArrayBuffer(8);
		expect(stripInternal(new DataView(buf))).toBe('[bytes: 8]');
	});

	it('replaces a raw ArrayBuffer with the placeholder', () => {
		expect(stripInternal(new ArrayBuffer(32))).toBe('[bytes: 32]');
	});

	it('JSON.stringify of the stripped payload is safe to ship to log aggregators', () => {
		// Smoke test: stringify must not contain the raw bytes of the
		// payload buffer, only the placeholder. The sensitive-named keys
		// are dropped entirely; the byte-bearing field uses a non-sensitive
		// name so we can observe the binary-view substitution.
		const out = stripInternal({
			user: 'alice',
			secret_token: 'will-be-stripped',
			profileImage: Buffer.from('imgdata', 'utf8')
		});
		const serialized = JSON.stringify(out);
		expect(serialized).not.toContain('imgdata');
		expect(serialized).not.toContain('will-be-stripped');
		expect(serialized).toContain('[bytes: 7]');
	});

	it('strips passwd, passphrase, api_key, private_key, and access_key variants', () => {
		const input = {
			id: 'u1',
			userKey: 'keep-me',
			primaryKey: 'keep-me-too',
			passwd: 's1',
			dbPasswd: 's2',
			passphrase: 's3',
			tlsPassphrase: 's4',
			api_key: 's5',
			apiKey: 's6',
			apikey: 's7',
			'x-api-key': 's8',
			private_key: 's9',
			privateKey: 's10',
			privatekey: 's11',
			'private-key': 's12',
			access_key: 's13',
			accessKey: 's14',
			accesskey: 's15',
			'access-key': 's16'
		};
		expect(stripInternal(input)).toEqual({
			id: 'u1',
			userKey: 'keep-me',
			primaryKey: 'keep-me-too'
		});
		expect(SENSITIVE_STRIP_RE.test('passwd')).toBe(true);
		expect(SENSITIVE_STRIP_RE.test('passphrase')).toBe(true);
		expect(SENSITIVE_WARN_RE.test('passwd')).toBe(true);
		expect(SENSITIVE_WARN_RE.test('passphrase')).toBe(true);
	});
});

describe('shared/sensitive: createSensitiveWarner bounds and binary guards', () => {
	it('skips binary views (1 MB Buffer, Uint8Array, DataView, ArrayBuffer) without enumerating indices', () => {
		const spy = vi.spyOn(console, 'warn').mockImplementation(() => {});
		try {
			const warn = createSensitiveWarner('test/binary');
			const bigBuf = Buffer.alloc(1024 * 1024);
			const t0 = process.hrtime.bigint();
			warn(bigBuf);
			warn({
				buf: bigBuf,
				u8: new Uint8Array(1024 * 1024),
				dv: new DataView(new ArrayBuffer(1024)),
				ab: new ArrayBuffer(1024)
			});
			const elapsedMs = Number(process.hrtime.bigint() - t0) / 1e6;
			expect(spy).not.toHaveBeenCalled();
			expect(elapsedMs).toBeLessThan(100);

			// Sibling sensitive keys next to a 1 MB Buffer are still detected.
			warn({ buf: bigBuf, apiToken: 'secret' });
			expect(spy).toHaveBeenCalledTimes(1);
			expect(spy.mock.calls[0][0]).toContain('apiToken');
		} finally {
			spy.mockRestore();
		}
	});

	it('enforces a node budget on wide objects and shared-subtree DAGs', () => {
		const spy = vi.spyOn(console, 'warn').mockImplementation(() => {});
		try {
			const warn = createSensitiveWarner('test/budget');

			// Wide object with getters: scanning must stop once the node budget is spent.
			let getterCalls = 0;
			const wide = {};
			for (let i = 0; i < 5000; i++) {
				Object.defineProperty(wide, 'field' + i, {
					enumerable: true,
					get() {
						getterCalls++;
						return i;
					}
				});
			}
			warn(wide);
			expect(getterCalls).toBeGreaterThan(0);
			expect(getterCalls).toBeLessThanOrEqual(1000);
			expect(spy).not.toHaveBeenCalled();

			// Shared-subtree DAG at depth 2 (500 * 500 = 250,000 leaves without a budget).
			const leaf = {};
			for (let i = 0; i < 500; i++) leaf['k' + i] = i;
			const dag = Array.from({ length: 500 }, () => leaf);
			const t0 = process.hrtime.bigint();
			warn(dag);
			const elapsedMs = Number(process.hrtime.bigint() - t0) / 1e6;
			expect(elapsedMs).toBeLessThan(100);
			expect(spy).not.toHaveBeenCalled();

			// Array of binary views and depth-3 arrays must also honor the node budget.
			let bufReads = 0;
			const bufArr = new Array(5000);
			const smallBuf = Buffer.alloc(1);
			for (let i = 0; i < 5000; i++) {
				Object.defineProperty(bufArr, i, {
					enumerable: true,
					get() { bufReads++; return smallBuf; }
				});
			}
			warn(bufArr);
			expect(bufReads).toBeGreaterThan(0);
			expect(bufReads).toBeLessThanOrEqual(1000);

			let depth3Reads = 0;
			const depth3Arr = new Array(5000);
			for (let i = 0; i < 5000; i++) {
				Object.defineProperty(depth3Arr, i, {
					enumerable: true,
					get() { depth3Reads++; return {}; }
				});
			}
			warn({ a: { b: { c: depth3Arr } } });
			expect(depth3Reads).toBe(0);

			// Hitting the budget on a clean object must not latch `warned` for later calls.
			warn({ passphrase: 'secret' });
			expect(spy).toHaveBeenCalledTimes(1);
			expect(spy.mock.calls[0][0]).toContain('passphrase');
		} finally {
			spy.mockRestore();
		}
	});
});

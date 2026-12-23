import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest';
import { createHmac } from 'node:crypto';
import { capabilityCookie } from '../src/capability-cookie.js';
import { setRuntimeEnv } from '../src/shared/runtime.js';
import { installFakeRuntimeClock, releaseRuntimeClock } from './helpers/runtime-clock.js';
import { installSteppedClock } from './helpers/stepped-clock.js';
import { EXTENSIONS_ERROR_IDS } from '../src/error-registry.js';
import { registeredRecord } from './helpers/diagnostic-line.js';

vi.mock('node:crypto', async (importOriginal) => {
	const crypto = await importOriginal();
	return { ...crypto, createHmac: vi.fn(crypto.createHmac) };
});

const COOKIE_NAME = '__Host-svti-capability';

/** Build a Response-like object that records appended Set-Cookie headers. */
function mockResponse() {
	const setCookies = [];
	return {
		setCookies,
		headers: {
			append(name, value) {
				if (String(name).toLowerCase() === 'set-cookie') setCookies.push(value);
			}
		}
	};
}

/** Build an event whose request carries a Cookie header (for refresh). */
function mockEvent({ cookie = null, locals = {} } = {}) {
	return {
		locals,
		request: {
			headers: {
				get(name) {
					if (String(name).toLowerCase() === 'cookie') return cookie;
					return null;
				}
			}
		}
	};
}

/** Pull the `name=value` portion (the cookie's wire value) out of a Set-Cookie. */
function cookieValueFrom(setCookie) {
	const first = setCookie.split(';')[0];
	return first; // already `name=value`
}

describe('capabilityCookie', () => {
	beforeEach(() => {
		vi.restoreAllMocks();
		// issue/verify read wall time through the runtime clock; bind it to the
		// global Date.now so the expiry test's vi.spyOn(Date, 'now') drives it.
		installFakeRuntimeClock();
	});

	afterEach(() => {
		releaseRuntimeClock();
	});

	describe('construction validation', () => {
		it('throws without options', () => {
			expect(() => capabilityCookie()).toThrow('options object is required');
		});

		it('throws on empty / non-string secret', () => {
			expect(() => capabilityCookie({ secret: '' })).toThrow('secret must be a non-empty string');
			expect(() => capabilityCookie({ secret: 123 })).toThrow('secret must be a non-empty string');
		});

		it('throws on a bad previousSecret', () => {
			expect(() => capabilityCookie({ secret: 'a3f9c1d7e5b2408695ecfa71d3b8402c', previousSecret: '' })).toThrow('previousSecret');
		});

		it('refuses a secret weak enough to brute-force offline', () => {
			// The cookie's only security property is that a client cannot forge
			// the signature. An observer holds both the message and the tag, so a
			// weak secret is ground offline at memory speed with no network
			// involved - and a placeholder like 'dev' is exactly the value that
			// reaches production by accident.
			for (const weak of ['s', 'dev', 'changeme', 'hunter2', 'password']) {
				expect(() => capabilityCookie({ secret: weak })).toThrow(/at least 16 characters/);
			}
			// Length is not entropy.
			expect(() => capabilityCookie({ secret: 'x'.repeat(64) })).toThrow(/too few distinct characters/);
			expect(() => capabilityCookie({ secret: 'abababab'.repeat(8) })).toThrow(/too few distinct characters/);
		});

		it('accepts every shape a generated key actually takes', () => {
			// The SAME 128 bits is 32 chars as hex and 24 as base64, and a
			// 32-char floor would refuse the base64 form - a correctly
			// provisioned deployment that then cannot boot, since
			// capabilityCookie() runs at module scope in the documented setup.
			// A fixed key: a random one of 12 bytes can have too few distinct digits.
			const key = Buffer.from('9c6a2e5f8b3d10474edb92c05af6138b71d4e08a35cf6b29f0a7135e8c42db96', 'hex');
			const generated = [
				key.toString('hex'),
				key.toString('hex', 0, 16),
				key.toString('hex', 0, 12),
				key.toString('base64', 0, 16),
				key.toString('base64url', 0, 20),
				'1b9d6bcd-bbfd-4b2d-9b5d-ab8dfbbd4bed'
			];
			for (const s of generated) {
				expect(() => capabilityCookie({ secret: s }), s).not.toThrow();
			}
		});

		it('refuses a weak verification key even when the signing key is strong', () => {
			for (const previousSecret of ['', 'q', 'dev', 'changeme', 'x'.repeat(64), 'ab'.repeat(32), 123]) {
				expect(() => capabilityCookie({
					secret: 'a3f9c1d7e5b2408695ecfa71d3b8402c', previousSecret
				})).toThrow(/previousSecret/);
			}
		});

		it('throws on non-positive ttlSeconds', () => {
			expect(() => capabilityCookie({ secret: 'a3f9c1d7e5b2408695ecfa71d3b8402c', ttlSeconds: 0 })).toThrow('ttlSeconds must be a positive number');
		});

		it('validates maxClockSkewMs as a non-negative finite number', () => {
			const secret = 'a3f9c1d7e5b2408695ecfa71d3b8402c';
			for (const bad of [-1, -0.5, NaN, Infinity, -Infinity, '30000', true, false, {}]) {
				expect(() => capabilityCookie({ secret, maxClockSkewMs: bad })).toThrow('maxClockSkewMs must be a non-negative finite number');
			}
			for (const ok of [0, 500, 30000, 1.5, undefined, null]) {
				expect(() => capabilityCookie({ secret, maxClockSkewMs: ok })).not.toThrow();
			}
		});

		it('returns the issue/refresh/verify API', () => {
			const cap = capabilityCookie({ secret: 'a3f9c1d7e5b2408695ecfa71d3b8402c' });
			expect(typeof cap.issue).toBe('function');
			expect(typeof cap.refresh).toBe('function');
			expect(typeof cap.verify).toBe('function');
		});
	});

	describe('issue', () => {
		it('appends a signed Set-Cookie with the security attributes', () => {
			const cap = capabilityCookie({ secret: 'b7e2d4a90c8f16352affe9d0c47b1836', ttlSeconds: 300 });
			const res = mockResponse();
			cap.issue(mockEvent(), res);

			expect(res.setCookies).toHaveLength(1);
			const sc = res.setCookies[0];
			expect(sc).toMatch(new RegExp('^' + COOKIE_NAME + '='));
			expect(sc).toContain('HttpOnly');
			expect(sc).toContain('Secure');
			expect(sc).toContain('SameSite=Lax');
			expect(sc).toContain('Path=/');
			expect(sc).toContain('Max-Age=300');
		});

		it.each([
			{ ttlSeconds: 1.5, maxAge: '1' },
			{ ttlSeconds: 1e21, maxAge: '1000000000000000000000' },
			{ ttlSeconds: Number.MAX_VALUE, maxAge: BigInt(Number.MAX_VALUE).toString() }
		])('writes an integer Max-Age for ttlSeconds $ttlSeconds', ({ ttlSeconds, maxAge }) => {
			const cap = capabilityCookie({ secret: 'b7e2d4a90c8f16352affe9d0c47b1836', ttlSeconds });
			const res = mockResponse();
			cap.issue(mockEvent(), res);

			expect(res.setCookies[0]).toContain(`; Max-Age=${maxAge};`);
		});

		it.each([{ sessionId: 'sess-abc' }, { session: { id: 'sess-abc' } }])('never copies an application session into a capability: %o', (locals) => {
			const cap = capabilityCookie({ secret: 'a3f9c1d7e5b2408695ecfa71d3b8402c' });
			const res = mockResponse();
			cap.issue(mockEvent({ locals }), res);
			const value = cookieValueFrom(res.setCookies[0]);
			// The first field contains only a random capability nonce.
			const raw = value.slice((COOKIE_NAME + '=').length);
			const sidField = raw.split('.')[0];
			const decodedSid = Buffer.from(sidField, 'base64url').toString('utf8');
			expect(decodedSid).not.toBe('sess-abc');
			expect(Buffer.from(decodedSid, 'base64url')).toHaveLength(16);
			const another = mockResponse();
			cap.issue(mockEvent({ locals }), another);
			expect(cookieValueFrom(another.setCookies[0]).split('.')[0]).not.toBe(value.split('.')[0]);
			expect(cap.verify(value, { required: true })).toBe(true);
		});

		it('supports a plain setHeader-style response', () => {
			const cap = capabilityCookie({ secret: 'a3f9c1d7e5b2408695ecfa71d3b8402c' });
			let stored = null;
			const res = {
				getHeader: () => stored,
				setHeader: (_, v) => { stored = v; }
			};
			cap.issue(mockEvent(), res);
			expect(typeof stored).toBe('string');
			expect(stored).toMatch(new RegExp('^' + COOKIE_NAME + '='));
		});
	});

	describe('verify - happy path', () => {
		it('accepts a freshly issued cookie', () => {
			const cap = capabilityCookie({ secret: 'b7e2d4a90c8f16352affe9d0c47b1836' });
			const res = mockResponse();
			cap.issue(mockEvent(), res);
			const header = cookieValueFrom(res.setCookies[0]);

			expect(cap.verify(header, { required: true })).toBe(true);
		});

		it('accepts the cookie alongside other cookies in the header', () => {
			const cap = capabilityCookie({ secret: 'b7e2d4a90c8f16352affe9d0c47b1836' });
			const res = mockResponse();
			cap.issue(mockEvent(), res);
			const capCookie = cookieValueFrom(res.setCookies[0]);
			const header = 'other=1; ' + capCookie + '; more=2';

			expect(cap.verify(header, { required: true })).toBe(true);
		});
	});

	describe('verify - required-ness keyed off posture', () => {
		it('an absent cookie passes when not required (normal posture)', () => {
			const cap = capabilityCookie({ secret: 'a3f9c1d7e5b2408695ecfa71d3b8402c' });
			expect(cap.verify(null, { required: false })).toBe(true);
			expect(cap.verify(undefined)).toBe(true);
			expect(cap.verify('unrelated=1', { required: false })).toBe(true);
		});

		it('an absent cookie fails when required (elevated / siege posture)', () => {
			const cap = capabilityCookie({ secret: 'a3f9c1d7e5b2408695ecfa71d3b8402c' });
			expect(cap.verify(null, { required: true })).toBe(false);
			expect(cap.verify('unrelated=1', { required: true })).toBe(false);
		});
	});

	describe('verify - rejection', () => {
		it('rejects a tampered signature even when not required', () => {
			const cap = capabilityCookie({ secret: 'b7e2d4a90c8f16352affe9d0c47b1836' });
			const res = mockResponse();
			cap.issue(mockEvent(), res);
			let header = cookieValueFrom(res.setCookies[0]);
			// Flip the last character of the signature.
			const last = header.slice(-1) === 'A' ? 'B' : 'A';
			header = header.slice(0, -1) + last;

			expect(cap.verify(header, { required: false })).toBe(false);
		});

		it('rejects a cookie signed by an unrelated secret', () => {
			const issuer = capabilityCookie({ secret: '4d1b7f0a9c3e58267abdf14c0e9b3572' });
			const verifier = capabilityCookie({ secret: '5e2c8a1b0d4f69378bcea25d1fa04683' });
			const res = mockResponse();
			issuer.issue(mockEvent(), res);
			const header = cookieValueFrom(res.setCookies[0]);

			expect(verifier.verify(header, { required: true })).toBe(false);
		});

		it('rejects a structurally malformed cookie value', () => {
			const cap = capabilityCookie({ secret: 'a3f9c1d7e5b2408695ecfa71d3b8402c' });
			expect(cap.verify(COOKIE_NAME + '=not.enough.parts', { required: true })).toBe(false);
			expect(cap.verify(COOKIE_NAME + '=garbage', { required: true })).toBe(false);
		});

		it('rejects an expired cookie', () => {
			const cap = capabilityCookie({ secret: 'a3f9c1d7e5b2408695ecfa71d3b8402c', ttlSeconds: 60 });
			const t0 = Date.now();
			vi.spyOn(Date, 'now').mockReturnValue(t0);

			const res = mockResponse();
			cap.issue(mockEvent(), res);
			const header = cookieValueFrom(res.setCookies[0]);

			// Still valid before TTL.
			Date.now.mockReturnValue(t0 + 59000);
			expect(cap.verify(header, { required: true })).toBe(true);

			// Expired after TTL.
			Date.now.mockReturnValue(t0 + 61000);
			expect(cap.verify(header, { required: true })).toBe(false);
		});

		it('accepts cookies within the default 30s future clock skew and rejects beyond it after HMAC verification', () => {
			const secret = 'a3f9c1d7e5b2408695ecfa71d3b8402c';
			const cap = capabilityCookie({ secret, ttlSeconds: 60 });
			const t0 = Date.now();
			const nowSpy = vi.spyOn(Date, 'now');

			// Issue at t0 + 30000 (at the default skew boundary), verify at t0.
			nowSpy.mockReturnValue(t0 + 30000);
			const resAtBound = mockResponse();
			cap.issue(mockEvent(), resAtBound);
			const atBound = cookieValueFrom(resAtBound.setCookies[0]);

			nowSpy.mockReturnValue(t0);
			expect(cap.verify(atBound, { required: true })).toBe(true);

			// Issue at t0 + 30001 (1ms beyond default skew), verify at t0.
			nowSpy.mockReturnValue(t0 + 30001);
			const resOverBound = mockResponse();
			cap.issue(mockEvent(), resOverBound);
			const overBound = cookieValueFrom(resOverBound.setCookies[0]);

			nowSpy.mockReturnValue(t0);
			createHmac.mockClear();
			expect(cap.verify(overBound, { required: true })).toBe(false);
			// Constant-work HMAC still ran before the timestamp bound rejected it.
			expect(createHmac).toHaveBeenCalledTimes(1);

			// Far-future issuedAt with valid HMAC is rejected even when not required.
			nowSpy.mockReturnValue(t0 + 86_400_000);
			const resFarFuture = mockResponse();
			cap.issue(mockEvent(), resFarFuture);
			const farFuture = cookieValueFrom(resFarFuture.setCookies[0]);

			nowSpy.mockReturnValue(t0);
			expect(cap.verify(farFuture, { required: false })).toBe(false);
		});

		it('honors custom maxClockSkewMs including zero skew tolerance', () => {
			const secret = 'a3f9c1d7e5b2408695ecfa71d3b8402c';
			const strictCap = capabilityCookie({ secret, ttlSeconds: 60, maxClockSkewMs: 0 });
			const customCap = capabilityCookie({ secret, ttlSeconds: 60, maxClockSkewMs: 5000 });
			const t0 = Date.now();
			const nowSpy = vi.spyOn(Date, 'now');

			nowSpy.mockReturnValue(t0);
			const resNow = mockResponse();
			strictCap.issue(mockEvent(), resNow);
			expect(strictCap.verify(cookieValueFrom(resNow.setCookies[0]), { required: true })).toBe(true);

			nowSpy.mockReturnValue(t0 + 1);
			const resPlus1 = mockResponse();
			strictCap.issue(mockEvent(), resPlus1);
			nowSpy.mockReturnValue(t0);
			expect(strictCap.verify(cookieValueFrom(resPlus1.setCookies[0]), { required: true })).toBe(false);

			nowSpy.mockReturnValue(t0 + 5000);
			const resPlus5s = mockResponse();
			customCap.issue(mockEvent(), resPlus5s);
			nowSpy.mockReturnValue(t0);
			expect(customCap.verify(cookieValueFrom(resPlus5s.setCookies[0]), { required: true })).toBe(true);

			nowSpy.mockReturnValue(t0 + 5001);
			const resPlus5s1 = mockResponse();
			customCap.issue(mockEvent(), resPlus5s1);
			nowSpy.mockReturnValue(t0);
			expect(customCap.verify(cookieValueFrom(resPlus5s1.setCookies[0]), { required: true })).toBe(false);
		});
	});

	describe('expiry at a one-second ttl', () => {
		// Exact time and a cached now() that lags it, refreshing every 1010 ms.
		let clock;
		beforeEach(() => { clock = installSteppedClock({ captureIntervals: false }); });

		it('measures the cookie age on the exact wall clock', () => {
			const cap = capabilityCookie({ secret: 'a3f9c1d7e5b2408695ecfa71d3b8402c', ttlSeconds: 1 });
			// Issued 20 ms before the cached clock refreshes.
			clock.advance(990);
			const res = mockResponse();
			cap.issue(mockEvent(), res);
			const header = cookieValueFrom(res.setCookies[0]);

			clock.advance(1000);
			expect(cap.verify(header, { required: true })).toBe(true);
			clock.advance(1);
			expect(cap.verify(header, { required: true })).toBe(false);
		});
	});

	describe('secret rotation window', () => {
		it('verifier with previousSecret accepts a cookie signed by the old secret', () => {
			const oldIssuer = capabilityCookie({ secret: '6f3d9b2c1e5a074890dfb36e2ab15794' });
			const res = mockResponse();
			oldIssuer.issue(mockEvent(), res);
			const oldCookie = cookieValueFrom(res.setCookies[0]);

			// After rotation: current = new-secret, previous = old-secret.
			const rotated = capabilityCookie({ secret: '7a4e0c3d2f6b1859a1ec47f30bc268a5', previousSecret: '6f3d9b2c1e5a074890dfb36e2ab15794' });
			expect(rotated.verify(oldCookie, { required: true })).toBe(true);

			// And a cookie freshly issued under the new secret still verifies.
			const res2 = mockResponse();
			rotated.issue(mockEvent(), res2);
			expect(rotated.verify(cookieValueFrom(res2.setCookies[0]), { required: true })).toBe(true);
		});

		it('drops the old secret once the rotation window closes', () => {
			const oldIssuer = capabilityCookie({ secret: '6f3d9b2c1e5a074890dfb36e2ab15794' });
			const res = mockResponse();
			oldIssuer.issue(mockEvent(), res);
			const oldCookie = cookieValueFrom(res.setCookies[0]);

			// previousSecret no longer configured: old cookies are now invalid.
			const current = capabilityCookie({ secret: '7a4e0c3d2f6b1859a1ec47f30bc268a5' });
			expect(current.verify(oldCookie, { required: true })).toBe(false);
		});

		it('does not accept a cookie signed by neither current nor previous', () => {
			const strayIssuer = capabilityCookie({ secret: '8b5f1d4e3a7c2960b2fd58041cd379b6' });
			const res = mockResponse();
			strayIssuer.issue(mockEvent(), res);
			const strayCookie = cookieValueFrom(res.setCookies[0]);

			const rotated = capabilityCookie({ secret: 'd9a4b7c2e6f31850ab7dce49f2013c65', previousSecret: 'c1d8e3f6a9b40725d3ecfb82a6094d17' });
			expect(rotated.verify(strayCookie, { required: true })).toBe(false);
		});
	});

	describe('refresh', () => {
		it('refreshes with a new nonce rather than preserving the previous capability', () => {
			const cap = capabilityCookie({ secret: 'a3f9c1d7e5b2408695ecfa71d3b8402c' });
			const issueRes = mockResponse();
			cap.issue(mockEvent({ locals: { sessionId: 'keep-me' } }), issueRes);
			const issued = cookieValueFrom(issueRes.setCookies[0]);

			const refreshRes = mockResponse();
			cap.refresh(mockEvent({ cookie: issued }), refreshRes);

			expect(refreshRes.setCookies).toHaveLength(1);
			const refreshed = cookieValueFrom(refreshRes.setCookies[0]);
			const raw = refreshed.slice((COOKIE_NAME + '=').length);
			const sid = Buffer.from(raw.split('.')[0], 'base64url').toString('utf8');
			expect(sid).not.toBe('keep-me');
			expect(refreshed.split('.')[0]).not.toBe(issued.split('.')[0]);
			expect(cap.verify(refreshed, { required: true })).toBe(true);
		});

		it('verifies legacy cookies but never copies their session id when refreshing', () => {
			const secret = 'a3f9c1d7e5b2408695ecfa71d3b8402c';
			const cap = capabilityCookie({ secret });
			const sessionId = 'private-application-session';
			const timestamp = Date.now();
			const salt = 'legacy-salt';
			const sig = createHmac('sha256', secret).update(sessionId + '|' + timestamp + '|' + salt).digest('base64url');
			const legacy = COOKIE_NAME + '=' + Buffer.from(sessionId).toString('base64url') + '.' + timestamp + '.' + salt + '.' + sig;
			expect(cap.verify(legacy, { required: true })).toBe(true);
			const response = mockResponse();
			cap.refresh(mockEvent({ cookie: legacy, locals: { sessionId } }), response);
			const refreshed = cookieValueFrom(response.setCookies[0]);
			const payload = refreshed.slice(COOKIE_NAME.length + 1).split('.')[0];
			expect(Buffer.from(payload, 'base64url').toString('utf8')).not.toBe(sessionId);
			expect(cap.verify(refreshed, { required: true })).toBe(true);
		});

		it('re-issues a fresh cookie when no valid cookie is presented', () => {
			const cap = capabilityCookie({ secret: 'a3f9c1d7e5b2408695ecfa71d3b8402c' });
			const res = mockResponse();
			cap.refresh(mockEvent({ cookie: null }), res);
			expect(res.setCookies).toHaveLength(1);
			expect(cap.verify(cookieValueFrom(res.setCookies[0]), { required: true })).toBe(true);
		});

		it('a cookie refreshed across a rotation re-signs under the current secret', () => {
			const oldIssuer = capabilityCookie({ secret: 'c1d8e3f6a9b40725d3ecfb82a6094d17' });
			const issueRes = mockResponse();
			oldIssuer.issue(mockEvent({ locals: { sessionId: 's1' } }), issueRes);
			const oldCookie = cookieValueFrom(issueRes.setCookies[0]);

			const rotated = capabilityCookie({ secret: 'd9a4b7c2e6f31850ab7dce49f2013c65', previousSecret: 'c1d8e3f6a9b40725d3ecfb82a6094d17' });
			const refreshRes = mockResponse();
			rotated.refresh(mockEvent({ cookie: oldCookie }), refreshRes);
			const refreshed = cookieValueFrom(refreshRes.setCookies[0]);

			// The refreshed cookie verifies under the current secret even with the
			// previous secret dropped.
			const currentOnly = capabilityCookie({ secret: 'd9a4b7c2e6f31850ab7dce49f2013c65' });
			expect(currentOnly.verify(refreshed, { required: true })).toBe(true);
		});
	});

	describe('cookie names', () => {
		const secret = 'a3f9c1d7e5b2408695ecfa71d3b8402c';

		function writePair(cap, method, cookie) {
			const response = new Response();
			cap[method](mockEvent({ cookie }), response);
			const cookies = response.headers.getSetCookie();
			expect(cookies).toHaveLength(1);
			return cookieValueFrom(cookies[0]);
		}

		it.each([
			[{}, COOKIE_NAME],
			[{ secure: true, path: '/' }, COOKIE_NAME],
			[{ path: '/app' }, 'svti-capability'],
			[{ secure: false }, 'svti-capability'],
			[{ secure: false, path: '/app' }, 'svti-capability']
		])('uses the same name for issue, refresh and verify with %j', (options, name) => {
			const writer = capabilityCookie({ secret, ...options });
			const reader = capabilityCookie({ secret, ...options });
			const pinned = capabilityCookie({ secret, ...options, cookieName: 'sauws_cap' });
			const old = writePair(pinned, 'issue');
			expect(old).toMatch(/^sauws_cap=/);
			expect(pinned.verify(old, { required: true })).toBe(true);
			expect(reader.verify(old, { required: true })).toBe(false);
			expect(reader.verify(old, { required: false })).toBe(true);
			expect(reader.verify(old + '; ' + name + '=invalid')).toBe(false);

			for (const method of ['issue', 'refresh']) {
				const pair = writePair(writer, method, old);
				expect(pair.split('=')[0]).toBe(name);
				expect(reader.verify(pair, { required: true })).toBe(true);
				expect(pinned.verify(pair, { required: true })).toBe(false);
				expect(reader.verify(old + '; ' + pair, { required: true })).toBe(true);
			}
		});

		it('reads and writes the next.66 cookie when pinned to sauws_cap', () => {
			// Issued and verified by next.66 with the same clock and random bytes.
			setRuntimeEnv({ clock: { wallEpoch: () => 1700000000000 }, rng: { bytes: n => Buffer.alloc(n, 42) } });
			const old = 'sauws_cap=S2lvcUtpb3FLaW9xS2lvcUtpb3FLZw.1700000000000.KioqKioqKioq.XXxCvFU4Ii_29n8Rf-4go4C8fYhepHMdS2FexRc2fKo';
			const pinned = capabilityCookie({ secret, cookieName: 'sauws_cap' });
			expect(pinned.verify(old, { required: true })).toBe(true);
			expect(writePair(pinned, 'issue')).toBe(old);
			expect(writePair(pinned, 'refresh')).toBe(old);
		});

		it('issues and verifies under a custom name', () => {
			const cap = capabilityCookie({ secret, cookieName: 'cap2' });
			const pair = writePair(cap, 'issue');
			expect(pair).toMatch(/^cap2=/);
			expect(cap.verify(pair, { required: true })).toBe(true);
			// The default-name verifier does not see it.
			const other = capabilityCookie({ secret });
			expect(other.verify(pair, { required: true })).toBe(false);
		});
	});

	describe('metrics', () => {
		/** Recording registry matching the options.metrics contract. */
		function fakeRegistry() {
			const counters = new Map();
			return {
				counters,
				counter(name) {
					let c = counters.get(name);
					if (!c) {
						c = {
							series: new Map(),
							inc(labels) {
								const key = labels ? JSON.stringify(labels) : '';
								this.series.set(key, (this.series.get(key) || 0) + 1);
							}
						};
						counters.set(name, c);
					}
					return c;
				},
				gauge() { return { set() {} }; },
				misses(reason) {
					const c = counters.get('capability_cookie_misses_total');
					return c ? (c.series.get(JSON.stringify({ reason })) || 0) : 0;
				}
			};
		}

		it('counts an absent cookie as missing only when required', () => {
			const metrics = fakeRegistry();
			const cap = capabilityCookie({ secret: 'a3f9c1d7e5b2408695ecfa71d3b8402c', metrics });

			// Optional posture: a first-time visitor is not a miss.
			expect(cap.verify(null, { required: false })).toBe(true);
			expect(metrics.misses('missing')).toBe(0);

			// Required posture: the absence is the rejection.
			expect(cap.verify(null, { required: true })).toBe(false);
			expect(cap.verify('unrelated=1', { required: true })).toBe(false);
			expect(metrics.misses('missing')).toBe(2);
			expect(metrics.misses('invalid')).toBe(0);
		});

		it('counts a presented-but-bad cookie as invalid regardless of required', () => {
			const metrics = fakeRegistry();
			const cap = capabilityCookie({ secret: 'b7e2d4a90c8f16352affe9d0c47b1836', metrics });
			const res = mockResponse();
			cap.issue(mockEvent(), res);
			let header = cookieValueFrom(res.setCookies[0]);
			const last = header.slice(-1) === 'A' ? 'B' : 'A';
			header = header.slice(0, -1) + last;

			expect(cap.verify(header, { required: false })).toBe(false);
			expect(cap.verify(header, { required: true })).toBe(false);
			expect(metrics.misses('invalid')).toBe(2);
			expect(metrics.misses('missing')).toBe(0);
		});

		it('counts an expired cookie as invalid, never as its own reason', () => {
			const metrics = fakeRegistry();
			const cap = capabilityCookie({ secret: 'a3f9c1d7e5b2408695ecfa71d3b8402c', ttlSeconds: 60, metrics });
			const t0 = Date.now();
			vi.spyOn(Date, 'now').mockReturnValue(t0);

			const res = mockResponse();
			cap.issue(mockEvent(), res);
			const header = cookieValueFrom(res.setCookies[0]);

			Date.now.mockReturnValue(t0 + 61000);
			expect(cap.verify(header, { required: true })).toBe(false);
			expect(metrics.misses('invalid')).toBe(1);
			expect(metrics.counters.get('capability_cookie_misses_total').series.size).toBe(1);
		});

		it('does not count a valid verification', () => {
			const metrics = fakeRegistry();
			const cap = capabilityCookie({ secret: 'a3f9c1d7e5b2408695ecfa71d3b8402c', metrics });
			const res = mockResponse();
			cap.issue(mockEvent(), res);

			expect(cap.verify(cookieValueFrom(res.setCookies[0]), { required: true })).toBe(true);
			expect(metrics.misses('missing')).toBe(0);
			expect(metrics.misses('invalid')).toBe(0);
		});

		it('registers the counter once at construction with the reason label', () => {
			const metrics = fakeRegistry();
			capabilityCookie({ secret: 'a3f9c1d7e5b2408695ecfa71d3b8402c', metrics });
			expect(metrics.counters.has('capability_cookie_misses_total')).toBe(true);
		});

		it('contains a throwing emit: verify still returns its boolean and warns once', () => {
			const errSpy = vi.spyOn(console, 'error').mockImplementation(() => {});
			try {
				const cap = capabilityCookie({
					secret: 'a3f9c1d7e5b2408695ecfa71d3b8402c',
					metrics: { counter: () => ({ inc() { throw new Error('emit boom'); } }) }
				});
				expect(cap.verify(null, { required: true })).toBe(false);
				expect(cap.verify(COOKIE_NAME + '=garbage', { required: false })).toBe(false);
				expect(errSpy).toHaveBeenCalledTimes(1);
				const record = registeredRecord(errSpy.mock.calls[0][0], EXTENSIONS_ERROR_IDS.CAPABILITY_COOKIE_METRICS);
				expect(record.attributes).toEqual({ error: { name: 'Error', code: null, message: 'emit boom' } });
			} finally {
				errSpy.mockRestore();
			}
		});
	});

	describe('bounded parsing, subdomain cookie-tossing, and canonical encoding', () => {
		it.each([false, true])('performs one verification per key for a malformed header (rotation=%s)', (rotate) => {
			const secret = 'a3f9c1d7e5b2408695ecfa71d3b8402c';
			const previousSecret = '95ecfa71d3b8402ca3f9c1d7e5b24086';
			const cap = capabilityCookie({ secret, ...(rotate ? { previousSecret } : {}) });
			const res = mockResponse();
			cap.issue(mockEvent(), res);
			const signed = cookieValueFrom(res.setCookies[0]);
			const malformed = COOKIE_NAME + '=';
			const keys = rotate ? 2 : 1;
			for (const header of [malformed, malformed + '; ' + malformed]) {
				createHmac.mockClear();
				expect(cap.verify(header, { required: true })).toBe(false);
				expect(createHmac).toHaveBeenCalledTimes(keys);
			}
			const other = mockResponse();
			capabilityCookie({ secret: 'da74b326e9f80c51c73094e1f6b2ac85' }).issue(mockEvent(), other);
			createHmac.mockClear();
			expect(cap.verify(cookieValueFrom(other.setCookies[0]) + '; ' + malformed)).toBe(false);
			expect(createHmac).toHaveBeenCalledTimes(keys);
			createHmac.mockClear();
			expect(cap.verify(malformed + '; ' + signed)).toBe(true);
			expect(createHmac).toHaveBeenCalledTimes(keys);
		});

		it('rejects oversized cookies (>256 chars) and non-canonical fields even if HMAC-signed', () => {
			const secret = 'a3f9c1d7e5b2408695ecfa71d3b8402c';
			const cap = capabilityCookie({ secret, previousSecret: 'b7e2d4a90c8f16352affe9d0c47b1836' });
			const now = Date.now();
			const nonce = 'nonce-1234567890';
			const sidB64 = Buffer.from(nonce, 'utf8').toString('base64url');
			const salt = 'abcdefghijkl';

			// Valid canonical cookie works.
			const validSig = createHmac('sha256', secret).update(`${nonce}|${now}|${salt}`).digest('base64url');
			expect(cap.verify(`${COOKIE_NAME}=${sidB64}.${now}.${salt}.${validSig}`, { required: true })).toBe(true);

			// Non-canonical issuedAt forms (hex, scientific, leading zero, whitespace) must be rejected
			// even if signed with the exact numeric value.
			for (const badIssued of ['0x' + now.toString(16), String(now) + 'e0', '0' + now, ' ' + now, '9007199254740992']) {
				expect(cap.verify(`${COOKIE_NAME}=${sidB64}.${badIssued}.${salt}.${validSig}`, { required: true })).toBe(false);
			}

			// Non-canonical sidB64: len % 4 === 1 or mutated unused trailing bits must be rejected.
			const issuedRes = mockResponse();
			cap.issue(mockEvent(), issuedRes);
			const freshVal = cookieValueFrom(issuedRes.setCookies[0]).slice((COOKIE_NAME + '=').length);
			const [freshSid, freshTs, freshSalt, freshSig] = freshVal.split('.');
			// Fresh 22-byte nonce -> 30-char base64url (30 % 4 === 2, 4 trailing unused bits).
			// Canonical base64url final char for 22 bytes is always A, Q, g, or w; adding 1
			// flips only an unused trailing bit without crossing a 16-value boundary.
			const flippedLast = String.fromCharCode(freshSid.charCodeAt(freshSid.length - 1) + 1);
			const malleableSid = freshSid.slice(0, -1) + flippedLast;
			expect(Buffer.from(malleableSid, 'base64url').toString('utf8')).toBe(Buffer.from(freshSid, 'base64url').toString('utf8'));
			expect(cap.verify(`${COOKIE_NAME}=${malleableSid}.${freshTs}.${freshSalt}.${freshSig}`, { required: true })).toBe(false);
			// Appending one char to a 4-aligned sidB64 (len % 4 === 1) must be rejected.
			const alignedNonce = '123456789012'; // 12 bytes -> 16 base64url chars
			const alignedB64 = Buffer.from(alignedNonce, 'utf8').toString('base64url');
			const alignedSig = createHmac('sha256', secret).update(`${alignedNonce}|${now}|${salt}`).digest('base64url');
			expect(cap.verify(`${COOKIE_NAME}=${alignedB64}.${now}.${salt}.${alignedSig}`, { required: true })).toBe(true);
			expect(cap.verify(`${COOKIE_NAME}=${alignedB64}A.${now}.${salt}.${alignedSig}`, { required: true })).toBe(false);

			// Invalid base64url characters in nonce, salt, or signature length != 43.
			expect(cap.verify(`${COOKIE_NAME}=${sidB64}+.${now}.${salt}.${validSig}`, { required: true })).toBe(false);
			expect(cap.verify(`${COOKIE_NAME}=${sidB64}.${now}.${salt}!.${validSig}`, { required: true })).toBe(false);
			expect(cap.verify(`${COOKIE_NAME}=${sidB64}.${now}.${salt}.${validSig.slice(0, 42)}`, { required: true })).toBe(false);

			// Oversized forged cookie (>256 chars) is rejected cleanly.
			const huge = `${COOKIE_NAME}=${'a'.repeat(4000)}.${now}.${'b'.repeat(4000)}.${validSig}`;
			expect(cap.verify(huge, { required: true })).toBe(false);
		});

		it('keeps an unrelated domain cookie out of the default check after the host cookie expires', () => {
			const secret = 'a3f9c1d7e5b2408695ecfa71d3b8402c';
			const cap = capabilityCookie({ secret });
			const res = mockResponse();
			cap.issue(mockEvent(), res);
			const cookie = res.setCookies[0];
			expect(cookie).toMatch(/^__Host-svti-capability=/);
			expect(cookie).toContain('; Secure');
			expect(cookie).toMatch(/; Path=\/(?:;|$)/);
			expect(cookie).not.toMatch(/; Domain=/i);
			const unrelated = 'theme=dark; svti-capability=junk';
			expect(cap.verify(unrelated, { required: false })).toBe(true);
			expect(cap.verify(unrelated, { required: true })).toBe(false);
			expect(cap.verify(unrelated + '; ' + cookieValueFrom(cookie), { required: true })).toBe(true);
		});

		it('resists subdomain cookie-tossing and handles readCookies edge cases', () => {
			const secret = 'a3f9c1d7e5b2408695ecfa71d3b8402c';
			const counts = new Map();
			const metrics = {
				counter: () => ({ inc: ({ reason }) => counts.set(reason, (counts.get(reason) || 0) + 1) })
			};
			const cap = capabilityCookie({ secret, metrics });
			const res = mockResponse();
			cap.issue(mockEvent(), res);
			const validPair = cookieValueFrom(res.setCookies[0]);

			// Sibling subdomain plants junk cookie, empty cookie, or oversized cookie ahead of the host-only cookie.
			expect(cap.verify(`${COOKIE_NAME}=junk-from-subdomain; ${validPair}`, { required: false })).toBe(true);
			expect(cap.verify(`${COOKIE_NAME}=junk-from-subdomain; ${validPair}`, { required: true })).toBe(true);
			expect(cap.verify(`${COOKIE_NAME}=; \t${validPair}\t `, { required: true })).toBe(true);
			expect(cap.verify(`${COOKIE_NAME}=${'x'.repeat(4000)}; ${validPair}`, { required: true })).toBe(true);
			// Prefix collision does not count as a matching cookie.
			expect(cap.verify(`${COOKIE_NAME}_extra=junk; ${validPair}`, { required: true })).toBe(true);
			expect(cap.verify(`${COOKIE_NAME}_extra=junk`, { required: false })).toBe(true);
			expect(counts.get('invalid') || 0).toBe(0);

			// Many unrelated cookies before the valid pair still verify.
			const manyUnrelated = Array.from({ length: 100 }, (_, i) => `u${i}=v`).join('; ') + '; ' + validPair;
			expect(cap.verify(manyUnrelated, { required: true })).toBe(true);

			const junk = (COOKIE_NAME + '=bad; ' + COOKIE_NAME + '=' + 'x'.repeat(257) + '; ').repeat(8);
			createHmac.mockClear();
			expect(cap.verify(junk + validPair, { required: true })).toBe(true);
			expect(createHmac).toHaveBeenCalledTimes(1);

			const other = mockResponse();
			capabilityCookie({ secret: 'da74b326e9f80c51c73094e1f6b2ac85' }).issue(mockEvent(), other);
			const wrongKey = cookieValueFrom(other.setCookies[0]) + '; ';
			expect(cap.verify(wrongKey.repeat(7) + validPair, { required: true })).toBe(true);
			createHmac.mockClear();
			expect(cap.verify(wrongKey.repeat(8) + validPair, { required: true })).toBe(false);
			expect(createHmac).toHaveBeenCalledTimes(8);

			expect(counts.get('invalid')).toBe(1);
		});
	});
});

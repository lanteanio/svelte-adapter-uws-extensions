import { describe, it, expect } from 'vitest';
import * as upstream from 'svelte-adapter-uws/safe-url';
import * as entry from 'svelte-adapter-uws-extensions/safe-url';

const { classifyAddress, isAddressSafe } = entry;

describe('svelte-adapter-uws-extensions/safe-url re-export', () => {
	it('exposes every named export from the installed adapter through the package entry', () => {
		expect(Object.keys(entry).sort()).toEqual(Object.keys(upstream).sort());
		for (const name of Object.keys(upstream)) expect(entry[name]).toBe(upstream[name]);
	});

	it.each([
		['https://./', 'parse-error'],
		['https://service.localhost/', 'loopback'],
		['https://metadata.goog/', 'metadata'],
		['https://user@service.example/', 'userinfo']
	])('refuses %s before invoking a resolver', async (url, reason) => {
		const resolve = () => { throw new Error('unexpected lookup'); };
		expect(entry.checkUrl(url)).toEqual({ safe: false, reason });
		expect(await entry.checkUrlResolved(url, { resolve })).toEqual({ safe: false, reason });
	});

	it('rejects unknown policy modes', () => {
		expect(entry.checkUrl('https://service.example/', { mode: 'typo' }))
			.toEqual({ safe: false, reason: 'invalid-mode' });
	});

	it('pins the approved addresses and checks a new snapshot on redirect', async () => {
		const url = 'https://service.example/';
		let lookups = 0;
		const resolve = async () => ++lookups === 1 ? ['8.8.8.8'] : ['127.0.0.1'];
		const result = await entry.checkUrlResolved(url, { resolve });
		expect(result.safe).toBe(true);
		const lookup = entry.createPinnedLookup(result.addresses, { hostname: result.hostname });
		const pinned = await new Promise((done, reject) => {
			lookup('service.example', { all: true }, (error, records) => error ? reject(error) : done(records));
		});
		expect(pinned).toEqual([{ address: '8.8.8.8', family: 4 }]);
		expect(lookups).toBe(1);
		expect(await entry.validateRedirectHop(url, '/next', { resolve }))
			.toMatchObject({ safe: false, reason: 'loopback' });
		expect(lookups).toBe(2);
	});

	it('classifyAddress flags blocked ranges and passes a real public IP', () => {
		expect(classifyAddress('127.0.0.1')).toBe('loopback');
		expect(classifyAddress('::1')).toBe('loopback');
		expect(classifyAddress('10.0.0.1')).toBe('rfc1918');
		expect(classifyAddress('169.254.169.254')).toBe('metadata');
		expect(classifyAddress('8.8.8.8')).toBeNull();
	});

	it('a DNS name or empty input is not-an-ip, so it can never masquerade as a safe public address', () => {
		expect(classifyAddress('example.com')).toBe('not-an-ip');
		expect(classifyAddress('')).toBe('not-an-ip');
	});

	it('isAddressSafe is the boolean gate over classifyAddress (null === safe)', () => {
		expect(isAddressSafe('8.8.8.8')).toBe(true);
		expect(isAddressSafe('127.0.0.1')).toBe(false);
		expect(isAddressSafe('example.com')).toBe(false);
	});
});

import { describe, it, expect } from 'vitest';
import * as upstream from 'svelte-adapter-uws/safe-url';
import * as entry from 'svelte-adapter-uws-extensions/safe-url';

const { classifyAddress, isAddressSafe } = entry;

describe('svelte-adapter-uws-extensions/safe-url re-export', () => {
	it('exposes every named export from the installed adapter through the package entry', () => {
		expect(Object.keys(entry).sort()).toEqual(Object.keys(upstream).sort());
		for (const name of Object.keys(upstream)) expect(entry[name]).toBe(upstream[name]);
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

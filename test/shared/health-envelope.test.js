import { describe, it, expect } from 'vitest';
import { validatePolicyEnvelope, isHealthEvent } from '../../src/shared/health-envelope.js';

describe('shared/health-envelope: prototype key rejection', () => {
	const forbiddenKeys = ['__proto__', 'constructor', 'prototype'];

	it.each(forbiddenKeys)('rejects %j as messageKey in validatePolicyEnvelope and isHealthEvent', (key) => {
		expect(() => validatePolicyEnvelope({ messageKey: key }, 'mitigation')).toThrow(/messageKey/);
		expect(isHealthEvent('degraded', { at: 1, mitigation: { messageKey: key } })).toBe(false);
		expect(isHealthEvent('recovered', { at: 1, recovery: { messageKey: key } })).toBe(false);
	});

	it.each(forbiddenKeys)('rejects %j as a messageParams key in validatePolicyEnvelope and isHealthEvent', (key) => {
		const params = JSON.parse(`{"${key}":"val"}`);
		expect(() => validatePolicyEnvelope({ messageParams: params }, 'mitigation')).toThrow(/messageParams/);
		expect(isHealthEvent('degraded', { at: 1, mitigation: { messageParams: params } })).toBe(false);
		expect(isHealthEvent('recovered', { at: 1, recovery: { messageParams: params } })).toBe(false);
	});

	it.each(forbiddenKeys)('rejects own %j key directly on the envelope object', (key) => {
		const env = JSON.parse(`{"${key}":{"polluted":true}}`);
		expect(() => validatePolicyEnvelope(env, 'mitigation')).toThrow(/prototype key/);
		expect(isHealthEvent('degraded', { at: 1, mitigation: env })).toBe(false);
		expect(isHealthEvent('recovered', { at: 1, recovery: env })).toBe(false);
	});
});

describe('shared/health-envelope: per-string byte cap on streams and rpcs', () => {
	for (const field of ['streams', 'rpcs']) {
		it(`accepts ${field} items up to 256 UTF-8 bytes`, () => {
			const asciiAtCap = 'a'.repeat(256);
			const utf8AtCap = '\u00e9'.repeat(128); // 128 * 2 = 256 bytes
			expect(validatePolicyEnvelope({ [field]: [asciiAtCap, utf8AtCap] }, 'mitigation')).toEqual({ [field]: [asciiAtCap, utf8AtCap] });
			expect(isHealthEvent('degraded', { at: 1, mitigation: { [field]: [asciiAtCap, utf8AtCap] } })).toBe(true);
		});

		it(`rejects ${field} items exceeding 256 UTF-8 bytes`, () => {
			const asciiOver = 'a'.repeat(257);
			// 129 two-byte chars = 258 UTF-8 bytes, even though .length is 129.
			const utf8Over = '\u00e9'.repeat(129);
			expect(() => validatePolicyEnvelope({ [field]: [asciiOver] }, 'mitigation')).toThrow(new RegExp(field));
			expect(() => validatePolicyEnvelope({ [field]: [utf8Over] }, 'mitigation')).toThrow(new RegExp(field));
			expect(isHealthEvent('degraded', { at: 1, mitigation: { [field]: [asciiOver] } })).toBe(false);
			expect(isHealthEvent('degraded', { at: 1, mitigation: { [field]: [utf8Over] } })).toBe(false);
			expect(isHealthEvent('recovered', { at: 1, recovery: { [field]: [asciiOver] } })).toBe(false);
		});
	}
});

describe('shared/health-envelope: unknown field bounds in isHealthEvent', () => {
	it('accepts small, safe custom fields on mitigation and recovery', () => {
		expect(isHealthEvent('degraded', {
			at: 1,
			mitigation: { custom: 'kept', source: 'peer', meta: { flag: true, retries: 2, tags: ['a', 'b'] } }
		})).toBe(true);
		expect(isHealthEvent('recovered', {
			at: 2,
			recovery: Object.assign(Object.create(null), { custom: 'kept', refetch: false })
		})).toBe(true);
	});

	it('rejects oversized string values in unknown fields', () => {
		expect(isHealthEvent('degraded', { at: 1, mitigation: { extra: 'x'.repeat(1024) } })).toBe(true);
		expect(isHealthEvent('degraded', { at: 1, mitigation: { extra: 'x'.repeat(1025) } })).toBe(false);
		expect(isHealthEvent('degraded', { at: 1, mitigation: { extra: '\u00e9'.repeat(513) } })).toBe(false);
	});

	it('rejects unknown fields exceeding total serialized byte cap', () => {
		const big = { a: 'x'.repeat(1024), b: 'x'.repeat(1024), c: 'x'.repeat(1024), d: 'x'.repeat(1024) };
		expect(isHealthEvent('degraded', { at: 1, mitigation: big })).toBe(false);
	});

	it('rejects too many unknown fields or oversized unknown keys', () => {
		const tooMany = Object.fromEntries(Array.from({ length: 33 }, (_, i) => ['k' + i, i]));
		expect(isHealthEvent('degraded', { at: 1, mitigation: tooMany })).toBe(false);
		expect(isHealthEvent('degraded', { at: 1, mitigation: { ['k'.repeat(129)]: 'v' } })).toBe(false);
	});

	it('rejects prototype keys nested inside unknown fields', () => {
		expect(isHealthEvent('degraded', { at: 1, mitigation: { nested: JSON.parse('{"__proto__":{"polluted":true}}') } })).toBe(false);
		expect(isHealthEvent('degraded', { at: 1, mitigation: { nested: { constructor: {} } } })).toBe(false);
		expect(isHealthEvent('degraded', { at: 1, mitigation: { nested: { prototype: {} } } })).toBe(false);
		expect(isHealthEvent('degraded', { at: 1, mitigation: { arr: [JSON.parse('{"__proto__":1}')] } })).toBe(false);
	});

	it('enforces the unknown-field node budget and rejects sparse arrays', () => {
		expect(isHealthEvent('degraded', { at: 1, mitigation: { arr: Array(127).fill(1) } })).toBe(true);
		expect(isHealthEvent('degraded', { at: 1, mitigation: { arr: Array(128).fill(1) } })).toBe(false);
		const sparse = new Array(2);
		sparse[0] = 'ok';
		expect(isHealthEvent('degraded', { at: 1, mitigation: { arr: sparse } })).toBe(false);
		expect(() => validatePolicyEnvelope({ streams: sparse }, 'mitigation')).toThrow(/streams/);
	});

	it('rejects deeply nested, circular, or non-JSON values in unknown fields', () => {
		expect(isHealthEvent('degraded', { at: 1, mitigation: { deep: { a: { b: { c: { d: { e: 1 } } } } } } })).toBe(false);
		const cycle = {};
		cycle.self = cycle;
		expect(isHealthEvent('degraded', { at: 1, mitigation: { cycle } })).toBe(false);
		expect(isHealthEvent('degraded', { at: 1, mitigation: { bad: undefined } })).toBe(false);
		expect(isHealthEvent('degraded', { at: 1, mitigation: { bad: NaN } })).toBe(false);
		expect(isHealthEvent('degraded', { at: 1, mitigation: { bad: Infinity } })).toBe(false);
		expect(isHealthEvent('degraded', { at: 1, mitigation: { bad: () => {} } })).toBe(false);
		expect(isHealthEvent('degraded', { at: 1, mitigation: { bad: new Date() } })).toBe(false);
		expect(isHealthEvent('degraded', { at: 1, mitigation: new Date() })).toBe(false);
	});
});

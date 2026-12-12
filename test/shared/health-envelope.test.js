import { describe, it, expect } from 'vitest';
import { validatePolicyEnvelope, isHealthEvent } from '../../src/shared/health-envelope.js';
import { createDegradationPolicy } from '../../src/shared/degradation.js';
import { isValidBusTopic } from '../../src/shared/bus-validate.js';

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

describe('shared/health-envelope: per-item bound on streams and rpcs', () => {
	// The bound is the bus topic rule: at most 256 UTF-16 code units, the unit
	// the adapter counts a topic in, whatever the name's UTF-8 length.
	const twoByte = String.fromCharCode(0xe9);
	const cjk = String.fromCharCode(0x623f);
	const astral = String.fromCodePoint(0x1f600);
	const atLimit = [
		['ASCII', 'a'.repeat(256)],
		['two-byte', twoByte.repeat(256)],
		['CJK', cjk.repeat(256)],
		['astral', astral.repeat(128)]
	];
	const overLimit = [
		['ASCII', 'a'.repeat(257)],
		['CJK', cjk.repeat(257)],
		['astral', astral.repeat(128) + 'a']
	];

	it.each(atLimit)('accepts a %s item of 256 code units wherever the bus accepts the topic', (_label, item) => {
		expect(isValidBusTopic(item)).toBe(true);
		for (const field of ['streams', 'rpcs']) {
			expect(validatePolicyEnvelope({ [field]: [item] }, 'mitigation')).toEqual({ [field]: [item] });
			expect(() => createDegradationPolicy({ mitigation: { [field]: [item] }, recovery: { [field]: [item] } })).not.toThrow();
			expect(isHealthEvent('degraded', { at: 1, mitigation: { [field]: [item] } })).toBe(true);
			expect(isHealthEvent('recovered', { at: 1, recovery: { [field]: [item] } })).toBe(true);
		}
	});

	it.each(overLimit)('refuses a %s item over 256 code units, as the bus topic rule does', (_label, item) => {
		expect(isValidBusTopic(item)).toBe(false);
		for (const field of ['streams', 'rpcs']) {
			expect(() => validatePolicyEnvelope({ [field]: [item] }, 'mitigation')).toThrow(new RegExp(field + '.*UTF-16 code units'));
			expect(isHealthEvent('degraded', { at: 1, mitigation: { [field]: [item] } })).toBe(false);
			expect(isHealthEvent('recovered', { at: 1, recovery: { [field]: [item] } })).toBe(false);
		}
	});
});

describe('shared/health-envelope: senders and peers judge an envelope alike', () => {
	const transition = { from: 'healthy', to: 'broken' };

	/** Whether the policy accepts the envelope, both static and returned from a callback. */
	function senderAccepts(env) {
		let accepted = true;
		try { createDegradationPolicy({ mitigation: env }); } catch { accepted = false; }
		let returned;
		try { returned = createDegradationPolicy({ mitigation: () => env }).onDegraded(transition) !== null; } catch { returned = false; }
		expect(returned).toBe(accepted);
		return accepted;
	}

	/** Whether a peer bus accepts the frame the sender publishes for the envelope. */
	function peerAccepts(env) {
		return isHealthEvent('degraded', JSON.parse(JSON.stringify({ at: 1, mitigation: env })));
	}

	const accepted = [
		['a long custom string', () => ({ messageKey: 'live.down', detail: 'x'.repeat(2000) })],
		['deeply nested custom data', () => ({ messageKey: 'live.down', meta: { a: { b: { c: { d: { e: 1 } } } } } })],
		['many custom fields', () => ({ messageKey: 'live.down', ...Object.fromEntries(Array.from({ length: 40 }, (_, i) => ['f' + i, i])) })],
		['custom fields over 4096 serialized bytes', () => ({ a: 'x'.repeat(1024), b: 'x'.repeat(1024), c: 'x'.repeat(1024), d: 'x'.repeat(1024) })],
		['a long custom key', () => ({ ['k'.repeat(129)]: 'v' })],
		['a long custom array', () => ({ list: Array.from({ length: 500 }, (_, i) => i) })],
		['values JSON drops or rewrites', () => ({ gone: undefined, run() {}, nan: NaN, inf: Infinity, when: new Date(0) })],
		['a class instance', () => new (class Notice { constructor() { this.retryAfterMs = 5; this.streams = ['orders']; } })()],
		['a null-prototype object', () => Object.assign(Object.create(null), { custom: 'kept', refetch: false })],
		['a CJK stream topic of 300 UTF-8 bytes', () => ({ streams: [String.fromCharCode(0x623f).repeat(100)] })]
	];

	const refused = [
		['a Date envelope', () => new Date(0)],
		['an envelope serialized to a string', () => ({ messageKey: 'service.status', toJSON: () => 'local-only' })],
		['an envelope serialized with invalid fields', () => ({ streams: ['orders'], toJSON: () => ({ streams: [1] }) })],
		['a nested __proto__ key', () => ({ meta: JSON.parse('{"__proto__":{"polluted":true}}') })],
		['a nested constructor key', () => ({ meta: { constructor: {} } })],
		['a prototype key inside an array', () => ({ list: [{ prototype: 1 }] })]
	];

	const unserializable = [
		['a cycle', () => { const meta = {}; meta.self = meta; return { meta }; }],
		['a BigInt', () => ({ count: 1n })]
	];

	it.each(accepted)('accepts %s on both sides', (_label, make) => {
		expect(senderAccepts(make())).toBe(true);
		expect(peerAccepts(make())).toBe(true);
	});

	it.each(refused)('refuses %s on both sides', (_label, make) => {
		expect(senderAccepts(make())).toBe(false);
		expect(peerAccepts(make())).toBe(false);
	});

	it.each(unserializable)('refuses %s, which no frame can carry', (_label, make) => {
		expect(senderAccepts(make())).toBe(false);
		expect(() => JSON.stringify(make())).toThrow();
	});

	it('names the nested prototype key it refuses', () => {
		expect(() => validatePolicyEnvelope({ meta: { constructor: {} } }, 'recovery')).toThrow(/recovery must not contain prototype key "constructor"/);
		expect(() => validatePolicyEnvelope(new Date(0), 'mitigation')).toThrow(/mitigation must serialize to a JSON object/);
	});
});

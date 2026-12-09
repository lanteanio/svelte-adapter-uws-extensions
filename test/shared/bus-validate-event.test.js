import { describe, it, expect, vi } from 'vitest';
import { createBusValidator } from '../../src/shared/bus-validate.js';

describe('bus-validate event framing and acceptRaw fast path', () => {
	it('rejects quotes, backslashes, control characters, and unpaired surrogates in event', () => {
		const v = createBusValidator();
		expect(v.acceptEnvelope('orders', 'created')).toBe(true);
		expect(v.acceptEnvelope('orders', 'user.updated:v2')).toBe(true);
		expect(v.acceptEnvelope('orders', 'event-' + String.fromCodePoint(0x1f600))).toBe(true);

		const unsafeEvents = [
			'bad"quote',
			'bad\\slash',
			'bad\nline',
			'bad\rreturn',
			'bad\ttab',
			'bad' + String.fromCharCode(0) + 'nul',
			'bad' + String.fromCharCode(0x1f) + 'ctl',
			'high' + String.fromCharCode(0xd800) + 'lone',
			'low' + String.fromCharCode(0xdc00) + 'lone',
			String.fromCharCode(0xdc00, 0xd800) + 'reversed'
		];
		for (const bad of unsafeEvents) {
			expect(v.acceptEnvelope('orders', bad)).toBe(false);
		}
	});

	it('fast-paths acceptRaw() without calling Buffer.byteLength when length * 3 <= maxBytes or length > maxBytes', () => {
		const spy = vi.spyOn(Buffer, 'byteLength');
		try {
			const v = createBusValidator({ maxBytes: 300 });
			const euro = String.fromCharCode(0x20ac);
			// 100 UTF-16 units * 3 == 300 <= 300: guaranteed to fit without native byteLength.
			expect(v.acceptRaw('a'.repeat(100))).toBe(true);
			expect(v.acceptRaw(euro.repeat(100))).toBe(true);
			// 301 UTF-16 units > 300: guaranteed to exceed without native byteLength.
			expect(v.acceptRaw('a'.repeat(301))).toBe(false);
			expect(spy).not.toHaveBeenCalled();

			// Middle band (101..300 UTF-16 units) measures exact UTF-8 bytes.
			expect(v.acceptRaw('a'.repeat(300))).toBe(true);
			expect(v.acceptRaw(euro.repeat(101))).toBe(false); // 303 bytes > 300
			expect(spy).toHaveBeenCalledTimes(2);
		} finally {
			spy.mockRestore();
		}
	});
});

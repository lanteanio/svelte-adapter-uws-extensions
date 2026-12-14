import { describe, it, expect, afterEach } from 'vitest';
import { scanSourceText } from '../scripts/check-determinism.js';
import { withTimeoutSignal } from '../src/postgres/_timeout-signal.js';
import { setRuntimeEnv, resetRuntimeEnv } from '../src/shared/runtime.js';

describe('check-determinism scanner', () => {
	it('does not mask later primitives on a line that also calls seam-imported randomBytes', () => {
		const src = [
			"import { randomBytes } from '../shared/runtime.js';",
			'const id = randomBytes(8); setTimeout(() => {}, 10);'
		].join('\n');
		const findings = scanSourceText('src/example.js', src);
		expect(findings).toHaveLength(1);
		expect(findings[0].primitive).toBe('setTimeout');
	});

	it('catches value-reference escapes and AbortSignal.timeout', () => {
		const src = [
			'const clock = opts.now || Date.now;',
			'const rng = opts.random || Math.random;',
			'const mono = opts.perf || performance.now;',
			'const sig = AbortSignal.timeout(5000);'
		].join('\n');
		const findings = scanSourceText('src/example.js', src);
		expect(findings.map((f) => f.primitive)).toEqual([
			'Date.now',
			'Math.random',
			'performance.now',
			'AbortSignal.timeout'
		]);
	});
});

describe('withTimeoutSignal', () => {
	afterEach(() => resetRuntimeEnv());

	it('routes timeout through the runtime timer seam and clears on settlement', async () => {
		const timers = new Map();
		let nextId = 1;
		let cleared = 0;
		setRuntimeEnv({
			timers: {
				set(cb, ms) {
					const id = nextId++;
					timers.set(id, { cb, ms });
					return { id, unref() {} };
				},
				clear(handle) {
					if (handle && timers.delete(handle.id)) cleared++;
				}
			}
		});

		const value = await withTimeoutSignal(5000, async (signal) => {
			expect(signal.aborted).toBe(false);
			expect(timers.size).toBe(1);
			return 'ok';
		});
		expect(value).toBe('ok');
		expect(timers.size).toBe(0);
		expect(cleared).toBe(1);

		let abortedReason = null;
		await withTimeoutSignal(250, async (signal) => {
			const entry = [...timers.values()][0];
			expect(entry.ms).toBe(250);
			entry.cb();
			expect(signal.aborted).toBe(true);
			abortedReason = signal.reason;
		});
		expect(abortedReason).toBeInstanceOf(DOMException);
		expect(abortedReason.name).toBe('TimeoutError');
		expect(timers.size).toBe(0);
	});
});

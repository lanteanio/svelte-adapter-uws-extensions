import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { EXTENSIONS_ERROR_IDS } from '../../src/error-registry.js';
import { createCircuitBreaker, withBreaker } from '../../src/shared/breaker.js';
import { containBreaker } from '../../src/shared/breaker-containment.js';
import { defineOptions, option } from '../../src/shared/options.js';
import { captureRegistered } from '../helpers/diagnostic-line.js';

const settled = () => new Promise((resolve) => setImmediate(resolve));

describe('breakers the application wrote', () => {
	let sink;
	beforeEach(() => { sink = captureRegistered(); });
	afterEach(() => sink.stop());
	const reports = () => sink.ids().filter((id) => id === EXTENSIONS_ERROR_IDS.BREAKER_CALLBACK).length;

	it('reports a rejection once until a promise resolves again', async () => {
		const outcome = vi.fn(async () => { throw new Error('endpoint down'); });
		const breaker = containBreaker({ success: outcome, failure: outcome });
		breaker.success();
		breaker.failure(new Error('LOADING'));
		await settled();
		breaker.success();
		await settled();
		expect(reports()).toBe(1);
		outcome.mockResolvedValueOnce(undefined);
		breaker.success();
		await settled();
		breaker.success();
		await settled();
		expect(reports()).toBe(2);
		expect(outcome).toHaveBeenCalledTimes(5);
	});

	it('keeps the result and the error of the operation', async () => {
		const breaker = { guard: () => {}, success: async () => { throw new Error('a'); }, failure: async () => { throw new Error('b'); } };
		expect(await withBreaker(breaker, async () => 1)).toBe(1);
		await expect(withBreaker(breaker, async () => { throw new Error('LOADING'); })).rejects.toThrow('LOADING');
		await settled();
		expect(reports()).toBe(1);
	});

	it('passes a breaker of this package on and gives every module the same view of another', () => {
		const validate = defineOptions({ factory: 'createThing', label: 'thing', types: 'none' }, { breaker: option.collaborator });
		const native = { breaker: createCircuitBreaker() };
		expect(validate(native)).toBe(native);
		const custom = { breaker: { success() {}, failure() {} } };
		const { breaker } = validate(custom);
		expect(breaker).not.toBe(custom.breaker);
		expect(validate({ breaker: custom.breaker }).breaker).toBe(breaker);
		expect(validate({ breaker }).breaker).toBe(breaker);
		expect(custom.breaker).not.toBe(breaker);
		for (const none of [undefined, false, 0]) expect(validate({ breaker: none }).breaker).toBe(none);
	});

	it('shows live state, keeps the receiver and leaves out what the breaker lacks', () => {
		class Custom {
			#state = 'healthy';
			#listeners = [];
			get state() { return this.#state; }
			get isHealthy() { return this.#state === 'healthy'; }
			guard(key) { return this.#listeners.length + key; }
			success() { this.#state = 'healthy'; }
			failure(error, key) { this.#state = error.message + key; }
			subscribe(handler) { this.#listeners.push(handler); return () => 'off'; }
		}
		const breaker = containBreaker(new Custom());
		breaker.failure(new Error('broken'), ':a');
		expect([breaker.state, breaker.isHealthy]).toEqual(['broken:a', false]);
		expect(breaker.subscribe(() => {})()).toBe('off');
		expect(breaker.guard(':k')).toBe('1:k');
		breaker.success();
		expect(breaker.isHealthy).toBe(true);
		expect(breaker.stateOf).toBeUndefined();
		expect('guard' in containBreaker({ success() {}, failure() {} })).toBe(false);
	});

	it('finds a method that is added after the first module saw the breaker', () => {
		const custom = { state: 'healthy', success() {}, failure() {} };
		const breaker = containBreaker(custom);
		expect(breaker.subscribe).toBeUndefined();
		custom.subscribe = () => 'off';
		expect(breaker.subscribe(() => {})).toBe('off');
	});

	it('knows a breaker again in a second copy of the package', async () => {
		const own = createCircuitBreaker();
		const custom = { state: 'healthy', success() {}, failure() {} };
		const view = containBreaker(custom);
		vi.resetModules();
		const copy = await import('../../src/shared/breaker-containment.js');
		expect(copy.containBreaker).not.toBe(containBreaker);
		expect(copy.containBreaker(own)).toBe(own);
		expect(copy.containBreaker(custom)).toBe(view);
		expect(copy.containBreaker(view)).toBe(view);
	});
});

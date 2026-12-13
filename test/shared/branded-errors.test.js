import { describe, expect, it } from 'vitest';
import { runInNewContext } from 'node:vm';
import * as adapter from 'svelte-adapter-uws/plugins/cursor';
import * as adapterWebhooks from 'svelte-adapter-uws/plugins/webhooks';
import { WsClosedError, SubscribeDeniedError } from '../../src/redis/cursor.js';
import { WebhookCircuitOpenError } from '../../src/redis/webhook-controls.js';

for (const [name, ErrorType, brand, AdapterType, source] of [
	['closed', WsClosedError, Symbol.for('lantean.error.ws-closed.v1'), adapter.WsClosedError, () => import('../../src/shared/errors.js?identity-copy')],
	['denied', SubscribeDeniedError, Symbol.for('lantean.error.subscribe-denied.v1'), adapter.SubscribeDeniedError, () => import('../../src/shared/errors.js?identity-copy')],
	['circuit', WebhookCircuitOpenError, Symbol.for('lantean.error.webhook-circuit-open.v1'), adapterWebhooks.WebhookCircuitOpenError, () => import('../../src/redis/webhook-controls.js?identity-copy')]
]) describe(`${name} error identity`, () => {
	it('sets a non-enumerable registered brand on a native error', () => {
		const error = new ErrorType('cursor.attach', 'room', 'FORBIDDEN');
		expect(error).toBeInstanceOf(Error);
		expect(error).toBeInstanceOf(ErrorType);
		expect(Object.getOwnPropertyDescriptor(error, brand)).toEqual({ value: true, enumerable: false, writable: false, configurable: false });
	});

	it('recognizes native errors from another realm with the same brand', () => {
		const error = runInNewContext('Object.defineProperty(new Error("closed"), brand, { value: true })', { brand });
		expect(error).toBeInstanceOf(ErrorType);
	});

	// Adapter 0.6.0-next.99 and earlier ship the webhook error without the brand.
	it.skipIf(!Object.hasOwn(AdapterType, Symbol.hasInstance))('recognizes errors across the adapter and extensions in both directions', () => {
		expect(new ErrorType('cursor.attach', 'room', 'FORBIDDEN')).toBeInstanceOf(AdapterType);
		expect(new AdapterType('cursor.attach', 'room', 'FORBIDDEN')).toBeInstanceOf(ErrorType);
	});

	it('recognizes another copy of the package in both directions', async () => {
		const DuplicateType = (await source())[ErrorType.name];
		expect(DuplicateType).not.toBe(ErrorType);
		expect(new ErrorType('cursor.attach', 'room', 'FORBIDDEN')).toBeInstanceOf(DuplicateType);
		expect(new DuplicateType('cursor.attach', 'room', 'FORBIDDEN')).toBeInstanceOf(ErrorType);
	});

	it('refuses branded objects, inherited Error prototypes, and unrelated native errors', () => {
		const prototypeForgery = Object.create(Error.prototype);
		Object.defineProperty(prototypeForgery, brand, { value: true });
		for (const value of [null, {}, new Error('other'), { [brand]: true }, prototypeForgery, { [brand]: true, [Symbol.toStringTag]: 'Error' }]) {
			expect(value instanceof ErrorType).toBe(false);
		}
	});

	it('preserves ordinary instanceof rules for subclasses', () => {
		class Derived extends ErrorType {}
		expect(new Derived('cursor.attach', 'room', 'FORBIDDEN')).toBeInstanceOf(Derived);
		expect(new ErrorType('cursor.attach', 'room', 'FORBIDDEN')).not.toBeInstanceOf(Derived);
	});
});

import { expect, it } from 'vitest';
import { createCircuitBreaker, CircuitBrokenError } from '../../src/shared/breaker.js';
import { loadDocExample } from '../helpers/doc-example.js';

it('the documented wiring keeps the outage of one key to that key', async () => {
	const breaker = createCircuitBreaker({ failureThreshold: 3 });
	let calls = 0;
	const down = new Error('down');
	const loadOrders = async (shop) => {
		calls++;
		if (shop === 'a') throw down;
		return [shop];
	};
	try {
		const { ordersOf } = await loadDocExample('docs/extensions/breaker.md', 'export async function ordersOf', { globals: { breaker, loadOrders } });
		for (let i = 0; i < 3; i++) await expect(ordersOf('a')).rejects.toBe(down);
		await expect(ordersOf('a')).rejects.toThrow(CircuitBrokenError);
		expect([calls, breaker.stateOf('a'), breaker.failuresOf('a')]).toEqual([3, 'broken', 3]);
		expect(await ordersOf('b')).toEqual(['b']);
		expect(() => breaker.guard()).not.toThrow();
		breaker.reset('a');
		expect(breaker.stateOf('a')).toBe('healthy');
	} finally { breaker.destroy(); }
});

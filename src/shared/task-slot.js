import { AsyncLocalStorage } from 'node:async_hooks';
import { admittedBreaker, guardBreaker } from './breaker-admission.js';

// Forwarding stores can rebuild a slot using just acquired, commit and abort.
// Bind ownership to the acquisition instead, including across module copies.
const acquisitions = globalThis[Symbol.for('svti.idempotency.taskAcquisition')] ??= new AsyncLocalStorage();

export function taskAcquisition(key, breaker) {
	const task = acquisitions.getStore();
	if (!task || task.key !== key) return;
	if (breaker && task.breaker === breaker) task.release ??= guardBreaker(breaker);
	return task;
}

export async function acquireTaskSlot(key, client, breaker, acquire) {
	const task = { key, client, breaker };
	try {
		const slot = await acquisitions.run(task, acquire);
		// With one breaker, the insert decides the outcome of an acquired
		// slot. A hit or pending reply is already a complete operation.
		if (task.release && !slot.acquired) admittedBreaker(breaker, task.release)?.success();
		return { slot, lease: task.lease };
	} catch (error) {
		if (task.release && error?.code !== 'PG_CAPACITY_EXCEEDED') {
			admittedBreaker(breaker, task.release)?.failure(error);
		}
		throw error;
	} finally {
		task.release?.();
		// A connection or timer created during acquire can outlive the call.
		task.key = task.client = task.breaker = task.lease = task.release = undefined;
	}
}

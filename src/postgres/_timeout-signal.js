import { setTimer, clearTimer } from '../shared/runtime.js';

/**
 * Run `fn(signal)` with a timeout AbortSignal backed by the injectable runtime
 * timer seam. The timer is unref'd and cleared immediately on settlement so it
 * never holds the event loop open or escapes deterministic simulation time.
 *
 * @template T
 * @param {number} ms
 * @param {(signal: AbortSignal) => Promise<T>} fn
 * @returns {Promise<T>}
 */
export async function withTimeoutSignal(ms, fn) {
	const controller = new AbortController();
	const timer = setTimer(() => {
		controller.abort(new DOMException('The operation was aborted due to timeout', 'TimeoutError'));
	}, ms);
	timer?.unref?.();
	try {
		return await fn(controller.signal);
	} finally {
		clearTimer(timer);
	}
}

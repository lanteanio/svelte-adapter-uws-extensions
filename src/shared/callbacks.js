/**
 * Calls to functions the application supplies.
 *
 * TypeScript accepts an async function for an option typed `=> void`, and Node
 * ends the process when a promise rejects that nobody handles. A callback that
 * posts to a chat service would then stop the server when the request fails.
 *
 * Internal - not a package export.
 *
 * @module svelte-adapter-uws-extensions/shared/callbacks
 */

const ignore = () => {};

/**
 * Handle the rejection of a promise nobody waits for. Any other value is left
 * alone.
 *
 * @param {unknown} value
 * @param {(error: unknown) => void} [report]
 */
export function handleRejection(value, report = ignore) {
	if (typeof (/** @type {any} */ (value))?.then === 'function') Promise.resolve(value).catch(report);
}

/**
 * Tell the application about an event. The callback runs before this returns,
 * and neither its throw nor its rejection goes any further.
 *
 * @param {(...args: any[]) => unknown} callback
 * @param {...unknown} args
 */
export function notify(callback, ...args) {
	try { handleRejection(callback(...args)); } catch { /* the application's own failure */ }
}

/**
 * Wrap a callback whose result is used at once, so it cannot wait for a
 * promise. The caller judges a promise like any other wrong result; its
 * rejection is handled here. Anything but a function is returned as it is.
 *
 * @template T
 * @param {T} callback
 * @returns {T}
 */
export function synchronous(callback) {
	if (typeof callback !== 'function') return callback;
	return /** @type {any} */ (function (...args) {
		const result = callback.apply(this, args);
		if (typeof result === 'object') handleRejection(result);
		return result;
	});
}

/**
 * `synchronous` for a callback that maps one value per message, such as a
 * topic: no argument list and no receiver, which would cost more than most
 * mappers.
 *
 * @param {((value: any) => any) | null | undefined} callback
 * @returns {any}
 */
export function synchronousMapper(callback) {
	if (typeof callback !== 'function') return callback;
	return (/** @type {any} */ value) => {
		const result = callback(value);
		if (typeof result === 'object') handleRejection(result);
		return result;
	};
}

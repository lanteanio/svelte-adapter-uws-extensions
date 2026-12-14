// The release function doubles as a probe token. Keep the token private and
// accept custom breakers that return void or a plain cancellation function.
export const admissionCurrent = Symbol.for('svti.breaker.admissionCurrent');

export function admittedBreaker(b, release, key) {
	return release?.[admissionCurrent]?.(key) === false ? undefined : b;
}

export const noCancellation = () => {};

/**
 * Run work that has to reach the backend whatever the circuit says, such as a
 * delivery or a logout. An admitted call reports its outcome as usual. A
 * refused one is sent all the same and decides nothing, so it can neither
 * close nor re-open a probe that belongs to another caller.
 */
export async function sendRegardless(b, fn, key) {
	if (!b) return fn();
	let release;
	try { release = guardBreaker(b, key); } catch { return fn(); }
	try {
		const result = await fn();
		admittedBreaker(b, release, key)?.success(key);
		return result;
	} catch (err) {
		admittedBreaker(b, release, key)?.failure(err, key);
		throw err;
	}
}

export function guardBreaker(b, key) {
	// Older observers only implement success and failure. They record the
	// outcome but have no admission decision or probe slot to release.
	const guard = b?.guard;
	if (guard === undefined) return noCancellation;
	const release = guard.call(b, key);
	return typeof release === 'function' ? release : noCancellation;
}

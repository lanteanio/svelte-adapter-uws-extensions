// The release function doubles as a probe token. Keep the token private and
// accept custom breakers that return void or a plain cancellation function.
export const admissionCurrent = Symbol.for('svti.breaker.admissionCurrent');

export function admittedBreaker(b, release, key) {
	return release?.[admissionCurrent]?.(key) === false ? undefined : b;
}

export const noCancellation = () => {};

export function guardBreaker(b, key) {
	// Older observers only implement success and failure. They record the
	// outcome but have no admission decision or probe slot to release.
	const guard = b?.guard;
	if (guard === undefined) return noCancellation;
	const release = guard.call(b, key);
	return typeof release === 'function' ? release : noCancellation;
}

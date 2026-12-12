// The release function doubles as a probe token. Keep the token private and
// accept custom breakers that return void or a plain cancellation function.
export const admissionCurrent = Symbol.for('svti.breaker.admissionCurrent');

export function admittedBreaker(b, release, key) {
	return release?.[admissionCurrent]?.(key) === false ? undefined : b;
}

export const noCancellation = () => {};

export function guardBreaker(b, key) {
	if (!b) return noCancellation;
	const release = b.guard(key);
	return typeof release === 'function' ? release : noCancellation;
}

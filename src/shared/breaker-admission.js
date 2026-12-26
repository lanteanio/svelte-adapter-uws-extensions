import { settleVerdict } from './breaker-containment.js';
import { breakerStates } from './breaker-observation.js';

// The release function doubles as a probe token. Keep the token private and
// accept custom breakers that return void or a plain cancellation function.
export const admissionCurrent = Symbol.for('svti.breaker.admissionCurrent');

export function admittedBreaker(b, release, key) {
	return release?.[admissionCurrent]?.(key) === false ? undefined : b;
}

export const noCancellation = () => {};

// A custom guard can discard the underlying breaker's token. Native tokens
// already carry their admission identity and need no per-call adaptation.
export function observeBreaker(b) {
	return b && 'guard' in b && !breakerStates.has(b) ? new Observer(b) : b;
}

class Observer {
	constructor(breaker) { this.breaker = breaker; }
	guard(key) { return guardBreaker(this.breaker, key, observeAdmission); }
	success(key) { this.breaker.success(key); }
	failure(error, key) { this.breaker.failure(error, key); }
}

// Object spread copies a state getter's value. Prefer the live method.
const stateOf = (b, key) => typeof b.stateOf === 'function' ? b.stateOf(key) : b.state;

/**
 * Whether an admitted call holds a probe it cannot hand back, because a custom
 * guard forwarded to a shared breaker and returned nothing. Only a verdict ends
 * such a probe. While the breaker is healthy a call holds none.
 */
export function keepsProbe(b, release, key) {
	return release === noCancellation && b?.guard !== undefined && stateOf(b, key) !== 'healthy';
}

function observeAdmission(b, key, release) {
	const state = () => stateOf(b, key);
	const initial = state();
	if (initial === undefined && typeof b.subscribe !== 'function') return release;

	// Two successive probes look identical to a state read. Watch transitions
	// until the operation settles or its probing window ends.
	let changed = false;
	let unsubscribe;
	function stop() {
		const off = unsubscribe;
		unsubscribe = undefined;
		off?.();
	}
	if (initial !== 'healthy' && typeof b.subscribe === 'function') {
		unsubscribe = b.subscribe((_from, _to, partition) => {
			if ((partition ?? '') !== (key ?? '')) return;
			changed = true;
			stop();
		});
	}
	const token = () => { stop(); release(); };
	token[admissionCurrent] = () => {
		stop();
		return !changed && state() === initial;
	};
	return token;
}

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

/**
 * Run a try that nobody waits for and that says little about the calls of the
 * app. It only closes the circuit, if it was the probe, and never opens it.
 */
export async function tryBehind(b, fn) {
	if (!b) return fn();
	const release = guardBreaker(b);
	const probe = stateOf(b) !== 'healthy';
	try {
		const result = await fn();
		if (probe) admittedBreaker(b, release)?.success();
		else release();
		return result;
	} catch (error) {
		if (keepsProbe(b, release)) admittedBreaker(b, release)?.failure(error);
		else release();
		throw error;
	}
}

export function guardBreaker(b, key, observe) {
	// Older observers only implement success and failure. They record the
	// outcome but have no admission decision or probe slot to release.
	const guard = b?.guard;
	if (guard === undefined) return noCancellation;
	const result = guard.call(b, key);
	const release = typeof result === 'function' ? result : noCancellation;
	if (release === noCancellation && result !== undefined) settleVerdict(b, result);
	if (!observe) return release;
	try {
		if (release[admissionCurrent]) return release;
		return observe(b, key, release);
	} catch (error) {
		release();
		throw error;
	}
}

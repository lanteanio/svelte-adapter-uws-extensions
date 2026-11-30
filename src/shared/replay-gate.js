import { OBSERVER_LANE } from './ws-subscriptions.js';

/**
 * Wire-level subscribe gate for replay() calls. The `resume` frame
 * iterates client-supplied `lastSeenSeqs` and calls replay() per topic;
 * without this check, anyone who can guess a topic name reads its replay
 * buffer regardless of subscribe auth.
 *
 * Fails CLOSED when the platform cannot authorize: the adapter peer floor
 * has provided `checkSubscribe` for many releases, so an absent check
 * means a custom platform. Degrade availability, never authorization.
 *
 * Delivering the denial is best-effort and never fatal. The platform that
 * lacks `checkSubscribe` is by construction the non-standard one, so it is
 * also the one most likely to lack `send`; and a resume covers many topics
 * through one `Promise.all`, where a throw here would take every other
 * topic's gap-fill down with it rather than denying one.
 *
 * Both gates below return `true` if the caller should continue (no denial),
 * and `false` after attempting a `denied` event on `__replay:{topic}`; the
 * caller should then return without reading the buffer.
 */
/**
 * Trust token for the resume path.
 *
 * The resume hook authorizes every topic itself before gap-filling, so the
 * store must not run the app's subscribe hook a second time per topic. But
 * `replay()` is a PUBLIC method: a boolean "already authorized" argument on
 * its signature is an authorization bypass that any caller can set. This
 * symbol is not reachable through the package export map, so only the
 * in-tree resume hook can present it.
 */
export const RESUME_PREAUTHORIZED = Symbol('svti.replay.resume-preauthorized');

/**
 * The gate of a direct `replay()` call: the observer lane
 * (`{ requireGrant: true }`), as `presence.sync` and `cursor.snapshot` ask it.
 * A direct call answers a client-named `replay` frame, so the question is "may
 * this connection read the history of a topic it holds?". Without the flag, a
 * deployment that arms wire-subscribe authorization and grants topics
 * server-side has no app hook for the plain check to consult, so the plain
 * check allows every topic name and a `replay` frame naming any topic would
 * read its whole buffer. With the gate off, or armed in legacy mode with an app
 * `subscribe` hook, the flag requires no grant and the app hook's verdict
 * stands. The flag also holds the topic name to the wire alphabet, as on any
 * other client-named lane.
 *
 * @param {any} ws
 * @param {string} topic
 * @param {any} platform
 * @param {string | number | undefined} reqId
 * @returns {Promise<boolean>}
 */
export function checkReplayAccess(ws, topic, platform, reqId) {
	return checkAccess(ws, topic, platform, reqId, OBSERVER_LANE);
}

/**
 * The gate of the built-in resume hook: the plain check, without the observer
 * lane. The adapter calls the hook only after gating each topic itself. A
 * recover-on-subscribe is gated before and after the hook runs, and under the
 * armed grant gate a `resume` frame reaches the hook with its ungranted topics
 * already dropped. The observer lane here would deny what the adapter
 * deliberately admits: a plugin-owned topic (`__group:`, or any registered
 * prefix) recovered on subscribe is not yet a confirmed grant while the
 * plugin's own hook is still settling, so its gap-fill would be refused and
 * the missed window lost.
 *
 * @param {any} ws
 * @param {string} topic
 * @param {any} platform
 * @param {string | number | undefined} reqId
 * @returns {Promise<boolean>}
 */
export function checkResumeAccess(ws, topic, platform, reqId) {
	return checkAccess(ws, topic, platform, reqId, undefined);
}

/**
 * @param {any} ws
 * @param {string} topic
 * @param {any} platform
 * @param {string | number | undefined} reqId
 * @param {{ requireGrant: true } | undefined} lane
 * @returns {Promise<boolean>}
 */
async function checkAccess(ws, topic, platform, reqId, lane) {
	if (!platform || typeof platform.checkSubscribe !== 'function') {
		sendDenial(ws, topic, platform, 'FORBIDDEN', reqId);
		return false;
	}
	let denial;
	try {
		denial = lane === undefined
			? await platform.checkSubscribe(ws, topic)
			: await platform.checkSubscribe(ws, topic, lane);
	} catch {
		// An authorizer that throws has not said yes.
		sendDenial(ws, topic, platform, 'FORBIDDEN', reqId);
		return false;
	}
	// `false` is a denial in the adapter's subscribe-hook vocabulary, and a
	// falsy check would read it as allow.
	if (denial === false) {
		sendDenial(ws, topic, platform, 'FORBIDDEN', reqId);
		return false;
	}
	if (!denial) return true;
	sendDenial(ws, topic, platform, denial, reqId);
	return false;
}

/**
 * @param {any} ws
 * @param {string} topic
 * @param {any} platform
 * @param {string} code
 * @param {string | number | undefined} reqId
 */
function sendDenial(ws, topic, platform, code, reqId) {
	try {
		platform?.send?.(ws, '__replay:' + topic, 'denied', { code, reqId: reqId ?? undefined });
	} catch {
		// Socket closed, or a platform without send: the denial itself is
		// what matters and it has already been decided.
	}
}

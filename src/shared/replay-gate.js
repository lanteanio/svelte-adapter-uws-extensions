import { adapter, adapterInstalled, adapterModule } from './adapter.js';

// Realtime re-exports the active adapter's admission helper. Its server
// entry uses Vite aliases for ws and Bunserve. An external Node module
// cannot see those aliases, so use the selected provider directly there.
// Standalone stores also work without installing Realtime.
async function replayAdmission() {
	if (adapter === 'svelte-adapter-uws' && adapterInstalled) {
		let server;
		try {
			server = import.meta.resolve('svelte-realtime/server');
		} catch (error) {
			if (error.code !== 'ERR_MODULE_NOT_FOUND') throw error;
		}
		if (server) {
			const realtime = await import(/* @vite-ignore */ server);
			if (typeof realtime.authorizeReplay === 'function') return realtime.authorizeReplay;
		}
	}
	const provider = await adapterModule('plugins/replay', () => import('svelte-adapter-uws/plugins/replay'));
	if (typeof provider.authorizeReplay !== 'function') {
		throw new TypeError('Replay requires confirmed membership support in ' + adapter + '/plugins/replay.');
	}
	return provider.authorizeReplay;
}

const authorizeReplay = await replayAdmission();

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
 * Hold the adapter's admission slot until storage reads and terminal delivery
 * have finished. The adapter supplies the bounded request id and the `send`
 * every frame of the read goes through: it returns false, and the read stops,
 * once the connection has lost the topic since admission. Resume calls have
 * already passed the separate recovery policy in createResumeHook and send
 * straight through the platform.
 * @template T
 * @param {any} ws
 * @param {string} topic
 * @param {any} platform
 * @param {string | number | undefined} reqId
 * @param {unknown} preAuthorized
 * @param {(reqId: string | number | undefined, send: (event: string, data?: unknown) => boolean) => Promise<T>} read
 * @returns {Promise<T | undefined>}
 */
export async function serveReplay(ws, topic, platform, reqId, preAuthorized, read) {
	if (preAuthorized === RESUME_PREAUTHORIZED) {
		const replayTopic = '__replay:' + topic;
		return read(reqId, (event, data) => {
			platform.send(ws, replayTopic, event, data);
			return true;
		});
	}
	/** @type {T | undefined} */
	let result;
	await authorizeReplay(ws, topic, platform, reqId, async (safeReqId, send) => {
		result = await read(safeReqId, send);
	});
	return result;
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
export async function checkResumeAccess(ws, topic, platform, reqId) {
	if (!platform || typeof platform.checkSubscribe !== 'function') {
		sendDenial(ws, topic, platform, 'FORBIDDEN', reqId);
		return false;
	}
	let denial;
	try {
		denial = await platform.checkSubscribe(ws, topic);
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

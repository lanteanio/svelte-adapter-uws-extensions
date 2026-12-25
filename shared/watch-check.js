/**
 * Asks the application's subscribe hook whether a connection may watch a
 * topic: who is in the room, or where its cursors are.
 *
 * @module svelte-adapter-uws-extensions/shared/watch-check
 */

import { AsyncLocalStorage } from 'node:async_hooks';

/**
 * Set while the hook answers. The scope is the hook's own call chain, so a
 * real subscribe for the same socket and topic still counts while an answer
 * is pending. One scope for all trackers: whoever asks, a hook that joins
 * presence or attaches cursors on its way to the answer does neither.
 * @type {AsyncLocalStorage<{ ws: any, topic: string }>}
 */
const watchCheck = new AsyncLocalStorage();

/** Whether the application is being asked right now if `ws` may watch `topic`. */
export function inWatchCheck(ws, topic) {
	const check = watchCheck.getStore();
	return check !== undefined && check.ws === ws && check.topic === topic;
}

/**
 * Ask the application's rule for `topic`. Resolves to null or to the denial.
 * A platform that cannot answer and a check that throws are denials.
 * @returns {Promise<string | null>}
 */
export async function checkWatch(ws, topic, platform) {
	if (!platform || typeof platform.checkSubscribe !== 'function') return 'FORBIDDEN';
	try {
		const denial = await watchCheck.run({ ws, topic }, () => platform.checkSubscribe(ws, topic));
		return denial === false ? 'FORBIDDEN' : denial || null;
	} catch {
		return 'FORBIDDEN';
	}
}

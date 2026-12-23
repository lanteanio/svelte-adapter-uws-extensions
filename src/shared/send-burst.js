// Private member of the adapter's platform, `(ws, send)`: runs `send`, which
// writes several frames to `ws` in one go, so that they share a socket write.
// An adapter without it gets the frames one by one.
export const SEND_BURST = Symbol.for('adapter-uws.platform.send-burst');

/**
 * Send what a replay read brought: the truncation notice, the missed messages
 * and the end marker. Nothing here may wait, a burst ends when this returns.
 * `send` answers false once the connection has lost the topic, and the rest
 * then stays with the store.
 *
 * @param {any} platform
 * @param {any} ws
 * @param {(event: string, data?: unknown) => boolean} send
 * @param {string | number | null | undefined} reqId
 * @param {ReadonlyArray<{ seq: number, event: string, data: unknown }>} missed
 * @param {boolean} truncated
 * @returns {number} messages sent, below `missed.length` when the replay was cut off
 */
export function sendReplay(platform, ws, send, reqId, missed, truncated) {
	let sent = 0;
	function frames() {
		if (truncated && !send('truncated', null)) { sent = -1; return; }
		while (sent < missed.length) {
			const { seq, event, data } = missed[sent];
			if (!send('msg', { ...(reqId == null ? {} : { reqId }), seq, event, data })) return;
			sent++;
		}
		send('end', { reqId: reqId ?? undefined, ...(truncated ? { truncated: true } : {}) });
	}
	if ((truncated || missed.length > 0) && typeof platform[SEND_BURST] === 'function') platform[SEND_BURST](ws, frames);
	else frames();
	return sent;
}

/**
 * Closing a connection that was given up, so that nothing it sent can still
 * arrive.
 *
 * end() and destroy() close a TCP connection in the orderly way: the operating
 * system keeps what the server has not acknowledged and goes on sending it for
 * minutes. When packets were lost, a write the caller was told had failed is
 * then executed after a newer one that a new connection confirmed. A TCP reset
 * throws those bytes away instead.
 *
 * @module svelte-adapter-uws-extensions/shared/socket-reset
 */

/**
 * Reset `stream` if it can be, and leave it open if not: the caller closes it
 * afterwards the way it always did.
 *
 * After end() the reset fails, and no 'close' follows for the driver to act
 * on. Before the connection stands there is nothing to throw away.
 *
 * @param {any} stream
 * @param {any} [tcp] - the TCP socket below a TLS one, which Node cannot reset
 */
export function resetSocket(stream, tcp = stream) {
	if (!stream || stream.destroyed || stream.connecting || stream.writableEnded) return;
	try {
		tcp.resetAndDestroy();
	} catch {
		// A Unix socket, or a TLS socket opened elsewhere.
		return;
	}
	stream.destroy();
}

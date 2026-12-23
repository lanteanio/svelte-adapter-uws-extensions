import { createServer, connect } from 'node:net';

// PostgreSQL ReadyForQuery ('Z'), length 5, idle ('I'). Only then is the
// autocommit statement visible to the independent reader.
const pgIdle = Buffer.from([0x5a, 0, 0, 0, 5, 0x49]);

/**
 * A TCP proxy in front of one server of a backend, to take that server away
 * from a client without touching it for the other suites.
 *
 * @param {{ host: string, port: number, postgres?: boolean }} target
 * @param {number} [listenPort]
 */
export async function outageProxy(target, listenPort = 0) {
	const sockets = new Set();
	let marker = null;
	let disconnect = null;
	let offline = false;
	let swallowing = false;
	let hold = null;
	const paused = new Set();
	let seen = 0;
	let takeReply;
	let holdNext = false;
	let delayFin = false;
	const server = createServer(inbound => {
		if (offline) return inbound.destroy();
		if (holdNext) {
			sockets.add(inbound);
			inbound.on('error', () => {});
			inbound.on('close', () => sockets.delete(inbound));
			return;
		}
		const outbound = connect(target.port, target.host);
		let silent = false;
		let dropReply = false;
		let tail = Buffer.alloc(0);
		for (const socket of [inbound, outbound]) {
			sockets.add(socket);
			socket.on('error', () => {});
			socket.on('close', () => {
				sockets.delete(socket);
				if (socket === outbound && delayFin) return;
				inbound.destroy();
				outbound.destroy();
			});
		}
		inbound.on('data', chunk => {
			if (swallowing) return;
			if (disconnect !== null && chunk.includes(disconnect)) {
				seen++;
				silent = true;
				inbound.end();
				return;
			}
			if (hold !== null && chunk.includes(hold)) {
				paused.add(outbound);
				outbound.pause();
			}
			if (!silent && marker !== null && chunk.includes(marker) && (!takeReply || takeReply())) {
				seen++;
				silent = true;
				if (takeReply) {
					marker = null;
					dropReply = true;
				} else if (!target.postgres) setTimeout(() => inbound.destroy(), 150);
			}
			if (!outbound.destroyed) outbound.write(chunk);
		});
		outbound.on('data', chunk => {
			if (!silent) inbound.write(chunk);
			else if (dropReply) inbound.destroy();
			else if (target.postgres) {
				// Notices can arrive before commit and the final reply can span reads.
				tail = Buffer.concat([tail, chunk]).subarray(-pgIdle.length);
				if (tail.equals(pgIdle)) inbound.destroy();
			}
		});
	});
	await new Promise(resolve => server.listen(listenPort, '127.0.0.1', resolve));
	const { port } = server.address();
	return {
		host: '127.0.0.1',
		port,
		/** Drop the connection on a matching request, or stop dropping on null. */
		disconnectOn(text) { disconnect = text; },
		/** Requests dropped or forwarded without passing the answer back. */
		get lost() { return seen; },
		get paused() { return paused.size; },
		/** Hold replies in TCP order until resume(), including later replies on the same connection. */
		pauseRepliesTo(text) { hold = text; },
		resume() {
			hold = null;
			for (const socket of paused) socket.resume();
			paused.clear();
		},
		/** Forward a request containing `text`, then drop its connection instead of answering. */
		loseRepliesTo(text) { marker = text; takeReply = undefined; },
		/** Drop every connection and refuse new ones until `restore()`. */
		cut() {
			offline = true;
			for (const socket of sockets) socket.destroy();
		},
		/** Take every request in and pass none on, until `restore()`. */
		swallow() { swallowing = true; },
		restore() { offline = swallowing = false; marker = null; },
		/** Drop the first matching Redis reply and let subsequent requests through. */
		loseOneReply(text, take = () => true) { marker = text; takeReply = take; },
		holdNewConnections() { holdNext = true; },
		delayFin() { delayFin = true; },
		/** Refuse every connection from now on. */
		async down() {
			if (!server.listening) return;
			const closed = new Promise(resolve => server.close(resolve));
			for (const socket of sockets) socket.destroy();
			await closed;
		}
	};
}

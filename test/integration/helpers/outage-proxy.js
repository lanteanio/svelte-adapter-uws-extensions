import { createServer, connect } from 'node:net';

// PostgreSQL ReadyForQuery ('Z'), length 5, idle ('I'). Only then is the
// autocommit statement visible to the independent reader.
const pgIdle = Buffer.from([0x5a, 0, 0, 0, 5, 0x49]);

/**
 * A TCP proxy in front of one server of a backend, to take that server away
 * from a client without touching it for the other suites.
 *
 * @param {{ host: string, port: number, postgres?: boolean }} target
 */
export async function outageProxy(target) {
	const sockets = new Set();
	let marker = null;
	let seen = 0;
	const server = createServer(inbound => {
		const outbound = connect(target.port, target.host);
		let silent = false;
		let tail = Buffer.alloc(0);
		for (const socket of [inbound, outbound]) {
			sockets.add(socket);
			socket.on('error', () => {});
			socket.on('close', () => { sockets.delete(socket); inbound.destroy(); outbound.destroy(); });
		}
		inbound.on('data', chunk => {
			if (!silent && marker !== null && chunk.includes(marker)) {
				seen++;
				silent = true;
				if (!target.postgres) setTimeout(() => inbound.destroy(), 150);
			}
			outbound.write(chunk);
		});
		outbound.on('data', chunk => {
			if (!silent) inbound.write(chunk);
			else if (target.postgres) {
				// Notices can arrive before commit and the final reply can span reads.
				tail = Buffer.concat([tail, chunk]).subarray(-pgIdle.length);
				if (tail.equals(pgIdle)) inbound.destroy();
			}
		});
	});
	await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
	const { port } = server.address();
	return {
		host: '127.0.0.1',
		port,
		/** Requests forwarded without passing the answer back. */
		get lost() { return seen; },
		/** Forward a request containing `text`, then drop its connection instead of answering. */
		loseRepliesTo(text) { marker = text; },
		/** Refuse every connection from now on. */
		async down() {
			if (!server.listening) return;
			const closed = new Promise(resolve => server.close(resolve));
			for (const socket of sockets) socket.destroy();
			await closed;
		}
	};
}

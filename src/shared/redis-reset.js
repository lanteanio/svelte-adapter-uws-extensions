/**
 * Resets Redis connections that were given up (see socket-reset.js).
 *
 * Node cannot reset a TLS socket, only the TCP socket below it, which ioredis
 * does not keep. tlsConnector() opens both and remembers which belong together.
 *
 * @module svelte-adapter-uws-extensions/shared/redis-reset
 */
import { createConnection } from 'node:net';
import { connect as connectTls, createSecureContext } from 'node:tls';
import Redis from 'ioredis';
import { resetSocket as reset } from './socket-reset.js';

/** @type {WeakMap<object, import('node:net').Socket>} TLS socket -> the TCP socket it runs on */
const tcpSockets = new WeakMap();

/** Whether ioredis closed a socket for returning nothing within `socketTimeout`. */
export function isSocketDeadline(error) {
	return error?.message?.startsWith('Socket timeout. Expecting data,') === true;
}

/**
 * Reset the socket of a connection, or leave it open for the caller to close.
 *
 * @param {any} stream
 */
export function resetSocket(stream) {
	reset(stream, tcpSockets.get(stream));
}

const watched = new WeakSet();

/**
 * Make the socket deadline of ioredis reset the connection. It closes with
 * `stream.destroy(error)`, and resetAndDestroy() takes no error but calls
 * destroy() itself, so the error is handed on there.
 *
 * @param {any} conn
 */
export function resetOnSocketDeadline(conn) {
	if (watched.has(conn)) return;
	watched.add(conn);
	conn.on('connect', () => {
		const stream = conn.stream;
		const destroy = stream?.destroy;
		if (typeof destroy !== 'function') return;
		let deadline;
		stream.destroy = function (error) {
			if (!deadline && isSocketDeadline(error)) {
				deadline = error;
				resetSocket(this);
			}
			return destroy.call(this, error ?? deadline);
		};
	});
}

/**
 * The ioredis `Connector` for a connection with these options: one that can
 * reset TLS, or undefined where ioredis opens the connection itself. An
 * application's own stays.
 *
 * @param {any} options
 * @param {string} [url]
 */
export function tlsConnector(options, url = '') {
	if (options.Connector) return options.Connector;
	if (!options.tls && !/^rediss:|[?&]tls=/i.test(url)) return undefined;
	// A socket the application brings along is connected by the application.
	if (options.tls?.socket || (options.sentinels && !options.enableTLSForSentinelMode)) return undefined;
	return TlsConnector;
}

/**
 * Opens what ioredis would open, TLS in two steps. ioredis hands the class on
 * to every duplicate, whatever that overrides, so it also covers a connection
 * without TLS.
 */
function TlsConnector(options) {
	const { sentinels } = options;
	const secure = options.tls && (!sentinels || options.enableTLSForSentinelMode);
	if (sentinels && (!secure || options.tls.socket)) return new Redis.SentinelConnector(options);

	const connector = sentinels
		? new Redis.SentinelConnector(Object.create(options, { enableTLSForSentinelMode: { value: false } }))
		: new Redis.AbstractConnector(options.disconnectTimeout);
	const { connect, disconnect, resolve, initFailoverDetector } = connector;
	let address;
	let opening = false;

	/** Whether `stream` got as far as `event` before it closed. */
	function opened(stream, event) {
		connector.stream = stream;
		return new Promise((settle) => {
			const { connectTimeout } = options;
			function expired() {
				connector.firstError = Object.assign(new Error('connect ETIMEDOUT'), {
					errorno: 'ETIMEDOUT', code: 'ETIMEDOUT', syscall: 'connect'
				});
				stream.destroy();
			}
			stream.on('error', (error) => { connector.firstError = error; });
			stream.once('close', () => settle(false));
			if (connectTimeout) stream.setTimeout(connectTimeout, expired); // determinism-allow: the socket's own idle timeout, as ioredis uses it
			stream.once(event, () => {
				stream.setTimeout(0, expired); // determinism-allow: clears the idle timeout
				settle(true);
			});
		});
	}

	async function openTcp(emit) {
		if (sentinels) {
			connector.emitter ??= { emit };
			return connect.call(connector, emit);
		}
		address = { path: options.path, host: options.host, port: options.port, family: options.family, ...options.tls };
		// A duplicate can bring a socket of the application, as for a tunnel.
		return address.socket ? undefined : createConnection(address);
	}

	// ioredis ends a client for good when this rejects. It reconnects after a
	// closed socket and reports `firstError`.
	connector.connect = async function (emit) {
		connector.connecting = true;
		connector.firstError = undefined;
		opening = true;
		try {
			// Unusable certificates fail before there is a connection to retry.
			const secureContext = secure && (options.tls.secureContext ?? createSecureContext({ ...options.tls }));
			const tcp = await openTcp(emit);
			// Closed in the turn it was opened, before disconnect() saw the socket.
			if (!connector.connecting) {
				tcp?.destroy();
				throw new Error('Connection is closed.');
			}
			// TLS on a socket that still tries the addresses of a name crashes
			// Node when the first one refuses.
			if (tcp && (!await opened(tcp, 'connect') || !secure || tcp.destroyed)) return tcp;
			let stream;
			try { stream = connectTls({ ...address, secureContext, ...(tcp && { socket: tcp }) }); }
			catch (error) {
				tcp?.destroy();
				throw error;
			}
			if (tcp) tcpSockets.set(stream, tcp);
			if (await opened(stream, 'secureConnect') && sentinels) connector.initFailoverDetector();
			return stream;
		} finally { opening = false; }
	};

	connector.disconnect = function () {
		if (opening) connector.stream?.destroy();
		disconnect.call(connector);
	};

	if (sentinels) {
		connector.resolve = async function (endpoint) {
			const node = await resolve.call(connector, endpoint);
			address = node && { ...node, ...options.tls };
			return address;
		};
		// The Sentinel connector asks for it once the TCP connection stands.
		connector.initFailoverDetector = function () {
			if (tcpSockets.has(connector.stream)) return initFailoverDetector.call(connector);
		};
	}
	return connector;
}

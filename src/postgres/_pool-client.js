import pg from 'pg';
import { resetSocket } from '../shared/socket-reset.js';

// A reset that gets lost leaves its session open on the server until TCP
// keepalive notices, after two hours by default. Connection slots and advisory
// locks stay taken that long. Shorter settings of the server or role stay.
// Windows reports -1 for a default it cannot read, and 0 is a setting the
// server's system does not have.
const KEEPALIVE = `SELECT set_config(name, wanted::text, false)
FROM (VALUES ('tcp_keepalives_idle', 60), ('tcp_keepalives_interval', 10), ('tcp_keepalives_count', 3)) AS setting(name, wanted)
WHERE current_setting(name)::integer NOT BETWEEN 0 AND wanted`;

// A Unix socket has no keepalive, and Amazon RDS Proxy stops sharing the
// database connection of a session that changes a setting.
const NO_KEEPALIVE = /^\/|\.proxy-[^.]+\.[^.]+\.rds\.amazonaws\.com/i;

/** What pg rejects a statement with that got no answer within query_timeout. */
function isReadTimeout(error) {
	return error?.message === 'Query read timeout' || error?.cause?.message === 'Query read timeout';
}

const ignore = () => {};

/**
 * The class for the connections of a pool this package creates. One whose
 * statement ran into `query_timeout` is reset, because PostgreSQL could still
 * receive and commit that statement after a newer one.
 *
 * It relies only on what every pg 8 has: the pool connects with a callback,
 * assigns `release` for each checkout and closes a connection that comes back
 * with an error. The native driver has no socket to reset and stays as it is.
 *
 * @param {boolean} keepalive - whether new connections get keepalive settings
 */
export function createPoolClient(keepalive) {
	// Libraries such as drizzle-orm take a class with "Pool" in its name for a pool.
	return class Client extends pg.Client {
		// pg replaces the stream with a TLS one, which cannot be reset.
		#tcp = this.connection?.stream;

		constructor(config) {
			super(config);
			let transaction;
			let returned;
			this.connection?.on('readyForQuery', ({ status }) => { transaction = status; });
			// The connection's own property, as the pool makes it: a wrapper
			// that spreads a checkout takes it along.
			Object.defineProperty(this, 'release', {
				configurable: true,
				enumerable: true,
				get: () => returned,
				set: (release) => {
					returned = (error) => {
						// In a transaction nothing is committed without a COMMIT,
						// and a lost reset would leave its row locks behind.
						if (transaction === 'I' && isReadTimeout(error)) resetSocket(this.connection.stream, this.#tcp);
						return release(error);
					};
				}
			});
		}

		// The pool's time limit for connecting runs until `callback` is called.
		connect(callback) {
			const own = /tcp[-_]keepalives/i.test(this.connectionParameters?.options);
			if (!keepalive || !callback || !this.#tcp || own || NO_KEEPALIVE.test(this.host)) return super.connect(callback);
			super.connect((error) => {
				if (error) callback(error);
				else this.#keepAlive(callback);
			});
		}

		#keepAlive(callback) {
			const { connection } = this;
			let failure;
			let ended = false;
			const finish = (error) => {
				connection.removeListener('readyForQuery', ready);
				connection.removeListener('end', lost);
				// Closed first, so that it reports nothing more to the pool.
				if (error) return this.end(() => callback(error));
				this.removeListener('error', ignore);
				callback();
			};
			const ready = () => finish();
			const lost = () => {
				ended = true;
				if (failure) finish(failure);
			};
			// The pool listens only once it has the connection.
			this.on('error', ignore);
			connection.once('readyForQuery', ready);
			connection.once('end', lost);
			// A server that refuses the settings, such as a proxy, is ready for
			// the next statement afterwards. One that ends the session is not.
			this.query(KEEPALIVE, (error) => {
				failure = error;
				if (error && (ended || typeof error.severity !== 'string')) finish(error);
			});
		}
	};
}

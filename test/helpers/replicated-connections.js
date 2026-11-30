/**
 * Stand in for the WAIT replies of the connections a replicated replay store
 * opens with `client.duplicate()`. Every connection duplicated after this
 * call answers WAIT through the returned stub: `impl(n, t)` when set, else a
 * rejection with `error` when set, else `acks` (default: the requested
 * count). `calls` records each WAIT, `pipelines` the command names of each
 * pipeline in send order, and `connections` each duplicate with the
 * overrides it was opened with.
 *
 * @param {{ duplicate: (overrides?: any) => any }} client - a mock Redis client
 */
export function stubReplicatedConnections(client) {
	const stub = {
		/** @type {number | undefined} */
		acks: undefined,
		/** @type {Error | undefined} */
		error: undefined,
		/** @type {((n: number, t: number) => Promise<number>) | null} */
		impl: null,
		/** @type {Array<[number, number]>} */
		calls: [],
		/** @type {string[][]} */
		pipelines: [],
		/** @type {Array<{ conn: any, overrides: any }>} */
		connections: []
	};
	const duplicate = client.duplicate.bind(client);
	client.duplicate = (overrides) => {
		const conn = duplicate(overrides);
		stub.connections.push({ conn, overrides });
		conn.wait = (n, t) => {
			stub.calls.push([Number(n), Number(t)]);
			if (stub.impl) return stub.impl(Number(n), Number(t));
			if (stub.error) return Promise.reject(stub.error);
			return Promise.resolve(stub.acks ?? Number(n));
		};
		const pipeline = conn.pipeline.bind(conn);
		conn.pipeline = () => {
			const names = [];
			stub.pipelines.push(names);
			const inner = pipeline();
			const outer = new Proxy({}, {
				get(_, prop) {
					if (prop === 'exec') return () => inner.exec();
					return (...args) => {
						names.push(String(prop));
						inner[prop](...args);
						return outer;
					};
				}
			});
			return outer;
		};
		return conn;
	};
	return stub;
}

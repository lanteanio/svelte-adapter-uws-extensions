# Graceful shutdown

[All capabilities](../../README.md#what-is-in-the-box) | [Public imports](../public-entries.md)

Stop accepting new work, close sockets while their hooks can still reach the stores, and wait for in-flight work to finish. Stop each extension before the services it uses. Close the clients last so a heartbeat or a lease release can still reach its backend.

Redis clients and Postgres clients with an owned pool listen for `sveltekit:shutdown` by default. For manual shutdown, create both clients with `autoShutdown: false` and await your shutdown routine before exiting. For example, a service with presence and a connection registry can shut down like this:

<!-- doc-code: ambient names="pg,presence,redis,registry" -->
```js
presence.destroy();
await registry.destroy();
await redis.quit();
await pg.end();
```

Use the calls for the components you created. Each `await` below marks a Promise. The other calls return `void`.

| Component | Shutdown call |
|---|---|
| Redis revocation registry, connection registry, topic broadcast | `await instance.destroy()` |
| Redis presence, cursor, group, CRDT cluster, smooth cluster | `instance.destroy()` |
| Redis publish-rate aggregator and Postgres notification bridge | `await instance.deactivate()` |
| Redis pub/sub bus and sharded bus | none, `redis.quit()` stops them |
| Postgres task runner, job queue and idempotency store | `instance.destroy()` |
| Redis and Postgres alarm stores | `await store.destroy()` |
| Redis and Postgres replay, dead-letter and forget-job stores | `store.destroy()` |
| Redis aggregate generation store | `store.destroy()` |
| Redis leader | none, [`redis.quit()` releases its lease](../extensions/leader.md#shutdown-and-takeover) |
| Cluster clock and clock-skew sampler | `await instance.stop()` |
| Shared circuit breaker, after its last user stops; a pub/sub bus may stop only in `redis.quit()` | `breaker.destroy()` |
| Clients | `await redis.quit()` and `await pg.end()` |

`redis.quit()` finishes four things before it closes the connections:

- It stops the pub/sub buses of the client. Each first [sends the relays it still holds](../relay-metrics.md), which takes up to 2.5 seconds when Redis does not answer. From then on this server hears nothing from the others. To stop a bus earlier, call `await bus.deactivate()`.
- It releases the lease of a running leader.
- It saves what open connections changed in their [session](../extensions/session.md#lifecycle-wiring-create--withhooks--of), for stores with `withHooks`. The adapter closes the sockets at shutdown and does not wait for their close hooks, so `quit()` does. A session that was deleted or erased meanwhile stays deleted.
- It waits for the commands already sent.

All of it takes five seconds at most. What is not finished by then is cut off, for example because Redis stopped answering or because a blocking command of your own is still running. When Redis cannot be reached it does not wait: the lease expires and the session changes are lost. A blocking command also holds up the others on its connection, so run it on a `redis.duplicate()`.

Other writes of your own close hooks are not waited for. Neither is anything on a connection you opened without `createRedisClient` or `createRedisClusterClient`: `await bus.deactivate()`, stop the leader and await the close hooks before you close it. The adapter allows 30 seconds for the whole shutdown by default (`SHUTDOWN_TIMEOUT`).

A task runner's `destroy()` returns at once. `await pg.end()` then waits up to five seconds while the runner [returns claims that never started](../task-workers.md), so the next process can take them. It does not wait for a handler that is still running on the main thread. `pg.end()` also destroys the remaining task runners of a client that owns its pool.

If you supplied a Postgres pool, its owner must also call `await pool.end()` after the last user disconnects. Await `pg.end()` first: it leaves the pool open, but waits for the claims of destroyed task runners. Close any standalone sessions you own before the pool.

Avoid `clear()` during shutdown. It can erase data for other instances. Similarly, `await group.close(platform)` dissolves the group for everyone. Use `group.destroy()` to stop only this instance's subscriber.

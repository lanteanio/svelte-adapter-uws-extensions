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
| Redis pub/sub bus and sharded bus | `await bus.deactivate()` |
| Postgres task runner, job queue and idempotency store | `instance.destroy()` |
| Redis and Postgres alarm stores | `await store.destroy()` |
| Redis and Postgres replay, dead-letter and forget-job stores | `store.destroy()` |
| Redis aggregate generation store | `store.destroy()` |
| Redis leader, cluster clock and clock-skew sampler | `await instance.stop()` |
| Shared circuit breaker, after its last user stops | `breaker.destroy()` |
| Clients | `await redis.quit()` and `await pg.end()` |

If you supplied a Postgres pool, its owner must also call `await pool.end()` after the last user disconnects. Close any standalone sessions you own first.

Avoid `clear()` during shutdown. It can erase data for other instances. Similarly, `await group.close(platform)` dissolves the group for everyone. Use `group.destroy()` to stop only this instance's subscriber.

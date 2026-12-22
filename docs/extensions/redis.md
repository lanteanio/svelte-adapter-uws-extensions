# Redis client

[All capabilities](../../README.md#what-is-in-the-box) | [Public imports](../public-entries.md)

Factory that wraps [ioredis](https://github.com/redis/ioredis) with lifecycle management. All Redis extensions accept this client.

<!-- doc-code: no-run reason="external-service: Redis connection configured by the application" -->
```js
// src/lib/server/redis.js
import { createRedisClient } from 'svelte-adapter-uws-extensions/redis';

export const redis = createRedisClient({
  url: 'redis://localhost:6379',
  keyPrefix: 'myapp:'   // optional, prefixes keys built by redis.key()
});
```

### Options

| Option | Default | Description |
|---|---|---|
| `url` | `'redis://localhost:6379'` | Redis connection URL |
| `keyPrefix` | `''` | Prefix for extension keys and calls to `redis.key(k)`. |
| `autoShutdown` | `true` | Disconnect on `sveltekit:shutdown` |
| `options` | One retry; 5s deadlines | Override the [bounded Redis outage policy](../redis-outages.md). By default a sent command whose reply is lost on connection reset rejects with a typed connection error instead of being replayed. |

### API

| Method | Description |
|---|---|
| `redis.redis` | The underlying ioredis instance |
| `redis.key(k)` | Returns `keyPrefix + k` |
| `redis.duplicate(overrides?)` | New subscriber connection with bounded offline buffering and finite deadlines. Pass ioredis options to override defaults. |
| `redis.quit()` | Gracefully disconnect all connections and remove the `sveltekit:shutdown` listener |

For Realtime rooms, pass the wrapper to
[`createForgetStore`](erasure.md#cluster-room-state-owner-succession-and-presence-rosters).
Set `platform.redis = redis` as well. svelte-realtime `0.6.0-next.93` and earlier
need the raw handle there, `platform.redis = redis.redis`.
The raw handle `redis.redis` bypasses the wrapper's prefix, and
[`createFunctionLibrary().call()`](functions.md) passes `keys` straight through
to `FCALL`. For direct commands and function calls, build keys with
`redis.key(k)` first.

### Share one client between bundles

Two server bundles that each contain this package can use the same ioredis
Redis or Cluster client. The extensions register their Lua scripts as client
commands named `ecmd_` plus the hash of the script, so both bundles use one
definition per script and leave your own `defineCommand` names alone. Update
every bundle that shares the client: versions up to `0.6.0-next.66` number
their commands `ecmd0`, `ecmd1` and so on, and two of those can still run each
other's scripts.

With ioredis `enableAutoPipelining`, script calls join the automatic pipelines
of the client, on a Cluster the one for the owner of their first key.

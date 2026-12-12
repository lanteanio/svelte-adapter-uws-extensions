# Redis client

[All capabilities](../../README.md#what-is-in-the-box) | [Public imports](../public-entries.md)

Factory that wraps [ioredis](https://github.com/redis/ioredis) with lifecycle management. All Redis extensions accept this client.

<!-- doc-code: no-run reason="external-service: Redis connection configured by the application" -->
```js
// src/lib/server/redis.js
import { createRedisClient } from 'svelte-adapter-uws-extensions/redis';

export const redis = createRedisClient({
  url: 'redis://localhost:6379',
  keyPrefix: 'myapp:'   // optional, prefixes all keys
});
```

### Options

| Option | Default | Description |
|---|---|---|
| `url` | `'redis://localhost:6379'` | Redis connection URL |
| `keyPrefix` | `''` | Prefix for all keys |
| `autoShutdown` | `true` | Disconnect on `sveltekit:shutdown` |
| `options` | One retry; 5s deadlines | Override the [bounded Redis outage policy](../redis-outages.md). By default a sent command whose reply is lost on connection reset rejects with a typed connection error instead of being replayed. |

### API

| Method | Description |
|---|---|
| `redis.redis` | The underlying ioredis instance |
| `redis.key(k)` | Returns `keyPrefix + k` |
| `redis.duplicate(overrides?)` | New subscriber connection with bounded offline buffering and finite deadlines. Pass ioredis options to override defaults. |
| `redis.quit()` | Gracefully disconnect all connections and remove the `sveltekit:shutdown` listener |

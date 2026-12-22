# Redis client

[All capabilities](../../README.md#what-is-in-the-box) | [Public imports](../public-entries.md)

Factory that wraps [ioredis](https://github.com/redis/ioredis) with lifecycle management. All Redis extensions accept this client, and the one for [Redis Cluster and Valkey Cluster](#redis-cluster-and-valkey-cluster).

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
| `url` | `'redis://localhost:6379'` | Address of the server: `redis://` (also as `valkey://` or `tcp://`), `rediss://` (also as `valkeys://`) for TLS, `host:port`, or the path of a Unix socket, also as `unix://`. Other schemes and invalid URLs are refused. Percent-encode `%`, `#`, `/` and `?` in a password |
| `keyPrefix` | `''` | Prefix for extension keys and calls to `redis.key(k)`. |
| `autoShutdown` | `true` | Disconnect on `sveltekit:shutdown` |
| `options` | One retry; 5s deadlines | Override the [bounded Redis outage policy](../redis-outages.md). By default a sent command whose reply is lost on connection reset rejects with a typed connection error instead of being replayed. |

### API

| Method | Description |
|---|---|
| `redis.redis` | The underlying ioredis instance |
| `redis.key(k)` | Returns `keyPrefix + k` |
| `redis.duplicate(overrides?)` | New subscriber connection with bounded offline buffering and finite deadlines. Pass ioredis options to override defaults. |
| `redis.quit()` | [Release the leases of this client's leaders](leader.md#shutdown-and-takeover), finish the [session writes](session.md#lifecycle-wiring-create--withhooks--of) of closed connections, gracefully disconnect all connections and remove the `sveltekit:shutdown` listener. Takes [five seconds at most](../operations/shutdown.md) |

### Redis Cluster and Valkey Cluster

Build the ioredis `Cluster` yourself and pass it to `createRedisClusterClient()`.
The result has the same members as the standalone client.

<!-- doc-code: no-run reason="external-service: requires reachable cluster nodes" -->
```js
// src/lib/server/redis.js
import { Cluster } from 'ioredis';
import { createRedisClusterClient } from 'svelte-adapter-uws-extensions/redis';

export const redis = createRedisClusterClient(new Cluster([
  { host: 'cache-1', port: 6379 },
  { host: 'cache-2', port: 6379 }
], {
  lazyConnect: true,
  redisOptions: { connectTimeout: 5000, commandTimeout: 5000 }
}), { keyPrefix: 'myapp:' });
```

The options are `keyPrefix` and `autoShutdown`, as above. Everything about the
connection, such as authentication, TLS, timeouts and retries, belongs to the
Cluster. The [defaults for outages](../redis-outages.md) of the standalone
client do not apply, so set your own timeouts. With `socketTimeout` a write the
driver gave up can [arrive after a newer one](../redis-outages.md#rejected-writes-that-arrive-late),
`commandTimeout` alone keeps the order. With `lazyConnect: true` the
first command connects, and [command data stays out of errors](../redis-outages.md#what-a-redis-error-carries)
from the first connection on. Use ioredis 5 as this package does
(`npm install ioredis@5`). ioredis 6 is not supported.

`redis.duplicate(overrides?)` opens another Cluster with the same nodes and
options. It takes `ClusterOptions` and merges `redisOptions` into the inherited
ones. `redis.quit()` does the same as on the standalone client. Waiting and
later commands reject. Deactivate the buses and call `presence.destroy()` first.

#### Nodes, redirects and retries

ioredis asks one of the listed nodes for the slot map and then connects to the
addresses the servers announce. The app must reach all of them, or map them
with `natMap`. On ioredis 5 a `MOVED` reply for a mapped address can retry the
wrong node until `maxRedirections`, so prefer addresses that need no mapping.

| Cluster option | Controls |
|---|---|
| `maxRedirections` | How often one command is sent again after `MOVED`, `ASK`, `TRYAGAIN` or `CLUSTERDOWN` |
| `clusterRetryStrategy` | Reconnecting after every node is lost |
| `clusterNodeRetryStrategy` | Reconnecting a single node. Without it, a lost node returns with the next slot map |

The extensions replace a lost subscriber connection themselves and restore
their subscriptions, see [subscriptions across a reconnect](../operations/failure-handling.md#cluster-subscriptions).

#### Keys and slots

The extensions place the keys they use together in one slot. Your own commands
with several keys, transactions and scripts need keys with the same hash tag,
for example `{room:1}:members` and `{room:1}:owner`. Redis refuses others with
`CROSSSLOT` and changes nothing. A pipeline works per slot, and `SCAN` covers a
single node.

Set the prefix with `keyPrefix` of the wrapper. A Cluster or duplicate with an
ioredis `keyPrefix` of its own is refused.

#### Ordinary or sharded Pub/Sub

| | [`createPubSubBus`](pubsub.md) | [`createShardedBus`](sharded-pubsub.md) |
|---|---|---|
| Server | Any version | Redis 7 or Valkey 7.2 and newer |
| Routing | One channel. Every node receives each message | One channel per topic, on the node that owns its slot |
| Suits | Few nodes, or topics most instances need | Many topics that few instances follow |

Leave the ioredis option `shardedSubscribers` off. The sharded bus opens its own
connections to the owning nodes and follows slots that move. Neither kind of
Pub/Sub keeps messages for a subscriber that is away. See
[gap notices](../redis-outages.md#gap-notices-after-lost-pubsub-delivery).

### Realtime rooms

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

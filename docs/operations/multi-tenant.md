# Multi-tenant deployments

[All capabilities](../../README.md#what-is-in-the-box) | [Public imports](../public-entries.md)

<a id="operational-notes-for-shared-redis-tenancy"></a>

When two or more tenants share one Redis (or one Postgres) instance, the defaults will collide silently. The failure mode is the worst-case shape: cross-tenant data leakage on subscribe, cross-tenant cache hits on idempotency keys, cross-tenant lock contention on lock keys. Nothing throws; the wrong tenant just sees the wrong data.

The package gives you the knobs to fix this, but the defaults are tuned for the single-tenant 80% case. Multi-tenant deployments must explicitly opt in. Three Redis namespaces matter: **keys**, **channels**, and **Redis functions**. They are separate concerns and need separate handling.

## Keys (`keyPrefix`)

Every Redis extension puts the client's `keyPrefix` in front of its keys, so setting it once isolates **all** extensions on that client. Some also have a `keyPrefix` option of their own, which comes after the client's. It does not reach your own commands on `redis.redis` or [Redis functions](#redis-functions):

<!-- doc-code: ambient names="createConnectionRegistry,createDistributedLock,createDistributedSession,createIdempotencyStore,tenantId" -->
```js
import { createRedisClient } from 'svelte-adapter-uws-extensions/redis';

const redis = createRedisClient({
  url: 'redis://localhost:6379',
  keyPrefix: `tenant-${tenantId}:`   // every key written by every extension below gets this prefix
});

// All of these now write keys under `tenant-${tenantId}:`...
const lock = createDistributedLock(redis);           // keys: tenant-A:lock:...
const sess = createDistributedSession(redis);        // keys: tenant-A:sess:...
const idem = createIdempotencyStore(redis);          // keys: tenant-A:idem:...
const registry = createConnectionRegistry(redis, {   // keys: tenant-A:conns:...
  identify: ws => ws.getUserData()?.userId
});
```

Each extension has its own per-extension default sub-prefix (`lock:`, `sess:`, `idem:`, `fence:`, `''` for registry, whose keys start `conns:` and `regsess:`) that stacks **after** the client's prefix, so two extensions on the same client cannot collide with each other either.

## Channels (`channel` / `channelPrefix`)

Redis channels are a separate namespace from keys, and the client's `keyPrefix` applies to keys only. **Channels are not auto-prefixed.** A `createPubSubBus(redis)` call on a `keyPrefix: 'tenant-A:'` client still publishes on the literal channel name `uws:pubsub` -- the same channel every other tenant on the same Redis is subscribed to.

The three extensions that default to a globally-named channel must be overridden explicitly per tenant:

| Extension | Default | Multi-tenant override |
|---|---|---|
| `createPubSubBus` | `channel: 'uws:pubsub'` | `` channel: `tenant-${tenantId}:uws:pubsub` `` |
| `createShardedBus` | `channelPrefix: 'uws:sharded:'` | `` channelPrefix: `tenant-${tenantId}:uws:sharded:` `` |
| `createPublishRateAggregator` | `channel: 'uws:pressure:rates'` | `` channel: `tenant-${tenantId}:uws:pressure:rates` `` |

<!-- doc-code: ambient names="createPubSubBus,createShardedBus,redis,tenantId" -->
```js
const bus = createPubSubBus(redis, {
  channel: `tenant-${tenantId}:uws:pubsub`
});

const sharded = createShardedBus(redis, {
  channelPrefix: `tenant-${tenantId}:uws:sharded:`
});
```

The `createConnectionRegistry` extension is the exception in this category: its channels are built via `client.key(keyPrefix + '__registry-events')` at the application layer, so a registry-level `keyPrefix` option DOES isolate registry channels too. Pass `` createConnectionRegistry(redis, { identify: ws => ws.getUserData()?.userId, keyPrefix: `tenant-${tenantId}:` }) `` if you mount it on a shared client without a client-level prefix.

## Redis functions

[`createFunctionLibrary`](../extensions/functions.md) is NOT isolated by `keyPrefix`:

- `call()` passes `keys` as given. Build each one with `redis.key(...)`, or all tenants read and write the same keys.
- Library and function names are global on the server, across all prefixes and databases. Share one library between the tenants, or put the tenant into both names when tenants load different scripts.

## Topic-name collisions on the sharded bus

`createShardedBus` uses **one Redis channel per topic** (after the `channelPrefix`). Topic names are user-supplied. Two tenants that both use a topic literally called `'alerts'` -- even with different `channelPrefix` values -- still land on different channels because the prefix is part of the channel name. But topic names that travel through your client API (e.g. a URL path or a wire field) and a subscriber that re-uses one bus across tenants would re-introduce the collision. Keep one bus per tenant, or build the per-tenant tenancy into the topic name itself if you must share a bus.

## Postgres LISTEN/NOTIFY

The LISTEN/NOTIFY channel name is supplied by the caller (`createNotifyBridge(pg, { channel: '...' })`). It is NOT auto-prefixed. Multi-tenant deployments must either run one channel per tenant (`` channel: `tenant_${tenantKey}_changes` ``, where `tenantKey` is a short key of letters, digits and underscores, because a channel name takes nothing else) or have the trigger emit a payload that carries the tenant id and gate the forward path on the subscriber side. The former is cleaner; the latter is necessary only when a single trigger has to fan out to multiple subscribers AND the trigger cannot encode the tenant in the channel name.

In `multiListener: 'all'` mode, a channel name alone does not restrict
[recovery notices](../extensions/notify.md#recovery-after-a-lost-connection).
By default each bridge includes every application subscription on that worker.
If tenant topics start with `tenant/<key>/`, set
`gapTopics: topics => topics.filter(t => t.startsWith(tenantPrefix))`
where `tenantPrefix` includes the trailing slash. This selects from both local
subscriptions and topics the bridge recently forwarded. Keep subscription
and snapshot authorization in place.

Reuse the same platform object across channels on one worker. Bridges scanning
that object share successful notices for the same topic during a one-second
window. The ten-second spacing applies to each bridge independently, so
channels recovering at different times can trigger separate reloads.

## Per-database isolation (alternative)

If your Redis is configured with multiple databases (the `db` option on the connection string), each tenant can use a different `db` number to isolate **keys**. Channels and Redis functions are shared by all databases, so set the channel overrides above, and a client `keyPrefix` as well: presence, cursors, the registry and others build their channel names from it. Costs: limited to 16 databases by default, more complex to monitor, and Redis Cluster does not support multiple databases at all. Per-prefix isolation is the recommended approach for any deployment that might scale past 16 tenants or onto Cluster.

## Full multi-tenant example

```js
// src/lib/server/redis-per-tenant.js
import { createRedisClient } from 'svelte-adapter-uws-extensions/redis';
import { createPubSubBus } from 'svelte-adapter-uws-extensions/redis/pubsub';
import { createDistributedLock } from 'svelte-adapter-uws-extensions/redis/lock';
import { createIdempotencyStore } from 'svelte-adapter-uws-extensions/redis/idempotency';
import { createConnectionRegistry } from 'svelte-adapter-uws-extensions/redis/registry';

export function tenantStack(tenantId) {
  // One isolated namespace per tenant - both keys and channels.
  const redis = createRedisClient({
    url: process.env.REDIS_URL,
    keyPrefix: `tenant-${tenantId}:`        // isolates KEYS for every extension below
  });

  const bus      = createPubSubBus(redis, {
    channel: `tenant-${tenantId}:uws:pubsub`   // isolates the bus CHANNEL (keyPrefix doesn't apply to pubsub)
  });
  const lock     = createDistributedLock(redis);     // keys auto-prefixed via client
  const idem     = createIdempotencyStore(redis);    // keys auto-prefixed via client
  const registry = createConnectionRegistry(redis, {
    identify: ws => ws.getUserData()?.userId
  });

  return { redis, bus, lock, idem, registry };
}
```

Route each request through the tenant-specific stack. If you use the [connection registry](../extensions/registry.md), forward the socket's open and close hooks to that same stack's registry.

```js
// hooks.ws.js
import { tenantStack } from '#lib/server/redis-per-tenant.js';

let platform;
export function init(context) { platform = context.platform; }

const stacks = new Map();
async function stackFor(tenantId) {
  let s = stacks.get(tenantId);
  if (!s) { s = tenantStack(tenantId); stacks.set(tenantId, s); }
  // Receive from other servers. Returns at once on an active bus, and one
  // that fails to start is reported and tries again on its own.
  await s.bus.activate(platform).catch(() => {});
  return s;
}

export async function upgrade({ cookies }) {
  const { tenantId, userId } = await getSession(cookies);
  if (!tenantId) return false;
  // The tenant's bus runs before its first client can subscribe.
  await stackFor(tenantId);
  // ws.getUserData() gets tenantId so every message handler can find its stack
  return { tenantId, userId };
}

export async function message(ws, { data }) {
  const { tenantId } = ws.getUserData();
  const { bus, lock } = await stackFor(tenantId);
  // ...use bus / lock / idem from THIS tenant's stack only.
}
```

With an `upgrade` hook, a client gets no topic until your app [allows it](authorization.md#client-subscriptions-behind-an-upgrade-hook). Decide by the `tenantId` on the socket there as well.

A handler that pulls extensions from the wrong tenant's stack -- e.g. by reading `tenantId` from the wire payload instead of from `ws.getUserData()` -- defeats the isolation. Treat the tenantId on the socket as the trust anchor; `ws.getUserData().tenantId` is server-trusted because you put it there in `upgrade()`. The same trust contract as `live.push` ([Trust model](https://github.com/lanteanio/svelte-realtime#server-initiated-push)) applies here.

## Costs

Per-tenant prefixes add a handful of bytes to every key name and every published message. Redis pricing is dominated by op count and memory, not channel-name length, so the overhead is unmeasurable on production workloads. The bigger cost is operational: per-tenant prefixes require operator discipline to apply consistently, and a missed override surfaces only as silent cross-tenant data. The default-permissive shape is a deliberate trade -- single-tenant deployments are the 80% case; multi-tenant deployments are an explicit opt-in.

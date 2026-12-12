# svelte-adapter-uws-extensions

Redis and Postgres extensions for [svelte-adapter-uws](https://github.com/lanteanio/svelte-adapter-uws).

**Official links:** [GitHub owner](https://github.com/lanteanio) | [Documentation](https://svelte-realtime.dev/) | [Live demo](https://svelte-realtime-demo.lantean.io/) | `svti.me` is the ecosystem-owned runtime-help redirect domain.

The core adapter keeps everything in-process memory. That works great for
single-server deployments, but the moment you scale to multiple instances you
need shared state. This package provides Redis and Postgres counterparts with
backend-specific factories and client setup. Moving from memory to a shared
backend also changes some calls: distributed session methods are asynchronous
and omit the `size()` method; distributed locks use expiring leases and omit
`held`, `size`, and `clear`. Check each extension's API and failure behavior
before replacing an in-memory primitive.

Browse the [documentation by task](./docs/README.md) or start with these common questions.

| Need | Type | Route | Owner |
| --- | --- | --- | --- |
| Decide whether this package fits | Identity | [What you get](#what-you-get) | README.md |
| Run mock and real Redis demonstrations | First success | [First success](./docs/getting-started.md) | docs/getting-started.md |
| Choose a supported package tuple | Compatibility | [Version compatibility](#version-compatibility) | README.md |
| Learn the ecosystem end to end | Tutorial | [Interactive tutorial](https://svelte-realtime.dev/tutorial) | svelte-realtime.dev |
| Solve an application or deployment task | How-to | [Guides](https://svelte-realtime.dev/guides) | svelte-realtime.dev |
| Find a supported import and its purpose | Reference | [Public entry points](./docs/public-entries.md) | docs/public-entries.md |
| Understand shared backend boundaries | Explanation | [Multi-tenant deployments](#multi-tenant-deployments) | README.md |
| Handle backend outages | Operations | [Failure handling](#failure-handling) | README.md |

## What you get

- **Distributed pub/sub** - `platform.publish()` reaches all instances, not just the local one
- **Persistent replay buffers** - messages survive restarts, backed by Redis sorted sets or a Postgres table
- **Cross-instance presence** - who's online across your entire fleet, with multi-tab dedup
- **Distributed rate limiting** - fixed-window limits by default, with sliding-window and GCRA options. A single atomic Lua script enforces the selected limit across instances.
- **Distributed broadcast groups** - named groups with membership and roles that span instances
- **Shared cursor state** - ephemeral positions (cursors, selections, drawing strokes) visible across instances
- **Database change notifications** - Postgres LISTEN/NOTIFY forwarded straight to WebSocket clients
- **Prometheus metrics** - expose extension metrics for scraping, with no collection work when disabled

**Documentation:** [Code examples](./docs/code-examples.md) | [Release history](./CHANGELOG.md) | [Release acceptance](./docs/releasing.md#release-scope-and-acceptance) | [Migration guide](./MIGRATION.md) | [Public entry points](./docs/public-entries.md) | [Contributing](https://github.com/lanteanio/svelte-adapter-uws-extensions/blob/dev/CONTRIBUTING.md)

**Upgrading from 0.5.x?** Start with the [0.5-to-0.6 migration guide](./MIGRATION.md#05x-to-06x) for prerequisites, required changes and rollback.

For translation, privacy, incidents, releases and capacity testing, use the
[ecosystem integration resources](./docs/integration-resources.md).
Search the [error reference](./docs/errors.md) for a stable diagnostic ID. Use [operational error codes](./docs/public-error-codes.md) to handle recoverable failures. Every factory [checks its options](./docs/factory-options.md) when it is called.

---

## Table of contents

### Start here

- [What you get](#what-you-get)
- [Version compatibility](#version-compatibility)
- [Installation](#installation)
- [Authorize every extension call](#authorize-every-extension-call)
- [Production hardening](#production-hardening)

### Clients

- [Redis client](#redis-client)
- [Postgres client](#postgres-client)

### Extensions

- [Pub/sub bus](#pubsub-bus)
- [Sharded pub/sub bus](#sharded-pubsub-bus)
- [Replay buffer (Redis)](#replay-buffer-redis)
- [Presence](#presence)
- [Connection registry](#connection-registry)
- [Rate limiting](#rate-limiting)
- [Broadcast groups](#broadcast-groups)
- [CRDT documents (cluster coordinator)](#crdt-documents-cluster-coordinator)
- [Smooth entities (cluster coordinator)](#smooth-entities-cluster-coordinator)
- [Topic broadcast-with-reply](#topic-broadcast-with-reply)
- [Durable alarm store](#durable-alarm-store)
- [Cursor](#cursor)
- [Dead-letter store (Redis)](#dead-letter-store-redis)
- [Replay buffer (Postgres)](#replay-buffer-postgres)
- [LISTEN/NOTIFY bridge](#listennotify-bridge)
- [Job queue](#job-queue)
- [Idempotency store](#idempotency-store)
- [Distributed lock](#distributed-lock)
- [Leader election](#leader-election)
- [Clock-skew sampling](#clock-skew-sampling)
- [Cluster clock](#cluster-clock)
- [Distributed session](#distributed-session)
- [Task runner](#task-runner)
- [Development dashboard](#development-dashboard)
- [Cluster publish-rate aggregator](#cluster-publish-rate-aggregator)
- [Redis Functions](#redis-functions)
- [Webhook delivery controls](#webhook-delivery-controls)
- [Bus envelope validation](#bus-envelope-validation)

### Observability and capacity

- [Prometheus metrics](#prometheus-metrics)
- [Sensitive data](#sensitive-data)
- [Capacity model](#capacity-model)
- [Production assertions](#production-assertions)

### Operations and support

- [URL safety (SSRF)](#url-safety-ssrf)
- [Failure handling](#failure-handling)
- [Circuit breaker](#circuit-breaker)
- [Admission control](#admission-control)
- [Upgrade admission](#upgrade-admission)
- [Right to erasure (`live.forget` durable layer)](#right-to-erasure-liveforget-durable-layer)
- [Graceful shutdown](#graceful-shutdown)
- [Multi-tenant deployments](#multi-tenant-deployments)
- [Testing](#testing)
- [Related projects](#related-projects)
- [License](#license)

---

## Version compatibility

Install the adapter, extensions and (if used) svelte-realtime from the same
release series. Use the `next` tag for the 0.6 prereleases. To diagnose a
mixed installation, compare `platform.introspect().versions` with the peer
range in [package.json](package.json).

Node 22 or newer is required. Supported backends are Redis 6.2+, Valkey 7.2+
and PostgreSQL 16+. Sharded pub/sub and functions need Redis 7+ or Valkey
7.2+. Presence needs Redis 7.4+ or Valkey 9.0+.

## Installation

```bash
npm install svelte-adapter-uws@next svelte-adapter-uws-extensions@next
npm exec -- svelte-adapter-uws-preflight
```

With yarn, add the `resolutions` entry from the adapter's [package manager table](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/docs/native-security.md#package-managers) before installing.
Continue only after `preflight OK`; it checks Node, OS, architecture, Linux libc and the native addon before backend setup.

Postgres support is optional:

```bash
npm install pg
```

For a complete working example, follow [First success](docs/getting-started.md): run the shared-cursor flow without a server, then against a temporary Redis container, with expected output and cleanup included.

After prerequisites pass, choose the Redis or Postgres factory for the primitive you need; each backend documents its own client creation and lifecycle.

---

## Redis client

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

#### Options

| Option | Default | Description |
|---|---|---|
| `url` | `'redis://localhost:6379'` | Redis connection URL |
| `keyPrefix` | `''` | Prefix for all keys |
| `autoShutdown` | `true` | Disconnect on `sveltekit:shutdown` |
| `options` | One retry; 5s deadlines | Override the [bounded Redis outage policy](docs/redis-outages.md). By default a sent command whose reply is lost on connection reset rejects with a typed connection error instead of being replayed. |

#### API

| Method | Description |
|---|---|
| `redis.redis` | The underlying ioredis instance |
| `redis.key(k)` | Returns `keyPrefix + k` |
| `redis.duplicate(overrides?)` | New subscriber connection with bounded offline buffering and finite deadlines. Pass ioredis options to override defaults. |
| `redis.quit()` | Gracefully disconnect all connections and remove the `sveltekit:shutdown` listener |

---

## Postgres client

Factory that wraps [pg](https://github.com/brianc/node-postgres) Pool with lifecycle management. Use `await pg.check()` for the server preflight and `await postgresReadiness(pg, stores)` before traffic. Every durable store has `ready()`, a query-free `status()`, and a read-only `recheck()` for post-boot schema changes. The task runner and idempotency store expose active maintenance failures and their SQLSTATE through `sweepFailures()`. A deployment role can apply versioned DDL with `migrate(pg, { store, table })`; runtime stores with `autoMigrate: false` validate schema and privileges when `ready()` is awaited. See [schema transitions and readiness](docs/postgres-support.md#schema-transitions-and-readiness). Two construction modes:

```js
// src/lib/server/pg.js
import { createPgClient } from 'svelte-adapter-uws-extensions/postgres';

// The client creates and closes its own pool.
export const pg = createPgClient({
  connectionString: process.env.DATABASE_URL ?? 'postgres://localhost:5432/mydb'
});
```

To share a pool with other SvelteKit server modules, use this file instead. Set `DATABASE_URL` in the server environment. The module that owns the pool must close it after all consumers stop using it.

```js
// src/lib/server/pg.js
import { env } from '$env/dynamic/private';
import PgDriver from 'pg';
import { createPgClient } from 'svelte-adapter-uws-extensions/postgres';

export const pool = new PgDriver.Pool({ connectionString: env.DATABASE_URL });
export const pg = createPgClient({ pool, connectionString: env.DATABASE_URL });
// pg.end() leaves pool open. await pool.end() when the last user has stopped.
```

#### Options

| Option | Default | Description |
|---|---|---|
| `connectionString` | - | Postgres connection string. Required UNLESS `pool` is provided. |
| `pool` | - | An existing `pg.Pool` to wrap. When provided, `autoShutdown` defaults to `false` and `end()` never closes the pool. Pass `connectionString` alongside `pool` if you also need `createClient()`. |
| `preparedStatements` | `true` | Set to `false` to omit statement names through PgBouncer with tracking disabled or RDS Proxy. Parameter binding stays enabled. |
| `autoShutdown` | `true` (owned pool) / `false` (wrapped pool) | Call `end()` on `sveltekit:shutdown`. Only an owned pool is closed. |
| `options` | 10s checkout; 30s query/statement | Owned pool deadlines; each accepts `0` to disable. Supplied pools keep their settings. See [pool bounds, cancellation and metrics](docs/postgres-support.md#pool-operation-bounds) for `maxInFlight` and `metrics`. |

#### API

| Method | Description |
|---|---|
| `pg.pool` | The underlying pg Pool (provided or owned). |
| `pg.preparedStatements` | Whether wrapper queries retain prepared statement names. |
| `pg.query(textOrConfig, values?, { signal }?)` | Run a query. An optional signal cancels the caller wait; SQL can still execute. |
| `pg.connect({ signal }?)` | Acquire a dedicated pooled connection with error redaction on checkout and query. Call `release()` as usual. With `preparedStatements: false`, release restores statement naming before returning the client to the pool. |
| `pg.createClient()` | New standalone pg.Client. With an owned or supplied pool, standalone connections default to `keepAlive: true` and `keepAliveInitialDelayMillis: 30000` unless overridden. Throws when only `pool` was provided - pass `connectionString` alongside `pool` to enable this path. |
| `pg.end()` | Gracefully close the pool and remove the `sveltekit:shutdown` listener. An externally-provided pool stays open. |

#### Schema conventions

Primary keys follow the `<tablename>_id` surrogate-key convention for the
row-per-event tables: `svti_replay_id`, `svti_jobs_id`, `svti_tasks_id`,
`svti_dead_letter_id`. Six tables deliberately use a **natural** primary
key instead, because each holds exactly one row per key and a surrogate would
add identity nothing references plus a redundant index:

| Table | Primary key | Why natural |
|---|---|---|
| `svti_idempotency` | `svti_idempotency_key` | one cached result per idempotency key |
| `svti_alarms` | `topic` | one pending alarm per topic |
| `svti_alarms_generations` | `topic` | one reserved/committed watermark pair per topic, kept after the alarm is deleted |
| `svti_alarms_executions` | `(topic, generation)` | one retained execution per claimed generation |
| `svti_replay_seq` | `topic` | one seq/epoch counter row per topic |
| `svti_schema_migrations` | `(table_name, version)` | one ledger entry per applied migration version of a table |

This is a recorded exception to the surrogate-key rule, not an oversight; schema review
should treat these six as intentional. Store table names are configurable per factory
(`table` option; companion tables such as `_seq`, `_generations` and `_executions` follow it),
and the logical column names above are stable regardless of the physical name. The migration
ledger is always `svti_schema_migrations`, and no store table may use that name.

---

<a id="authorization-model"></a>

## Authorize every extension call

Authorize the caller before invoking an extension. These primitives do not define your application's user, role, or tenant policy. Replay additionally calls `platform.checkSubscribe(ws, topic, { requireGrant: true })` and fails closed, but that check still depends on the policy your application installs. An identity-shaped key does not prove the caller owns the resource.

Your message handler is the gate. Identity is established at connect time by the adapter's [`upgrade()` hook](https://github.com/lanteanio/svelte-adapter-uws#authentication) and stashed on the socket via `ws.getUserData()`. Your `message()` handler reads that identity, decides whether the action is allowed, and **only then** invokes the extension:

```js
// src/hooks.ws.js
import { idempotency } from './lib/server/idempotency.js';
import { canPlaceOrders, isValidOrderInput, persistOrder } from './lib/server/orders.js';

export async function message(ws, { data, platform }) {
  const { action, input } = JSON.parse(Buffer.from(data).toString());
  const { userId, role } = ws.getUserData() ?? {};

  // 1. Read the identity established by upgrade().
  if (!userId) return;

  // 2. Authorization: this handler decides. The extension does not.
  if (action !== 'place-order' || !canPlaceOrders(userId, role)) return;
  if (!isValidOrderInput(input)) return; // Application schema and size limits.

  // 3. Only now is the extension invoked. A structured tuple keeps the
  //    trusted userId separate from the validated order ID, even when
  //    either contains a delimiter.
  const key = JSON.stringify(['order', userId, input.clientOrderId]);
  const slot = await idempotency.acquire(key, undefined, { user: userId });
  let order;
  if (slot.acquired) {
    try {
      order = await persistOrder(userId, input);
      await slot.commit(order);
    } catch (error) {
      await slot.abort();
      throw error;
    }
  } else if (slot.pending) {
    return platform.send(ws, 'orders', 'pending', { clientOrderId: input.clientOrderId });
  } else {
    order = slot.result;
  }
  platform.send(ws, 'orders', 'placed', order);
}
```

Use the [idempotency store](#idempotency-store) setup below. Your application's `orders.js` supplies the policy, validation and storage functions. Have `persistOrder` enforce uniqueness on the user and client order ID in the database, too. The write can succeed even if saving the cached reply fails.

Higher-level frameworks built on this adapter (e.g. [`svelte-realtime`](https://github.com/lanteanio/svelte-realtime)) wrap this pattern: `ctx.user` is the same identity object the adapter's `upgrade()` hook returned, and the framework's `_guard` / `live.public()` / `// realtime-allow-public` machinery is the authorization layer at the RPC seam. The framework supplies that policy; any additional replay check uses the platform's configured policy.

Apply these checks at the handler boundary:

| Risk | Action before calling the extension |
| --- | --- |
| A caller guesses another user's lock or idempotency key | Check resource ownership, then derive the key from trusted identity and resource IDs. Never accept a complete backend key from the wire. |
| Tenants share a Redis or Postgres backend | Derive topics and keys from an authorized tenant. Use a per-tenant Redis client prefix where appropriate; see [shared-Redis tenancy notes](#operational-notes-for-shared-redis-tenancy). |
| A subscriber receives another tenant's live or replayed messages | Authorize topic subscriptions and publishes. Supply the platform subscribe policy that replay checks before reading history. |
| A queued task or webhook receives a caller-supplied URL or payload | Validate the payload, authorize its target, and enforce the application's outbound destination policy before enqueueing or dispatching. |
| A caller invokes an operator or control-plane operation | Restrict route access and require explicit operator authorization before clears, erasure, task controls, or administrative broadcasts. |

The same pattern applies to every extension in this README: read identity, decide, derive keys/topics from trusted identity prefixes, **then** invoke. An extension that "looks like an auth gate" by virtue of accepting an identity-shaped key is just substituting whatever string the caller hands it.

---

## Production hardening

Follow the [production hardening guide](https://svelte-realtime.dev/guides/production-hardening) for proxy trust, enumeration-safe responses and deployment policy. Connect that policy to the supported extension APIs:

- [Authorize every extension call](#authorize-every-extension-call) using server-established identity and tenant scope before accessing shared state.
- Configure [capability cookies](#capability-cookie), including `previousSecret` during key rotation, and [clock-skew self-fencing](#self-fencing-fence) (the sampler's `fence` option plus `attachClockFence(platform, skew)`), so a clustered `live.smooth` authority on a drifted clock hands its lease to a healthy sibling instead of stamping skewed time.
- Combine [composite limits](#composite-limits-createcompositeratelimit), the [emergency scale](#emergency-scale-incident-switch), [message admission](#admission-control) and [upgrade admission](#upgrade-admission) with measured resource pressure and CPU quota.
- For caller-influenced destinations, [pin the addresses returned by `checkUrlResolved`](#resolved-destinations-the-check-names-the-address-you-connect-to) and check each redirect separately.

---

## Pub/sub bus

Distributes `platform.publish()` calls across multiple server instances via Redis pub/sub. Each instance publishes locally AND to Redis. Incoming Redis messages are forwarded to the local platform with echo suppression (messages originating from the same instance are dropped on receive, keyed by an instance ID each bus picks when it is created, so every worker of a multi-worker adapter is an instance of its own).

Multiple `publish()` calls within the same event-loop tick are coalesced into a single Redis pipeline via microtask batching. This means a form action that publishes to three topics results in one pipelined round trip, not three independent commands.

> **Authorization:** the bus delivers whatever publishes arrive to whoever is subscribed. It does not gate topic-subscribe or topic-publish. If a topic should be limited to a subset of users, enforce that in your subscribe / message handler. See [Authorize every extension call](#authorize-every-extension-call).

#### Setup

```js
// src/lib/server/bus.js
import { redis } from './redis.js';
import { createPubSubBus } from 'svelte-adapter-uws-extensions/redis/pubsub';

export const bus = createPubSubBus(redis);
```

#### Usage

```js
// src/hooks.ws.js
import { bus } from '$lib/server/bus';

let distributed;

export async function open(ws, ctx) {
  // Activates the Redis subscriber (idempotent) AND subscribes the
  // connection to the bus's systemChannel so degraded / recovered
  // events reach it. One line, zero ceremony.
  await bus.hooks.open(ws, ctx);
  // Wrapped platform: publish() reaches local clients AND every other instance.
  distributed = bus.wrap(ctx.platform);
}

export function message(ws, { data, platform }) {
  const msg = JSON.parse(Buffer.from(data).toString());
  distributed.publish('chat', 'message', msg);
}
```

If your open hook does nothing else, drop the ceremony entirely:

```js
// src/hooks.ws.js
import { bus } from '$lib/server/bus';

export const { open } = bus.hooks;
```

The platform returned by `bus.wrap()` on either bus also has `relayCoalesced(topic, event, data?, coalesceKey?)`, which sends a latest-value update to other instances and workers without delivering it on this worker. It returns `true` when the relay queue accepts the value and `false` when the envelope cap or the queue refuses it. Names are validated like `publish`, nullish data is sent as `null`, and data with no JSON form throws `TypeError`.

#### Multi-worker adapters

Both buses reach the other workers of a process through Redis, as they reach other instances. The wrapped platform exposes the adapter's `platform.processId` when it has one, and the buses drop incoming envelopes stamped with this process's id. A multi-worker adapter refuses a publish that would draw its per-worker sequence counter, so pass `{ seq: false }` for volatile events or the seq an ordered source allocated. See [worker and process delivery](./docs/worker-delivery.md) for batching, oversized envelopes, replay and the presence, cursor and groups modules.

<!-- doc-code: ambient names="distributed,pos,todo" -->
```js
distributed.publish('cursor:42', 'move', pos, { seq: false });
distributed.topic('todos').created(todo, { seq: false });
```

#### Wire-batched publish (`publishBatched`)

When a single request publishes many events at once - bulk imports, room state resets, audit fanouts - use `publishBatched` instead of a `publish` loop. It ships **one** Redis envelope for the whole batch, and receivers fan out via `platform.publishBatched` so each subscriber sees **one** WebSocket frame per call.

<!-- doc-code: ambient names="a,b,c,distributed" -->
```js
distributed.publishBatched([
  { topic: 'org:42:items', event: 'updated', data: a },
  { topic: 'org:42:items', event: 'updated', data: b },
  { topic: 'org:42:audit',  event: 'created', data: c }
]);
```

Trade-offs vs `wrapped.publish` in a tight loop:

- **Redis publish count drops linearly with batch size.** A 50-message batch is one PUBLISH on the wire instead of 50 - around 50x reduction on the bulk-import profile, ~3x on small disjoint batches (measured in `bench/01-publish-batched-bus.mjs`).
- **Per-subscriber wire frames drop too.** A subscriber receives one frame containing N events instead of N frames containing one event each.
- **Per-message `relay: false` is honored.** Flagged messages still publish locally but are excluded from the Redis envelope.

`publishBatched(messages, { compress: true })` opts the whole batch into compression locally and on peers; omitted or false stays uncompressed, including individual-publish fallbacks. The last occurrence of each `coalesceKey` survives at its original position before relay filtering or shard splitting. Before any local delivery or Redis publish, the call serializes and size-checks every relay envelope: oversized envelopes throw `RangeError`, and serialization errors propagate. Either rejection leaves the batch undelivered; messages all marked `relay: false` bypass this relay cap. The call then reserves room for its envelope in the relay queue before delivering locally; when queued relays leave too little room it throws `RangeError` and delivers nothing, so a call is either delivered locally and relayed or refused whole, and can be retried once the queue drains. Rejections increment `pubsub_batch_rejected_total{reason="oversized"|"serialize"|"queue_full"}`.

`wrapped.batch(messages)` keeps N independent publishes and each entry's compression choice, as ordinary `publish` does. Upgrade all receivers before relying on cross-instance `compress: false`. Use `publishBatched` for wire batching.

#### Options

| Option | Default | Description |
|---|---|---|
| `channel` | `'uws:pubsub'` | Redis channel name |
| `systemChannel` | `'__realtime'` | Topic for auto-emitted `degraded` / `recovered` events. `null` or `false` to disable. Requires a `breaker` |
| `onDegraded` | - | Server-side handler invoked once when the breaker leaves the healthy state |
| `onRecovered` | - | Server-side handler invoked once when the breaker returns to the healthy state |
| `degradationPolicy` | - | A `createDegradationPolicy()` result (from `svelte-adapter-uws-extensions/degradation`). When the breaker degrades, the bus ships the policy's precomputed client mitigation alongside the `degraded` event and de-herds the push, so clients act on the recommendation spread across the cooldown instead of all retrying at t+0. See [Proactive degradation policy](#proactive-degradation-policy) |
| `maxEnvelopeBytes` | `1048576` (1 MB) | Bound inbound bus envelopes before `JSON.parse` and outbound relays after encoding. Oversized ordinary outbound relays are withheld and reported; local delivery remains intact. `publishBatched` preflights every relay envelope and throws `RangeError` before any delivery if one exceeds the cap or the relay queue cannot admit the call. Also available on `createConnectionRegistry`, `createGroup` and `createPresence`, where it bounds both directions: registry and groups throw; presence warns and drops. Must be a positive integer; an invalid value throws at construction. |
| `allowSystemTopics` | `false` | When `false` (default), inbound envelopes addressed to `__`-prefixed topics are dropped; the configured `systemChannel` (default `__realtime`) remains in an explicit allowlist so the bus's own degraded / recovered events still flow. Closes the bus-injection class in shared-Redis deployments where a foreign publisher could otherwise inject forged `__signal:*` / `__rpc` / plugin-internal frames into the local platform. Apps that legitimately bus-relay user-defined `__`-prefixed topics (rare) can opt back in with `true`. |

See [Notifying clients of degradation](#notifying-clients-of-degradation) for the full pattern.

#### API

| Method | Description |
|---|---|
| `bus.wrap(platform)` | Returns a new Platform whose `publish()`, `batch()`, and `publishBatched()` send to Redis + local. Other Platform methods (`send`, `sendCoalesced`, `request`, `pressure`, etc.) pass through unchanged, and a method the platform does not have is `undefined` on the wrapped platform too. App-stashed convention slots (`platform.replay` for svelte-realtime's auto-replay routing) are forwarded as live getters so framework discovery survives the wrap on the cron seam |
| `bus.hooks` | Ready-made WebSocket hooks. `open(ws, ctx)` activates the Redis subscriber (idempotent) AND subscribes `ws` to the bus's `systemChannel` so `degraded` / `recovered` events are delivered. That server-side tracked subscribe bypasses application authorization and charges the adapter's registry, cap, codec cohort and subscription counter; on a bus with a `breaker` a refusal is reported once as `EXTENSIONS-ERR-PUBSUB-SYSTEM-CHANNEL-REFUSED`. When the bus cannot activate (Redis refuses the SUBSCRIBE, or the breaker is open) the hook still resolves and the connection stays open with local delivery; the failure is reported once per failure streak as `EXTENSIONS-ERR-PUBSUB-SUBSCRIBE`. Destructure for one-line `hooks.ws.js` wiring: `export const { open } = bus.hooks;` |
| `bus.activate(platform)` | Start the Redis subscriber (idempotent; overlapping calls share one activation). Rejects when the activation fails, which the bus then retries until `deactivate()`: on a timer that backs off from 1 to 30 seconds, on the next call, and as soon as its breaker admits a probe or recovers. Equivalent to the subscriber half of `bus.hooks.open`; prefer `bus.hooks.open` for new code |
| `bus.deactivate()` | Stop the subscriber. Closes its connection at once, without waiting for Redis, and an activation still in flight rejects instead of activating the bus |

### Proactive degradation policy

When the breaker trips, the bus already emits a `degraded` event - but on its own each client just learns "something is degraded" and typically retries immediately, the worst response under load. A degradation policy precomputes the recommended client action for the failure and ships it WITH the event, de-herded so the resulting client retries spread across the cooldown:

<!-- doc-code: ambient names="breaker,redis" -->
```js
import { createPubSubBus } from 'svelte-adapter-uws-extensions/redis/pubsub';
import { createDegradationPolicy } from 'svelte-adapter-uws-extensions/degradation';

const bus = createPubSubBus(redis, {
  breaker,
  degradationPolicy: createDegradationPolicy({
    mitigation: {
      rpcs: ['orders/create'],     // treat these as unavailable while degraded
      retryAfterMs: 8000,          // how long the client should hold off
      messageKey: 'orders.unavailable', messageParams: { service: 'Redis' }, bannerCopy: 'Saving orders is temporarily unavailable.'
    }
    // jitterMs defaults to min(retryAfterMs / 4, 5000); override to tune the spread
  })
});
```

The `degraded` event carries the mitigation to the svelte-realtime `degradation` store. Preserving `messageKey` and `messageParams` requires `svelte-realtime >= 0.6.0-next.92`. Mitigation and recovery notices accept bounded `messageKey` and `messageParams` for application-owned display-language catalogs; `bannerCopy` remains the source-English fallback. See [Localized and accessible degradation notices](docs/degradation-notices.md) for bounds, catalog fallback, live-region, control-mapping, focus and retry semantics. The application renders the affected capability and follows the supplied retry guidance. `mitigation` may be a function `(transition) => envelope` for dynamic policies, and an optional `recovery` envelope + `recoveryJitterMs` staggers the recovery wave. A throwing policy never breaks the degraded/recovered emit, and with no policy the event is unchanged.

---

## Sharded pub/sub bus

`createPubSubBus` uses one channel for every message. Redis Cluster forwards each publish to the other nodes over the cluster bus. With many fine-grained topics such as chat rooms or per-user feeds, most nodes spend bandwidth on messages their subscribers do not need. An interrupted cluster link can also cause [delivery gaps](./docs/redis-outages.md#gap-notices-after-lost-pubsub-delivery).

`createShardedBus` (`svelte-adapter-uws-extensions/redis/sharded-pubsub`) is the SPUBLISH/SSUBSCRIBE variant: per-topic channels, dynamic subscription via `follow(topic)` / `unfollow(topic)`, no wildcards. In Redis Cluster, messages stay on the shard that owns each channel rather than fanning out to every node. Pass the adapter's subscription context to the sharded bus hooks so they follow the original wire topic after a prefix gate rewrite.

**Requires Redis 7+.** `activate()` runs `INFO server` and throws on older servers; use `createPubSubBus` for Redis 6 / older Valkey.

> **Authorization:** same as the unsharded bus - the sharded variant is a delivery optimization, not an access gate. Gate `follow(topic)` calls and publishes in your handler. See [Authorize every extension call](#authorize-every-extension-call).

#### Setup

<!-- doc-code: ambient names="redis" -->
```js
import { createShardedBus } from 'svelte-adapter-uws-extensions/redis/sharded-pubsub';

export const bus = createShardedBus(redis, {
  shardKey: (topic) => topic.split(':')[0]  // optional grouping
});
```

#### Usage

```js
// src/hooks.ws.js
import { bus } from '$lib/server/bus';

let distributed;

export async function init({ platform }) {
  await bus.activate(platform);
  distributed = bus.wrap(platform);
}

// Wire follow / unfollow against WebSocket subscribe / unsubscribe:
export const { subscribe, unsubscribe, close } = bus.hooks;

// Or manually:
// await bus.follow('chat:room-7');
// distributed.publish('chat:room-7', 'msg', { text: 'hi' });
// await bus.unfollow('chat:room-7');
```

Activate in `init`, which the adapter runs once at startup, so an activation failure fails startup. In the WebSocket `open` hook, the adapter closes every connection with 1011 for as long as activation fails, and the sharded bus does not retry on its own. `bus.hooks` is the recommended subscription path - it tracks per-`ws` subscription state and refcounts so the bus only `SSUBSCRIBE`s on the first follower per channel and `SUNSUBSCRIBE`s on the last one out. The exported `subscribe` and `subscribeBatch` follow a channel and never decide a topic. Both are marked as plugin side effects, so they do not disarm an armed `authorizeWireSubscribe` server-grant gate: with the gate armed, a client subscribe to an application topic the server did not grant is refused before the hook runs, and a `resume` frame is served only for topics the connection holds. The hooks run, and follow the channel, for the topics the server grants with `platform.subscribe`. A wrapper function such as `(ws, topic, ctx) => bus.hooks.subscribe(ws, topic, ctx)` is app code: the gate steps aside for it, and that function then decides every topic.

#### Bulk follow (`followBatch`, `bus.hooks.subscribeBatch`)

`bus.followBatch(topics)` groups the input topics by shard channel and `SSUBSCRIBE`s any new channels in one round trip. Pairs with the adapter's `subscribeBatch` hook (`hooks.ws.subscribeBatch`) so an N-topic subscribe batch lands as one round-trip-per-channel rather than one round-trip-per-topic. The adapter coalesces subscriptions on both initial mount and reconnect.

<!-- doc-code: ambient names="bus" -->
```js
// Sequential calls use one round trip per topic:
const subscribeIndividually = async (ws, topics) => {
  for (const topic of topics) await bus.follow(topic);
};

// Recommended - one round trip per shard channel:
export const { subscribeBatch } = bus.hooks;
```

Single `follow` / `unfollow` keep their existing semantics; `followBatch` is purely additive. Refcount semantics for individual topics match `follow`: each call to `followBatch` bumps every input topic's refcount by 1, and only channel transitions trigger Redis traffic. Empty arrays no-op; duplicate topics in the input collapse to one refcount bump. A batch that would take the instance past `MAX_SHARDED_BUS_TOPICS` distinct topics is refused whole with `SHARDED_TOPIC_CAPACITY_EXCEEDED` and counts none of its topics; topics the instance already follows never count against the cap.

`bus.hooks.subscribeBatch` skips `__`-prefixed topics like the per-topic `subscribe` hook does, and skips topics this `ws` is already following so a duplicate batch from a flaky reconnect doesn't leak refcount. While the call that first counted such a topic is still waiting for Redis, a later `subscribe` or `subscribeBatch` on the same `ws` that skips it waits for that call and fails if it fails. A refused batch rejects the hook and records nothing on the socket, so the adapter denies the batch the way it denies a single subscribe whose hook throws. Both hooks do nothing for a socket whose `close` hook already ran.

#### Wire-batched publish (`publishBatched`)

`distributed.publishBatched(messages)` ships **one** SPUBLISH envelope per shard channel per call. Receivers fan out via `platform.publishBatched` so each follower sees **one** WebSocket frame per call.

<!-- doc-code: ambient names="a,b,c,distributed" -->
```js
distributed.publishBatched([
  { topic: 'chat:room1', event: 'msg',     data: a },
  { topic: 'chat:room2', event: 'msg',     data: b },
  { topic: 'audit:org1', event: 'created', data: c }
]);
// With shardKey: (t) => t.split(':')[0], this is two SPUBLISH envelopes
// (one to the 'chat' shard channel, one to 'audit') instead of three.
```

Options are the unsharded bus's: compression defaults off, `{ compress: true }` applies to all peers, and `coalesceKey` selects the last value across the whole call before shard splitting or `relay: false` filtering. Use `publishBatched` for bulk operations; `wrapped.batch(messages)` keeps N separate publishes and their individual compression choices. Every shard envelope is serialized and size-checked before any local delivery or Redis publish; an oversized envelope throws `RangeError` atomically and serialization errors propagate. All-local `relay: false` batches bypass the relay cap. The call then reserves relay queue room for all of its shard envelopes at once before delivering locally. It also throws `RangeError`, before any delivery, when the bus's relay queue cannot admit the whole call: when queued work leaves too little of the queue's 8,192 envelopes or 8 MiB for it, or, even on an idle queue, when its envelopes together exceed `max(8 MiB, maxEnvelopeBytes)` or number more than 8,192. The first kind clears once the queue drains; the second repeats on every attempt, so split such a call. Rejections increment `sharded_pubsub_batch_rejected_total{reason="oversized"|"serialize"|"queue_full"}`.

#### Options

| Option | Default | Description |
|---|---|---|
| `channelPrefix` | `'uws:sharded:'` | Prefix for sharded pub/sub channels |
| `shardKey` | `(topic) => topic` | Map a topic to a shard label. The channel is `channelPrefix + shardKey(topic)`. Default: identity (one channel per topic). |
| `maxEnvelopeBytes` | `1048576` (1 MB) | Bound inbound bus envelopes before `JSON.parse` and outbound relays after encoding. Oversized ordinary outbound relays are withheld and reported; local delivery remains intact. `publishBatched` preflights all shard envelopes and throws `RangeError` before any delivery if one exceeds the cap or the relay queue cannot admit them all. Must be a positive integer; an invalid value throws at construction. |
| `breaker` | - | Circuit breaker. With one, the bus publishes `degraded` / `recovered` on `__realtime` for it, shared with any pub/sub bus on the same platform and topic, and exchanges refetch requests on the `__realtime` shard channel, which the Redis user must be allowed (`&uws:sharded:__realtime` with the defaults). Subscribe connections to `__realtime` yourself, e.g. `platform.subscribe(ws, '__realtime')` in `open`; see [Refetch after lost pub/sub delivery](docs/redis-outages.md#refetch-after-lost-pubsub-delivery) |
| `allowSystemTopics` | `false` | When `false` (default), inbound envelopes addressed to `__`-prefixed topics are dropped. Closes the bus-injection class in shared-Redis deployments. Apps that legitimately bus-relay user-defined `__`-prefixed topics (rare) can opt back in with `true`. |

#### When to use which bus

| | `createPubSubBus` | `createShardedBus` |
|---|---|---|
| Redis version | any | 7+ |
| Topology | standalone or cluster | meaningful only in cluster |
| Channel model | one shared channel | per-topic (or per shard) |
| Subscription | every instance auto-subscribes | dynamic via `follow` / `hooks` |
| Best fit | most apps; broad-interest topics | many fine-grained topics with narrow audiences |

If you don't have a concrete cluster + fine-grained-topics use case, `createPubSubBus` is simpler and sufficient.

**Binary wire across the cluster.** Both buses forward the adapter's binary wire methods (`publishWire` / `sendWire` / `registerWireCodec`), so the cluster-backed cursor and presence plugins keep their compact binary frames instead of falling back to JSON. A stateless codec marked `shared: true` (the byte-identical world-snapshot tier, where every binary subscriber gets the same frame) additionally fans out cluster-wide automatically: a shared `publishWire` relays only the logical `{capability, event, data}` as JSON over the bus, and each receiving instance re-derives the codec by capability and runs its own native fan-out locally with its own per-process wire-id - the binary frame never crosses the bus. Register the codec on every instance through the bus-wrapped platform (`bus.wrap(platform).registerWireCodec(codec)`) at activate, so a relay-receiving instance can re-encode; one that registered it only on the bare platform, or not at all, delivers a correct JSON frame instead. On a multi-worker adapter every worker is such an instance. A registered codec whose `encode` throws on a relayed frame, or returns something other than a `Uint8Array`, `null` or `undefined`, does not lose the frame: every subscriber on that instance receives its JSON envelope, the next frame is encoded again, and the failure is reported as `EXTENSIONS-ERR-PUBSUB-RELAY-CODEC-FAILED` (`EXTENSIONS-ERR-SHARDED-RELAY-CODEC-FAILED` on the sharded bus) once per codec and failure kind per minute, with the rest of that minute counted in one summary event. Each bus tracks up to 1,024 active codec and failure-kind pairs. Further pairs receive JSON with failure reports dropped until a window opens. With that one registration a `shared: true` codec behaves the same on a single instance, across worker threads, and across a Redis-bus cluster, with no per-codec relay wiring. `publishWireBatch`, `sendWireBatch` and `publishGame` pass straight to the adapter, with the adapter's semantics, and are not relayed over Redis, so other instances do not receive them.

**Adapter platform contracts.** `createPubSubBus`, `createShardedBus`, `createNotifyBridge`, and `createPublishRateAggregator` validate the worker platform against an explicit capability contract during `activate(platform)` before opening any Redis subscriber or PostgreSQL `LISTEN` connection. Production uWS uses the default `PLATFORM_CONTRACT` from `svelte-adapter-uws/platform-contract`. For `createTestServer`, pass `platformContract: TEST_PLATFORM_CONTRACT`. For `svelte-adapter-bunserve` or another adapter, pass its declared contract. If a required capability is missing or has the wrong kind, `activate()` rejects with one `PLATFORM_ACTIVATION_FAILED` `TypeError` listing all failures. On the buses, batched, binary-wire, and coalesced receive lanes follow the declared contract instead of per-frame method probes, and relays for undeclared lanes fall back to plain publishes. `wrap()` preserves available methods and provides its own `topic()`, clock, RNG, HLC, `protection`, `closedWsAborts`, and `traceContext` fallbacks (plus `topicEpoch` when a replay tracker is attached before wrapping).

#### Distributed tracing

Tracing follows the Platform's tracing provider, the same condition under
which the adapter itself does trace work. When the Platform passed to
`wrap(platform)` / `activate(platform)` has one, a publish runs as a producer
operation, stores the validated W3C `traceparent` / optional `tracestate` of
that operation on the relay envelope, and the receiving instance delivers
locally inside a consumer operation parented on it. `batch` and
`publishBatched` are one producer operation per call; a publish that is not
relayed (`relay: false`, or a `publishWire` whose codec is not shared) opens
none. The context always comes from the Platform: the buses take no
`traceContext` publish option.

Without a provider the buses do no trace work at all: a publish reads no
context and relays an envelope without trace fields, and trace fields on an
inbound envelope are ignored. Envelopes without trace fields remain
valid, so mixed-version clusters interoperate. Even with a provider, delivery
without a valid carried context clears the subscriber's inherited context
for delivery and its async descendants, and creates no consumer operation. Trace fields stay outside
`data`: an application payload property named `traceparent` remains ordinary
application data and is never trusted as transport context.

Every instance drops an inbound envelope above `maxEnvelopeBytes` before
parsing, so when an envelope fits without its trace fields but not with them,
the bus relays it untraced and reports
`redis.pubsub.trace-context.omitted` (`redis.sharded-pubsub.trace-context.omitted`
on the sharded bus) once; the message is delivered, only the correlation is
lost.

---

## Replay buffer (Redis)

Redis-backed counterpart to the core `createReplay` plugin. Storage operations such as `publish`, `since`, and `seq` return promises; await them and handle backend failures when replacing the synchronous in-memory buffer. Messages survive restarts and are shared across instances.

Sequence numbers are incremented atomically via a Lua script (`INCR` + `ZADD` + trim in a single `EVAL`), so concurrent publishes from multiple instances produce strictly ordered, gap-free sequences per topic. When the buffer exceeds `size`, the oldest entries are removed inside the same Lua script - no second round trip required.

When a client requests replay, the buffer checks whether the client's last-seen sequence is older than the oldest buffered entry. If it is (the buffer was trimmed past the client's position), a `truncated` event fires on `__replay:{topic}` before any `msg` events, so the client knows it missed messages and can do a full reload. This also fires when the buffer is completely empty but the sequence counter has advanced past the client's position (e.g. all entries expired via TTL), and for any other seq the read cannot deliver between the client's position and the sequence counter: an entry stored corrupt (counted in `replay_corruptions_total`) or removed, in the middle of the range or at its newest end. Entries that `purgeUser` erased read the same way. As in the core replay plugin, position 0 means the client has seen nothing and is owed seq 1, so a replay from 0 reports `truncated` once the buffer no longer holds seq 1. To repair a buffer holding corrupt entries, call `clearTopic(topic)`: it drops the buffer and gives the topic a new epoch, so resuming clients reload instead of gap-filling; the recovery verifier counts such entries (see [docs/recovery.md](docs/recovery.md)). The final `end` also includes `truncated: true`; every `msg` and `end` echoes a supplied `reqId`, so clients matching concurrent requests receive both the history and its completeness signal.

> **Replay authorization.** Grant the socket access to the topic before calling `replay()`. The Redis and PostgreSQL stores use the adapter's `authorizeReplay` contract. A request that arrives during a subscribe waits for it to settle. The socket must hold the topic before and after `platform.checkSubscribe(ws, topic, { requireGrant: true })`, including when wire-subscribe authorization is disabled. A refusal sends `denied` on `__replay:{topic}` and resolves without a watermark. The adapter limits each socket to 64 concurrent requests and omits string request IDs longer than 256 UTF-16 code units. Forward client replay frames to the store so it can resolve pending subscriptions and return a terminal response. Use `resumeHook()` for adapter-managed recovery on subscribe, including plugin-owned topics. See [Authorize every extension call](#authorize-every-extension-call).

A narrower probe, `gap(topic, lastSeenSeq)`, returns `{ truncated, missingFrom }` for SSR loaders choosing between an incremental fetch and a full reload. On a counter-numbered topic it checks only the next seq, `lastSeenSeq + 1`. `gap(topic, 0)` always returns `{ truncated: false, missingFrom: null }` because a client with no position loads in full. At a nonzero position on a vacant topic, `gap()` reports truncation because the store cannot continue that cursor. Wire `replay()` on a vacant topic sends a plain `end` when the request omits the epoch, and an `end` with `truncated: true` when the supplied epoch is stale. Carry the epoch and use `read()` to verify that the store can continue a cursor. Await `publishOutcome()` for an explicit storage, retention and live-delivery result on either backend. [Replay publish outcomes](docs/replay-publish-outcomes.md)

#### Aggregate vs broadcast topics

Replay buffers track one sequence per topic, so the topic boundary is also the gap-detection boundary. Map topics to **aggregates** (`auction:a1b2`, `chat:room-7`, `doc:abc123`) rather than broadcast channels (`auctions:all`, `chat:everyone`). With one topic per aggregate, the buffer size budget covers a real history window per aggregate and gap detection is meaningful: if a client missed seq 14 of `chat:room-7`, you know exactly which room to refetch. With one broadcast topic, a hot aggregate can rotate the buffer past every other aggregate's history within seconds, so any reconnecting client looks "truncated" even when the aggregate they care about hasn't changed in an hour.

#### Setup

```js
// src/lib/server/replay.js
import { redis } from './redis.js';
import { createReplay } from 'svelte-adapter-uws-extensions/redis/replay';

export const replay = createReplay(redis, {
  size: 500,
  ttl: 3600  // expire after 1 hour
});
```

#### Usage

<!-- doc-code: ambient names="db,replay" -->
```js
// In a form action or API route
export const actions = {
  send: async ({ request, platform }) => {
    const data = Object.fromEntries(await request.formData());
    const msg = await db.createMessage(data);
    await replay.publish(platform, 'chat', 'created', msg);
  }
};
```

The buffer publishes the sequence and generation from the same durable write. Keep the `seq` and `epoch` of each numbered live frame together. A topic reset can reuse a sequence under a different generation. Pass the bus-wrapped platform (`bus.wrap(platform)`) to reach the clients of the other instances; on a multi-worker adapter that is required, because the adapter only accepts an external seq when something other than its own relay fans the frame out (see [Multi-worker adapters](#multi-worker-adapters)). A frame published without a buffer seq, such as the local fan-out `localFanoutOnStorageFailure` sends while storage is down, carries `seq: false`: a local counter value could move a client's watermark past entries the buffer still holds.

<!-- doc-code: ambient names="db,replay" -->
```js
// In +page.server.js
export async function load() {
  const messages = await db.getRecentMessages();
  return { messages, seq: await replay.seq('chat') };
}
```

<!-- doc-code: ambient names="replay" -->
```js
// In hooks.ws.js - replay() authorizes the topic and answers `denied` itself
export async function message(ws, { data, platform }) {
  const msg = JSON.parse(Buffer.from(data).toString());
  if (msg.type === 'replay') {
    await replay.replay(ws, msg.topic, msg.since, platform, msg.reqId, msg.epoch);
    return;
  }
}
```

#### Session resumption (`resumeHook`)

The adapter's WebSocket `resume` hook fires on reconnect when the client presents per-topic `lastSeenSeqs` from `sessionStorage`. `resumeHook()` returns a hook function that drives gap-fill across every topic the client cared about, in one line:

<!-- doc-code: ambient names="createReplay,redis" -->
```js
// src/lib/server/replay.js
export const replay = createReplay(redis);
```

```js
// src/hooks.ws.js
import { replay } from '$lib/server/replay';
export const resume = replay.resumeHook();
```

The returned hook accepts at most `MAX_RESUME_TOPICS` (10,000) own topics from the client's `lastSeenSeqs`, stops enumerating as soon as it detects overflow, and authorizes every accepted topic before any epoch-cache or store work. An oversized frame resumes only its accepted prefix, increments the label-free `replay_resume_topic_overflows_total` counter, and emits a throttled operator warning; client-controlled topic names never become metric labels. Postgres splits accepted epoch lookups into 1,000-topic query chunks. Per-topic buffer truncation detection still happens inside `replay()` - a client whose buffer rolled gets a `truncated` event on `__replay:{topic}` so it can do a full reload for that aggregate while other topics continue with incremental gap-fill.

Each resume runs at most 16 replay calls at a time. If one fails, the hook sends that topic an `end` frame with `truncated: true` so the client can reload it. The hook keeps successful watermarks for other topics. It reports `EXTENSIONS-ERR-RESUME-REPLAY-FAILED` at most once per minute per hook.

The hook also detects a topic whose seq space was **reset** since the client last saw it - a `clearTopic`, expired keys, a `maxTopics` eviction, or a botched reshard that drops the keys all restart the seq counter at 1. Each topic carries an epoch in a shared `replay:epoch:{topic}` key, co-located with `replay:seq:`/`replay:buf:` under the same hash tag so it travels with the slot on a reshard. As in the adapter, the epoch is an opaque random 32-bit integer compared only for equality, drawn when the seq space is created or recreated and never equal to the epoch it replaces; it carries no time and no count. The optional fifth argument `{ seq }` uses the application's sequence. See [topic limits, epochs and caller numbering](docs/replay-topics.md). The client tracks the epoch it last saw per topic and presents it back on resume; the hook compares it to the stored one. On a match it gap-fills as above. On a mismatch it skips gap-fill for that topic and emits a `rehydrate` event on `__replay:{topic}`, telling the client to drop its stale offset and re-read from scratch rather than be served the new, lower seq numbering as if it continued the old one. Read the stored epoch directly with `replay.currentEpoch(topic)` (async) or its in-process cache via `replay.cachedEpoch(topic)` (sync). The compare is strictly additive: a topic the client presents no epoch for is always treated as a match, so a client or deployment that never adopted the epoch resumes exactly as before.

The hook resolves the **covered watermark** - `{ [topic]: highestSeqCovered }` for every topic it gap-filled - and the adapter's replay-to-live cutover reads that return value. The adapter buffers live frames published while the resume is in flight (past the store read, before the connection joins live fan-out) and flushes them after cutover, skipping every frame the gap-fill already delivered: with the watermark the dedup boundary is exact, so a publish landing inside the resume window arrives exactly once - no gap, no duplicate. `replay()` itself resolves the same watermark for one topic: the highest seq it delivered, or `sinceSeq` when the client was already current and the stored seq counter confirms it. It resolves `undefined` when the replay was denied - and when the presented offset exceeds the counter, because the offset is client-controlled wire input and an unverifiable claim must never become a trusted watermark (frames below it would be silently skipped at the flush). A topic the hook did not gap-fill (a `rehydrate` mismatch, a denied replay, an unverifiable offset) is absent from the map, and the adapter falls back to its conservative pre-window floor for it.

For finer control - custom truncation handling, gathering several gap-fills before flushing, mixing in other resume work - compose by hand. A custom hook also assumes responsibility for bounding the hostile wire map; iterate and stop instead of materializing all entries with `Object.entries`. Keep returning the per-topic watermark so the cutover dedup stays exact:

<!-- doc-code: ambient names="replay" -->
```js
export async function resume(ws, { lastSeenSeqs, platform }) {
  const covered = Object.create(null);
  let accepted = 0;
  for (const topic in lastSeenSeqs) {
    if (!Object.prototype.hasOwnProperty.call(lastSeenSeqs, topic)) continue;
    if (accepted >= 10_000) break; // use a deployment-appropriate hard cap
    accepted++;
    const sinceSeq = lastSeenSeqs[topic];
    const seq = await replay.replay(ws, topic, sinceSeq, platform);
    if (typeof seq === 'number') covered[topic] = seq;
  }
  // ... your own resume work alongside replay
  return covered;
}
```

The same `resumeHook()` and the same reset-detection are available on the Postgres backend; the contract is uniform across all three backends (Redis sorted-set, Redis stream, and Postgres). Postgres keeps the per-topic epoch in an `epoch` column on the `svti_replay_seq` row rather than a separate key, written in the same statement as the seq, but `currentEpoch` / `cachedEpoch` / the `rehydrate` marker behave identically. See [Replay buffer (Postgres)](#replay-buffer-postgres).

#### Options

| Option | Default | Description |
|---|---|---|
| `storage` | `'sortedset'` | Backend: `'sortedset'` (default) uses ZADD; `'stream'` uses XADD. See [Stream backend](#stream-backend). |
| `size` | `1000` | Max messages per topic |
| `ttl` | `0` | Key expiry in seconds (0 = never). Every per-topic key, the epoch included, expires together after `ttl` seconds without a publish. |
| `maxTopics` | `100` | Max topics holding replay state, as in the core plugin; the least recently used topic (publishes and reads count) is evicted past it. One cap for every instance sharing the key prefix, the store being the one buffer. See [topic limits, epochs and caller numbering](docs/replay-topics.md). |
| `maxDataBytes` | `262144` | Per-message payload cap, applied by every replay backend (Redis sorted-set, Redis stream, Postgres) so the contract does not differ by which one a deployment runs. Rejects with `ReplaySerializationError`; on the Postgres store `publishBatch` enforces it too. Must be a positive integer - `NaN` and `0` are refused rather than silently disabling the cap. |
| `durability` | - | Set to `'replicated'` for per-publish replication signalling. See [Replicated durability](#replicated-durability). |
| `minReplicas` | `1` | Minimum replicas that must ack (only with `durability: 'replicated'`). |
| `replicationTimeoutMs` | `1000` | Replication timeout in ms. `0` waits indefinitely at Redis. The store closes its writer connection if the reply misses the client deadline of `replicationTimeoutMs` plus 5 seconds. |

#### Stream backend

`storage: 'stream'` dispatches to a Redis Streams implementation (`XADD`/`XRANGE`) instead of the default sorted-set one. Same external contract - the same `publish` / `seq` / `gap` / `since` / `replay` / `clear` methods, same `durability: 'replicated'` mode, same metrics. Two changes under the hood:

- Listpack encoding is more compact than sorted-set encoding for typical message shapes - meaningfully smaller memory for buffers in the thousands of entries per topic.
- Stream IDs are `<seq>-0` where `seq` is the same INCR counter the sorted-set backend uses. `XRANGE` against `(seq-0` filters natively by sequence number, so range queries skip the app-side scan the sorted-set backend does for some paths.

<!-- doc-code: ambient names="createReplay,redis" -->
```js
const replay = createReplay(redis, {
  storage: 'stream',
  size: 10000
});
```

Both backends use the same seq-counter key (`{prefix}replay:seq:{topic}`), epoch key (`{prefix}replay:epoch:{topic}`), last-use key (`{prefix}replay:used:{topic}`) and topic registry, but different buf-key prefixes (`replay:buf:{topic}` for sorted-set, `replay:streambuf:{topic}` for stream), so they can coexist on the same Redis without WRONGTYPE collisions. A single topic should pick one backend at startup and stay there; to switch an existing topic, use [`migrateReplayToStream`](#migrating-a-sorted-set-buffer-to-stream-storage).

Each stream entry stores only the `event` and `data` fields. The topic is not stored per entry - it is already the per-topic stream key, so writing it into every entry would be a redundant value (Redis stream `SAMEFIELDS` dedups field *names* but never *values*). The reader recovers the topic from the key, and entries written by older versions that still carry a `topic` field are read back unchanged.

Stream replay requires Redis 6.2+ or Valkey 7.2+. Reads use an exclusive `XRANGE` lower bound to return events after the caller's last sequence number.

**Persisted-envelope versioning:** stored replay entries are self-describing and independent of the frozen binary wire protocol. Redis sorted-set members are `{v: 1, seq, event, data}` JSON, Redis stream entries carry a `v: 1` field next to `event` and `data`, and Postgres stores row columns. A Redis reader treats an absent `v` (entries written before the field existed) as version 1 and drops an entry with any other version as a gap, counted by `replay_corruptions_total`. A schema change raises `v` and upcasts older versions on read, so history persisted with an unbounded `ttl: 0` retention stays readable without migration.

#### Migrating a sorted-set buffer to stream storage

`migrateReplayToStream(client, options?)` copies an existing topic's buffer from the default sorted-set storage to the stream storage. Because both backends share the `replay:seq:{topic}` and `replay:epoch:{topic}` keys, it copies only the message buffer - the seq high-water and the reset epoch are already correct for the stream backend, so resume-by-seq and resume-by-epoch keep working across the switch.

<!-- doc-code: ambient names="redis" -->
```js
import { createReplay, migrateReplayToStream } from 'svelte-adapter-uws-extensions/redis/replay';

// Migrate every sorted-set topic, capping each target stream at 10000 entries.
const { migrated, skipped } = await migrateReplayToStream(redis, { size: 10000 });
// migrated: [{ topic, entries, highWaterSeq }, ...]
// skipped:  [{ topic, reason: 'target-exists' | 'error', error? }, ...]

// Then point the deployment at the stream backend:
const replay = createReplay(redis, { storage: 'stream', size: 10000 });
```

It is non-destructive (the source sorted set is left in place - delete it yourself after verifying), idempotent per topic (a re-run skips a topic whose target stream already has entries), and discrete-command so it works on Redis Cluster.

| Option | Default | Description |
|---|---|---|
| `topics` | (all) | Migrate exactly these topics. Omitted: discover every sorted-set buffer via a cluster-aware `SCAN`. |
| `size` | `1000` | `MAXLEN ~` cap for the target stream. Match the `size` you pass to `createReplay`. |
| `force` | `false` | When the target already has entries, `UNLINK` it and re-migrate (recovery from a crashed run) instead of skipping. |
| `dryRun` | `false` | Report the plan without writing anything. |

A run that crashes mid-topic leaves a partial target stream; re-run with `force` (or pass that topic in `topics`) to repair it. The entry IDs change shape (a sorted-set score becomes a `<seq>-0` stream ID), so this is an opt-in switch rather than a transparent format change - migrate, verify, then point `createReplay` at `storage: 'stream'`.

#### Idempotent publish (stream backend only)

For producers that need at-most-once semantics under retry, the stream backend exposes `publishIdempotent`:

<!-- doc-code: ambient names="createReplay,order,platform,redis" -->
```js
const replay = createReplay(redis, { storage: 'stream' });

const { seq, isDuplicate } = await replay.publishIdempotent(platform, 'orders', 'created', order, {
  producerId: 'order-service',
  requestId: order.clientOrderId  // stable per-operation id supplied by the caller
});
```

On a fresh `(producerId, requestId)` tuple, the call performs the same INCR + XADD + broadcast as `publish()` and stashes `seq` in a per-(producer, topic) dedup hash. On a repeat tuple within `idempotencyTtl` (default 48 hours), the call returns the cached seq, skips the XADD, and skips the local broadcast - the original publish already broadcast to live consumers, and reconnecting consumers pick the entry up via `replay()` from the buffer. The `seq` counter only advances on fresh writes, so duplicate retries do not introduce gaps that would trigger false-positive truncation events on consumers.

The dedup cache key is `{prefix}replay:idmp:<producerId>:{<topic>}`. The braces around the topic are literal. When a producer ID containing `{` would route that hash to another Cluster slot, Redis uses `{prefix}replay:idmp2:{<topic>}:<pair>` instead. The suffix is `JSON.stringify([topic, producerId])`. Include both forms in exact-key ACLs. The same `requestId` can be reused across topics. Override the TTL per call via `opts.idempotencyTtl`, or globally via `idempotencyTtl` on `createReplay`.

On Redis 7.4+ / Valkey 9.0+ each dedup entry carries its own per-field TTL (`HPEXPIRE`), so the cache's memory bound is per entry - a busy producer's old request ids age out individually. On older servers the store detects this once and falls back to a whole-key sliding `EXPIRE`: still correct dedup, but the hash is then bounded by "ttl since that producer's last publish" rather than per entry.

This pairs with the durable task runner (`postgres/tasks`): a task that publishes to the replay buffer can pass its task id as `requestId` so worker-crash retries don't double-publish.

#### Replicated durability

For loss-sensitive flows (audit logs, financial events) opt in with `durability: 'replicated'`. `publish()` confirms each write with `WAIT minReplicas replicationTimeoutMs` on the master that took it: the write and its WAIT go out in one pipeline on a connection of the store's own, so the confirmation holds on a Redis Cluster too, and a burst shares one WAIT per master ([how a publish is confirmed](docs/replay-durability.md)). Call `replay.destroy()` to close the buffer's replication sockets during teardown. If fewer than `minReplicas` replicas ack within the timeout, `publish()` throws `ReplicationTimeoutError` and skips the local broadcast - the data is on the master only, and broadcasting would commit live consumers to state that could be lost if the master fails before replicas catch up.

<!-- doc-code: ambient names="order,platform,redis" -->
```js
import { createReplay, ReplicationTimeoutError } from 'svelte-adapter-uws-extensions/redis/replay';

const replay = createReplay(redis, {
  durability: 'replicated',
  minReplicas: 1,
  replicationTimeoutMs: 1000
});

try {
  await replay.publish(platform, 'orders', 'created', order);
} catch (err) {
  if (err instanceof ReplicationTimeoutError) {
    // err.ack, err.minReplicas, err.timeoutMs available for logging
    // The entry can already be stored. Use stream publishIdempotent for retryable writes.
  }
  throw err;
}
```

Once the write succeeds, the entry is in the buffer on the master. An ordinary `publish()` retry can append a second entry. For retryable writes, use stream-backed `publishIdempotent` with the same producer and request IDs. A dedup hit still runs WAIT and throws `ReplicationTimeoutError` until enough replicas acknowledge the entry. WAIT command errors count as breaker failures. A response with too few acknowledgements raises `ReplicationTimeoutError` and leaves the breaker healthy.

#### API

All methods except `cachedEpoch` are async (they hit Redis). The core plugin's `publish` / `seq` / `read` / `since` / `replay` / `clear` / `clearTopic` / `currentEpoch` / `cachedEpoch` keep their names and arguments (including optional `{ seq }` on `publish` and `epoch` on `read`/`since`/`replay`); `gap`, `purgeUser`, `resumeHook` and, on the stream backend, `publishIdempotent` are additions:

| Method | Description |
|---|---|
| `publish(platform, topic, event, data, options?)` | Store + broadcast; optional `{ seq }` uses caller numbering ([caller numbering](docs/replay-topics.md#caller-numbered-topics)). May throw `ReplicationTimeoutError` when `durability: 'replicated'`. |
| `seq(topic)` | Current sequence number |
| `gap(topic, lastSeenSeq)` | Probe for a buffer gap. Returns `{ truncated, missingFrom }` |
| `read(topic, sinceSeq, epoch?)` | Atomic `{ events, seq, epoch, complete }` snapshot; establishes an expiring vacant generation when empty (pass validated topic names) |
| `since(topic, seq, epoch?)` | Messages after a sequence, or `null` when `epoch` does not match the topic's generation |
| `replay(ws, topic, sinceSeq, platform, reqId?, epoch?)` | Send missed messages to one client; a stale `epoch` emits a single `end` with `truncated: true` |
| `currentEpoch(topic)` | Stored seq-space generation, an opaque random 32-bit integer; an empty topic receives an expiring vacant generation adopted by its first publish |
| `cachedEpoch(topic)` | Sync read of the epoch from the in-process cache (`0` until observed in this process) |
| `clear()` | Delete all replay data, epochs and the topic registry; a republished topic draws a new epoch |
| `clearTopic(topic)` | Clear one topic. A written topic starts a new epoch. An empty topic keeps its current epoch |
| `purgeUser(tenantId, userId)` | Erase one user's buffered messages (needs `forgetUserId`); returns the count removed, or rejects with `ERASURE_INCOMPLETE` (with `removed`) on storage, decode or extractor failure |
| `resumeHook()` | Returns a hook for the WebSocket `resume` export; see [Session resumption](#session-resumption-resumehook) |
| `publishIdempotent(platform, topic, event, data, options)` | Stream backend only: publish at most once per idempotency key; see above |

---

## Presence

Redis-backed counterpart to the core `createPresence` plugin. Backend operations, including `join`, `leave`, `list`, and `count`, are asynchronous; adapt synchronous in-memory callers to await them and handle failures. Presence state is shared across instances with cross-instance join/leave notifications via Redis pub/sub. Valkey (BSD-3) is the recommended cache backend; everything here is wire-compatible with both.

**Requires Redis 7.4+ or Valkey 9.0+.** Uses the per-field hash TTL primitive (`HEXPIRE` family) so staleness is enforced atomically by the server rather than by an application-side cleanup script. Redis shipped these commands in 7.4; Valkey shipped them in 9.0 (and pins `redis_version` at `7.2.4` forever while reporting its real version in `valkey_version`, so the activation probe is server-aware - a Valkey 9.0 server is accepted even though its `redis_version` reads `7.2.4`). `createPresence` runs `INFO server` on first use and throws on older servers; fall back to the in-memory `createPresence` from `svelte-adapter-uws/plugins/presence` for single-instance deployments on older servers.

> **Authorization:** same as the in-memory presence plugin - the plugin shows whoever subscribes to the topic. Gate topic-subscribe in your handler. The `select` callback only chooses which fields of `ws.getUserData()` to publish; it does not gate identity. See [Authorize every extension call](#authorize-every-extension-call).

With no `select`, presence copies only the configured `key` field into a roster entry, and only when its value is a string or a finite number; cursor copies only an own `id` the same way. Display names, avatars, profiles, the client address and everything else the upgrade hook returned stay on the server until a `select` names them. An explicit `select` is the application's own policy and its result is used as-is, so write it as an allowlist: `select: (ud) => ({ id: ud.id, name: ud.name })`. It receives the connection's userData unchanged, and what it returns is what peers see and what Redis stores. The in-memory plugins follow the same rule, so a roster keeps its shape when an app moves from one process to a cluster. The one exception is presence, which drops top-level `__`-prefixed, `constructor` and `prototype` names from the result: its cross-instance relay and its read-back from Redis drop them too, so the local join does the same and a user looks alike on every instance.

The `key` is part of the wire and storage shape: it becomes the property/hash-field name for the roster entry. It is therefore resolved from the selected data. Any selected key starting with `__conn:` is stored and broadcast under `__conn:user:<key>` so it can never equal a generated key. The default `select` never copies a credential-shaped or transport name such as `sessionId`, `email` or `ip`; with one of those as `key`, presence warns at construction and gives each connection its own `__conn:<factory scope>:<counter>` key instead of leaking the value through the roster key. Choose a non-secret identifier for multi-tab dedup, or use an explicit `select` only when the configured key is intentionally public.

#### Wire shape

Clients see three event types on `__presence:{topic}`. Mirrors the adapter's bundled `createPresence` plugin so a single client decoder handles both single-instance and cluster deployments:

| Event | When | Payload | Direction |
|---|---|---|---|
| `state` | Once on subscribe | `{[userKey]: data}` - flat snapshot of current presence | Server -> single connection |
| `diff` | Microtask-batched after joins / leaves / updates | `{joins: {[key]: data}, leaves: {[key]: data}, updates?: {[key]: changedFields}}` | Server -> topic subscribers |
| `heartbeat` | Per heartbeat interval | `{[userKey]: data}` - map of currently-known users (durable fields included, transient excluded) | Server -> topic subscribers |

`diff` collapses by key per-tick: if the same user joins and leaves in the same microtask, only the latest op survives on the wire. An identity-data change (same user re-joins with different `select()` output) appears as a `joins` entry carrying the new data, since clients overwrite their `Map.set` on the same key. A field-level `update()` (see below) appears under `updates[key]` carrying only the changed fields, which clients merge into the existing user; an `update` that collapses against a same-tick join is folded into the join roster instead (the roster already carries the durable fields).

Cross-instance traffic on the dedicated `presence:events:{topic}` Redis pub/sub channel is `{instanceId, topic, event, payload}` with `event` in `'join' | 'leave' | 'updated' | 'fields'` (`fields` carries a field-level `update()` delta as `{key, durable, transient}`). Member-hosting workers use private membership and revision fields on modern relays to keep their heartbeat and durable cache in commit order. A sync-only observer forwards live diffs without retaining a remote roster. After lost or reordered diffs, a fresh authorized `sync()` snapshot returns current membership and durable fields.

Joins are staged with full rollback on failure: local state is set up first, then the Redis hashes are written, then the WebSocket is subscribed. If any step fails (circuit breaker trips, Redis is down, WebSocket closed during an async gap), all prior steps are undone - local maps, the Redis state, and any buffered diff entry are reversed. Compensating join+leave ops on the same key in the same tick collapse to nothing on the wire.

**Storage layout.** `presence:topic:{topic}` is a hash keyed by `userKey` -> JSON `{data, ts}`; one field per unique user on the topic. It backs `list()` and `count()`. `presence:user:{topic}:{userKey}` is a hash keyed by `instanceId` (or generation-specific `instanceId:seq` and `grace:<owner>` fields when `grace > 0`) -> an opaque membership token; one field per live or held generation presenting this user. It is what `LEAVE_SCRIPT` consults to decide whether to broadcast a leave (no live or held field left after the script's `HDEL` means this instance was the last one). `presence:pending:{topic}` is a private hash keyed by `userKey` containing identity generations and committed-identity fences; it is excluded from public roster reads. When `grace > 0`, `presence:grace:{topic}:{userKey}` stores a colocated lease witness per held generation so a late expiry timer can announce the final departure once even after Redis auto-expires the public roster row, and reconnects or intentional leaves on any worker retire held leases atomically. Redis ACL key patterns must permit all four key families (`presence:*`) before upgrading. The per-field TTL on all hashes is set with `HPEXPIRE`, so a crashed instance's entries and expired grace leases auto-expire field-by-field without an application-side cleanup pass. Whole-key TTL is intentionally NOT set; the key implicitly disappears when its last field expires. The `{topic}` segment is a Redis hash tag, so all four hashes for a topic co-locate on one cluster slot and the join / leave / update / grace Lua scripts stay atomic on a Redis Cluster.

Leaves use an atomic Lua script (`LEAVE_SCRIPT`) that does `HDEL instanceId` on the per-user hash and counts the live fields left with `HKEYS`, which costs O(instances presenting that user). If none remain, it also `HDEL`s the userKey from the per-topic hash, publishes the leave event on the topic's event channel and returns 1, so peers learn of the leave in the same atomic step. Mass disconnect of N users is therefore O(N) Redis-blocked Lua time, regardless of the topic's total user count. `HLEN` is used neither here nor by `count()`: it keeps counting a field whose TTL has passed until the server's background expiry reclaims it, so a crashed instance's membership could suppress a leave or inflate the count. `count(topic)` counts the live fields of the per-topic hash on the server, O(users on the topic), and returns only the number. A closing connection writes its leaves before its close hook first awaits, outside the Redis client's shared in-flight pipeline budget, so a shutdown that closes every connection at once and exits without waiting still removes each entry and notifies peers.

Crashed-instance cleanup is implicit: the heartbeat refreshes per-field TTLs via `HPEXPIRE` on every tick, so an instance that stops heartbeating loses its presence entries field-by-field as Redis expires them. The previous heartbeat-driven CLEANUP_SCRIPT pass is no longer needed - the server (Redis 7.4+ / Valkey 9.0+) does the work in its background expiry task. Zombie cleanup of locally-dead WebSockets still runs on the heartbeat interval: each tick probes every tracked WebSocket via `getBufferedAmount()` and synchronously purges any whose call throws before the HPEXPIRE refresh runs. The heartbeat timer starts on the tracker's first `join` or `sync`, so a tracker created at startup and never used runs no timer.

#### Setup

```js
// src/lib/server/presence.js
import { redis } from './redis.js';
import { createPresence } from 'svelte-adapter-uws-extensions/redis/presence';

export const presence = createPresence(redis, {
  key: 'id',
  select: (userData) => ({ id: userData.id, name: userData.name }),
  heartbeat: 30000,
  ttl: 90
});
```

#### Usage

```js
// src/hooks.ws.js
import { presence } from '$lib/server/presence';

export async function subscribe(ws, topic, { platform }) {
  await presence.join(ws, topic, platform);
}

export async function close(ws, context) {
  await presence.hooks.close(ws, context);
}
```

#### Options

| Option | Default | Description |
|---|---|---|
| `key` | `'id'` | Field in the selected data for user dedup (multi-tab). The default `select` never copies a credential-shaped or transport name; with one here, presence warns and gives each connection its own key, so the value cannot leak as the roster property name. |
| `select` | the `key` field only | Extract the public roster data from userData; must return an object (`join()` throws a `TypeError` otherwise). The default copies only the `key` field, and only a string or finite-number value. An explicit `select` is used as-is apart from top-level `__`-prefixed, `constructor` and `prototype` names, so make it an allowlist. |
| `heartbeat` | `30000` | TTL refresh interval in ms; any value above 0. Unlike the in-memory plugin, `0` cannot turn it off, since without it every entry would expire after `ttl`. |
| `ttl` | `90` | Per-entry expiry in seconds. Entries from crashed instances expire individually after this period, even if other instances are still active on the same topic. |
| `maxFieldsBytes` | `8192` | Maximum serialized bytes in one update; oversized or unserializable updates are dropped. |
| `maxTotalFieldsBytes` | `65536` | Cumulative field budget per user, including serialized names and framing. An update exceeding it is dropped as a whole. |
| `maxTopicsPerConnection` | `100` | Maximum presence topics tracked per connection. Excess joins are ignored. For `grace`, `maxConnections`, `maxTopics` and `releaseHeld`, see [Redis presence grace and capacity](docs/factory-options.md#redis-presence-grace-and-capacity). |
| `topicThrottle` | `16` | Minimum diff batching interval in milliseconds; `0` flushes on the next timer turn. |
| `clientUpdateFields` | unset | Field names a client may write through a wire `presence-update` frame. Unset, a client frame writes nothing. Set, only the listed names are taken, and the list is also the whole rule for direct `update()` calls in place of the reserved-name guard; every listed name is one clients can write, and prototype and `__`-prefixed names are always left out. A non-array value throws at construction. See [Field-level updates](#field-level-updates). |
| `transient` | `[]` | Dynamic field names (set via `update()`) broadcast live but NEVER persisted to Redis and NEVER included in the `state` snapshot or heartbeat roster. A (re)joining or swept-then-readded client never inherits a stale value (e.g. a disconnected typer). Durable `update()` fields not listed here persist and ride the snapshot. See [Field-level updates](#field-level-updates). |
| `keyspaceNotifications` | `false` | Subscribe to the server's `__keyevent@*__:del`. When a per-topic presence hash is removed (its last field's TTL lapsed - the instance-died scenario), this instance's local subscribers receive an empty `state` event. See [Keyspace cleanup mode](#keyspace-cleanup-mode). |
| `binary` | `true` | Send presence frames as compact binary `0x03` frames to clients that negotiated `presence.protocol:1`, and the identical JSON frames to everyone else, as the adapter's presence plugin does. `false` forces JSON for every client. |
| `consistencyAuditIntervalMs` | `5000` | Interval in ms (`0` up to 2147483647) for the per-instance consistency auditor, a slow unref'd background check that this instance's per-topic member-count map and local reverse index agree on their distinct-user cardinality. Never runs on the hot path. A desync logs and counts under `redis.presence.local-index-desync` (soft); only one that persists across two consecutive audits of the same bounded window escalates to a deferred process restart. Set `0` to disable entirely; a negative or non-number value throws. |

#### API

| Method | Description |
|---|---|
| `join(ws, topic, platform)` | Add connection to presence. Rejects with `TypeError`, before retaining state, for a topic containing double quotes, backslashes or control characters. |
| `leave(ws, platform, topic?)` | Remove from a specific topic, or all topics if omitted |
| `sync(ws, topic, platform)` | Send list without joining. Ignores an invalid topic name before authorization or reads. |
| `update(ws, topic, fields, platform)` | Set dynamic fields on the present user as a field-level delta. See [Field-level updates](#field-level-updates). |
| `list(topic)` | Get current users |
| `count(topic)` | Count unique users |
| `metrics()` | Synchronous snapshot: `{ totalOnline, heartbeatLatencyMs, staleCleanedTotal }`. See [Metrics snapshot](#metrics-snapshot). |
| `flushDiffs()` | Drain the pending `diff` buffer synchronously. Use in graceful-shutdown paths or tests that need the diff to land before the await chain continues. |
| `clear()` | Deletes every instance's presence entries under this client's `keyPrefix`. Other instances keep tracking their members locally, but heartbeats cannot recreate deleted entries. Members must leave and rejoin to appear in the shared roster again. Use `destroy()` for [per-instance shutdown](#graceful-shutdown). |
| `destroy()` | Stop heartbeat and subscriber |
| `hooks` | `{ subscribe, message, unsubscribe, close }` - ready-made WebSocket hooks. Destructure for one-line `hooks.ws.js` setup. |

#### Field-level updates

`update(ws, topic, fields, platform)` sets dynamic fields on the present user (typing, a selection range, a lock map) as a field-level delta - only fields whose value actually changed are merged and broadcast, in the next `diff` under `updates[key]`. The update applies to the *user* (per dedup key), so any of a multi-tab user's connections, on any instance, may call it; a connection that is not present on the topic is a silent no-op.

<!-- doc-code: ambient names="platform,presence,ws" -->
```js
// typing on
await presence.update(ws, 'room', { typing: true }, platform);
// later: typing off + a durable color, in one delta
await presence.update(ws, 'room', { typing: false, color: '#f0a' }, platform);
```

Fields split into two kinds:

- **Durable** (the default) - persisted into the per-topic hash value (`{data, fields, ts}`), so a client that joins or reconnects later reconstructs them from the `state` snapshot, and the heartbeat roster carries them. Survives across instances; cleared only when the user fully leaves the topic.
- **Transient** (listed in the `transient` option) - broadcast live in the `updates` diff but NEVER persisted and NEVER included in the `state` snapshot or heartbeat. A (re)joining or swept-then-readded client therefore never inherits a stale transient value - a disconnected typer leaves no stuck `typing: true` anywhere in the fleet.

<!-- doc-code: ambient names="createPresence,redis" -->
```js
const presence = createPresence(redis, {
  key: 'id',
  select: (ud) => ({ id: ud.id, name: ud.name }),
  transient: ['typing']   // broadcast live, never snapshotted
});
```

A client sends its own field updates as `{ type: 'presence-update', topic, fields }` frames; `hooks.message` routes a parsed frame to `update()`. Such a frame writes nothing unless the app lists the names clients may write:

<!-- doc-code: ambient names="createPresence,redis" -->
```js
const presence = createPresence(redis, {
  key: 'id',
  select: (ud) => ({ id: ud.id, name: ud.name }),
  clientUpdateFields: ['typing', 'selection'],
  transient: ['typing']
});
```

A direct `update()` from server code can write any other name except the identity peers see (the key field, `id`, `userId`, `role`, `roles`, `userRole`, in any case or separator spelling; a configured key with no ASCII letters or digits after lowercasing reserves only its exact spelling), `__`-prefixed and prototype names, credential-shaped, personal-data and transport names such as `apiKey`, `email` or `ip`, and names longer than 64 characters. Outside production the first refusal of each identity name logs a warning. When `clientUpdateFields` is set it is the whole rule for server calls too: a server call then writes only listed names, and every listed name is one any client can also write for itself, so there is no way to let only the server write an identity name such as `role`. The identity in `select` is read once per connection, when it joins. A server-owned value that changes during a session, such as a promoted host, goes under a name of its own that is not reserved (`isHost`, say) and is written with `update()`; that works while `clientUpdateFields` is unset, because a server call may then write any unreserved name and a client none. With `clientUpdateFields` set, a server call writes only listed names, and clients can write those too. A dynamic field relayed by another instance or read back from Redis gets the same rule, so a forged relay message or a value written straight into Redis cannot add a dynamic field `update()` refuses. The identity data on those paths is screened like the local join's: only `__`-prefixed, `constructor` and `prototype` names are dropped from it. `list()` returns the same value as the `state` snapshot: the identity plus the durable fields.

Additive and wire-compatible: a deployment that never calls `update()` sends the byte-identical `{joins, leaves}` diff as before, and an old client ignores `updates`. The behavior mirrors the bundled in-memory `presence.update` / `transient` in `svelte-adapter-uws`, so the same client store handles both single-instance and clustered deployments.

#### Metrics snapshot

`presence.metrics()` returns a synchronous snapshot of in-memory state:

| Field | Description |
|---|---|
| `totalOnline` | Sum of unique-users-per-topic across all topics this instance is locally tracking. The same user in two topics counts twice; per-topic counts sum cleanly. |
| `heartbeatLatencyMs` | Duration of the most recent heartbeat tick in milliseconds, including Redis completion. While a refresh from an earlier tick is still outstanding on some Redis owner, the age of the oldest such refresh, so a stalled owner shows as a growing value. Useful as a rough Redis-health indicator. |
| `staleCleanedTotal` | Reserved for backward compatibility. Always `0` since per-field staleness is now enforced atomically by Redis via `HPEXPIRE` rather than by an application-side cleanup script. The field stays for callers that read it.|

With a `metrics` registry, `presence_total_online{topic="all"}` sums per-topic online user counts by mapped class; a user on two topics counts twice. `presence_heartbeat_latency_ms` is a gauge. The former `presence_stale_cleaned_total` counter is no longer registered.

Two additional counters track the diff-protocol behavior:

| Metric | Description |
|---|---|
| `presence_diff_frames_total{topic="..."}` | `diff` frames published to topic subscribers. Compared against `presence_joins_total` + `presence_leaves_total` it tells you how much per-tick coalescing the buffer is doing - the bigger the gap, the more bandwidth saved versus per-event broadcast. |
| `presence_diff_coalesced_total{topic="..."}` | Buffered diff entries overwritten by a later op in the same tick. A non-zero rate confirms the same-key collapse is working (e.g. a user reconnecting fast enough to leave-then-join in one tick). Zero is also a valid state under steady traffic. |

#### Self-preservation (mass-disconnect guard)

A correlated mass disconnect - an upstream network blip, a proxy restart, a
load-balancer hiccup - kills a large share of an instance's sockets in the
same instant. Those users are not gone; they are already reconnecting. Without
a guard, the next heartbeat tick would broadcast a leave for every one of them
and every roster in the fleet would flap empty and refill seconds later.

The guard is ON by default: when one heartbeat tick finds **`threshold`**
(default 15%) or more of the tracked sockets simultaneously dead - and at
least **`minPopulation`** (default 8) sockets are tracked, so a small
population cannot read as a ratio - the tick treats it as a network event and
**holds** those evictions: no leave is broadcast, and the held members'
cluster TTLs keep being refreshed, so a reconnecting client lands on an
unbroken roster entry instead of a leave/join flap. A held socket whose user
never reconnects is evicted for real when its hold expires (**`holdMaxMs`**,
default 90000). Individually-dying sockets below the threshold evict
immediately, exactly as before.

<!-- doc-code: ambient names="createPresence,log,redis" -->
```js
const presence = createPresence(redis, {
  key: 'id',
  selfPreservation: {           // true (defaults) | false | options
    threshold: 0.15,
    minPopulation: 8,
    holdMaxMs: 90000,
    onChange: (active, { held, total }) => log.warn('presence self-preservation', { active, held, total })
  }
});

presence.selfPreservation();    // { enabled, active, since, held } - sync, poll-safe
```

The deliberate trade: during a real mass departure that somehow arrives as
silent socket deaths (not clean closes - those bypass the guard entirely),
rosters show the departed for up to `holdMaxMs` longer. Stale-for-a-minute
beats flapping the whole fleet, and `selfPreservation: false` restores
unconditional immediate eviction. Observability: the
`presence_self_preservation_active` / `presence_self_preservation_held` gauges,
the `presence_self_preservation_activations_total` counter, the `onChange`
callback, and the synchronous accessor.

#### Keyspace cleanup mode

By default a sync-only observer (a connection that called `presence.sync()` to watch a room without joining it) only learns about leaves when the tracking instance broadcasts a `diff` with the user in `leaves`. If the tracking instance crashes, the broadcast never fires and the observer's UI shows stale data until the page is reloaded.

`keyspaceNotifications: true` closes that gap by `psubscribe`-ing to `__keyevent@*__:del`. The per-topic hash carries only per-field TTLs (no whole-key TTL), so the server removes the key the moment its last field's TTL lapses - i.e. once no instance is heartbeating the topic anymore (typically because the only tracker crashed). On that deletion this instance emits an empty `state` event on `__presence:<topic>` so local subscribers can replace their entire local map with "no one here." A deletion can race a fresh join that re-creates the key, so the handler re-checks that the key is still gone before emitting - a re-populated topic is never wrongly cleared.

<!-- doc-code: ambient names="createPresence,redis" -->
```js
const presence = createPresence(redis, {
  key: 'id',
  keyspaceNotifications: true
});
```

**Operator burden:** the server must be configured to publish keyevent notifications for deletions:

```
CONFIG SET notify-keyspace-events Eg
```

(or any flagset that includes both `E`, the keyevent channels, and the generic class `g` - e.g. `Eg`, `KEA`. `K` alone publishes only the keyspace channels, which this cleanup does not listen on.) Key deletion is the generic (`g`) class on BOTH Redis 7.4+ and Valkey 9.0+, so one flag works on either server. Redis accepts the `psubscribe` whether or not notifications are enabled, so the tracker reads the setting (`CONFIG GET notify-keyspace-events`) when it subscribes and reports `EXTENSIONS-ERR-PRESENCE-KEYSPACE-EVENTS-OFF` if the flags cannot deliver the deletion. A server that refuses `CONFIG`, as many managed services do, is not checked, and there a missing flag means the cleanup never fires. A `psubscribe` that fails - an ACL that denies `PSUBSCRIBE` or the `__keyevent@*__:del` pattern, or a dropped connection - is reported as `EXTENSIONS-ERR-PRESENCE-KEYSPACE-SUBSCRIBE`, and the rest of the tracker keeps working without the keyspace branch.

**Scope:** this fires when the per-topic hash `presence:topic:{topic}` is deleted - which the server does the instant its last field's TTL lapses (no live instances presenting any user on this topic). Per-field expiry that still leaves other users on the topic does NOT fire it (the topic is not empty); those stale entries simply drop out of `list()` / `count()` on the next query. Portability note: the hash-field-expiry event itself (`hexpired`) is class `h` on Redis but class `x` on Valkey, so this cleanup deliberately keys on the resulting key deletion (`del`, class `g` on both) rather than the field-expiry event.

#### Zero-config hooks

Instead of writing presence handlers manually, destructure `presence.hooks`:

```js
// src/hooks.ws.js
import { presence } from '$lib/server/presence';
export const { subscribe, message, unsubscribe, close } = presence.hooks;
```

`subscribe` handles both regular topics (calls `join`) and `__presence:*` topics (sends the current list, and resolves the denial reason when the caller may not observe the topic). `close` calls `leave`. The exported `subscribe` is marked as a plugin side effect, so it does not disarm an armed `authorizeWireSubscribe` server-grant gate for application topics; a wrapper function like the one below is app code, and the gate steps aside for it.

If you need custom logic (auth gating, logging), wrap the hooks:

```js
import { presence } from '$lib/server/presence';

export async function subscribe(ws, topic, ctx) {
  // Return a REASON to deny. A bare `return` yields `undefined`, which the
  // adapter reads as ALLOW - so a gate written that way lets every
  // unauthenticated socket straight through.
  if (!ws.getUserData()?.authenticated) return 'UNAUTHENTICATED';
  // RETURN the hook's result. It resolves to the platform's denial reason
  // when the topic is refused; discarding it subscribes the socket to a topic
  // the platform said no to and withholds only the roster.
  return presence.hooks.subscribe(ws, topic, ctx);
}

export const { close } = presence.hooks;
```

---

## Connection registry

The adapter's `platform.request(ws, ...)` is single-instance: it takes a local `ws` reference, so it only works against connections owned by the calling instance. `createConnectionRegistry` is the cluster-routed counterpart - a `userId -> {instanceId, sessionId, ts}` map in Redis plus a per-instance push channel that lets any instance route a request to whichever one currently owns a given user's WebSocket. To close every matching socket and fence late arrivals across replicas, use [Redis identity revocation](docs/redis-revocation.md).

#### Setup

```js
// src/lib/server/registry.js
import { redis } from './redis.js';
import { createConnectionRegistry } from 'svelte-adapter-uws-extensions/redis/registry';

export const registry = createConnectionRegistry(redis, {
  identify: (ws) => ws.getUserData()?.userId
});
```

Wire the open / close hooks so each connection is tracked cluster-wide:

```js
// src/hooks.ws.js
import { registry } from '$lib/server/registry';

export const open = registry.hooks.open;
export const close = registry.hooks.close;
```

The `identify` function returns the user identity for a WebSocket (return `null` / `undefined` for anonymous connections; the registry skips them). The registry reads the per-connection `WS_SESSION_ID` slot the adapter stamps on userData, so no other configuration is required.

#### Cluster-routed request/reply

<!-- doc-code: ambient names="actuallyDelete,registry" -->
```js
// From any instance:
const reply = await registry.request('user-123', 'confirm-action', { op: 'delete' }, {
  timeoutMs: 5000
});
if (reply.confirmed) await actuallyDelete();
```

The lookup resolves which instance currently owns `user-123`'s connection. If that's the calling instance, the request short-circuits to a local `platform.request(ws, ...)` - no Redis hop. Otherwise the request envelope ships across the per-instance push channel, the owning instance calls `platform.request` locally, and the reply ships back on the origin's push channel.

Wire envelopes (internal):

| Direction | Channel | Payload |
|---|---|---|
| Origin -> owner | `{prefix}__push:{ownerInstanceId}` | `{type:'request', ref, sessionId, event, data, replyTo, timeoutMs}` |
| Owner -> origin | `{prefix}__push:{originInstanceId}` | `{type:'reply', ref, data}` or `{type:'reply', ref, error}` |

`request(...)` rejects on:

- the target user being offline (no entry in Redis)
- the request timing out (`timeoutMs` exceeded)
- the owning instance reporting a handler error from its `platform.request`

Mid-flight migration (user reconnects to a different instance between lookup and reply) surfaces as a timeout on the origin; the owning instance's late reply lands on a missing pending entry and is dropped with a `push_late_replies_total` increment. See [Edge cases](#registry-edge-cases) below.

#### Storage shape

| Key | Shape | Notes |
|---|---|---|
| `{prefix}conns:{userId}` | Hash `{instanceId, sessionId, ts, attrs?}` | Most-recent-connection-wins. A second device on the same `userId` replaces the first; targeting from `request(...)` always reaches the most recent connection. `attrs` is a JSON-encoded snapshot of the optional `attributes(ws)` callback's return value - present only when `attributes` is wired and returns at least one value. |
| `{prefix}__push:{instanceId}` | Pub/sub channel | Each instance subscribes to its own channel. Inbound messages dispatch by `envelope.type`. |
| `{prefix}__registry-events` | Pub/sub channel | Shared across all instances. Carries `{type:'open' | 'close', userId, instanceId, attrs?}` envelopes so each instance can maintain a live secondary index for `sendTo(...)`. Skipped when no `attributes` option was supplied. |

Compare-and-delete on `close` removes a routing row only when its stored `instanceId` still matches this instance, preserving a connection that migrated to a peer. Each heartbeat refreshes only the matching instance and transport session. If the row is absent, a still-connected local user restores its captured registration, including attributes. This restores `request`, `send` and `sendCoalesced` routing within one heartbeat after a newer owner disconnects or expires, including registries without `attributes`. An older connection does not overwrite or renew a newer owner's row. A queued refresh is discarded if its local connection closes, is replaced, or is erased before Redis dispatch.

#### Options

| Option | Default | Description |
|---|---|---|
| `identify` | (required unless `identifyIdentity`) | `(ws) => userId | null`. Anonymous connections are skipped. `identifyIdentity: (ws) => ({ tenantId, userId }) | null` replaces it (configuring both throws): users are keyed by the exact tenant-qualified identity and `lookup`, `send`, `sendCoalesced` and `request` take that object ([tenant-qualified erasure identity](docs/tenant-erasure-identity.md)). |
| `attributes` | - | `(ws) => Record<string, string | number | boolean>`. Required for `sendTo(...)`. Captures per-user attributes at registration time for tenant- / role- / cohort-scoped broadcasts. Numbers and booleans are coerced to strings for index-key consistency; nested objects, arrays, and `null` values are dropped (shallow values only). |
| `keyPrefix` | `''` | Prefix prepended to all registry keys and channels. Stacks with the underlying client's `keyPrefix`. |
| `ttl` | `90` | Expiry in seconds. Allow at least `3 * heartbeat / 1000`. The default covers three 30-second intervals. After two missed beats the next refresh is due at expiry, so add headroom for delays. |
| `heartbeat` | `30000` | TTL refresh interval in ms. Each tick `EXPIRE`s every locally-owned entry. |
| `requestTimeoutMs` | `5000` | Default timeout for `request(...)` calls. Overridable per call via `options.timeoutMs`. |
| `breaker` | - | Optional circuit breaker for Redis ops. |
| `metrics` | - | Optional Prometheus metrics registry. |

#### API

| Method | Description |
|---|---|
| `lookup(userId)` | Resolve a userId to its current entry (`{instanceId, sessionId, ts}`) or `null`. |
| `request(target, event, data?, opts?)` | Cluster-routed request/reply. Resolves with the reply. |
| `send(target, topic, event, data?)` | Cluster-routed `platform.send` counterpart. Fire-and-forget. See [Targeted sends](#registry-targeted-sends) below. |
| `sendCoalesced(target, message)` | Cluster-routed coalesce-by-key send. Fire-and-forget. See [Coalesced sends](#registry-coalesced-sends) below. |
| `sendTo(criteria, topic, event, data?)` | Attribute-targeted broadcast across the cluster; resolves to the dispatched recipient count. Requires `attributes` option. See [Attribute-targeted broadcast](#registry-sendto) below. |
| `size()` | Count of users registered to THIS instance (local view, scrape-time). |
| `instanceId` | Stable id for this instance, also the name of its push channel. |
| `hooks.open` / `hooks.close` | Wire as ready-made WebSocket hooks. |
| `destroy()` | Stop the heartbeat timer and Redis subscriber. Once shutdown starts, `request`, `requestSession`, `send`, `sendCoalesced` and `sendTo` reject new calls with `REGISTRY_DESTROYED`. |

<a id="registry-targeted-sends"></a>

#### Targeted sends

`registry.send(target, topic, event, data)` is the cluster-routed counterpart to the adapter's `platform.send(ws, topic, event, data)`. Lookup resolves the owning instance, self-targeting short-circuits to a local `platform.send`, otherwise a fire-and-forget envelope `{type:'send', sessionId, topic, event, data}` ships on the owner's push channel.

<!-- doc-code: ambient names="registry" -->
```js
registry.send('user-123', 'notifications', 'incoming', { id: 42 });
```

Fire-and-forget: no Promise<reply>, no acknowledgement. Callers who need a delivery signal should use `request(...)` instead. A user offline at lookup-time silently drops with `push_sends_total{result="offline"}`. Mid-flight migration (user disconnects between lookup and arrival) drops on the receiver with `push_sends_total{result="late"}`.

<a id="registry-coalesced-sends"></a>

#### Coalesced sends

`registry.sendCoalesced(target, { key, topic, event, data })` is the cluster-routed counterpart to the adapter's `platform.sendCoalesced(ws, ...)` - one slot per `(connection, key)` tuple, latest-value-wins. Fire-and-forget; no reply path, no `Promise<reply>`.

<!-- doc-code: ambient names="registry" -->
```js
registry.sendCoalesced('user-123', {
  key: 'cursor:doc-7',
  topic: 'doc:7',
  event: 'cursor',
  data: { x: 410, y: 220 }
});
```

Routing follows the same shape as `request(...)`: lookup the owning instance, self-target short-circuits to a local `platform.sendCoalesced(ws, ...)`, otherwise a fire-and-forget envelope `{type:'coalesced', sessionId, key, topic, event, data}` ships on the owner's push channel and the receiver calls `platform.sendCoalesced` locally.

Per-`(connection, key)` replacement happens on the receiver via the adapter's existing coalesce semantics, so a duplicate or out-of-order envelope from a flaky link is collapsed on arrival rather than producing a stutter on the wire. Ordering is preserved within a `(user, key)` tuple as long as the user does not move instances mid-flight; instance migration triggers one transient out-of-order moment that the per-connection coalesce collapses on the new instance.

Best fit: targeted latest-value streams where the target is a *user*, not a topic. Cursor positions inside a doc, typing indicators between two users, presence-state pushes from a moderator to a single subscriber. Topic-broadcast coalesce (every subscriber sees the same stream) already works cluster-wide via `bus.wrap(platform).publish(...)` on either bus with per-receiver aggregation; this method covers the remaining gap.

<a id="registry-sendto"></a>

#### Attribute-targeted broadcast

`registry.sendTo(criteria, topic, event, data)` is the cluster-routed counterpart to the adapter's `platform.sendTo(filter, ...)`. Captures per-user attributes at registration time via the `attributes(ws)` option, indexes them in memory on every instance, and resolves a match into one envelope per owning instance. Keys are entirely user-defined - whatever you return from `attributes(ws)` is what `sendTo` can match against. Own scalar keys named `__proto__`, `constructor` and `prototype` work like any other key; inherited keys are ignored. `lookup().attrs` is a null-prototype record, including when empty, so inspect it with `Object.keys`, `Object.entries` or `Object.hasOwn`. The adapter's `platform.sendTo` examples use `userData.role === 'admin'`; the cluster version follows the same shape:

<!-- doc-code: ambient names="payload,redis" -->
```js
import { createConnectionRegistry } from 'svelte-adapter-uws-extensions/redis/registry';

const registry = createConnectionRegistry(redis, {
  identify: (ws) => ws.getUserData()?.userId,
  attributes: (ws) => {
    const ud = ws.getUserData();
    return { role: ud.role, region: ud.region };
  }
});

// Broadcast to every connection where attributes.role === 'admin':
registry.sendTo({ role: 'admin' }, 'alerts', 'warning', { message: 'High load' });

// Compound match (AND across keys):
registry.sendTo({ role: 'admin', region: 'eu' }, 'audit', 'created', payload);
```

`platform.sendTo(filter, topic, event, data)` accepts a filter function - functions don't serialize across instances, so the filter-function escape hatch is deliberately not lifted here. The cluster shape is shallow equality only: one literal value per attribute key, AND across keys. No regex, no array containment, no nested-object queries. Apps that need richer queries should publish to a dedicated topic and route their own broadcasts.

How it works:

1. Each instance maintains an in-memory secondary index: `Map<attrKey, Map<attrValue, Set<userId>>>` plus `userId -> attrs` and `userId -> instanceId` maps. Remote entries become due for revalidation `ttl` seconds after their last open event or authoritative Redis read; the next heartbeat revalidates them in batches of at most 100. `sendTo` uses the current index without awaiting Redis reads. Due attributes are removed before reads, and failed reads suppress remote cohort routing until a later bootstrap succeeds. A confirmed absent `lookup` removes the cached entry immediately; local connected sockets stay authoritative. A foreign owner retains its lease even during overlapping local connections, so closing the local socket cannot leave an unleased remote entry. Prefer opaque cohort identifiers over raw email or phone attributes.
2. Updates ride a shared `{prefix}__registry-events` Redis pub/sub channel. Every `hooks.open` publishes `{type:'open', userId, instanceId, attrs}` in the same MULTI that writes its `conns:` row, so a close of that socket is always published after it (a socket whose close hook runs before its open hook finishes is not registered at all); every successful close publishes `{type:'close', userId, instanceId}` (compare-and-delete already protects against a stale close from a previous owner). When that close comes from the most recent owner while the same user still has a socket on another instance, that instance restores the `conns:` row at once; a restore that writes the row, from that close or from a heartbeat, publishes the open from the same Redis script, so it is ordered before any newer open and the user stays reachable there. A restore that finds that instance's own row renews it and publishes the open the same way. A row a newer owner wrote meanwhile is left alone. Every event is published through the node that owns the user's `conns:` row (one node on Redis Cluster), so peers receive the events for one user in the order of the row writes.
3. When a new instance starts up, it bootstraps the index by SCAN-ing the existing `{prefix}conns:*` hashes and calling HGETALL on each to populate from the live registry state. Subscribe-first / SCAN-second keeps the bootstrap race-tolerant under set semantics.
4. `sendTo(criteria, ...)` resolves matching userIds via the local index, groups them by their owning instance, fires once per owning instance on the existing `{prefix}__push:` channel: `{type:'sendTo', criteria, topic, event, data}`.
5. Each receiving instance re-resolves matches against its own authoritative local index and calls `platform.send(ws, topic, event, data)` for each match. Authoritative-on-receiver matching tolerates one round of sender-index staleness from a fast user migration.

`sendTo` resolves to a recipient count: local sends that do not throw plus users in the sender index for each owner whose Redis publish succeeds. Zero means no recipient was dispatched. Remote counts describe dispatched targets, without acknowledgement: the receiving index can change and peers can disconnect before delivery. `push_sendto_recipients_total` records the same count, including local sends completed before an oversized remote envelope throws. `push_sendto_total` records one sender-side outcome per call:

| `result` label | Meaning |
|---|---|
| `ok` | At least one match resolved; envelopes published successfully (or only self-matches that delivered locally without Redis traffic). |
| `empty` | No matches resolved by the local index. The call no-ops. |
| `error` | At least one Redis publish failed; partial delivery still occurred for the successful publishes and any local self-matches. |

Eventual consistency caveats:

- **Mid-flight migration.** A user reconnecting on a different instance between the sender's index lookup and the receive can produce a single best-effort missed delivery while the registry-events channel propagates the migration.
- **Pubsub disconnect.** If the registry's subscriber connection drops, in-memory indexes will not update until reconnect; the `attrs` field on the Redis hash stays authoritative for `lookup(userId)`. The next call to `ensureSubscriber()` (e.g., on the next `hooks.open`) re-bootstraps via SCAN.
- **Topics outside the bus.** Only topics published via `platform.send`/`platform.publish` reach the receiving connections; matched users with no active subscription on the targeted topic still receive the event since `platform.send` is per-connection, not per-topic.

For exact targeting (audit log, billing, transactional broadcasts), use `request(...)` per userId or fan out via topic subscribers with the bus.

#### Metrics

| Metric | Description |
|---|---|
| `push_requests_total{result="ok|offline|timeout|error"}` | Outcomes for `request(...)` calls. `ok` is a successful reply; `offline` is a missing or local-ws-gone entry; `timeout` is no reply within `timeoutMs`; `error` is a handler-thrown error or a Redis publish failure. |
| `push_reply_latency_ms` | Histogram of request-publish to reply-receive in milliseconds (success path). |
| `push_registry_size` | Gauge: connections registered to this instance. Scrape-time, no continuous accounting. |
| `push_late_replies_total` | Counter: replies that arrived after their request expired or migrated. |
| `push_coalesced_total{result="ok|self|offline|late|error"}` | Outcomes for `sendCoalesced(...)`. `ok` is a successful cross-instance publish; `self` is a successful self-target; `offline` is a missing entry or local-ws-gone; `late` is a receive-side miss (sessionId not in the local map - target migrated/closed between dispatch and arrival); `error` is a Redis publish failure or a thrown `platform.sendCoalesced` on either side. |
| `push_sends_total{result="ok|self|offline|late|error"}` | Outcomes for `send(...)`. Same result space as `push_coalesced_total` - `ok` cross-instance, `self` short-circuited locally, `offline` entry missing or local-ws-gone, `late` receive-side miss after migration, `error` Redis publish or local `platform.send` threw. |
| `push_sendto_total{result="ok|empty|error|refused"}` | Outcomes for `sendTo(...)`. `ok` is "at least one match resolved, all publishes succeeded (or only self-matches)"; `empty` is "no matches resolved by the local index"; `error` is "at least one Redis publish failed." Per-call counter, not per-target - one `sendTo` produces exactly one increment regardless of how many matches it fans out to. `refused` counts an oversized remote envelope after local delivery. |
| `push_sendto_recipients_total` | Dispatched recipients: completed local sends plus sender-index users on owners with successful Redis publishes. Excludes throwing local sends and failed publishes; includes local sends before an envelope refusal. Remote delivery is unacknowledged. No user, cohort or topic labels. |

#### Registry edge cases

- **User reconnects to a different instance mid-request.** The origin's pending entry waits on the OLD instance's reply channel. The user's new connection won't reply on that channel; the request times out. Any late reply from the old instance after teardown lands on a missing pending entry and is silently dropped (`push_late_replies_total` increments).
- **Owning instance crashes between request publish and local `platform.request`.** Same shape as above - request times out. The Redis entry remains until the TTL expires (sliding heartbeat cleared by the dead instance), after which subsequent `request(...)` calls see `result="offline"` from the lookup.
- **Self-targeting** (the origin instance owns the user). Short-circuits to a local `platform.request(ws, ...)` without round-tripping Redis. One conditional in the dispatcher; not a special case at the API surface.
- **Anonymous connections.** `identify(ws)` returning `null` / `undefined` makes the open / close hooks no-op. Anonymous users are not addressable through the registry by design (unless they carry an app session - see below).

<a id="registry-request-session"></a>

#### Routing by app session

Pass a `sessionIdentify(ws)` option and the registry also tracks a `sessionId -> instance` owner map (a `regsess:{sessionId}` hash beside `conns:{userId}`, apart from the session store's `sess:` keys, so a `sessionIdentify` that returns the session-store token is safe), so `requestSession(sessionId, ...)` routes to whichever instance currently owns that session - the resume-aware counterpart of `request(userId, ...)`. It backs svelte-realtime's `live.push({ sessionId })` cluster routing.

<!-- doc-code: ambient names="createConnectionRegistry,redis" -->
```js
export const registry = createConnectionRegistry(redis, {
  identify: (ws) => ws.getUserData()?.userId,
  sessionIdentify: (ws) => ws.getUserData()?.sid   // opt-in
});

// From any instance, reach the exact session wherever it lives:
const reply = await registry.requestSession('sess-abc', 'reauth-required', { reason: 'rotated' });
```

The session map is **independent of userId**: a connection may carry a userId, a session, both, or neither, and an anonymous-but-sessioned connection (no userId) still registers and is reachable by session. It is **opt-in** - with no `sessionIdentify` option the registry writes no `regsess:` keys and the userId path is unchanged. Resume-aware by the same last-open-wins lifecycle as the userId path. Wire it into svelte-realtime with `live.configurePush({ remoteRegistry: registry })` - the realtime layer detects `requestSession` and routes `live.push({ sessionId })` / `live.notify({ sessionId })` cluster-wide; without it the sessionId target stays single-instance.

---

## Rate limiting

Redis-backed counterpart to the core `createRateLimit` plugin, using an atomic Lua script. Await `consume` instead of reading the synchronous core result; the shared limiter also exposes `peek`. Rate limits are enforced across all server instances with exactly one Redis roundtrip per `consume()` call. `budget: 'tenant'` shares the allowance across a tenant's principals; the default is `'principal'`. Principal buckets live under `v2:` keys holding a JSON `[tenantId or null, key]` tuple, so two tenants, or a tenant and the unscoped space, never share a bucket even when a key contains NUL; upgrading resets principal allowances and bans ([migration guide](MIGRATION.md#rate-limit-principal-identities-use-version-2-tuples)). See [tenant namespaces, weighted costs and configured caps](docs/tenancy.md).

> **Authorization:** rate limiting is anti-abuse, not authorization. Identity-based access checks still live in your handler. The two layers compose: gate auth first, then meter. See [Authorize every extension call](#authorize-every-extension-call).

#### Setup

```js
// src/lib/server/ratelimit.js
import { redis } from './redis.js';
import { createRateLimit } from 'svelte-adapter-uws-extensions/redis/ratelimit';

export const limiter = createRateLimit(redis, {
  points: 10,
  interval: 1000,
  blockDuration: 30000
});
```

#### Usage

```js
// src/hooks.ws.js
import { limiter } from '$lib/server/ratelimit';

export async function message(ws, { data, platform }) {
  const { allowed } = await limiter.consume(ws);
  if (!allowed) return; // drop the message
  // ... handle message
}
```

#### Options

| Option | Default | Description |
|---|---|---|
| `points` | *required* | Tokens available per interval |
| `interval` | *required* | Refill interval in ms |
| `blockDuration` | `0` | Auto-ban duration in ms (0 = no ban). For `maxBuckets`, `evictionSample` and `onEvict`, see [Redis rate limiter eviction options](docs/factory-options.md#redis-rate-limiter-eviction-options). |
| `keyBy` / `tenant` / `budget` | `'ip'` / adapter attribution / `'principal'` | Principal key, optional tenant resolver, and allowance scope (`'principal'` or `'tenant'`). Tenant mode requires an id and ignores `keyBy`; [scope and administration](docs/tenancy.md#one-allowance-per-tenant). A `keyBy: 'connection'` bucket belongs to the process that owns the socket: no other instance, worker or limiter shares its allowance or ban, and `reset` / `ban` / `unban` do not address it. |
| `refill` | `'window'` | Refill algorithm: `'window'` (fixed-window counter), `'sliding'` (sliding-window-counter), or `'gcra'` (leaky-bucket / GCRA). See [Refill modes](#refill-modes). |
| `localFloorOnStorageFailure` | `false` | Degraded mode for `consume()`: use an in-process rate limiter while Redis is unreachable (or the breaker is open) instead of rejecting the promise. `true` reuses `points`/`interval`; `{ points?, interval? }` sets a tighter per-instance budget. The floor mirrors the selected `refill` mode. |

> **Degraded verdicts.** Without the floor, a Redis outage rejects every `consume()` promise and the caller decides (usually fail-closed). With it, limits keep being enforced per instance with the same semantics (refill, `blockDuration` bans) - the worst case is N instances allowing N times the floor budget until the store recovers, which is why a tighter per-instance budget (`points / instanceCount`) is offered. Floor state never leaks back into Redis; admin ops (`reset` / `ban` / `unban` / `clear`) still reject while degraded. Floor-decided verdicts count in `ratelimit_storage_fallbacks_total` when a metrics registry is configured, and the first degraded verdict logs a one-shot warning.

> **`keyBy: 'ip'` behind a proxy.** In `'ip'` mode (the default) the bucket key is `userData.remoteAddress`, which the adapter resolves from `ADDRESS_HEADER` / `XFF_DEPTH`. If the server sits behind an address-rewriting proxy (a docker userland-proxy, an L4 load balancer, a non-XFF proxy) and `ADDRESS_HEADER` is unset, every client arrives as the same gateway address and the per-IP bucket collapses into one shared global bucket. Set `ADDRESS_HEADER` (and `XFF_DEPTH` for an X-Forwarded-For chain) so the real client IP is resolved, or pass an explicit `keyBy`. The limiter emits the one-shot `redis.ratelimit.proxy-collapse-risk` diagnostic on the first matching denial. It records only the private/loopback classification and configuration state; the IP value itself is omitted.

#### API

All methods are async (they hit Redis). The API otherwise matches the core plugin:

| Method | Description |
|---|---|
| `consume(ws, cost?)` | Attempt to consume tokens. `cost` must be a positive integer. |
| `peek(ws, cost?)` | Read-only: the verdict a `consume(ws, cost)` **would** return - `{ allowed, remaining, resetMs }` - without spending, initializing the bucket, or moving the allowed/denied counters. |
| `reset(key, tenant?)` | Clear a principal bucket, or the tenant aggregate selected by `tenant`. For principal buckets, pass `null` to `reset`, `ban` or `unban` to address the shared no-key bucket. Pass `keyBy(ws) ?? null` when forwarding a custom key. |
| `ban(key, duration?, tenant?)` | Manually ban a principal bucket or tenant aggregate. Supply a positive finite duration in milliseconds or pass `undefined` for the default. Redis checks the deadline on its own clock. A call that needs this check rejects with a storage or breaker error if Redis cannot answer. An unseen bucket starts with no allowance. |
| `unban(key, tenant?)` | Remove the corresponding ban |
| `clear(tenant?)` | Reset this budget/refill mode, optionally just one tenant |

#### Refill modes

`refill` selects the algorithm behind the limiter. Every mode is one atomic single-key roundtrip and shares the same `points` / `interval` / `blockDuration` / `keyBy` / `tenant` / emergency-scale behaviour; they differ only in how the budget refills. Each mode uses its own Redis key space, so switching modes never reads a foreign-layout bucket.

| `refill` | Behaviour |
|---|---|
| `'window'` (default) | Fixed-window counter. The whole bucket refills at once at the window edge, so it can admit up to **~2x `points` across an edge** - a full budget just before the edge plus a full budget just after (the classic fixed-window boundary burst). |
| `'sliding'` | Sliding-window-counter: weights the previous window by its remaining overlap, so admission does not jump at the edge. No boundary burst. |
| `'gcra'` | Leaky-bucket / GCRA: meters a smooth emission of one token every `interval / points` ms, tolerating a burst of up to `points`. No window edge, so no boundary burst. |

> **The fixed-window boundary burst.** In `'window'` mode a client can send a full `points` worth of traffic in the last instant of one window and another full `points` in the first instant of the next - up to ~2x the nominal rate concentrated across the edge - because the counter refills the whole bucket at once. That is fine for coarse anti-abuse metering (and it is what every prior release did). When you need the rate held smooth across window edges, choose `'sliding'` or `'gcra'`; `'gcra'` additionally paces admissions to one per `interval / points` ms.

#### Spend only on failure (a recipe)

`peek` plus `consume` compose into a failure limiter - admit every request, but charge a point only when the request actually fails (e.g. a rejected auth probe). Successful requests never spend budget; a burst of failures exhausts it and the gate closes:

<!-- doc-code: ambient names="handle,limiter" -->
```js
export async function message(ws, { data, platform }) {
  // Gate on the read-only verdict - this spends nothing.
  if (!(await limiter.peek(ws)).allowed) return; // over the failure budget: drop

  const ok = await handle(data);
  if (!ok) await limiter.consume(ws); // charge a point only on failure
}
```

`peek` reports the exact verdict the matching `consume` would return (including an active ban), so the gate is accurate without a wasted write; it never initializes the bucket and never moves `ratelimit_allowed_total` / `ratelimit_denied_total`.

#### Emergency scale (incident switch)

One shared factor retunes EVERY limiter on the same Redis - the application
limiters, the composite limiter below, and the upgrade-admission bucket - within
about a second, with no config rollout and no restart:

<!-- doc-code: ambient names="limiter" -->
```js
// During an incident: tighten every limit to 20% of its configured budget.
await limiter.emergency.set(0.2);            // expires after 1h by default
await limiter.emergency.set(0.2, { ttlMs: 0 }); // persistent (clear explicitly)
await limiter.emergency.clear();             // back to neutral
await limiter.emergency.get();               // currently stored factor (1 = neutral)
```

The factor lives at `v1:ratelimit-control:emergency` under the client prefix, outside every limiter's bucket keyspace, so any bucket name (including `emergency`) is an ordinary bucket and limiter `clear()` never touches the factor; clear it explicitly with `emergency.clear()`. A factor stored by an earlier version at `v1:ratelimit:emergency` keeps applying while no current factor is set, until it expires or `emergency.set()`/`emergency.clear()` replaces it; limiter `clear()` leaves it in place.

<!-- doc-code: ambient names="redis" -->
```js
// Ops script without a limiter instance: same shared key.
import { createRateLimitEmergency } from 'svelte-adapter-uws-extensions/redis/ratelimit';
await createRateLimitEmergency(redis).set(0.5);
```

How it behaves:

- **Effective budget = `max(1, floor(points * factor))`**, applied at check time. `0.2` tightens every limit to 20%; `2` doubles them. A bucket already holding more points than the tightened budget is clamped down immediately - a mid-window tighten applies now, not at the next refill.
- **Zero per-check cost.** Each instance reads the factor through a lazily-refreshed cache (at most one background `GET` per `refreshMs` window, default 1000ms) and passes it into the same one-roundtrip consume script as a plain argument. Propagation is bounded by the refresh window (~1s), and the cached read - not a key inside the script - is what keeps the check single-key and Redis Cluster slot-safe.
- **Survives the store going down.** The cached factor keeps applying on the in-process floor paths, so an incident clamp does not silently vanish exactly when Redis is unreachable. A blip on the refresh read keeps the last-known factor (fail sticky), and a corrupt stored value reads as neutral rather than denying all traffic.
- **Forgotten clamps expire.** `set()` applies a one-hour TTL by default; pass `{ ttlMs: 0 }` only when you want a standing factor.

#### Composite limits (`createCompositeRateLimit`)

A request is often bounded along several axes at once - the account it acts
for, the endpoint it hits, the action it performs. Checking those as separate
limiters races: a burst can pass one check on every in-flight request before
the other counters increment. The composite limiter consults every dimension
in ONE atomic script, most-strict-wins:

<!-- doc-code: ambient names="redis" -->
```js
import { createCompositeRateLimit } from 'svelte-adapter-uws-extensions/redis/ratelimit';

const limits = createCompositeRateLimit(redis, {
  dimensions: {
    account: { points: 100, interval: 60000, keyBy: (ws) => ws.getUserData().userId },
    action:  { points: 10,  interval: 1000,  keyBy: () => 'send-message' },
    ip:      { points: 300, interval: 60000, keyBy: 'ip' }
  }
});

const { allowed, tripped, remaining, resetMs } = await limits.consume(ws);
if (!allowed) {
  // tripped names the dimension that denied ('account' | 'action' | 'ip')
}
```

- **All or nothing.** A request is admitted only when EVERY dimension has budget, and consumes from all of them atomically - or from none, so a deny never skews the other counters. The verdict names the tripped dimension (declaration order decides when several would trip) and `remaining` reports every dimension's balance.
- **`keyBy` is required per dimension** - each dimension must count along its own axis; there is no shared default that could silently collapse the composite into one budget checked N times. A function's result is keyed as `createRateLimit` keys it: a number by its string form, `undefined` and `null` in one no-key bucket of the dimension, and an object, function or symbol makes `consume()` and `peek()` reject.
- **Per-dimension `blockDuration`** auto-bans just the dimension that tripped. `reset`, `ban` and `unban` take the dimension name first and apply the same principal-key and duration rules as the single limiter. `clear(tenant?)` scopes to one tenant's space. `clear()` with no argument clears every tenant. A tenant id must be a string without NUL or glob metacharacters.
- **`peek(ws, cost?)`** is the read-only companion: it reports the same `{ allowed, tripped, remaining, resetMs }` a `consume` would return, checking every dimension without writing to any bucket or moving a counter (the tripped dimension is named without consuming anywhere).
- **Redis Cluster:** every dimension key for a check shares one hash tag (per tenant), which is what makes the multi-key script legal - and means one tenant's composite buckets live on one shard. That is the standard trade for atomic multi-scope limiting; size budgets so a single hot tenant's check rate fits one shard.
- The emergency factor above scales every dimension, and `localFloorOnStorageFailure: true` gives the same all-or-nothing verdicts on in-process buckets while the store is down. Composite dimensions are fixed-window; per-dimension `refill` modes are not offered (use single-dimension `createRateLimit` with `refill` where a smooth mode matters).

---

## Broadcast groups

Redis-backed counterpart to the core `createGroup` plugin. Await membership changes; use `localMembers()` for sockets owned by this instance instead of the core group's `members()`. Shared membership makes groups work across multiple server instances. Local WebSocket tracking is maintained per-instance, and cross-instance events are relayed via Redis pub/sub.

> **Authorization:** the synchronous `onJoin` hook decides admission before subscriber creation, roster writes or event publication; the plugin itself does not authorize. Return `false` to refuse, a valid role to admit with that role, or `undefined` to admit with the requested role. Throwing rejects. Returning a Promise also rejects with the synchronous-hook error, so perform asynchronous authorization before calling `join()`. See [Authorize every extension call](#authorize-every-extension-call).

#### Setup

```js
// src/lib/server/lobby.js
import { redis } from './redis.js';
import { createGroup } from 'svelte-adapter-uws-extensions/redis/groups';

export const lobby = createGroup(redis, 'lobby', {
  maxMembers: 50,
  meta: { game: 'chess' }
});
```

Note: the API signature is `createGroup(client, name, options)` instead of `createGroup(name, options)` - the Redis client is the first argument.

#### Usage

```js
// src/hooks.ws.js
import { lobby } from '$lib/server/lobby';

export async function subscribe(ws, topic, { platform }) {
  if (topic === 'lobby') await lobby.join(ws, platform);
}

export async function close(ws, { platform }) {
  await lobby.leave(ws, platform);
}
```

#### Options

| Option | Default | Description |
|---|---|---|
| `maxMembers` | `1_000_000` | Maximum members allowed (enforced atomically); `Infinity` disables the cap |
| `meta` | `{}` | Initial group metadata |
| `memberTtl` | `120` | Member entry TTL in seconds. |
| `closedRetentionMs` | Permanent | Keep the closure for at least this long after closing. Across handles the longest requested deadline wins, including permanent closure. Use a unique name per room lifetime. Retire admission before closing and drain live handles on every worker before the deadline. |
| `onJoin` | - | Called after a member joins |
| `onLeave` | - | Called after a member leaves |
| `onFull`, `onClose` | - | `onFull` receives the requested role on capacity refusal. `onClose` runs when the group closes. |

#### API

| Method | Description |
|---|---|
| `join(ws, platform, role?)` | Add a member (returns false if full/closed). The join event is `{ role, count }`, where `count` is the cluster-wide live roster size returned by the atomic join script |
| `leave(ws, platform)` | Remove a member. The leave event is `{ role, count }`; after a successful atomic removal, `count` is the cluster-wide roster size. The local membership ends at once even when Redis cannot be reached; in that case the event reports the remaining local count, and the roster entry is retried by the heartbeat and otherwise expires after `memberTtl`. A second `leave()` for the same ws waits for a leave in progress; a `join()` waits for it for at most one heartbeat interval, so while Redis is slow enough that a leave outlasts that interval, `onLeave` for the old membership can fire after `onJoin` for the new one |
| `publish(platform, event, data, role?)` | Broadcast to all or filter by role |
| `send(platform, ws, event, data)` | Send to a single member |
| `localMembers()` | Members on this instance |
| `count()` | Total members across all instances |
| `has(ws)` | Check membership on this instance |
| `maxMembers` | The resolved member cap (read-only), including the default |
| `getMeta()` / `setMeta(meta)` | Read/write group metadata |
| `close(platform)` | Dissolve the group |
| `destroy()` | Stop the Redis subscriber |

---

## CRDT documents (cluster coordinator)

`createCrdtCluster` makes `svelte-realtime`'s `live.doc` / `live.map` / `live.array` documents work across a cluster. On a single process documents are correct without it; behind a load balancer two editors of one document land on different instances, and without coordination the instances never converge and each overwrites the others' persisted snapshot. Wire the coordinator onto the platform the same way as the other Redis plugins and the realtime layer detects it and routes through it automatically:

<!-- doc-code: ambient names="platform,redis" -->
```js
// hooks.server.js (or wherever you wire the Redis bus)
import { createCrdtCluster } from 'svelte-adapter-uws-extensions/redis/crdt';

platform.crdt = createCrdtCluster(redis);   // bus.wrap forwards it; realtime picks it up
```

What it does:

- **Per-instance replicas, no extra hop.** Every instance keeps its own replica of each locally-subscribed document and serves its own subscribers directly. There is no per-document owner that every edit round-trips through, and no single point of failure for serving reads.
- **Relay everything, converge everywhere.** Each applied update relays over a Redis channel (`{prefix}crdt:events`); every other instance applies the opaque bytes to its own replica and fans them out to its own subscribers. The merge is commutative and idempotent, so order and overlap do not matter - every replica converges. **Repair after a lost relay:** Pub/sub delivers at most once: a relay the breaker refused or Redis failed, and an update published while an instance's subscriber was reconnecting, never arrive by themselves. The coordinator records each such topic and, once the relay carries traffic again (the breaker closes or probes, the subscriber restores its channel, or a backoff retry starting at 1s and capped at 30s gets through), runs a two-way resync: it broadcasts the replica's full state when peers may lack local edits and asks every peer for its full state. The request carries a sha256 digest of the asking replica's full state, and a peer whose state matches answers empty, so a resync between converged replicas moves no document bytes. Because Redis accepts publishes made while peer subscribers are down without failing them, a round whose peers reported a different digest broadcasts the final merged state once when the round ends, and a non-empty resync reply arriving after its round closed can prompt a follow-up push when the merged state differs from what the peer sent. After a confirmed full-state push, a late reply to that round or an earlier one prompts another push only if it adds missing edits. The merge is idempotent, so a resync never harms a replica that lost nothing.
- **Snapshot writes use a cooperative lease.** Redis selects a writer per topic for `persistLeaseMs`. If that writer stalls after the lease check, its `persist.store` can finish after a successor's store and replace a newer snapshot. A cold join can recover missing edits by state-vector sync with a peer that still has them. If the overwritten snapshot held the last copy, sync cannot recover it. For durable protection against stale writes, have the backing store merge updates atomically or reject stale writes at commit time. Documents past the relay limit also follow the rules below. **Sync before the first write.** A replica holds only what reached it, so a newly acquired lease, or one renewed while a resync of the topic is running, first waits for a sync round with the peers, at most a third of `persistLeaseMs`. A round ends early once every peer answered on a standalone Redis, where PUBLISH reports how many instances received the request; on a Redis Cluster it waits the full window, except for a document past the relay limit (below). An instance whose own edits have not reached the peers rejects the write with code `CRDT_RELAY_PENDING` (the persistence schedule retries and the replica stays loaded) until Redis confirmed the relay or the resync that delivers them, so an instance leaving a document never discards the only copy of an edit. The same code rejects the write while the replica has not synced with the peers after the relay lost traffic (the breaker refused the round, or its request failed or Redis did not confirm it within the window), so a write never runs on a replica that could not ask its peers. A round whose request reached the peers ends when every peer answered or the window closed; a reply that is lost or arrives late does not hold up the write, and the replica merges it when it arrives or in the next resync. The holder renews its lease only when it stores, so the lease is newly acquired, with its sync round, after every gap between two stores of a document longer than `persistLeaseMs`: a document edited in bursts with idle pauses runs one round per burst. `acquirePersist()` keeps its boolean result; `acquirePersistDetailed()` resolves to `{ acquired, fresh }`: a new lease stays pending as fresh through rejected barriers and boolean `acquirePersist()` calls, and the first `acquirePersistDetailed()` result that acquires it reports `fresh: true` and clears it, so the document layer can merge the persisted snapshot before replacing it. The flag clears when that call returns, not when the write succeeds, so a caller that can still abort or fail its store keeps its own merge-pending flag until a store succeeds. **During a long Redis outage** a document that every local subscriber left stays in memory with its unstored edits: each store attempt fails, the document authority reports it through its `onError` once per attempt and topic and retries every `max(1s, debounceMaxWait)`, and the document is released after the first store that succeeds once Redis is back. Size memory and alerting for every document that can be left during an outage.
- **Cold-join freshness.** A persisted snapshot is only as fresh as the last debounced store, so a cold-loading instance loads the snapshot AND broadcasts a state-vector sync request; any instance holding the topic replies with exactly the structs the joiner lacks. Applying both is safe (idempotent merge), closing the staleness gap whenever a live peer exists.

> **Trust model (read this before a shared-Redis deployment):** the relay channel carries **document content in cleartext** between trusted instances. Two consequences, both the same trust boundary the pub/sub bus and the cursor/presence relays already assume - but documents raise the stakes because they are persistent collaborative state, not ephemeral cursors: (1) a relayed update is applied without re-running the per-document guard (a peer authorized its client's write before relaying), so anyone who can publish forged frames on the channel can inject edits; (2) anyone who can subscribe to the channel can read document updates, and a forged sync request pulls a document's full state on demand. The coordinator hardens the channel with a pre-parse size cap and an envelope-shape check and namespaces it under your key prefix, but it cannot make a shared Redis private. **Run the document relay on a Redis you control** (dedicated instance, ACL, or network isolation) - exactly as you would for any bus carrying application data.

Use the same prerelease on all workers. The bus carries updates in version 2 envelopes with base64 payloads. See [the CRDT upgrade steps](MIGRATION.md#redis-crdt-bus-envelopes).

Options: `persistLeaseMs` (default 6000ms; keep it above the document's `debounceWait`), `maxEnvelopeBytes` (relay message size cap, default 1 MB; a larger update or document state travels as base64 parts that each fit and are reassembled on the receiver, so use the same value on every instance; a receiver buffers 64 MiB of parts and 256 envelopes, at most 48 MiB from one peer, and when it is full the peer most over its fair share (the buffer split evenly between the peers with parts in it) gives way, the peer whose part is arriving included: an earlier peer with its least complete envelope, the arriving peer with the arriving envelope; a receiver that drops an envelope resyncs its topic), `breaker` (while open no relay is published; the refused topics resync once it closes), `onError` (relay-subscriber failures, and an envelope too large even for parts, code `RELAY_ENVELOPE_TOO_LARGE`, once per held document). **Documents past the relay limit.** A document the relay cannot carry even in parts (its part count times the part size passes 48 MiB of base64, a little under 36 MiB of state, or its topic name leaves no room for a part header) requires a synchronization check before persistence because each write replaces the stored snapshot. A stalled store call can outlive its lease. To reject stale writes after a handoff, the storage backend must enforce a generation check at commit or merge the incoming state. An instance whose local state cannot be pushed to the peers runs a resync round before each write and writes only when every peer answered that it holds the same state or nothing. The peers are the subscribers of the relay channel other than the instance itself, counted once its own subscriber received the request: on a standalone Redis as PUBLISH reports them, on a Redis Cluster as the sum of `PUBSUB NUMSUB` over every node, taken before and after the request, the larger one counting; a node that does not answer leaves the count unknown and the write rejects until the next attempt. Every counted subscriber has to answer, so a client subscribed to `{prefix}crdt:events` that is not a coordinator, holds the write back (it rejects and is retried) for as long as it stays subscribed. When a peer answers with a different state, or a sync request or reply for the document cannot be sent at all, the replicas can no longer be kept in sync. The instance that could not send, and the instance whose request it was answering, then reject `acquirePersist` for the document with `CRDT_RELAY_PENDING` (its `cause` the `RELAY_ENVELOPE_TOO_LARGE` error) until they restart. The requester is told even when its own replica already holds everything, since only a peer with the same state can say so. The coordinator's `onError` reports each such document once; the document layer's own `onError` reports every failed store attempt, every `max(1s, debounceMaxWait)`. The replica and its unstored edits stay in memory until the instance restarts, even if the state shrinks or every subscriber leaves, so count them when sizing memory; edits that were never stored are gone at that restart. Raising `maxEnvelopeBytes` (the same value on every instance) helps only when the topic name leaves no room; the part limit is fixed, so keep a document's state below it, for example by splitting it across documents. During a partial restart, an instance not yet restarted still answers a restarted one with the same report and stops it again. A resync sends a full document state only from a replica whose state differs from the one asking, and runs only after the relay lost traffic and on a newly acquired lease. Requires `svelte-realtime >= 0.6.0-next.9`.

---

## Smooth entities (cluster coordinator)

`createSmoothCluster` makes `svelte-realtime`'s server-authoritative `live.smooth` entities (prediction / reconciliation) work across a cluster. On a single process they are correct without it; behind a load balancer the clients of one topic land on different instances, and without coordination each instance ticks its own authority - double-applying commands and double-firing one-shot events. Wire the coordinator onto the platform the same way as the other Redis plugins and the realtime layer detects it and routes through it automatically:

<!-- doc-code: ambient names="platform,redis" -->
```js
// hooks.server.js (or wherever you wire the Redis bus)
import { createSmoothCluster } from 'svelte-adapter-uws-extensions/redis/smooth';

platform.smooth = createSmoothCluster(redis);   // bus.wrap forwards it; realtime picks it up
```

Why it is a single-owner relay (and not a converge-everywhere one like documents): the smooth authority's `apply(state, command)` step is single-writer, order-dependent, and NOT idempotent (it reseeds per command and fires one-shot events), so a naive N-instance fan-out would double-apply and double-fire. The coordinator implements `svelte-realtime`'s `SmoothCluster` contract with `ownershipVersion: 1` (`svelte-realtime >= 0.6.0-next.92`). Roll it out to every instance together: a coordinator that predates `ownershipVersion: 1` used other key names, so it neither sees nor respects these leases; stop the old instances before the new ones take traffic. What it does:

- **One owner per topic, numbered by epoch.** Tick ownership is a per-topic Redis lease (`smooth:lease:{<topic>}`, holding `<epoch> <instanceId>`). Each tenure gets an epoch, a decimal string minted in the same Lua call that takes the lease and greater than every earlier epoch of the topic: the larger of the topic's last epoch (`smooth:epoch:{<topic>}`) plus one and the Redis server time in microseconds, so the order holds even when Redis loses the counter (eviction, a restart without persistence, a failover that drops recent writes, as long as the servers' clocks agree to within the time a failover takes). The current holder ticks the topic, renews while it holds live entities and releases when its last local subscriber leaves. A tick already running when the holder stalls can resume after a successor takes over. The two processes can execute application code for the same topic. Redis checks the epoch on relayed output and snapshot writes. Keep external effects in `apply` idempotent if they can run twice. Renew and release name the epoch, so neither ever touches a successor's lease. Pass the held epoch to `acquireOwner(topic, heldEpoch)` to keep the matching live lease without extending it. After local demotion, expiry, forgetting a topic, or hot reload, realtime passes `null` and gets a new epoch even when its old Redis lease is still live. The one-argument form infers the tenure from the coordinator's local deadline. On owner death the lease expires, another instance acquires a fresh authority under a greater epoch, and clients re-sync - the same outcome as a single-instance server restart.
- **Commands forward; sync correlates.** A non-owner relays a client's command batch to the owner as one envelope (fire-and-forget, intra-batch order preserved). A cold-joining client's sync is a correlation-id request the owner answers with a targeted catalog reply.
- **Broadcasts fan out, acks target, Redis fences relayed owner output.** The owner publishes each update, event and removal once. Upgraded peers receive acknowledgements and sync replies through their own inbox. The coordinator uses the legacy channel for older recipients. See the [smooth channel rollout](MIGRATION.md#smooth-room-and-inbox-channels) for per-room routing with `roomTopics` and Redis 7+ shard routing with `shardedRooms`. Broadcasts, acks, sync replies and snapshot writes run as one Lua call that checks the live lease's epoch and instance when Redis executes it, so an owner that stalled past its lease, or whose writes waited in the ioredis offline queue through a disconnect, cannot publish stale output through Redis. A paused local tick can still resume after a handoff. The lease does not fence local side effects. A cell topic (`__smoothcell:<name>#<cell>`) uses the lease of `__smooth:<name>`, so base and cell frames share one epoch, key slot and ordered stream. Every owner frame carries its epoch and a per-topic sequence, so a receiving instance also drops frames from a replaced tenure and redelivered or regressing ones (author-exclusion alone is insufficient across instances). A topic has one script call in flight at a time, carrying every frame queued since the previous one (up to 1024 frames or 512 KiB), so a call that ioredis resends after a failover cannot be overtaken. While a call is stalled a topic queues at most 64 calls behind it and then drops the oldest, reported as [`EXTENSIONS-ERR-SMOOTH-RELAY-BACKLOG`](docs/errors.md#extensions-err-smooth-relay-backlog).

> **Trust model (read this before a shared-Redis deployment):** the relay channel carries **entity state and client commands in cleartext** between trusted instances - the same trust boundary the pub/sub bus and the cursor / presence / document relays already assume. A forwarded command is enqueued without re-running the per-topic guard (the forwarding peer authorized its client's command first), so anyone who can publish forged frames can drive an authority; anyone who can subscribe can read entity state, and a forged sync request pulls a topic's catalog on demand. The coordinator hardens the channel with a pre-parse size cap and an envelope-shape check and namespaces it under your key prefix, but it cannot make a shared Redis private. **Run the relay on a Redis you control** (dedicated instance, ACL, or network isolation) - exactly as you would for any bus carrying application data.

Options: `leaseMs` (per-topic ownership-lease TTL, default 10000ms; a grant guarantees the caller 98% of it, the rest absorbs clock rate differences between Redis and the instance; the realtime layer renews at most every three seconds or a third of the grant while it holds live entities), `maxEnvelopeBytes` (relay size cap, default 1 MB), `snapshotTtlMs` (warm-handoff snapshot TTL, default 3x `leaseMs`), `breaker`, `onError`. The realtime layer detects `platform.smooth` and routes through it automatically. An older `svelte-realtime` that calls it without epochs gets every such call refused, reported once as [`EXTENSIONS-ERR-SMOOTH-EPOCH-MISSING`](docs/errors.md#extensions-err-smooth-epoch-missing). The acquire script calls `TIME`, so a Redis ACL user needs `+time` besides script permission and the `smooth:*` keys; a failing acquire or renew is reported once per failure streak as [`EXTENSIONS-ERR-SMOOTH-LEASE-FAILED`](docs/errors.md#extensions-err-smooth-lease-failed). Redis replicates asynchronously: a failover can lose a lease Redis had just granted, and another instance can then take the topic while the first still holds it for up to one renewal interval (at most three seconds). Its relays are refused by the new primary, but its own local clients see its frames until its next renewal fails.

**Warm handoff (opt-in).** `createSmoothCluster` also exposes `writeSnapshot(topic, catalog, epoch)` / `readSnapshot(topic)`, the persistence behind `svelte-realtime`'s `live.smooth({ snapshot: true })`. With the opt-in on, the topic owner debounce-writes its catalog to `smooth:snap:{<topic>}` while it ticks, and the instance that takes over after the owner dies reads it on acquire and resumes each entity from its last state instead of resetting to `initial`. A write lands only while the tenure its epoch names holds the lease, so a replaced owner cannot overwrite its successor's state. Best-effort (breaker-guarded) and self-expiring via `snapshotTtlMs` - a live owner's snapshot never lapses because each write refreshes the TTL, and a dead topic's clears itself. Off unless the realtime layer enables it; the default `live.smooth` path never calls these.

## Topic broadcast-with-reply

`createTopicBroadcast` makes `svelte-realtime`'s `live.push({ topic })` / `live.notify({ topic })` work across a cluster. The adapter's `platform.requestTopic` fans a request out to every LOCAL subscriber of a topic and aggregates the replies; behind a load balancer a topic's subscribers span instances, so a single-instance fan-out reaches only the subscribers on the calling worker. This coordinator fans the request out to every instance, has each serve its own subscribers, and aggregates all replies back at the origin. Wire it onto the platform like the other Redis plugins and the realtime layer detects it automatically:

<!-- doc-code: ambient names="platform,redis" -->
```js
// hooks.server.js (or wherever you wire the Redis bus)
import { createTopicBroadcast } from 'svelte-adapter-uws-extensions/redis/topic-broadcast';

platform.topicBroadcast = createTopicBroadcast(redis);   // bus.wrap forwards it; realtime picks it up
```

How it stays correct AND fast (no multi-second floor on a primitive that usually resolves in milliseconds):

- **Fan-in over one shared channel.** Unlike the smooth relay (one owner answers) a topic broadcast is scatter-gather - the request rides a single channel every instance subscribes to (`{prefix}topic-broadcast:events`), each instance answers with its own local aggregate (an empty array when it has no subscribers), and the origin collects them all. Correlation-id envelopes, echo-suppressed by instance id, replies targeted at the origin.
- **Correct early-completion via instance presence.** Each coordinator records itself in a heartbeated Redis sorted set (single-slot via a `{...}` hash tag). The origin **always publishes** the request - presence decides only WHEN to stop waiting, never WHETHER to ask - and finishes as soon as every live instance has answered, falling back to the `timeoutMs` budget only when a recorded instance goes quiet. A peer whose presence write has not yet landed still receives the broadcast and is collected, so a just-joined instance is not dropped.
- **Partial-success throughout.** A subscriber or instance that does not answer in time simply does not contribute; it never fails the whole call.

> **Trust model:** like the other relays the channel carries the per-subscriber replies in cleartext between trusted instances, hardened with a pre-parse size cap and namespaced under your key prefix but not made private. Run it on a Redis you control.

Options: `keyPrefix` (stacks with the client prefix; for two coordinators on one client), `requestTimeoutMs` (default whole-fan-out budget, default 5000ms), `heartbeat` (presence refresh, default 10000ms), `presenceTtlMs` (live window, default `heartbeat * 3`), `maxEnvelopeBytes` (relay size cap, default 1 MB), `breaker`, `metrics`, `onError`. The coordinator uses `requestTopic`. The realtime layer detects `platform.topicBroadcast` and routes through it automatically (`svelte-realtime >= 0.6.0-next.42`).

## Durable alarm store

`createAlarmStore` makes `svelte-realtime`'s `live.alarm` survive a process restart and fire once cluster-wide. By default an alarm is an in-memory timer (it survives the room going idle within the process, but not a restart). This store persists each room's pending alarm so the realtime recovery poll can re-fire one an instance left behind when it restarted. Redis and Postgres backends, drop-in interchangeable behind the same seam:

```js
// hooks.server.js init - durable + cluster single-fire
import { createAlarmStore } from 'svelte-adapter-uws-extensions/redis/alarm-store';
// or: from 'svelte-adapter-uws-extensions/postgres/alarm-store'
import { configureAlarm } from 'svelte-realtime/server';

configureAlarm({
  store: createAlarmStore(redis),
  leader: () => leader.isLeader()   // reuse the same leader cron uses
});
```

The realtime layer owns timers and recovery; the store runs no background loop. Reserve with `nextGeneration(topic)`, then await `set(topic, at, meta, generation)`; it returns false for stale reservations. `get(topic)` and `due(now)` include exact decimal-string generations. `delete(topic, generation)` cancels only that current generation, preventing old writes from resurrecting cancelled alarms. `clear()` removes schedules and invalidates reservations while retaining generation history and retained executions. Before a handler runs, `claim(topic, generation)` atomically moves the schedule into retained execution storage and returns `{ attempt }` (null when already claimed or replaced); `complete` and `fail` settle only that exact attempt, and failures keep the original row with `errorClass: 'handler'` but no error text. PostgreSQL caps unresolved executions at 100000 per wire-topic tenant and Redis caps them per namespace. A full scope refuses the claim with `ALARM_CAPACITY` and keeps the schedule. Redis and PostgreSQL compact retired generation watermarks into 256 durable buckets. For existing Redis alarm namespaces, stop older writers before upgrading and call `compactHistory()` to reclaim settled history. Operators page `executions({ limit, after })`, read `getExecution(topic, generation)` and retry explicitly with `requeue(topic, generation, attempt, { at })`, which keeps the generation and increments the next attempt; a `claimed` record left by a crash needs `allowAbandoned: true`. Nothing expires or replays on its own; restrict these operator calls to trusted administrators, since topics and metadata carry tenant scope. See [generation contracts, executions, storage layout, rollout and recovery](docs/alarm-generations.md).

Options: `keyPrefix` (Redis; stacks with the client prefix) / `table` (Postgres; default `svti_alarms`), `dueBatch` (max alarms swept per poll, default 100), `autoMigrate` (Postgres, default true), `breaker`, `metrics`. Requires a realtime build that claims through `claim` and settles with `complete`/`fail`; stop old topic-only writers before adoption.

## Cursor

Redis-backed counterpart to the core `createCursor` plugin. Await `attach(ws, topic, platform)` before sending updates so subscription admission and the shared snapshot complete. Cursor positions are shared across instances via Redis. Each worker renews its stationary members every 30 seconds. Clients with roster expiry release a member after three missed renewals. Legacy workers and projections that cannot fit a single renewal frame (16 KiB or the configured Redis envelope limit, whichever is smaller) retain the join/remove lifecycle. Each instance throttles locally (same leading/trailing edge logic as the core), then relays broadcasts through Redis pub/sub so subscribers on other instances see cursor updates. Hash entries have a TTL so stale cursors from crashed instances get cleaned up automatically. A mover idle for that TTL announces its identity again before its next position update.

Out of the box the broadcast path is a 60Hz world-state tick: each topic delivers at most `maxMovers` (default 64) movers per `topicThrottle` window, each at its latest position. The cap counts local and peer movers together on each receiving instance, so adding instances does not raise what a subscriber receives per tick. Movers over the cap go out on later ticks in arrival order; a newer position for a waiting mover replaces the old one without losing its place, and `stats().moversDeferred` counts the mover-ticks held back. Set `maxMovers: Infinity` to send every mover each tick, or raise `topicThrottle` to 33 (30Hz) for a slower cadence. Each instance applies the cap to its own subscribers; it is separate from Redis relay limits and tenant budgets.

After the relay reconnects, each instance restores its local mover snapshots and reads each watched topic once to send a catalog and positions without resetting the client clock. This includes connections with an existing server-granted cursor subscription that request a snapshot. A live peer missing from the hash stays provisional for two snapshot intervals (100 ms with immediate snapshot writes); a confirming read removes it only if the hash still lacks it and no newer relay event arrived. Redis read failures retry without removing the peer. Failed local snapshot writes retry without waiting for more movement.

> **Authorization:** cursors broadcast whatever the caller publishes to whoever is subscribed. Gate topic-subscribe and topic-publish in your handler. See [Authorize every extension call](#authorize-every-extension-call).

With no `select`, a cursor's identity is only its own `id` (a string or finite number), in both the catalog/join frame and the Redis cursor snapshot. An explicit `select` defines the identity your UI needs and is used as-is, as described in [Presence](#presence).

#### Setup

```js
// src/lib/server/cursors.js
import { redis } from './redis.js';
import { createCursor } from 'svelte-adapter-uws-extensions/redis/cursor';

export const cursors = createCursor(redis, {
  select: (userData) => ({ id: userData.id, name: userData.name, color: userData.color }),
  ttl: 30
});
```

#### Usage

Cursor publishes go to the internal `__cursor:{topic}` channel. Clients receive those frames only if the extension has subscribed them server-side - the adapter's wire-level `__`-prefix gate intentionally denies client-sent `__cursor:` subscribe frames. Call `cursors.attach(ws, topic, platform)` from your "join room" RPC (mirroring `presence.join`); without it, every `update` fans out to an empty subscriber set.

`attach` validates the name first and throws a `TypeError` for one `update()` would reject (empty, longer than `maxTopicLength`, `__`-prefixed, or carrying a double quote, backslash or control character). It then authorizes: it runs the same `platform.checkSubscribe(ws, topic)` a wire subscribe would, and throws `SubscribeDeniedError` (`err.code === 'SUBSCRIBE_DENIED'`, `err.reason` carrying the platform's denial reason) without subscribing or emitting anything, also with `FORBIDDEN` when the socket held the room as authorization began and no longer holds it when it resolves. The live `__cursor:` subscription that `attach` (or an authorized `hooks.subscribe`) installs is also what gates the high-frequency `cursor` / `cursor-viewport` frames, so a socket that never attached, or whose subscription `detach` or `platform.unsubscribe` of the room withdrew, cannot write into a room, and the roster reads and catch-up bound to that subscription stop. That gate lives in `cursors.hooks.message`, so route inbound frames through it rather than calling `cursors.update()` yourself - see the handler below.

```js
// src/lib/server/rpc.js (or wherever you handle joinBoard / leaveBoard)
import { cursors } from '$lib/server/cursors';

export async function joinBoard(ws, { topic, platform }) {
  try {
    await cursors.attach(ws, topic, platform); // authorizes, subscribes ws, sends snapshot
  } catch (err) {
    if (err.code === 'SUBSCRIBE_DENIED') return { error: err.reason };
    throw err;
  }
}

export function leaveBoard(ws, { topic, platform }) {
  cursors.detach(ws, topic, platform);          // unsubscribes (only needed if the user stays connected)
}
```

```js
// src/hooks.ws.js
import { cursors } from '$lib/server/cursors';

export function message(ws, { data, platform }) {
  const msg = JSON.parse(Buffer.from(data).toString());
  // Route the frame through the plugin's own handler. That is where the
  // membership gate lives: it drops a `cursor` / `cursor-viewport` frame
  // for a topic this socket never attached to. Calling `cursors.update()`
  // directly skips the gate, and any connected socket can then write its
  // identity and position into any room. It also handles the client's
  // `cursor-snapshot` reconnect frame for free.
  cursors.hooks.message(ws, { data: msg, platform });
}

export function close(ws, { platform }) {
  cursors.remove(ws, platform); // uWS releases every subscription on disconnect; no per-topic detach
}
```

#### Options

| Option | Default | Description |
|---|---|---|
| `throttle` | `16` | Minimum ms between broadcasts per user per topic. 60Hz default matches the world-state tick so an individual cursor stays smooth at the per-peer wire rate. |
| `maxDataBytes` | `8192` | Maximum cursor data JSON size in UTF-8 bytes. Invalid JSON values, data deeper than 64 levels, and oversized updates are silently dropped. Must be a positive integer. |
| `maxTopicLength` | `256` | Positive maximum topic length in UTF-16 code units. `update()` drops longer names and `attach()` throws a `TypeError`. For `maxConnections` and `maxTopics`, see [Redis cursor capacity](docs/factory-options.md#redis-cursor-capacity). |
| `topicThrottle` | `16` | World-state tick rate in ms. Each topic emits at most one bulk frame per window, carrying the latest position of up to `maxMovers` movers. Raise to 33 (30Hz) for high-density rooms; 0 disables the tick. |
| `maxMovers` | `64` | Maximum movers, local and peer combined, delivered per topic per tick on this instance. Movers over the cap go out on later ticks in arrival order, at their latest position. `null` uses the default; `Infinity` removes the cap. No effect with `topicThrottle: 0`. |
| `minMove` | `0` (off) | Drop a move at ingest when the cursor has not moved at least this far (Chebyshev distance) from the position the subscriber last saw, so sub-pixel wobble is never fanned out or relayed across instances. A debounced settle delivers the final resting position once when movement stops, so a still cursor is never stranded at a stale point. Measured against the last broadcast position, so a slow drift still delivers every `minMove` units. |
| `position` | reads `data.x` / `data.y` | Extract the `{ x, y }` coordinate from cursor `data` for `minMove` and `viewport`. A frame with no extractable finite coordinate is always delivered. |
| `viewport` | off | `true`, or `{ enabled, padding, cell }`. Per-subscriber viewport culling: a subscriber that reports a viewport rect receives only the cursors inside it (plus `padding` overscan, default `256`, widened when zoomed out); `cell` (default `256`) sizes the spatial index. Off by default, and a viewport-enabled topic stays on the shared fan-out until a subscriber actually reports a rect (so enabling it globally is free on rooms with no reporters). Each instance culls its own subscribers over the combined local + peer cursor set, so a cursor that originated on another instance is culled exactly like a local one; no viewport rect ever crosses Redis. |
| `backpressure` | off | `true`, or `{ enabled, maxBufferedBytes }`. Skip a subscriber whose socket write buffer exceeds `maxBufferedBytes` (default `1048576` = 1 MiB) for the current tick; cursors are latest-value so a skipped subscriber catches up on the next tick. Bounds a slow or stalled consumer's send queue. Off by default. |
| `binary` | `true` | Send cursor frames as compact binary `0x03` frames to clients that negotiated `cursor.protocol:2`, and JSON to everyone else. Data that is not a numeric `{ x, y }` position falls back to JSON per frame. `false` forces JSON for every client, for example to keep the browser's WebSocket inspector readable. Same codec as the in-memory cursor plugin. |
| `dictionary` | `true` | Send `cursor.protocol:3` clients the short-id form: each cursor key is announced once, then referenced by a 1-2 byte per-connection id. Each capable subscriber's frame is encoded separately; on a single worker with hundreds of subscribers per topic, `false` keeps the one shared full-string encode. Ignored when `binary` is `false`. |
| `select` | the `id` field only | Extract user data to broadcast and persist alongside position. The default copies only an own `id` that is a string or finite number. An explicit `select` is used as-is, so make it an allowlist. |
| `ttl` | `30` | Per-entry TTL in seconds (auto-refreshed on each broadcast). Stale entries from crashed instances are filtered out individually, even if other instances are still active on the same topic. |
| `maxEnvelopeBytes` | `1048576` (1 MB) | Reject inbound cursor envelopes larger than this before `JSON.parse` runs. The inner topic is always validated against the `__` denylist (the module constructs its own `__cursor:` wrapper prefix), so no `allowSystemTopics` knob is needed here. Must be a positive integer; an invalid value throws at construction. |

#### API

| Method | Description |
|---|---|
| `attach(ws, topic, platform)` | Opt the connection into receiving cursor updates for `topic` (subscribes to `__cursor:{topic}` server-side and sends a snapshot). Required for any client to see cursor frames. |
| `detach(ws, topic, platform)` | Stop the connection from receiving updates for `topic`. Only needed for explicit leave; uWS handles disconnect cleanup. |
| `update(ws, topic, data, platform)` | Broadcast cursor position (throttled per user per topic). Throws `TypeError`, before retaining state, for a topic containing double quotes, backslashes or control characters; `snapshot()` ignores such a topic before authorization or reads. |
| `viewport(ws, topic, rect)` | Record a subscriber's viewport rect `{ x, y, w, h, zoom }` so viewport culling delivers only the cursors inside it. Auto-handled when you route a `{ type: 'cursor-viewport', topic, rect }` frame through `cursor.hooks.message`, or call it directly. |
| `viewportFor(ws, topic)` | The subscriber's last reported viewport rect for a topic, or `null`. |
| `remove(ws, platform, topic?)` | Remove from a specific topic, or all topics if omitted |
| `list(topic)` | Get current positions across all instances |
| `clear()` | Reset all local and Redis state |
| `destroy()` | Stop the Redis subscriber and clear timers |

#### Reducing cursor volume

For high-density boards, three opt-in reducers cut the per-peer wire volume without touching the zero-config path:

- **`minMove`** drops sub-threshold jitter at ingest (see Options).
- **`viewport`** culls each subscriber's frame to the cursors inside its reported rect. The client reports its rect with a `{ type: 'cursor-viewport', topic, rect }` frame (routed through `cursor.hooks.message`) or you call `cursors.viewport(ws, topic, rect)`; a subscriber that never reports a rect is never culled. On a cluster each instance culls its own subscribers over the combined local + peer cursor set, so a cursor from another instance is culled identically to a local one.
- **`backpressure`** skips a subscriber whose write buffer is over the cap for a tick, bounding a slow consumer's queue.

All three are off by default and combine; with none enabled the broadcast path is byte-identical to the shared world-state tick.

#### Stats

`cursors.stats()` returns a scheduler-health snapshot for operators:

| Field | Meaning |
|---|---|
| `flushes` | Total world-state ticks emitted. |
| `driftMeanMs` / `driftMaxMs` | Mean / max scheduling drift of the tick, in ms. |
| `dirtyTopicsCurrent` | Topics with pending moves awaiting the next tick. |
| `activeTopicsTotal` | Topics with at least one tracked cursor. |
| `jitterDropped` | Moves dropped by the `minMove` filter. |
| `viewportsReported` | Subscribers currently reporting a viewport rect. |
| `perSubscriberFlushes` | Ticks delivered via the per-subscriber walk (viewport or backpressure engaged). |
| `bpSkips` | Per-subscriber sends skipped because the socket buffer was over `maxBufferedBytes`. |
| `culledEntriesDropped` | Cursor entries withheld from a subscriber by viewport culling. |

---

## Dead-letter store (Redis)

A Redis-backed store for `svelte-realtime`'s outbound-webhook dead-letter queue. When an outbound webhook exhausts its retries, `svelte-realtime` retains the undeliverable event so an operator can inspect and replay it; by default that store is in-memory (per-instance). Use this one to make it **durable and shared across the cluster** - the dead-lettered events survive restarts and any instance's admin route can list and replay them.

```js
import { createDeadLetter } from 'svelte-adapter-uws-extensions/redis/dead-letter';
import { configureWebhooks } from 'svelte-realtime/server';

// hooks.ws.js init({ platform }) (or realtime({ webhooks: { deadLetter: createDeadLetter(redisClient) } }))
configureWebhooks({ deadLetter: createDeadLetter(redisClient, { max: 1000 }) });
```

The store implements svelte-realtime's asynchronous `DeadLetterStore`. Stop all writers before upgrading a Redis queue. Await `store.ready()` before serving `page()` or `count({ topic })` on an existing queue. Readiness rebuilds untrusted indexes from the retained data and invalidates stale cursors. The svelte-realtime admin route calls `ready()` before listing. `purgeUser` drops a user's records for `live.forget` when `forgetUserId: (record) => userId` is set. Its tombstone also drops deliveries in flight at purge time. Set `forgetTombstoneMs` (default `600000`) above your longest retry budget. Both stores declare `keyedAdd: true`. A capture with a `key` (1 to 256 characters) keeps one record per webhook, tenant and key, a repeat returns that record's id while it is retained, records expose `key`, and `add` settles within five seconds. Both stores expose `page({ topic?, limit?, maxBytes?, after? })`, returning `{ records, next }` in descending failure time and numeric ID order. Continue through empty pages until `next === null`. See the [dead-letter migration guide](MIGRATION.md#dead-letter-continuation).

| Option | Default | Description |
| --- | --- | --- |
| `max` | `1000` | Max retained records. Above it the oldest record of the tenant holding the most records is evicted, so no tenant's failures can evict another tenant's share (see below). |
| `ttlMs` | `0` | Drop records older than this many ms (0 = no TTL). Enforced on each write against the **server clock**, with a key-TTL backstop so an idle queue still self-cleans within `ttlMs` of its last write. Reads exclude expired records immediately. |
| `breaker` | - | Circuit breaker for fault isolation (`createCircuitBreaker`). |
| `metrics` | - | Registry for the `dead_letter_added_total{topic}` and `dead_letter_evicted_total` counters. |

Eviction is fair-share across tenants. A record's tenant is the scope its topic belongs to, the same one `purgeUser` and the forget tombstones use: `<tenant>` for an `@t/<tenant>/...` topic and `~` for every untenanted topic. Above `max`, each eviction removes the oldest record of the tenant holding the most records, so a tenant holding at most `max` divided by the number of tenants present never loses a record to another tenant's overflow: ten failures of a noisy tenant evict the noisy tenant's own oldest records, not ten of a quiet tenant's. Between equally large tenants, the one holding the oldest record pays, so a capture is never evicted while an older record of an equally large tenant exists. A malformed tenant topic counts in the scope `''`; a record stored by a release without this accounting gets the scope of its stored topic when the next capture rebuilds the accounting. `dead_letter_evicted_total` counts these evictions; it carries no label, and TTL expiry is not an eviction. The whole (bounded, low-volume) collection is co-located on one Redis Cluster slot via a `{dlq}` hash tag, so every operation stays single-slot. A capture inserts the record and its receipt atomically. Expiry backlogs and cap reductions run in batches of up to 100 removals per script. Legacy tenant accounting rebuilds from cursor pages under a short-lived repair token, so captures can resume after interruption and concurrent removals stay effective.

Retention never trusts the producer's `failedAt` stamp: eviction clocks off Redis's own `TIME`, and an implausible stamp (missing, zero, or in the server's future) is stored as the server's now. A producer with a skewed clock can neither mass-evict healthy records nor pin its own past the window - undelivered payloads can carry user data, so `ttlMs` is a real retention bound, not advisory.

A Postgres variant backs the same store in a `svti_dead_letter` table for deployments that keep durable state in Postgres:

<!-- doc-code: ambient names="configureWebhooks,pgClient" -->
```js
import { createDeadLetter } from 'svelte-adapter-uws-extensions/postgres/dead-letter';
configureWebhooks({ deadLetter: createDeadLetter(pgClient, { max: 1000 }) });
```

Same asynchronous interface and the options `max`, `ttlMs`, `breaker`, `metrics` and `forgetUserId`, plus `table` (default `svti_dead_letter`), `autoMigrate` (default `true`), and `cleanupInterval` (default `60000`); migrations run automatically unless `autoMigrate: false`. Migration version 3 adds the `svti_dead_letter_purges` table (`<table>_purges`), one erasure fence per tenant scope and user: `purgeUser` writes the fence and deletes the records in one transaction, and `add()` resolves `null` for a record of that user, in that scope, whose delivery started before the purge. A capture and a purge for the same tenant and user serialize under a transaction-scoped advisory lock, so a capture either commits before the purge deletes it or sees the fence; other users and tenants never wait on each other. Both transactions run at READ COMMITTED whatever the server or role default, so each sees what the other committed while it waited on the lock. Both sides read the database clock after the lock, and the delivery start is that clock minus the delivery's monotonic duration, so instances with skewed clocks agree. A fence lives 10 minutes, the in-memory store's window, and expired fences are deleted by the same bounded cleanup passes; a single delivery whose retries outlast it can still be captured. A capture runs in a transaction (INSERT, commit; a fenced capture takes the lock first). Retention uses database time and clamps `failedAt` at insert. Reads exclude expired rows immediately; write and idle cleanup use [bounded transactions](docs/postgres-retention.md) to delete expired rows and, beyond `max`, the oldest ids of the tenant holding the most records, with the same fair-share rule as Redis. Migration version 4 stores each row's tenant scope in a `scope` column (derived from the topic for rows that existed before it), adds an index on `(scope, svti_dead_letter_id)`, and adds the `svti_dead_letter_scopes` table (`<table>_scopes`): per-scope record counts and oldest ids that statement triggers on the record table keep exact for every INSERT, UPDATE, DELETE and TRUNCATE, including writes from outside the store. The triggers run as the writing role, so grant the runtime role SELECT, INSERT, UPDATE and DELETE on `<table>_scopes` in the same step as the migration ([migration guide](MIGRATION.md#dead-letter-eviction-is-fair-share-across-tenants)). A size trim reads those counts, then deletes the largest scope's oldest rows with the scope and the row count bound as values, so the plan walks the scope index for exactly those rows and never the whole record table; under the cap it deletes nothing. The triggers add one count upsert to each INSERT and one count update per scope to each DELETE. Every capture, `remove`, `clear`, purge and cleanup pass runs at READ COMMITTED, so concurrent writers of one tenant's count row wait for each other instead of failing with a serialization error under a `repeatable read` default. `ready()` checks the triggers and the function they call, and rebuilds the counts when they differ from the rows. Evictions count in `dead_letter_evicted_total` once their cleanup pass commits. `cleanupInterval` sets the maximum jitter delay; `0` disables idle cleanup, so fences that expire after writes stop need a later write. A pass that saw later writes, exhausted its budget, found another replica's pass or timed out on a lock queues one more, so the record count returns to `max` once writes stop. Call `destroy()` to stop maintenance. `add()` returns the committed row ID if cleanup fails or another replica owns it. Physical bounds can remain exceeded while successive passes drain a backlog. After a lost insert reply, repeating a keyed capture returns the retained ID. An unkeyed retry may duplicate the record. Migration version 5 adds `capture_key`, `capture_identity`, `capture_hash`, `data_bytes` and a unique partial index on `capture_hash`.

`summary().byTopic` is a null-prototype record on both backends, so a topic named `__proto__`, `constructor` or `prototype` gets its own count. Read it with `Object.keys`, `Object.entries` or `Object.hasOwn`.

---

## Replay buffer (Postgres)

The Redis replay buffer's methods, backed by a Postgres table, with three differences: it adds `publishBatch(platform, messages)`, which stores a burst of counter-numbered messages for one or more topics in a single round trip, and the store lifecycle `ready()` / `status()` / `destroy()`; it has no `publishIdempotent`; and it has no `durability` option. The `_seq` table updates a topic's sequence in the same statement that inserts its event. Concurrent counter-numbered publishes have no gaps or duplicates. `publish(..., { seq })` can write a higher caller-owned sequence with gaps, as on Redis.

Buffer trimming runs after a publish. Counter-numbered topics delete rows with `seq <= currentSeq - maxSize`. Caller-numbered topics count the retained rows and advance their retention floor to the highest sequence removed. If a trim fails, periodic cleanup (`cleanupInterval`) catches any excess rows later.

Gap detection is the Redis buffer's: any seq between the client's last-seen sequence and the sequence counter that the read cannot deliver - a trimmed head, a row removed in the middle of the range or at its newest end (including rows `purgeUser` erased), or an empty buffer - fires a `truncated` event before replay. Position 0 is owed seq 1, as on the Redis buffer. The rows and the counter come from one statement, so the check costs no extra round trip. The standalone `gap(topic, lastSeenSeq)` probe is also available with the same `{ truncated, missingFrom }` shape and the same scope (only the next seq; always clean at 0); the gap query uses the `(topic, seq)` index for an O(log n) seek rather than scanning the buffer.

> **Authorization:** same as the Redis replay buffer - `replay()` runs `platform.checkSubscribe(ws, topic, { requireGrant: true })` per topic, which with `authorizeWireSubscribe` armed passes only for a topic the connection holds (unless an app `subscribe` hook decides in legacy mode), and fails closed when the platform cannot authorize; a denied topic emits `denied` on `__replay:{topic}` and yields no history. See [Authorize every extension call](#authorize-every-extension-call).

The aggregate-vs-broadcast guidance from the [Redis replay section](#aggregate-vs-broadcast-topics) applies equally here - one topic per aggregate keeps the buffer size budget meaningful and gap detection actionable.

`resumeHook()` is available with identical semantics to the Redis backend, including per-topic reset detection; see [Session resumption](#session-resumption-resumehook). Each topic carries an epoch in an `epoch` column on the `svti_replay_seq` row: an opaque random 32-bit integer drawn whenever the seq space starts or resets (`clearTopic`, a publish creating the topic's row, or a server-side `read`/`currentEpoch` establishing a vacant generation adopted by the first publish), as on Redis. On resume the hook compares the client's presented epoch to the stored one: a match gap-fills, a mismatch emits a `rehydrate` event on `__replay:{topic}` so the client re-reads from scratch rather than being served the restarted numbering as if it continued the old one. The compare is strictly additive - a topic the client presents no epoch for is always a match. Read the stored epoch with `replay.currentEpoch(topic)` (async) or its in-process cache via `replay.cachedEpoch(topic)` (sync). Upgrading an existing table to schema version 5 requires stopping older writers first and granting `EXECUTE` on `<table>_next_seq` when using `autoMigrate: false` ([migration guide](MIGRATION.md#replay-publish-validation-and-caller-numbering)). `maxTopics` bounds the topic rows as on Redis, and with a `ttl` the cleanup deletes the row of a topic idle for longer; see [topic limits, epochs and caller numbering](docs/replay-topics.md).

#### Setup

```js
// src/lib/server/replay.js
import { pg } from './pg.js';
import { createReplay } from 'svelte-adapter-uws-extensions/postgres/replay';

export const replay = createReplay(pg, {
  table: 'svti_replay',
  size: 1000,
  ttl: 86400,       // 24 hours
  autoMigrate: true  // apply versioned migrations
});
```

#### Schema

Automatic migration creates the base table below and its versioned constraints/indexes. Use `migrate()` for the complete schema when managing DDL separately:

```sql
CREATE TABLE IF NOT EXISTS svti_replay (
  svti_replay_id BIGSERIAL PRIMARY KEY,
  topic TEXT NOT NULL,
  seq BIGINT NOT NULL,
  event TEXT NOT NULL,
  data JSONB,
  created_at TIMESTAMPTZ DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_svti_replay_topic_seq ON svti_replay (topic, seq);
CREATE INDEX IF NOT EXISTS idx_svti_replay_created_at ON svti_replay (created_at);
CREATE TABLE IF NOT EXISTS svti_replay_seq (
  topic TEXT PRIMARY KEY,
  seq BIGINT NOT NULL DEFAULT 0,
  epoch BIGINT NOT NULL DEFAULT 0
);
```

The `epoch` column carries the per-topic seq-space epoch used by `resumeHook()` and `read()`. Schema versions 1 through 5 add `epoch` and `user_id` (v1), the unique `(topic, seq)` identity index (v2), `last_used_at` for `maxTopics` LRU eviction (v3), `vacant_until` for vacant topic generations (v4), and `caller_floor` plus `<table>_next_seq` for caller-numbered topics (v5). `postgresMigrations({ store: 'replay' })` returns the exact SQL, and [schema transitions](docs/postgres-support.md#schema-transitions-and-readiness) lists the full additions.

#### Options

| Option | Default | Description |
|---|---|---|
| `table` | `'svti_replay'` | Table name |
| `size` | `1000` | Max messages per topic |
| `ttl` | `0` | Row expiry in seconds (0 = never). A topic not published for longer also loses its `svti_replay_seq` row. |
| `maxTopics` | `100` | Max topics holding replay state in the table, across every instance; the least recently used topic (publishes and reads count) is evicted past it ([topic limit](docs/replay-topics.md)) |
| `autoMigrate` | `true` | Apply the versioned schema migrations automatically; `false` only validates an externally migrated schema on `ready()` ([readiness](docs/postgres-support.md#schema-transitions-and-readiness)) |
| `cleanupInterval` | `60000` | Maximum jitter delay between bounded cleanup passes in ms (0 disables); [retention limits](docs/postgres-retention.md) |

#### API

Same as [Replay buffer (Redis)](#api-3) - including `currentEpoch(topic)` / `cachedEpoch(topic)` and the per-topic reset detection - plus `publishBatch(platform, messages)` (one atomic statement for `[{ topic, event, data }]`, per-topic seqs in caller order, rejected whole with nothing stored when one payload cannot be serialized), `ready()` / `status()`, and:

| Method | Description |
|---|---|
| `recheck()` | Re-validate the live PostgreSQL schema against the expected contract |
| `destroy()` | Stop the cleanup timer |

`clearTopic(topic)` deletes the topic's data rows and resets the `svti_replay_seq` row to `0`. A written topic receives a new epoch. Repeated clears of an empty topic keep its current epoch, and the next publish continues under it. `seq(topic)` returns `0` for a cleared topic. The Redis backends behave the same way. `clear()` deletes every row of both tables; a republished topic draws a new epoch.

---

## LISTEN/NOTIFY bridge

With a tracing provider, notifications carrying a valid trace context start a
consumer operation under that parent. Notifications without one clear the
listener's inherited context for delivery and any bus relay or async work.

Listens on a Postgres channel for notifications and forwards them to `platform.publish()`. You provide the trigger on your table - this module handles the listening side.

Uses a dedicated session outside the pool. Await initialization and shutdown; use a direct or session-pooled DSN. Startup confirms the session with a probe notification sent through the client's query route, and rejects with code `PG_NOTIFY_SESSION_UNSTABLE` behind transaction or statement pooling, or when the query route reaches a different database or a read-only standby. See [notification lifecycle and session budgets](docs/postgres-support.md#notification-sessions-and-shutdown).

> **Authorization:** the bridge forwards every NOTIFY payload from Postgres straight to `platform.publish()`. The trigger that emits the NOTIFY is the trust boundary - if your trigger fires on every row mutation regardless of tenant, the published topic must encode the tenant so subscribers see only their own data, AND your subscribe gate must enforce that tenants only subscribe to their own topics. Treating a NOTIFY payload as "already authenticated because it came from the DB" is incorrect; the DB does not know who is subscribing. See [Authorize every extension call](#authorize-every-extension-call).

#### Setup

```js
// src/lib/server/notify.js
import { pg } from './pg.js';
import { createNotifyBridge } from 'svelte-adapter-uws-extensions/postgres/notify';

export const bridge = createNotifyBridge(pg, {
  channel: 'table_changes',
  parse: (payload) => {
    const row = JSON.parse(payload);
    return { topic: row.table, event: row.op, data: row.data };
  }
});
```

#### Usage

```js
// src/hooks.ws.js
import { bridge } from '$lib/server/notify';

export async function init({ platform }) {
  await bridge.activate(platform);
}
```

#### Setting up the trigger

Create a trigger function and attach it to your table:

```sql
CREATE OR REPLACE FUNCTION notify_table_change() RETURNS trigger AS $$
BEGIN
  PERFORM pg_notify('table_changes', json_build_object(
    'table', TG_TABLE_NAME,
    'op', lower(TG_OP),
    'data', CASE TG_OP
      WHEN 'DELETE' THEN row_to_json(OLD)
      ELSE row_to_json(NEW)
    END
  )::text);
  RETURN COALESCE(NEW, OLD);
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER messages_notify
  AFTER INSERT OR UPDATE OR DELETE ON messages
  FOR EACH ROW EXECUTE FUNCTION notify_table_change();
```

Now any INSERT, UPDATE, or DELETE on the `messages` table will fire a notification. The bridge parses it and calls `platform.publish()`, which reaches all connected WebSocket clients subscribed to the topic.

The client side needs no changes - the core `crud('messages')` store already handles `created`, `updated`, and `deleted` events.

#### Distributed tracing

The default parser accepts top-level W3C `traceparent` and optional
`tracestate` fields beside `topic`, `event`, and `data`. A
custom parser may return those carrier fields or an explicit
`traceContext`. When the activated Platform has a tracing provider, the
bridge validates the carrier and publishes inside a
`postgres.notify.receive` consumer operation parented on it; without one the
carrier is ignored. Invalid carriers are ignored without dropping the
notification. Transport fields never become part of `data`.

#### Options

| Option | Default | Description |
|---|---|---|
| `channel` | *required* | Postgres LISTEN channel matching `^[a-zA-Z_][a-zA-Z0-9_]*$`, at most 63 bytes. Prefixes `pg_` and `information_schema` are reserved regardless of case. |
| `parse` | JSON with `{ topic, event, data }` | Parse notification payload into a publish call. Return null to skip. |
| `autoReconnect` | `true` | Reconnect on connection loss |
| `reconnectInterval` | `3000` | Reconnect baseline in ms; jittered retries wait from this value up to twice it. |
| `multiListener` | `'all'` | `'all'`: every replica opens its own LISTEN (current default). `'advisory'`: leader-elected via `pg_try_advisory_lock`. See [Single-listener mode](#single-listener-mode). |
| `lockId` | - | Advisory lock id. Required when `multiListener: 'advisory'`. |
| `gapTopics` | - | Exact application topics this channel can affect (array or async/sync provider). Required when `multiListener: 'advisory'`. Optional in `'all'` mode (falls back to up to 8192 recently observed topics). |
| `pollInterval` | `5000` | ms between leader-election polls (advisory mode only). |
| `maxEnvelopeBytes` | `1048576` (1 MB) | Reject inbound `NOTIFY` payloads larger than this before `JSON.parse` runs. Defends against a buggy or hostile trigger flooding the bridge with oversized payloads. Must be a positive integer; an invalid value throws at construction. |
| `allowSystemTopics` | `false` | When `false` (default), parsed envelopes addressed to `__`-prefixed topics are dropped before the publish call. Closes the NOTIFY-injection class where a foreign publisher (or hostile DBA) could inject forged `__signal:*` / `__rpc` / plugin-internal frames via `pg_notify`. Apps that legitimately bridge user-defined `__`-prefixed topics (rare) can opt back in with `true`. |

#### Single-listener mode

By default each replica in an N-replica deployment opens its own LISTEN connection. `multiListener: 'advisory'` elects a single leader via Postgres advisory locks: one replica wins `pg_try_advisory_lock(lockId)` and holds the LISTEN connection; every contender still owns one dedicated session and polls for the lock every `pollInterval` ms. This reduces LISTEN consumers, not database session count. If the leader's connection drops, the session-scoped lock auto-releases and another replica picks it up on its next poll.

<!-- doc-code: ambient names="pg,redis" -->
```js
import { createPubSubBus } from 'svelte-adapter-uws-extensions/redis/pubsub';
import { createNotifyBridge } from 'svelte-adapter-uws-extensions/postgres/notify';

const bus = createPubSubBus(redis);

const bridge = createNotifyBridge(pg, {
  channel: 'table_changes',
  multiListener: 'advisory',
  lockId: 0x6e6f7466,  // any stable 32-bit id; e.g. CRC32 of the channel name
  gapTopics: ['orders'] // concrete topics this channel can affect (or () => [...])
});

export async function init({ platform }) {
  await bus.activate(platform);
  await bridge.activate(bus.wrap(platform));
}
```

**Requires a cross-instance pub/sub bus.** In `'all'` mode the bridge passes `relay: false` because every replica's local LISTEN already delivers the notification. In `'advisory'` mode only the leader has LISTEN active, so the leader publishes *with* relay - the bus fans out to non-leader replicas via Redis. Without a bus the leader's local clients receive notifications but other replicas' clients don't. A notification carries no seq: a single worker stamps its own counter on it, and a multi-worker adapter, which refuses that counter, delivers it with `seq: false`.

**Choosing a `lockId`.** Pick a stable 32-bit signed integer that's unique per channel within your deployment. CRC32 of the channel name is a reasonable hash; multiple channels in the same database need distinct ids.

#### API

| Method | Description |
|---|---|
| `activate(platform)` | Await session setup; resolves for a healthy advisory follower, rejects connection/setup failures and an unstable (transaction-pooled) session. Concurrent calls share startup. |
| `deactivate()` | Await timer cancellation and dedicated session closure. Owned `pg.end()` calls this before closing the pool. |

#### Limitations

- **Payload is hard-limited to ~8000 bytes by Postgres.** Above it `pg_notify` raises `payload string too long`, which aborts the transaction that sent it: with the trigger above, the application's own INSERT or UPDATE fails. This is a Postgres constraint, not a library limitation. The bridge warns at 7500 bytes. For large rows, send the row ID in the notification and let the client fetch the full row via an API call.
- **Recovery after a delivery gap.** PostgreSQL delivers notifications only to sessions listening at commit. Once LISTEN resumes, the bridge publishes an unsequenced `__realtime.gap` notice on each affected application topic. Compatible svelte-realtime clients discard resume offsets and load a fresh snapshot. Older clients may ignore this notice. Load authoritative state on initial subscribe and resume, too. Set `gapTopics` to the exact tenant-qualified topics this channel can affect, including peer-only topics, or a function returning that list or a promise for it. In advisory mode every leader acquisition, including the first, sends a notice for the required catalog. In `'all'` mode without a catalog, only the 8192 most recently observed topics get notices. All-listener bridges publish locally and advisory leaders relay. A gap notice admitted to the Redis relay queue counts as a successful publish even without local subscribers. Each refused topic is offered up to five times with backoff. A failed provider reports `EXTENSIONS-ERR-POSTGRES-NOTIFY-GAP-TOPICS` after five attempts and keeps retrying with backoff capped at 30 seconds while the bridge listens.
- Only fires from triggers. Changes made outside your app (manual SQL, migrations) are invisible unless you add triggers for those tables too.
- This is not logical replication. It is simpler, works on every Postgres provider, and needs no extensions or superuser access.

#### When to use this instead of Redis pub/sub

If your real-time events are driven by database writes and you do not need Redis for other extensions (presence, rate limiting, groups, cursors), the LISTEN/NOTIFY bridge is a simpler deployment: no Redis infrastructure, no separate pub/sub channel management, and your notifications are inherently tied to committed transactions. Use the Redis pub/sub bus when you need to broadcast events that do not originate from database writes, or when you are already running Redis for other extensions.

---

## Job queue

`createJobQueue` (`svelte-adapter-uws-extensions/postgres/jobs`) is a minimal `SELECT ... FOR UPDATE SKIP LOCKED` queue for vanilla Postgres 16+ - no extensions required. The UTF-8 JSON payload limit defaults to 256 KiB and is configurable with `maxPayloadBytes`. A producer sets `maxAttempts` (default 10) per new job. After the last claim fails or expires, the row stays in PostgreSQL for inspection and workers skip it. Older rows retain their original retry range. See the [PostgreSQL support matrix and read-only preflight](./docs/postgres-support.md) before initializing stores.

Enqueue jobs into a named queue and claim them atomically. Completing a claim deletes the job. A failed or expired claim releases it for retry while attempts remain. Each claim reports `attempts`. For dead-letter handling, archive the payload before completing the last claim. The queue leaves exhausted rows out of `pending()` and the queue depth gauge.

> **Authorization:** the queue does not check who is allowed to enqueue. If your handler calls `queue.enqueue('emails', payload)` with a wire-supplied payload, an attacker can enqueue arbitrary background work for your workers to execute. Validate every enqueue at the handler boundary; treat the `claimed` payload server-side as untrusted input. See [Authorize every extension call](#authorize-every-extension-call).

#### Setup

```js
// src/lib/server/jobs.js
import { pg } from './pg.js';
import { createJobQueue } from 'svelte-adapter-uws-extensions/postgres/jobs';

export const jobs = createJobQueue(pg, {
  visibilityTimeout: 60000  // 60s default; per-call override on claim()
});
```

#### Producer

<!-- doc-code: ambient names="jobs,platform" -->
```js
// In a request handler:
const id = await jobs.enqueue(
  'email',
  { to: 'user@example.com', subject: 'Welcome' },
  { platform }   // captures requestId + current trace context on the durable row
);
```

The third argument is an options bag; `platform` (the SvelteKit
`event.platform`) auto-captures the originating request id and its live W3C
trace context. Pass `requestId` or `traceContext` explicitly to override
either value; explicit `traceContext: null` suppresses Platform fallback.
The values surface as `job.requestId` and `job.traceContext` when
claimed, so a worker can correlate logs and continue the distributed trace.

`enqueue()` returns the row id verbatim from `pg`, which serialises `BIGINT`/`BIGSERIAL` columns as **strings** by default to avoid precision loss past `Number.MAX_SAFE_INTEGER`. Keep it as-is for correlation; if you want a JS number for logging or comparison, coerce explicitly with `Number(id)` (safe up to 2^53 - still ~9 quadrillion rows of headroom).

#### Consumer (worker loop)

<!-- doc-code: ambient names="jobs,logToDeadLetter,running,sendEmail" -->
```js
// In a separate worker process or background loop:
async function workerLoop() {
  while (running) {
    const batch = await jobs.claim('email', { batchSize: 5, visibilityTimeoutMs: 30000 });
    if (batch.length === 0) {
      await new Promise((r) => setTimeout(r, 1000));
      continue;
    }
    for (const job of batch) {
      try {
        await sendEmail(job.payload);
        await jobs.complete(job);
      } catch (err) {
        if (job.attempts >= 5) {
          await jobs.complete(job);  // give up after 5 tries
          await logToDeadLetter(job, err);
        } else {
          await jobs.fail(job);  // release for retry
        }
      }
    }
  }
}
```

Every claim writes a new opaque `claimToken` on the row, and `complete`, `fail` and `extend` take the claimed job (or `{ id, claimToken }`, or an array of them) and act only on rows whose current token matches. A worker whose visibility timeout ran out and whose job another worker claimed since therefore changes nothing: each method resolves the number of rows it changed, and `0` means the job was completed, released or claimed again. Expiry alone does not revoke a token; until another claim replaces it, the late worker can still complete or release its job. In a bulk call, each handle must pair the job's id with its current token. Repeated matches count once. A bare id throws. For long-running jobs that need more visibility headroom, call `jobs.extend(job, additionalMs)` periodically while processing. A job it extends is held until at least `additionalMs` past the moment the statement read its row; a longer wait on another transaction's row lock can leave that deadline already past when the call resolves. When it resolves `0`, stop work that depends on holding the job. The token fences queue rows only: a handler can run again after its claim expired, so key external side effects on the stable `job.id`, never on the token, which changes on every claim.

#### Schema

Automatic migration creates the base table below and its versioned constraints/indexes. Use `migrate()` for the complete schema when managing DDL separately:

```sql
CREATE TABLE IF NOT EXISTS svti_jobs (
  svti_jobs_id  BIGSERIAL   PRIMARY KEY,
  queue         TEXT        NOT NULL,
  payload       JSONB,
  request_id    TEXT,                       -- originating platform.requestId, or null
  traceparent   TEXT,                       -- validated W3C context, or null
  tracestate    TEXT,
  claimed_at    TIMESTAMPTZ,
  claimed_until TIMESTAMPTZ,
  claim_token   UUID,                       -- written by every claim; version 3
  attempts      INTEGER     NOT NULL DEFAULT 0,
  created_at    TIMESTAMPTZ DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_svti_jobs_queue_pending
    ON svti_jobs (queue, svti_jobs_id) WHERE claimed_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_svti_jobs_visibility
    ON svti_jobs (claimed_until) WHERE claimed_at IS NOT NULL;
```

Existing deployments forward-migrate the `request_id`, `traceparent`, and `tracestate` columns via `ALTER TABLE ... ADD COLUMN IF NOT EXISTS`
on first use; bounded DDL can fail on busy tables. Rows created by older releases
claim with `traceContext: null`. Version 3 adds `claim_token`; stop workers of an earlier release before it applies, because they acknowledge by id ([migration guide](MIGRATION.md#job-queue-acknowledgements-take-claim-handles)).

With `autoMigrate: false`, run `migrate(client, { store: 'jobs' })` with the
deployment role before deploying this reader. Its claim/list queries select the
trace columns even for older rows, and `ready()` also requires the versioned
CHECK constraints and indexes, so applying only the nullable columns is not
enough. `postgresMigrations({ store: 'jobs' })` lists the exact SQL; see
[schema transitions and readiness](docs/postgres-support.md#schema-transitions-and-readiness).

#### Options

| Option | Default | Description |
|---|---|---|
| `table` | `'svti_jobs'` | Table name |
| `autoMigrate` | `true` | Apply the versioned schema migrations automatically; `false` only validates an externally migrated schema on `ready()` ([readiness](docs/postgres-support.md#schema-transitions-and-readiness)) |
| `visibilityTimeout` | `30000` | Default ms a claim is held before another worker can re-claim |

#### API

| Method | Description |
|---|---|
| `enqueue(queue, payload, opts?)` | Insert a job; returns the job id. Opts: `{ requestId?, traceContext?, platform? }` - the Platform's request and trace context are captured automatically |
| `claim(queue, opts?)` | `SELECT ... FOR UPDATE SKIP LOCKED` claim; opts: `{ batchSize?, visibilityTimeoutMs? }`. `batchSize` is capped at 1000, the same per-call claim limit `complete` / `fail` / `extend` enforce - a larger claim could never be finished, so the batch would only expire and be redelivered. Each returned job carries `id, claimToken, queue, payload, requestId, traceContext, attempts, created_at` |
| `complete(claimOrClaims)` | Delete the job(s) on success; resolves the number deleted |
| `fail(claimOrClaims)` | Release the claim for retry; resolves the number released |
| `extend(claimOrClaims, ms)` | Move the visibility deadline `ms` past the later of the deadline and now; resolves the number extended |
| `pending(queue?)` | Count of unclaimed jobs |
| `clear(queue?)` | Delete all jobs (useful for tests) |

#### When to use this vs createTaskRunner

| | `createJobQueue` | `createTaskRunner` |
|---|---|---|
| Surface | minimal: claim / complete / fail | full state machine: idempotency + fence + retry + result tracking |
| Best fit | "ingest event, defer work" with caller-driven retry | durable result tracking and at-least-once execution with cross-instance recovery |
| Result tracking | none (caller tracks via DB writes) | yes (`run` / `await`) |

If your handler needs durable result tracking and crash recovery, and its effects are idempotent across retries, reach for `createTaskRunner`. If you want a lighter producer/consumer split with caller-driven retry, this is the simpler shape.

---

## Idempotency store

Both durable stores honor `acquire(key, ttlSec)`: omit `ttlSec` to use the store's default retention, or pass a non-negative integer number of seconds. Zero retains the pending lease while work runs, then `commit()` releases it without caching the result. A stale owner cannot release or overwrite its successor's lease.

Caches the result of an effectful operation under a stable key so retries within `ttl` return the original outcome rather than re-executing. Use it for HTTP/RPC retries, webhook redeliveries, and any handler where the caller may legitimately repeat a request that must execute at most once - charge-customer, send-email, create-order.

The store exposes three states via `acquire(key)`:

- **acquired** - you own the slot. Run the work, then call `commit(result)` on success or `abort()` on failure.
- **pending** - another caller acquired the slot and has not committed yet. Decide locally whether to return a 409, retry later, or wait.
- **result** - a previous run committed. The cached value is returned.

A short `acquireTtl` (default 60 seconds) bounds how long a pending slot can hold the key, so a crashed owner cannot deadlock retries forever. Each `acquire` stamps the pending slot with a distinct owner token, and `commit`/`abort` act only on the slot they still own (see [Lease loss](#lease-loss-commit-after-expiry)). On `commit` the longer `ttl` (default 48 hours) governs the cache lifetime. The maximum for either TTL, including a per-acquire override, is 2,251,799,813,685 seconds.

The Redis and Postgres idempotency stores share the same contract: pick whichever your stack already runs. The adapter's in-memory `Dedup` plugin is a separate process-local message-ID deduplicator with a different contract; see [Pairing with the Dedup plugin](#pairing-with-the-dedup-plugin).

> **Authorization:** the idempotency key is whatever the caller passes. If your handler builds the key from a wire field without prefixing the trusted userId (e.g. `key: payload.clientOrderId`), one user can collide with another's slot and block their next legitimate request - or read their cached result if `acquire` returns the prior commit. Always encode trusted identity and validated input as separate key components - e.g. `JSON.stringify(['order', userId, payload.clientOrderId])`. See [Authorize every extension call](#authorize-every-extension-call).

#### Setup (Redis)

```js
// src/lib/server/idempotency.js
import { redis } from './redis.js';
import { createIdempotencyStore } from 'svelte-adapter-uws-extensions/redis/idempotency';

export const idempotency = createIdempotencyStore(redis, {
  keyPrefix: 'idem:',
  ttl: 48 * 3600,    // result cache lifetime (48h)
  acquireTtl: 60     // pending-slot lifetime (60s)
});
```

Backed by a single Redis string per key. The acquire path is one Lua-script round trip.

#### Setup (Postgres)

```js
// src/lib/server/idempotency.js
import { pg } from './pg.js';
import { createIdempotencyStore } from 'svelte-adapter-uws-extensions/postgres/idempotency';

export const idempotency = createIdempotencyStore(pg, {
  table: 'svti_idempotency',
  ttl: 48 * 3600,
  acquireTtl: 60,
  autoMigrate: true
});
```

The Postgres backend drains expired rows in bounded, jittered passes (maximum delay `cleanupInterval`, default 60s, 0 to disable). Stale pending rows clear over successive passes without manual intervention; [ownership, budgets and metrics](docs/postgres-retention.md).

Automatic migration creates the base table below; the versioned migrations add its constraints and later columns:

```sql
CREATE TABLE IF NOT EXISTS svti_idempotency (
  svti_idempotency_key TEXT        PRIMARY KEY,
  status               TEXT        NOT NULL,
  result               JSONB,
  expires_at           TIMESTAMPTZ NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_svti_idempotency_expires_at ON svti_idempotency (expires_at);
```

The migration also adds `owner_token` (lease-token safety, below) and `user_id` / `tenant_id` (right-to-erasure) via `ADD COLUMN IF NOT EXISTS`, so an existing table forward-migrates on next boot.

#### Usage

<!-- doc-code: ambient names="db,idempotency" -->
```js
// Wrap an effectful handler.  The caller passes a stable key per logical
// operation; identical retries return the cached result.
export async function placeOrder(input, ctx) {
  const idempotencyKey = `order:${ctx.user.id}:${input.clientOrderId}`;

  const slot = await idempotency.acquire(idempotencyKey);
  if (slot.acquired) {
    try {
      const order = await db.createOrder(input);
      await slot.commit(order);
      return order;
    } catch (err) {
      await slot.abort();
      throw err;
    }
  }
  if (slot.pending) {
    throw new Error('duplicate request in flight');
  }
  return slot.result;
}
```

#### Options

| Option | Default | Description |
|---|---|---|
| `keyPrefix` (Redis) | `'idem:'` | Prepended to every Redis key after the client keyPrefix; caller keys starting with `byuser:` are reserved ([key rules and existing data](docs/idempotency-keys.md) and [ownership migration](docs/idempotency-erasure.md)) |
| `table` (Postgres) | `'svti_idempotency'` | Table name |
| `ttl` | `172800` (48h) | Result cache lifetime in seconds |
| `acquireTtl` | `60` | Pending-slot lifetime in seconds (anti-deadlock) |
| `autoMigrate` (Postgres) | `true` | Apply the versioned schema migrations automatically; `false` only validates an externally migrated schema on `ready()` ([readiness](docs/postgres-support.md#schema-transitions-and-readiness)) |
| `cleanupInterval` (Postgres) | `60000` | Maximum jitter delay between bounded expired-row passes in ms (0 disables); [retention limits](docs/postgres-retention.md) |
| `breaker` | - | Circuit breaker; bypassed when broken |
| `metrics` | - | Prometheus registry; emits `idempotency_*_total` counters |

#### API

| Method | Description |
|---|---|
| `acquire(key)` | Returns `{acquired, commit, abort}` or `{acquired: false, pending: true}` or `{acquired: false, result}` |
| `purge(key)` | Drop a single cached result |
| `clear()` | Drop every key under the configured prefix / table |
| `destroy()` (Postgres only) | Stop the cleanup timer |

#### Choosing acquireTtl

`acquireTtl` is the upper bound on how long a single execution of the wrapped operation can run before retries see the slot as available again. Set it longer than your worst expected latency for the wrapped handler, but short enough that a crashed instance does not block retries for too long. The default (60 seconds) suits most HTTP and RPC handlers; bump it for long-running tasks (large file uploads, multi-step workflows) and trim it for tight read-heavy paths.

#### Lease loss (commit after expiry)

If a handler runs past its `acquireTtl`, the pending slot expires and a **successor** retry can re-acquire the same key. The original owner must not then overwrite the successor's slot on `commit` or delete it on `abort` - that would re-run an at-most-once effect or resurface a stale result. Each `acquire` mints a distinct owner token (stored in the pending slot on Redis, an `owner_token` column on Postgres), and:

- **`commit()` compare-and-sets against it.** If the lease was lost, it rejects with `IdempotencyLeaseLostError` (`err.code === 'IDEMPOTENCY_LEASE_LOST'`) and writes nothing, leaving the successor's slot intact.
- **`abort()` compare-and-deletes against it.** If the lease was lost, it is a silent no-op - there is nothing of this owner's left to release.

A handler that finishes within `acquireTtl` (the common case) never sees the error. Catch it on the `code` - it is identical across the Redis and Postgres backends:

<!-- doc-code: fragment reason="Handler body: slot and result come from the surrounding idempotent operation; return exits that handler." -->
```js
try {
  await slot.commit(result);
} catch (err) {
  if (err.code === 'IDEMPOTENCY_LEASE_LOST') {
    // Our lease expired and a retry took over; it owns the outcome now.
    return;
  }
  throw err;
}
```

Keeping `acquireTtl` comfortably above the handler's worst-case latency makes lease loss rare; the token guarantee is the safety net for the tail that exceeds it.

#### Pairing with the Dedup plugin

The adapter's in-memory `createDedup` plugin (`svelte-adapter-uws/plugins/dedup`) synchronously claims message IDs and exposes `claim` / `has` / `delete` / `size` / `clear`. This distributed idempotency store has a different contract: await `acquire` and handle its pending, cached-result, or acquired slot; acquired slots require `commit` or `abort`. Moving between them requires adapting the caller's control flow. Use the bundled plugin for process-local message deduplication and this store for cross-instance operation results.

---

## Distributed lock

Cluster-wide **cooperative** locking primitive. The adapter ships an in-memory `Lock` plugin that serializes `withLock(key, fn)` per key on a single instance via a `Map<string, Promise>`; the Redis implementation coordinates multiple instances. Both implementations return promises from `withLock` and can fail acquisition. Redis additionally uses `ttlMs` leases, can lose a lease, and passes an `AbortSignal` to the callback. It does not expose the in-memory `held`, `size`, or `clear` operations. Distinct from `redis/fence`: the fence module is task-runner-specific (one fence per `taskId`, paired with the Postgres state machine); this is a general-purpose cooperative lock any user code can grab. It gives mutual exclusion while every holder stays responsive to its lease - but it is a TTL lease with cooperative release, not a hard fencing mutex under a process stall. See [Cooperative, not a hard mutex](#cooperative-not-a-hard-mutex).

> **Authorization:** `withLock(key, fn)` serializes whoever calls it under that key; it does not check whether the caller owns the resource the key represents. A wire-supplied lock key lets an attacker grab a lock on a resource they don't own and stall any legitimate owner. Derive lock keys from a trusted prefix - e.g. `` `account:${assertedAccountId(ctx, payload.accountId)}` ``. See [Authorize every extension call](#authorize-every-extension-call).

#### Setup

```js
import { redis } from './redis.js';
import { createDistributedLock } from 'svelte-adapter-uws-extensions/redis/lock';

export const lock = createDistributedLock(redis, {
  defaultTtlMs: 30_000,
  maxWaitMs: 5000
});
```

#### Raw lease scripts (advanced)

Tooling that deliberately calls `redis.eval` can import the value-guarded Lua scripts the lock, leader and smooth-cluster primitives run ([arguments and results](docs/distributed-locks.md#raw-lease-scripts)):

```js
import {
  LEASE_RENEW_SCRIPT,
  LEASE_RELEASE_SCRIPT
} from 'svelte-adapter-uws-extensions/redis/lease-scripts';
```

#### Use

```js
import { lock } from '$lib/server/lock';

await lock.withLock('order-42', async (signal) => {
  // serialized cluster-wide. Bail when `signal.aborted` if the heartbeat
  // detects we lost ownership mid-flight.
  if (signal.aborted) return;
  await processOrder(42);
});
```

`withLock(key, fn, options?)` runs `fn` while holding a cluster-wide cooperative lease on `key`. The user fn cannot forget to release - the lock module owns the release path. `fn`'s return value is forwarded only without lease loss; callback errors retain precedence after cleanup.

#### How it works

The [lease protocol](docs/distributed-locks.md#lease-protocol) describes acquisition, heartbeats, release and how the `AbortSignal` reports loss.

#### Cooperative, not a hard mutex

`withLock` is a TTL lease with cooperative release. A holder that stalls past `ttlMs` (a long GC pause, a blocked event loop) loses the lease while still executing, and a successor can run the same critical section concurrently; the `AbortSignal` tells the holder to stop but cannot halt code that ignores it. When the protected resource must be single-writer even across a stall, keep the operation idempotent, have the resource reject stale writes with a [monotonic fence](#monotonic-fencing), or use `createTaskRunner`, whose Postgres fence enforces at-most-once commits. See [stalled holders](docs/distributed-locks.md#stalled-holders).

#### Monotonic fencing

Set `fence: true` on the factory or an individual call to receive a monotonically increasing integer as the callback's second argument:

<!-- doc-code: ambient names="createDistributedLock,redis,saveOrderWithFence" -->
```js
const fencedLock = createDistributedLock(redis, { fence: true }); // fence: number
await fencedLock.withLock('order-42', async (signal, fence) => {
  if (!signal.aborted) await saveOrderWithFence(42, fence);
});
```

The resource must store that integer atomically with the write and reject any value not greater than its last accepted fence; the fence cannot stop a stalled holder, only let the resource refuse its writes. Counters are durable Redis keys with no TTL under the reserved `lock-fences:` namespace. Read the [fencing contract](docs/distributed-locks.md#monotonic-fencing) for key layout, eviction, failover and restore requirements before enabling it.

#### Options

| Option | Default | Description |
|---|---|---|
| `keyPrefix` | `'lock:'` | Prefix prepended (after the client `keyPrefix`) to every lock key. |
| `defaultTtlMs` | `30000` | TTL on a held lock in milliseconds. The heartbeat refreshes this back to the original value before it elapses; if the holder dies and stops heartbeating, the lock auto-expires after at most `ttlMs` so cluster work is not permanently blocked. |
| `retryDelayMs` | `50` | Sleep between acquire retries when the key is held by another instance. Constant retry; no exponential backoff. |
| `maxWaitMs` | `5000` | Total time to wait before throwing `LockAcquireTimeoutError`. Override per call via `withLock(key, fn, { maxWaitMs })`. |
| `heartbeatMs` | `defaultTtlMs / 3` | Heartbeat refresh interval. Default keeps margin for one missed beat. |
| `mapKey` | `() => 'all'` | Map lock key names to bounded label values for metric cardinality. |
| `fence` | `false` | Pass a durable monotonic fence as the callback's second argument. Requires atomic stale-write rejection by the protected sink. |
| `breaker` | - | Optional circuit breaker for the Redis ops. |
| `metrics` | - | Optional Prometheus metrics registry. |

#### Per-call options

| Option | Description |
|---|---|
| `ttlMs` | Override the holder TTL for this call. |
| `fence` | Override monotonic fencing for this call. |
| `maxWaitMs` | Override the maximum acquire wait for this call. |
| `signal` | External cancellation signal. Aborts the acquire loop and the inner-`fn` execution; the lock is still released cleanly on the way out (we held it; we give it back). |

#### Errors

- **`LockAcquireTimeoutError`** - thrown by `withLock` when `maxWaitMs` elapses without a successful acquire. Properties: `key`, `waitedMs`.
- **`LockLostError`** - surfaced via `signal.reason` (and `controller.abort(...)` on the user fn's signal) when a heartbeat or release detects loss, or the local renewal deadline expires. The user fn keeps running through this; it must react to prevent further effects. An otherwise successful `withLock()` rejects with this error after confirmed loss or an expired renewal deadline, including uncertainty at release. Property: `key`.

#### Metrics

| Metric | Description |
|---|---|
| `lock_acquired_total{key_class}` | Counter of successful acquires, recorded when the lease `SET` succeeds (before any fence allocation). `key_class` is `mapKey(key)`. |
| `lock_acquire_wait_seconds` | Histogram of successful acquisition wait in seconds, up to the lease `SET` and excluding fence allocation, with explicit fractional buckets. Replaces `lock_acquire_wait_ms`: migrate queries and thresholds by dividing milliseconds by 1000. |
| `lock_acquire_timeouts_total{key_class}` | Counter of `withLock` calls that exceeded `maxWaitMs` without acquiring. |
| `lock_lost_total{key_class}` | Counter of locks lost through heartbeat/release detection, an expired renewal deadline, or a failed ownership check before a fenced callback starts. A non-zero rate signals operator force-takeover or holder TTL elapsing - both indicate `defaultTtlMs` should be raised or work should be split into smaller chunks. |

#### When to use which

Use the lock for "at most one responsive instance runs this critical section", [`createLeader`](#leader-election) for "which one worker fires this scheduled job", `createTaskRunner` for durable results and retries, and `createIdempotencyStore` for replaying one result. The [coordination guide](docs/distributed-locks.md#choosing-a-coordination-primitive) compares their guarantees.

---

## Leader election

Cluster-wide leader-election primitive via Redis lease. One worker across the cluster holds the lease at any moment; the synchronous `isLeader()` getter is microsecond-cost and cached. Use for cluster-wide singletons (cron schedulers, periodic cleanup, health probes that should run from one place) where firing N times across N workers would be wrong. Designed to plug into `svelte-realtime`'s `live.configureCron({ leader })` hook.

#### Setup

```js
// src/lib/server/leader.js
import { redis } from './redis.js';
import { createLeader } from 'svelte-adapter-uws-extensions/redis/leader';

export const leader = createLeader(redis);
```

#### Use

```js
// src/hooks.ws.js
import { leader } from '$lib/server/leader';
import { configureCron } from 'svelte-realtime/server';

export function init() {
  configureCron({ leader: leader.isLeader });
}

export async function shutdown() {
  // Best-effort release so a sibling takes over within `renewMs`
  // instead of waiting for the full lease to expire.
  await leader.stop();
}
```

`isLeader()` is the only call on the hot path. It reads a cached boolean (no Redis I/O, microsecond cost) and is safe to call at every cron tick / scheduled-job entry. Falsy means "another worker holds the lease" or "no Redis, fail closed" - in both cases the consumer skips.

#### How it works

1. **Acquire.** `SET <fullKey> <instanceId> NX PX <leaseMs>` on construction. If the key was free, this worker holds the lease and `_isLeader` flips true.
2. **Renew.** Every `renewMs` (default `leaseMs / 3`), Lua-atomic `if get == instanceId then pexpire end`. Returns 1 -> still ours, refreshed; returns 0 -> we lost it (force-takeover or TTL elapsed before renewal could land), `_isLeader` flips false.
3. **Re-acquire.** When `_isLeader` is false, the same renewal tick attempts a fresh `SET NX`. As soon as the holder releases or the lease expires server-side, the next non-leader to tick wins.
4. **Release.** `stop()` runs Lua-atomic `if get == instanceId then del end`. Skipped if we already lost ownership; the compare guard means we never accidentally delete a sibling's lease.

The compare-on-mutate guard on both renew and release means a stale tick from a worker that already lost leadership cannot extend or release somebody else's lease. Same shape and the same shared Lua scripts as `redis/lock`'s heartbeat - intentionally identical so the two primitives can't drift on lease semantics.

#### Failure model: fail-closed

A renewal that throws (Redis disconnect, breaker open, network partition) drops `_isLeader` to false and surfaces the error to `onError`. The renewal interval keeps ticking so leadership can recover when Redis recovers. Errors never escape the interval - a Redis blip cannot crash the worker.

Across the cluster, a partitioned Redis means the lease expires server-side and no worker holds leadership until the partition heals - jobs miss ticks rather than double-fire. Better-safe-than-double-fire is the deliberate choice: across most cron consumers, missing one tick is acceptable while running a job twice is not.

GC-pause caveat: a long stop-the-world pause on the leader can cause brief overlap with a freshly-elected successor. Make jobs idempotent at the consumer; this primitive does not provide fencing tokens (consumer sinks for cron-style work rarely have the machinery to consume them anyway).

#### Options

| Option | Default | Description |
|---|---|---|
| `key` | `'leader'` | Redis key for the lease (prefixed by the client `keyPrefix`). |
| `instanceId` | random hex | This worker's identity. Override only if you want a stable identity for diagnostics; correctness does not depend on it. |
| `leaseMs` | `30000` | TTL on the lease in milliseconds. Worst-case window between leader death and successor takeover. |
| `renewMs` | `leaseMs / 3` | Renewal interval, also the interval at which non-leaders attempt fresh acquire. Must be `< leaseMs`. |
| `onError` | - | Called on every Redis failure. Use for structured logging. Errors never escape the renewal interval regardless. |
| `mapKey` | `() => 'all'` | Map the lease key to a bounded label value for cardinality control on the four `leader_*` counters. |
| `breaker` | - | Optional circuit breaker. Renewal failures count via `breaker.failure(err)`; successes via `breaker.success()`. |
| `metrics` | - | Optional Prometheus metrics registry. |

#### API

| Method | Description |
|---|---|
| `isLeader()` | Synchronous cached check. Microsecond-cost. Call at the top of every scheduled-job entry. |
| `currentLeader()` | Single-GET diagnostic read of the current owner's `instanceId`. Returns `null` if unowned or on Redis failure. |
| `stop()` | Stop the renewal interval and best-effort release the lease via compare-and-delete. Idempotent. Never throws. |
| `instanceId` | This worker's identity (provided or generated). |
| `key` | The fully-prefixed lease key (useful for diagnostics). |

#### Metrics

| Metric | Description |
|---|---|
| `leader_acquired_total{key_class}` | Counter of successful acquires (transitions to leader). |
| `leader_lost_total{key_class}` | Counter of leadership losses (transitions to non-leader, including renewal failure). |
| `leader_renewals_total{key_class}` | Counter of successful renewals. |
| `leader_renewal_failures_total{key_class}` | Counter of renewal calls that threw or returned 0 (lease vanished or taken over). |

#### When to use which

The leader is a long-lived observer for "exactly one of N workers fires this scheduled job"; [`createDistributedLock`](#distributed-lock) serializes one function for "at most one worker runs this critical section". Both run the same lease scripts. The [coordination guide](docs/distributed-locks.md#choosing-a-coordination-primitive) compares them with the task runner and idempotency store.

---

## Clock-skew sampling

A background sampler that measures this instance's wall clock against the Redis server clock and exposes it as the `platform_clock_skew_ms` gauge. Features that order or expire events across workers - HLC stamps, lease TTLs, replay windows - assume the fleet's wall clocks agree to within a small bound. A drifting clock is silent until it corrupts ordering; this sampler makes the drift observable before it does. Opt-in and zero-config: nothing wires it automatically.

#### Setup

```js
// src/lib/server/clock-skew.js
import { redis } from './redis.js';
import { metrics } from './metrics.js';
import { createClockSkewSampler } from 'svelte-adapter-uws-extensions/redis/clock-skew';

export const clockSkew = createClockSkewSampler(redis, {
  metrics,
  onTrip: (ms) => console.error(`[clock] skew ${ms}ms exceeds threshold - check NTP on this host`)
});
```

#### Use

```js
// src/hooks.ws.js
import { clockSkew } from '$lib/server/clock-skew';

export async function shutdown() {
  await clockSkew.stop();
}
```

It starts sampling on construction; there is nothing to call on the hot path. Read the latest value with `clockSkew.current()` (signed milliseconds, positive = local clock ahead of Redis, `null` before the first sample) or force a one-off reading with `await clockSkew.sample()`.

#### How it works

1. **Sample.** Every `intervalMs` (default 30s), issue Redis `TIME` `samples` times (default 5). Each read brackets the call with two local wall-clock reads and estimates the local time at the server instant as their midpoint (round-trip compensation, the standard NTP first-order estimate assuming symmetric latency).
2. **Reduce.** Take the median of the per-read skew estimates, so a single jittery round-trip cannot move the gauge.
3. **Publish.** Set `platform_clock_skew_ms` to the signed median and fire `onWarn` / `onTrip` if the absolute skew crosses the thresholds. A failed sample keeps the last good value (no misleading zero) and surfaces via `onError`.

It reads the exact wall clock through the package's runtime seam - not the coarsely-cached clock the hot path uses, whose ~1 Hz refresh lag would otherwise register as phantom skew on a perfectly synchronized host. Because both the local clock and (in a simulation harness) the Redis double's `TIME` resolve through that seam, the skew is reproducible or deliberately injectable under a seeded harness. The timer is `unref`'d, so the sampler never holds the event loop open.

#### Options

| Option | Default | Description |
|---|---|---|
| `intervalMs` | `30000` | How often to sample, in milliseconds. |
| `samples` | `5` | Redis `TIME` reads per sample; reduced by median to reject jitter. Must be `>= 1`. |
| `warnMs` | `100` | Absolute skew (ms) at or above which `onWarn` fires (and below `tripMs`). |
| `tripMs` | `500` | Absolute skew (ms) at or above which `onTrip` fires. |
| `immediate` | `true` | Take the first sample at construction instead of waiting one interval. |
| `onSkew` | - | Called after every successful sample with the signed median skew. |
| `onWarn` | - | Called when `warnMs <= |skew| < tripMs`. |
| `onTrip` | - | Called when `|skew| >= tripMs`. |
| `onError` | - | Called when a sample fails (Redis error). The last good gauge value is retained. |
| `fence` | `false` | Opt-in self-fencing: `true` or `{ tripSamples?: 2, releaseSamples?: 3 }`. Turns the trip threshold from an alert into a state (see below). |
| `onFence` | - | Called on every fence-state transition with the new boolean state. |
| `breaker` | - | Optional circuit breaker. Sample failures count via `breaker.failure(err)`; successes via `breaker.success()`. |
| `metrics` | - | Optional Prometheus metrics registry. |

#### API

| Method | Description |
|---|---|
| `current()` | The most recent signed skew in milliseconds, or `null` before the first successful sample. |
| `fenced()` | Whether the sampler is in the FENCED state (always `false` with the `fence` option off). |
| `sample()` | Run one sample immediately and return the signed median skew (or `null` on failure). Also updates the gauge and fires callbacks. |
| `stop()` | Stop the interval and await any in-flight sample. Idempotent. Never throws. |

#### Self-fencing (`fence`)

Measurement alone leaves a drifted clock free to keep corrupting whatever it stamps. With `fence` set, the sampler holds a FENCED state with hysteresis: it enters after `tripSamples` (default 2) **consecutive** trip-level samples - one bad sample never sheds authority - and releases after `releaseSamples` (default 3) consecutive below-warn samples; a warn-level sample holds the current state, so the warn..trip band is the deliberate hysteresis gap. A failed sample never changes fence state (losing the measurement is not evidence of drift).

Set `fence: true` or supply a fence configuration object. `attachClockFence` throws if the sampler has fencing disabled, leaving any existing platform fence in place.

<!-- doc-code: ambient names="metrics,platform,redis" -->
```js
import { createClockSkewSampler, attachClockFence } from 'svelte-adapter-uws-extensions/redis/clock-skew';

const skew = createClockSkewSampler(redis, { metrics, fence: true });
attachClockFence(platform, skew); // platform.clockFence = { fenced }
```

`bus.wrap` forwards `platform.clockFence`, and clustered `live.smooth` reads it at every authority tick: a fenced owner stands down exactly as if it had crashed - it releases its ownership lease (so a healthy-clocked sibling claims immediately) and stops stamping, riding the already-shipped takeover machinery instead of a new failure mode. Single-instance deployments have no sibling to hand off to; there the fence surfaces only through the gauge and `onFence` - which is also the escalation hook if you want a hard shed (`onFence: (f) => { if (f) process.exit(1); }` under a supervisor that restarts, or flip your load balancer's health check).

#### Metrics

| Metric | Description |
|---|---|
| `platform_clock_skew_ms` | Gauge of the signed clock skew of this instance's wall clock relative to the Redis server clock (positive = local ahead). The median of several round-trip-compensated Redis `TIME` reads. |
| `platform_clock_fenced` | Gauge (0/1): whether this instance has self-fenced on clock skew (registered only with the `fence` option on). |

> On a Redis Cluster client, `TIME` carries no key and is routed to an arbitrary node, so successive reads may sample different nodes. For a coarse drift gauge that is fine; pin to one node upstream if you need per-node attribution.

## Cluster clock

Where the clock-skew sampler *measures*, the cluster clock is a *time source*: multi-source fused time with a non-decreasing clamp, a cluster-consistent reading anchored on the shared Redis server clock, and an optional leader-stamped timestamp authority for clustered event ordering. Opt-in and zero-config beyond a Redis client; NTP and leader mode are opt-in on top.

#### Setup

```js
// src/lib/server/clock.js
import { redis } from './redis.js';
import { metrics } from './metrics.js';
import { createClusterClock, attachClusterClock } from 'svelte-adapter-uws-extensions/redis/clock';

export const clock = createClusterClock(redis, {
  metrics,
  onTrip: (ms) => console.error(`[clock] ${ms}ms off the cluster reference - check NTP on this host`)
});
// Optional platform convention (bus.wrap forwards it, like clockFence):
// attachClusterClock(platform, clock); // platform.clusterClock = { now, consistent, stamp, ready, tripped }
```

#### The three readings

| Reading | What it is | Use it for |
|---|---|---|
| `clock.now()` | The robust local wall estimate: the median of the available sources {local wall, Redis-corrected, NTP-corrected}, clamped so a returned value never regresses. One wrong source cannot swing the median when three vote. | Local timestamps that must be robust and never step backward. |
| `clock.consistent()` | The local wall clock corrected onto the shared Redis server clock, clamped non-decreasing. Every instance's `consistent()` converges to the same reference within round-trip error. | Cross-instance lease/expiry/window math - the property a per-instance `now()` cannot give. |
| `clock.stamp()` | The event-timestamp authority. In leader mode only the leader assigns timestamps from its own clock; followers reproduce it through the shared reference (below). Without a leader: `consistent()`. | Ordering events published from many instances in one time domain. |

The first sample runs at construction - the automatic startup drift check: a local clock more than `warnMs` (default 100 ms) off the Redis reference fires `onWarn` immediately, past `tripMs` (default 500 ms) fires `onTrip` and flips `tripped()`.

#### Leader-stamped timestamps

In clustered mode each instance's wall clock drifts independently, so "worker A stamped 12:00:00.001, worker B stamped 12:00:00.000, A's event was earlier" bugs are structural. With a leader handle, one instance owns the timestamp domain:

<!-- doc-code: ambient names="redis" -->
```js
import { createLeader } from 'svelte-adapter-uws-extensions/redis/leader';
import { createClusterClock } from 'svelte-adapter-uws-extensions/redis/clock';

const leader = createLeader(redis, { key: 'clock-leader' });
const clock = createClusterClock(redis, { leader });

const ts = clock.stamp(); // leader-authoritative epoch ms on every instance
```

The leader publishes its clock as an *offset relative to the shared Redis reference* (refreshed every sampling round, expiring after `leaderTtlMs`); a follower applies that offset to its own Redis-corrected reading - both sides compensate their network skew independently and meet at the reference, so no per-stamp round trip exists. A follower whose cached offset goes stale falls back to `consistent()`; a (re)elected leader stamps from its own clock immediately.

#### NTP third source

<!-- doc-code: ambient names="createClusterClock,redis" -->
```js
import { createNtpSource } from 'svelte-adapter-uws-extensions/redis/ntp-source';

const clock = createClusterClock(redis, {
  ntp: createNtpSource({ host: 'pool.ntp.org' })
});
```

Off by default. One IPv4 or IPv6 SNTP read per sampling round joins the median, so a lone wrong source - a stepped local clock, a drifting Redis host - is outvoted. A failed NTP read drops the source from the median until it reads again (stale offsets never keep voting) and surfaces via `onError`. Built on `node:dgram`: no new dependency. The default transport accepts a reply only from the IPv4 address and port the host resolved to, and only if it echoes the transmit timestamp this read sent; other datagrams are ignored and do not extend the timeout. An accepted reply that is not from a synchronized NTPv3 or NTPv4 server (leap indicator 0-2, stratum 1-15) fails the read. With a custom `transport`, the reply it resolves with must carry request bytes 40-47 in bytes 24-31 (a real server echoes them; a canned reply must copy them), and the transport does its own peer filtering and timeout. When two sources disagree by `driftThresholdMs` (default 100 ms) or more, `onDrift` fires with a structured `{ driftMs, sources }` event and the `platform_clock_drift_ms` gauge moves.

#### Admission trip

A clock skewed past its trip threshold is about to mint stale leases and corrupted orderings. Wire it into [admission control](#admission-control) so the machine stops admitting new work until the skew clears:

<!-- doc-code: fragment reason="Upgrade-hook body: clock, platform and res come from the enclosing upgrade handler." -->
```js
import { createAdmissionControl } from 'svelte-adapter-uws-extensions/admission';

const admission = createAdmissionControl({
  classes: {
    critical: ['MEMORY'],
    upgrades: { clockTripped: true }
  },
  clock
});

// e.g. in the upgrade hook:
if (!admission.shouldAccept('upgrades', platform)) return res.writeStatus('503').end();
```

Rejections count under `admission_rejected_total{reason="CLOCK_TRIPPED"}`. Any object with a `tripped(): boolean` surface satisfies the `clock` option.

#### Options

| Option | Default | Description |
|---|---|---|
| `intervalMs` | `30000` | Background sampling cadence. |
| `samples` | `5` | Redis `TIME` reads per round, median-reduced to reject jitter. |
| `warnMs` / `tripMs` | `100` / `500` | Redis-skew thresholds for `onWarn` / `onTrip` and `tripped()`. |
| `driftThresholdMs` | `100` | Max pairwise source disagreement at or above which `onDrift` fires. |
| `immediate` | `true` | Take the startup sample at construction (the automatic drift check). |
| `ntp` | - | Optional third source from `createNtpSource`. |
| `leader` | - | Leader handle (`createLeader(...)` or any `{ isLeader() }`) enabling leader-stamped `stamp()`. |
| `leaderKey` | `'clock:leader-offset'` | Key the leader publishes its offset under, **relative to the client's key prefix**. Pass the bare name; the prefix is applied for you, so two apps sharing one Redis cannot collide on this well-known key. |
| `legacyLeaderKeyFallback` | `false` | Read the **unprefixed** `leaderKey` when the prefixed one is empty, for one key lifetime during a rolling upgrade off a build that wrote it raw. Off by default, because the unprefixed key is exactly the shared name the prefixing escapes: a follower that reads it adopts whatever other app on the same Redis is publishing there. Enable it only while you know the Redis hosts this app alone. Left off, a follower ahead of its leader degrades to `consistent()` until the leader publishes. |
| `leaderTtlMs` | `intervalMs * 3` | Freshness bound for the published offset and a follower's cache. |
| `onSample` / `onWarn` / `onTrip` / `onDrift` / `onError` | - | Round callbacks; failures retain the last good state. |
| `breaker` / `metrics` | - | Circuit breaker for the Redis reads; Prometheus registry. |

#### API

| Method | Description |
|---|---|
| `now()` / `consistent()` / `stamp()` | The three readings above; each independently clamped non-decreasing. |
| `ready()` | `true` once the first successful sample landed. |
| `skew()` | Most recent signed Redis skew (ms), `null` before the first sample. |
| `tripped()` | `true` while the last sampled skew is at or past `tripMs`. |
| `drift()` | Most recent max pairwise source disagreement (ms). |
| `sample()` | Run one round now (returns the signed Redis skew, `null` on failure). |
| `stop()` | Stop the interval and await any in-flight round. Idempotent. |

#### Metrics

| Metric | Description |
|---|---|
| `platform_clock_skew_ms` | Gauge of the signed skew against the Redis reference (shared with the clock-skew sampler; registry-deduplicated). |
| `platform_clock_drift_ms` | Gauge of the max pairwise disagreement between this instance's clock sources. High drift means at least one source is wrong. |

> The cluster clock and the clock-skew sampler can run side by side: the sampler stays the minimal observability tool (gauge, warn/trip alerts, the fence hysteresis `live.smooth` consumes); the clock is the time source. Determinism: every wall read goes through the runtime seam and both the mock Redis `TIME` and the NTP transport are injectable, so simulations reproduce or inject skew exactly.

---

## Distributed session

Cluster-wide session store with sliding TTL. The adapter ships an in-memory `Session` plugin (`svelte-adapter-uws/plugins/session`) that holds `Map<token, data>` in process memory; the Redis implementation lets a session created on instance A be read on instance B after a load-balancer hop. All store operations are asynchronous and can fail on backend access. Await `get`, `set`, `touch`, `delete`, and `clear`; there is no `size()` method for the distributed keyspace. Stored data must be JSON-serializable. Tokens beginning with `byuser:` are reserved; see [token rules and migration](docs/session-tokens.md).

Pairs with [Connection registry](#connection-registry): when both are wired, the session provides the durable per-user state (survives disconnect, persists across reconnect, available before a WS even opens), while the registry provides the live "where is this user right now" pointer (only meaningful while the WS is connected). They answer different questions and compose without overlap.

> **Authorization:** the session store maps tokens to data. Producing the token-to-user binding (your auth layer) and validating the token before lookup (your `upgrade()` hook or middleware) are NOT the plugin's job. If your handler calls `session.get(payload.token)` with a wire-supplied token without first confirming the caller owns it, an attacker can lift any active token they happen to know and impersonate its owner. See [Authorize every extension call](#authorize-every-extension-call).

#### Setup

```js
import { redis } from './redis.js';
import { createDistributedSession } from 'svelte-adapter-uws-extensions/redis/session';

export const sessions = createDistributedSession(redis, {
  ttl: 30 * 60 * 1000   // 30 minutes
});
```

#### Use

<!-- doc-code: fragment reason="HTTP or WebSocket handler excerpts: sessions and token come from setup; return exits the request handler." -->
```js
// On login (HTTP handler):
await sessions.set(token, { userId: 42, role: 'admin' });

// On WS upgrade or HTTP request:
const data = await sessions.get(token);
if (!data) return error(401, 'session expired');

// Refresh without reading data:
await sessions.touch(token);

// Logout:
await sessions.delete(token);
```

#### Storage shape

Each session is one Redis string at `{prefix}sess:{token}` containing the JSON-encoded data, with a TTL of `ttl`. Single round-trip for every operation: `SET key json PX ttl` to write, `GET key` plus `PEXPIRE key ttl` to read with sliding refresh, `PEXPIRE` to touch, `UNLINK` to delete. JSON blob keeps the whole record atomic on replace; partial-field updates are not a feature - callers do `set(token, { ...await get(token), changed: 'value' })` for that.

#### Sliding TTL

Every `set` resets the TTL to `ttl`. By default `get` and `touch` also extend the TTL on a hit (the adapter's bundled `Session` plugin does the same). Disable read-time refresh via `refreshOnGet: false` for read-only flows where reads should not act as liveness signals.

`touch(token)` and `delete(token)` return `true` if the entry was present and the operation succeeded, `false` if the entry was missing or already expired. `get(token)` returns `null` for missing, expired, or corrupt (non-JSON) entries; the corrupt-entry path is treated as a miss so the next `set` cleanly overwrites. Raw `get`, `set`, `touch` and `delete` reject a token that is not a non-empty string, is longer than 4096 UTF-16 code units (`String.length`, not UTF-8 bytes) or starts with the reserved `byuser:` or `identity:` prefix, before any Redis command. `withHooks` treats an oversized token from `identify` as anonymous without touching Redis, under either `onLoadError` policy.

`purgeUser` checks each token in the user's index before building record keys. It reads the index first (and, with `forgetIdentity`, advances the erasure fence). An invalid token rejects with `code: 'ERASURE_INDEX_INCOMPLETE'`, `erasureIndexIncomplete: true` and the validation error as `cause`, and the token stays in the index for repair and a retry. One in the user's own index stops the purge before any record is removed (`removed: 0`); one in the legacy `forgetUserId` index, checked after the identity's records are erased, reports their count as `removed`.

#### Options

| Option | Default | Description |
|---|---|---|
| `keyPrefix` | `'sess:'` | Prefix prepended (after the client `keyPrefix`) to every session key. |
| `ttl` | `86_400_000` (24h) | Sliding TTL window in milliseconds, the adapter's `createSession` option: any positive number, a fraction rounded up to a whole millisecond. `ttlMs` is the same option under this store's earlier name, in whole milliseconds; setting both throws unless they give the same lifetime. |
| `refreshOnGet` | `true` | Whether `get(token)` extends the TTL on a hit. |
| `identify` | - | `(ctx) => token` for the lifecycle layer below: extract the token from the WS upgrade context (a cookie). Absent or falsy => anonymous connection. |
| `maxAgeMs` | - | Absolute session lifetime (ms), independent of the sliding `ttl`. A session older than this loads as anonymous (forces re-auth regardless of activity). Off by default. |
| `onLoadError` | `'reject'` | What `withHooks` does when the store is unreachable at connect (or `identify` throws): `'reject'` fails closed (refuse the upgrade), `'anonymous'` fails open. An unknown/expired token is never an error - always a clean anonymous connection. |
| `breaker` | - | Optional circuit breaker for the Redis ops. |
| `metrics` | - | Optional Prometheus metrics registry. |

#### Lifecycle wiring (`create` / `withHooks` / `of`)

The methods above are the low-level token API. For the common case - load the session on connect, read/write it per message, persist on disconnect - wire it into the adapter `hooks.ws` and skip the boilerplate:

<!-- doc-code: ambient names="cookies,createDistributedSession,redis" -->
```js
// session store
export const sessions = createDistributedSession(redis, {
  identify: (ctx) => ctx.cookies.sid,   // where the token lives
  maxAgeMs: 12 * 60 * 60 * 1000,        // optional absolute cap (security)
  // onLoadError defaults to 'reject' (fail closed if Redis is down at connect)
});

// at login - mint a token server-side and set it as a hardened cookie
const token = await sessions.create({ userId: 42, role: 'admin' });
cookies.set('sid', token, { httpOnly: true, secure: true, sameSite: 'lax', path: '/' });

// src/hooks.ws.js - one line, composes with your own auth hooks
export const { upgrade, close } = sessions.withHooks({
  upgrade(ctx) { /* your auth; return false to reject */ },  // optional
  close(ws, ctx) { /* your cleanup */ },                      // optional
});

// any message handler
const s = sessions.of(ws);   // live, mutable, in-memory; null when anonymous
if (s) s.lastSeen = Date.now();   // persisted once, on disconnect
```

- **One Redis read per connection, one write.** The session loads at upgrade onto `ws.userData` and `of(ws)` is a pure memory read - no per-message round-trip. The mutated object is flushed once, on `close`.
- **Composition.** `withHooks` runs your `upgrade` first; a `false` rejection short-circuits with no session load. Your `close` runs after the session is persisted. Return the `upgradeResponse()` wrapper directly from your hook to preserve the session and handshake headers. Copied wrappers are treated as ordinary connection data.
- **Security - load-only, no fixation.** `withHooks` only ever *loads* a session; an unknown client-presented token is a clean anonymous connection, never an auto-created one. Sessions are minted exclusively server-side by `create()`, which generates a 256-bit CSPRNG token. Never trusting a client token is what closes the [session-fixation](https://community.owasp.org/attacks/Session_fixation) hole. Set the minted token as an `httpOnly` + `secure` + `sameSite` cookie (refresh it via the adapter's `authenticate` hook, which rides a normal HTTP response - a `Set-Cookie` on the 101 upgrade is dropped by some strict proxies).
- **`maxAgeMs`** adds an absolute timeout on top of the sliding TTL: a session older than the cap loads as anonymous and the stale key is reaped, forcing periodic re-authentication.
- **Fail-closed by default.** If Redis is unreachable at connect, `onLoadError: 'reject'` (default) refuses the upgrade rather than admitting an unauthenticated connection; switch to `'anonymous'` to prioritize availability over the auth signal.
- **Revocation.** `delete(token)` revokes server-side - the next connection loads anonymous. A connection already open holds its session in memory, so for immediate revocation also close that socket; its close updates only a record that still exists, so it never recreates a deleted or erased session.
- **Layering note.** The lifecycle layer stores a wrapped record (data + creation time) so `maxAgeMs` works; `create` / `withHooks` / `of` use it consistently. `delete` / `touch` / `clear` are shape-agnostic and serve both layers, but do not mix raw `set` / `get` with `create()` on the same token.

#### Pairing with the bundled Session plugin

The stores share `get` / `set` / `delete` / `touch` / `clear` names and sliding-TTL semantics. In memory, `clear()` empties one process's map. On Redis it deletes the sessions of **every instance** using the same key prefix.

Redis-backed storage methods return promises and require `await`. The bundled plugin is synchronous and additionally exposes `size()`, which the distributed store omits. The distributed store also provides `purgeUser`, `create`, `withHooks`, and `of` for erasure and connection lifecycle integration. Both stores measure `ttl` in milliseconds. It is required in memory and defaults to 24 hours here. Redis also accepts its earlier name, `ttlMs`. Only the in-memory plugin applies `maxEntries` to bound its process-local map. The Redis store warns once if you set it.

#### Pairing with the connection registry

Sessions and the [Connection registry](#connection-registry) answer different questions:

- **Session:** "What does the system know about this user across HTTP and WS?" Survives disconnect; persists across reconnect; available even when the user has no live WS.
- **Registry:** "Which instance currently owns this user's WS, and what attributes did the connection register with?" Lives only while the WS is connected; cleared on close (compare-and-delete).

Wire them together by storing the auth token both on the WS userData (so the registry can identify the user) and using the same token to look up session data:

```js
// hooks.ws.js
import { sessions } from '$lib/server/sessions';
import { registry } from '$lib/server/registry';

export async function upgrade({ cookies }) {
  const token = cookies.get('session_id');
  if (!token) return false;
  const session = await sessions.get(token);
  if (!session) return false;
  return { token, userId: session.userId };
}

export const open = registry.hooks.open;
export const close = registry.hooks.close;

export async function message(ws) {
  await sessions.touch(ws.getUserData().token);
}
```

#### Metrics

| Metric | Description |
|---|---|
| `session_get_total{result="hit|miss"}` | Counter of get calls. Hit rate signals cache freshness; a miss spike under steady traffic suggests TTL is too short. |
| `session_set_total` | Counter of set calls. |
| `session_delete_total{result="present|absent"}` | Counter of delete calls. `present` = the entry existed; `absent` = the token was already gone (idempotent logout). |
| `session_touch_total{result="present|absent"}` | Counter of touch calls. `absent` = the entry was missing or already expired. |
| `session_create_total` | Counter of sessions minted via `create()`. |
| `session_lifecycle_total{result="loaded|anonymous|rejected"}` | Counter of `withHooks` connection loads: `loaded` = a session was attached; `anonymous` = no/unknown token (load-only, nothing created); `rejected` = the upgrade was refused (`onLoadError: 'reject'` with the store unreachable, or `identify` threw). |

#### `clear()` and operational notes

`clear()` removes stored sessions for every instance under the configured `keyPrefix` via SCAN + UNLINK. The cost scales with the total session count. Reserve it for isolated tests and operator-initiated wipes. Other keys outside the prefix are untouched.

Open sockets keep their loaded session data in `session.of(ws)`. To revoke access, separately revoke or close those connections on every instance. For [graceful shutdown](#graceful-shutdown), stop the extensions and call `redis.quit()`.

There is intentionally no `size()` method: a cluster-wide count of session keys requires SCAN every time, and exposing it as a synchronous-looking accessor would be misleading. Apps that want session counts should track a separate Redis SET on `set` / `delete` and `SCARD` it.

---

## Task runner

Wraps an effectful operation in a state machine that survives process crashes and naturally fans across cluster instances. Use it for background work that needs durable retry and result tracking: charging a customer, sending a transactional email, posting to a webhook, or kicking off a long-running pipeline. Handler execution is at least once after a lease expires, so externally visible effects must be idempotent or fenced.

Uses the PostgreSQL baseline in the [supported subpath matrix](./docs/postgres-support.md#postgresql-support). Run the version preflight and await schema readiness before starting task workers.

**Task names must match `/^[a-zA-Z][a-zA-Z0-9_-]*$/`** - start with a letter, then letters/digits/underscores/hyphens. Names starting with `_` or a digit are rejected at `register()` time. Trips test fixtures most often (`__noop` -> `noop`).

> **Authorization:** `run(taskName, args)` executes the registered handler with whatever args the caller passes. If your message handler forwards a wire payload straight to `run(...)` without validating that the caller is allowed to invoke this task and own the inputs, an attacker can drive arbitrary registered tasks with arbitrary inputs - charge an account they don't own, send a webhook on someone else's behalf. The handler is server-trusted; the args are not. Validate at the handler boundary, treat args server-side as untrusted input. See [Authorize every extension call](#authorize-every-extension-call).

Three guarantees:

- **Caller-retry idempotency.** Pair the runner with the idempotency store via the `idempotency` option. For `run()`, repeating the same task name and `idempotencyKey` within the store TTL returns the cached result. `enqueue()` does not use this result cache.
  Include trusted tenant and user identifiers in the key when sharing a store. The cache matches on task name and key alone. Erasure metadata does not partition cache hits.
  If the cache write fails after commit, `run()` returns the committed result and reports `EXTENSIONS-ERR-POSTGRES-TASKS-RESULT-CACHE`. The runner tries to save a receipt pointing to the committed row. While the slot is pending a retry gets `TaskInFlightError`. After the lease expires, a matching retry can recover the result from that receipt until `rowTtl` expires or the row is erased. With `forgetUserId`, a tenant-specific purge also clears the paired store's untenanted slots for that globally unique user. Use `forgetIdentity` for tenant-local ids.
- **Worker-crash recovery.** Every attempt holds a fence UUID and a `fence_expires_at` timestamp. The conditional commit `UPDATE ... WHERE fence = $current_fence` is atomic, so a stuck attempt that comes back from the dead cannot overwrite a completed attempt's result. A periodic recovery sweep reclaims rows whose fence has expired and re-drives the handler on a live instance where that name is registered.
- **External-service idempotency.** The `idempotencyKey` is forwarded to the handler, where you pass it on to Stripe / SendGrid / S3 so the side-effect target de-duplicates retries too.

**Guarantee:** exactly one fenced attempt can commit the canonical task result;
expired attempts are reclaimed and retried. **Requires:** the handler observes its
abort signal, and every external effect uses the stable `idempotencyKey` or an
equivalent downstream fence. An expired or paused handler may overlap its
successor, so handler execution itself is not exactly once. **Verified:** run
`npm exec vitest -- run test/postgres/tasks.test.js
test/postgres/tasks-fence-lost.test.js`; the reclaim and stale-commit cases bind
the result-state guarantee, not downstream effect uniqueness.

#### Setup

```js
// src/lib/server/tasks.js
import { pg } from './pg.js';
import { idempotency } from './idempotency.js';
import { createTaskRunner } from 'svelte-adapter-uws-extensions/postgres/tasks';

export const tasks = createTaskRunner(pg, {
  idempotency,           // optional but recommended
  fenceTtl: 60,          // seconds; per-attempt fence lifetime
  recoveryInterval: 30000,
  cleanupInterval: 3600000,
  rowTtl: 7 * 24 * 3600  // keep terminal rows for 7 days
});

tasks.register('charge-customer', async ({ input, idempotencyKey, requestId, traceContext, signal }) => {
  log.info({ requestId, traceContext, customerId: input.customerId }, 'charging customer');
  return await stripe.paymentIntents.create(
    { amount: input.amount, customer: input.customerId },
    { idempotencyKey, signal }
  );
}, {
  retry: {
    maxAttempts: 5,
    backoff: (attempt) => Math.min(1000 * 2 ** (attempt - 1), 60000),
    on: (err) => err.type === 'StripeAPIError'
  }
});
```

#### Usage

```js
// In a form action, RPC handler, anywhere with an awaited result
import { tasks } from '$lib/server/tasks';

export const actions = {
  pay: async ({ request, locals, platform }) => {
    const { amount } = Object.fromEntries(await request.formData());
    const result = await tasks.run('charge-customer', {
      input: { amount, customerId: locals.user.stripeCustomerId },
      idempotencyKey: `charge-${locals.user.id}-${request.headers.get('idempotency-key')}`,
      platform   // captures requestId + live trace context onto the durable row
    });
    return { success: true, paymentIntentId: result.id };
  }
};
```

Pass `platform` (the SvelteKit `event.platform`) to capture the
originating request id and live W3C trace context automatically. They land on the durable task row and surface as `ctx.requestId` and
`ctx.traceContext` in every handler attempt, including dispatch and
recovery on another instance. Override explicitly via `requestId` or
`traceContext`; explicit `traceContext: null` suppresses Platform
fallback. Configure a default `platform` on `createTaskRunner` when
background dispatch/recovery should start structural consumer operations.
Attempts without a valid stored parent start in a cleared context, so their
consumer operation and nested work never inherit the worker timer's context.

#### Schema

Automatic migration creates the base table below and its versioned constraints/indexes. Use `migrate()` for the complete schema when managing DDL separately:

```sql
CREATE TABLE IF NOT EXISTS svti_tasks (
  svti_tasks_id        UUID         PRIMARY KEY,
  name                 TEXT         NOT NULL,
  input                JSONB,
  svti_idempotency_key TEXT,
  user_id              TEXT,                    -- application erasure identity, or null
  request_id           TEXT,                    -- originating platform.requestId, or null
  traceparent          TEXT,                    -- validated W3C context, or null
  tracestate           TEXT,
  status               TEXT         NOT NULL,  -- 'pending' | 'running' | 'committed' | 'failed'
  result               JSONB,
  error                JSONB,
  fence                UUID         NOT NULL,
  fence_expires_at     TIMESTAMPTZ  NOT NULL,
  attempts             INT          NOT NULL DEFAULT 1,
  created_at           TIMESTAMPTZ  NOT NULL DEFAULT now(),
  updated_at           TIMESTAMPTZ  NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_svti_tasks_running_fence
    ON svti_tasks (fence_expires_at) WHERE status = 'running';
CREATE INDEX IF NOT EXISTS idx_svti_tasks_terminal_updated
    ON svti_tasks (updated_at) WHERE status IN ('committed', 'failed');
```

With `autoMigrate: false`, run `migrate(client, { store: 'tasks' })` with the deployment role before deploying. It adds the nullable trace and erasure columns, the user index, and the versioned CHECK constraints and indexes that `ready()` requires; the nullable columns alone do not pass readiness. `postgresMigrations({ store: 'tasks' })` lists the exact SQL; see [schema transitions and readiness](docs/postgres-support.md#schema-transitions-and-readiness). Old rows retain null trace context and erasure identity; backfill `user_id` from trusted application identity when historical task erasure is required. The [pending queue limits](MIGRATION.md#postgresql-task-enqueue-capacity) cover global and trusted identity counts, retained bytes, and capacity refusals.

#### Options

| Option | Default | Description |
|---|---|---|
| `table` | `'svti_tasks'` | Table name |
| `idempotency` | - | An idempotency store ([above](#idempotency-store)). Caches `run()` results per task name and `idempotencyKey`; `enqueue()` does not consult it. |
| `fenceTtl` | `60` | Per-attempt fence lifetime in seconds. Heartbeat extends it while the handler runs. |
| `heartbeatInterval` | `fenceTtl * 1000 / 3` | Positive integer ms below the fence lifetime; zero uses the default, slow renewals coalesce and a missed confidence deadline aborts the handler |
| `recoveryInterval` | `30000` | ms between recovery sweeps. 0 disables. |
| `recoveryBatchSize` | `10` | Max rows reclaimed per sweep |
| `dispatchInterval` | `5000` | ms between dispatch sweeps that claim `enqueue`d pending rows. 0 disables. |
| `dispatchBatchSize` | `10` | Max pending rows claimed per dispatch sweep |
| `awaitPollInterval` | `500` | ms between row reads while `await()` waits |
| `awaitTimeout` | `60000` | ms after which `await()` rejects if the task is still not terminal. 0 = no timeout. |
| `cleanupInterval` | `3600000` | Maximum jitter delay between bounded cleanup passes in ms. 0 disables; [retention limits](docs/postgres-retention.md). |
| `rowTtl` | `604800` (7 days) | Seconds to keep terminal rows before deletion |
| `autoMigrate` | `true` | Apply the versioned schema migrations automatically; `false` only validates an externally migrated schema on `ready()` ([readiness](docs/postgres-support.md#schema-transitions-and-readiness)). Migration is kicked off at construction; `await tasks.ready()` to block until it lands. |
| `serializeErrorCause` | `false` | Persist `error.cause` alongside name/message/stack/code on a failed task. Off by default: handlers routinely attach config-bearing causes (a connection error carries its DSN) and the stored row is re-served by `await()`, `list({ includeStack: true })`, and `onStateChange` when `includeStack: true` is set. |
| `includeStack` | `false` | Include the stored `stack` (and any saved `cause`) on failed `onStateChange` events instead of the default safe summary. Does not change `list()`, which takes its own `{ includeStack: true }`. |
| `maxPayloadBytes` | `262144` (256KB) | Byte ceiling on an encoded task `input` and `result`, and the point at which a persisted error is truncated to fit. Minimum 80 bytes, so a failed row can retain a valid terminal error shape. Worth setting deliberately, because the two sides fail differently - see below. |
| `onStateChange` | - | Local-worker callback fired AFTER each state-machine transition commits. See [Live observation](#live-observation) below. |
| `platform` | - | Default structural Platform request/tracing surface for background dispatch and recovery. Per-call `platform` wins. |
| `breaker` | - | Circuit breaker; bypassed when broken |
| `metrics` | - | Prometheus registry; emits `tasks_*_total` counters |

**On `maxPayloadBytes`.** The input and result sides of the bound fail in different places, and only one of them is free:

- An oversized **input** is refused by `enqueue` / `run` before a row exists. Nothing has happened yet; the caller gets an error and can retry smaller.
- An oversized **result** is **terminal and not retried**. The result is
  deterministic, so a retry would produce the same bytes and the recovery sweep
  would hand the handler back to a worker once per fence expiry forever. By the
  time the cap is met the handler has already run and its side effects have
  landed, so the task reports failure for work that actually happened.

That asymmetry is why the default is a starting point rather than a setting to leave alone. A task that returns a report, an export, or a batch of rows can sit under 256KB on an ordinary run and pass it on a large one - the failure arrives in production, on the big customer, after the work is done. Either raise the bound to cover the largest result the task can produce, or return a **reference** (an object-store key, a row id) and keep the bytes out of the task row. The refusal message names the option so the lever is findable from the error alone. Values below 80 bytes are rejected: no smaller ceiling can retain the required `name` / `message` fields on a terminal error row.

#### Live observation

The runner owns every state-machine transition; expose what it knows via the `onStateChange` callback or read directly with `list()` / `counts()`. Both work without standing up `postgres/notify`.

<!-- doc-code: ambient names="bus,createTaskRunner,metrics,pg" -->
```js
const tasks = createTaskRunner(pg, {
  onStateChange(event) {
    // event.{ taskId, name, oldStatus, newStatus, attempt, requestId, traceContext, result?, error? }
    metrics.inc(`tasks.${event.name}.${event.newStatus}`);
    if (event.newStatus === 'committed') {
      bus.publish(`task:${event.taskId}`, 'committed', { result: event.result });
    }
  }
});

// Wait for migration before polling.
await tasks.ready();

// Dashboard / admin polling tick.
const recent = await tasks.list({ limit: 30 });
const summary = await tasks.counts({ name: 'charge-customer' });
// summary = { pending, running, committed, failed, total }
```

Transitions fired:

- `null -> pending` - `enqueue()` inserts the row.
- `null -> running` - `run()` inserts the first attempt directly.
- `pending -> running` - the dispatch sweep claims the row.
- `running -> running` - retry rearm (within the same `run()` loop) OR recovery sweep (a sibling instance reclaims an expired fence). `attempt` bumps either way.
- `running -> committed` - handler succeeded. `event.result` carries the value.
- `running -> failed` - handler errored past `retry.maxAttempts`. `event.error` (like `tasks.list()`) carries the summary `{ name, message, code?, truncated?, unserialisable? }` (string or finite numeric `code`, no `stack` or `cause`) by default; pass `includeStack: true` to `createTaskRunner` (for `onStateChange`) or `tasks.list({ includeStack: true })` to include the stored `stack` and any saved `cause`.

Errors thrown from the callback (sync or via promise rejection) are caught and `console.warn`ed; they do NOT roll back the state machine. Listeners run on the same tick as the SQL commit but are awaited fire-and-forget; the runner never blocks on them.

Cluster-wide fan-out is a separate concern: `onStateChange` fires on the worker that performed the transition, not across the cluster. Use `postgres/notify` if every instance needs to react.

#### Operator force-takeover

<!-- doc-code: ambient names="taskId,tasks" -->
```js
// Drain this instance: kick its in-flight tasks off so the recovery sweep
// on a healthy instance picks them up faster than waiting for the
// fence_expires_at deadline.
const took = await tasks.takeover(taskId);
// took === true if a row was running and got taken over.
```

`takeover(taskId)` expires the Postgres fence AND (when a Redis fence provider is configured) releases the Redis mirror key, cutting abort latency from O(`heartbeatInterval`) to one tick. The recovery sweep then reclaims the row and re-drives the handler under the registered retry policy.

#### Per-handler retry config

Retry is declared at registration so the policy travels with the handler, not with each call site:

<!-- doc-code: ambient names="PermanentError,handler,tasks" -->
```js
tasks.register('flaky-webhook', handler, {
  retry: {
    maxAttempts: 5,
    backoff: (attempt, err) => Math.min(1000 * 2 ** (attempt - 1), 60000),
    on: (err) => !(err instanceof PermanentError)
  }
});
```

Default is no retry on handler-thrown errors - safe for non-idempotent tasks. Stuck recovery (fence-expired-while-running) is always on; it is not the same thing as retry-on-failure.

#### Handler context

<!-- doc-code: ambient names="context" -->
```ts
import type { TaskHandlerContext } from 'svelte-adapter-uws-extensions/postgres/tasks';
declare const context: TaskHandlerContext<{ userId: string }>;
context.input;           // typed input passed to run()
context.idempotencyKey;  // string | undefined; forward to external services
context.requestId;       // string | null; originating request correlation
context.traceContext;    // TraceContext | null; restored for this attempt
context.fence;           // string; this attempt's fence UUID
context.signal;          // AbortSignal; aborts when the fence is lost
context.attempt;         // number; 1-based attempt counter
```

The `signal` fires when the heartbeat detects another worker has reclaimed the row (your fence_expires_at passed and the recovery sweep took over). Pass it to `fetch`, Stripe, anything that supports cancellation - the handler should bail gracefully when it fires rather than racing the new owner.

#### Errors

`enqueue()` and `enqueueOnce()` reject with `TaskEnqueueCapacityError` (`TASK_ENQUEUE_CAPACITY`) when a new task would exceed a pending count or byte limit. Check `error.limit` and `pendingStats()` before retrying. The rejected submission creates no task or receipt. You can still recover an existing matching receipt with `enqueueOnce()`.

`run()` throws four error shapes:

- `UnknownTaskError` - no handler registered for that name in this process. Dispatch and recovery skip unknown names before claiming because the handler may live on a different deployment.
- `TaskInFlightError` - `run()` reports that the idempotency store holds the slot as pending (another caller is mid-flight for the same key). Caller may surface a 409 to the upstream HTTP request or retry after a backoff.
- `TaskFenceLostError` (`err.code === 'TASK_FENCE_LOST'`) - this worker's fence was superseded by another worker before it could record its outcome, and the canonical result did not become terminal within `awaitTimeout`. `run()` reports the durable outcome the winning worker commits, never this worker's stale local attempt; if that outcome is not yet available it throws this rather than the local value (which the idempotency store would otherwise cache). Retry, or `await(taskId)`, to read the canonical result once it lands. On a lost fence `run()` polls the durable row up to `awaitTimeout` (default 60s) - the same bound as `await()`; `awaitTimeout: 0` polls until the winning worker's outcome lands rather than giving up.
- The handler's own thrown error, after retries are exhausted. Errors are serialised to `{name, message, stack, code, cause}` for the failed-row record and reconstructed as a plain `Error` if a sibling caller reads the row.

#### Async path: `enqueue` + `await`

`run()` blocks the calling process until the handler finishes. Two more verbs let you decouple submission from completion:

- **`enqueue(name, opts)`** - inserts a fresh pending row and resolves after insertion with its new `taskId`. Reusing `idempotencyKey` still creates another task, even with an idempotency store configured: the key is persisted and forwarded to the handler for downstream deduplication only. A dispatch sweep runs each row independently. Keep the returned task ID to inspect or await that submission; a lost insert reply leaves its outcome unknown, so blindly retrying can duplicate work. **`enqueueOnce(name, { tenantId, idempotencyKey, input?, dedupTtlMs?, ... })`** - inserts at most one pending task per tenant, task name and key while its receipt is live, and resolves `{ taskId, dedupExpiresAt }`. A retry with the same input bytes returns the original receipt; different input rejects with `TaskEnqueueConflictError` (`TASK_ENQUEUE_CONFLICT`); a lost reply the primary cannot settle rejects with `TaskEnqueueOutcomeUnknownError` (`TASK_ENQUEUE_OUTCOME_UNKNOWN`), after which you retry the same submission. Both errors carry `tenantId`, `taskName` and `idempotencyKey`, never a task id. `dedupTtlMs` defaults to 24 hours, at most 30 days, fixed at first insertion. `lookupEnqueueReceipt(name, { tenantId, idempotencyKey })` reads the live receipt or null. Pass `tenantId` from trusted server context, never from the request ([durable enqueue receipts](docs/durable-enqueue-receipts.md)).
- **`await(taskId, opts?)`** - block until the task reaches a terminal status. Returns the committed result, throws the stored error, or rejects with a timeout if the task is still pending/running past `awaitTimeout`.

```js
import { tasks } from '$lib/server/tasks';

// Submit a job that will be processed elsewhere
const taskId = await tasks.enqueue('send-welcome-email', {
  input: { userId: locals.user.id },
  idempotencyKey: `welcome-${locals.user.id}` // forwarded to the handler; enqueue does not deduplicate
});

// Optionally block on completion (or fire-and-forget by skipping this)
const result = await tasks.await(taskId, { timeout: 30000 });
```

Use cases:

- **HTTP handler returns 202 quickly**: `enqueue` and respond with the `taskId`. The client polls a status endpoint that reads the row.
- **Cross-instance work distribution**: enqueue from a web tier; a worker tier with the handlers registered picks the row up via dispatch.
- **Decoupling submission from result**: dispatch and recovery select only locally registered names before applying the batch limit. Unsupported rows keep their status, fence and attempt count, so a missing handler cannot repeatedly consume another worker's recovery slots.

The dispatch loop runs every `dispatchInterval` ms (default 5000) and claims up to `dispatchBatchSize` pending rows per sweep via `FOR UPDATE SKIP LOCKED`, taking the oldest row of each tenant scope before a second row of any scope, so one tenant's backlog does not delay the others ([fair dispatch](docs/task-workers.md#fair-dispatch-across-tenants)). Set `dispatchInterval: 0` to disable dispatch entirely (use only `run()` paths). Neither sweep queries for work when this runner has no registered handlers. Inspect stranded work with `list({ name, status: 'pending' })` or `list({ name, status: 'running' })` and `counts({ name })`; an expired `fenceExpiresAt` distinguishes abandoned running attempts. Restore or register the intended handler under its persisted name on a compatible worker to resume those same task IDs on the next sweep, without re-enqueueing or changing their input. A permanently removed handler requires an explicit operator retention decision; unrelated workers do not fail its rows.

`await` polls the task row every `awaitPollInterval` ms (default 500) until terminal or `awaitTimeout` ms (default 60000). For most use cases the runner-level defaults are fine; per-call overrides are available:

<!-- doc-code: ambient names="taskId,tasks" -->
```js
await tasks.await(taskId, { pollInterval: 100, timeout: 10000 });
```

Errors thrown by the handler are reconstructed from the stored row (`name`, `message`, `stack`, `code`, `cause`) when `await` reads a `failed` row. The reconstructed error is a plain `Error`; the original prototype chain does not survive the JSON round-trip.

#### Worker thread execution

By default the handler runs in the current process. For CPU-bound work that would otherwise block the event loop - image resize, hashing, large JSON parse, anything that genuinely consumes a CPU core for long enough to matter - you can opt in to running the handler in a worker thread.

The handler lives in a separate file whose default export is the handler. Pass the handler's file URL to `worker.path`, either as a `URL` object or as its `file://` href. To use a filesystem path, convert it with Node's `pathToFileURL`. The runner spawns a thread pool per task; each thread imports the handler file once at startup and reuses the import across runs. Database and Redis clients cannot be shared across worker threads (native handles do not cross thread boundaries), so the worker file boots its own.

```js
// src/lib/server/workers/resize.js
import sharp from 'sharp';

export default async function resize({ input, signal }) {
  return await sharp(input.imageBuffer, { signal })
    .resize(input.width, input.height)
    .toBuffer();
}
```

```js
// src/lib/server/tasks.js
import { tasks } from './tasks.js';

tasks.register('resize-image', null, {
  worker: new URL('./workers/resize.js', import.meta.url)
});

// Or with explicit pool config:
tasks.register('resize-image', null, {
  worker: {
    path: new URL('./workers/resize.js', import.meta.url),
    pool: { size: 4, idleTimeout: 30000 }
  }
});
```

When `worker` is set, the `handler` argument to `register` must be `null` or omitted - the handler argument exists in the worker file, not at the registration site. Pool defaults: `size: 1`, `idleTimeout: 30000` ms (set to `0` to keep workers warm forever). Workers spawn lazily on first run; idle workers past `idleTimeout` are terminated. Admission has finite job/byte limits and a 30-second queue deadline; saturated inline calls reject before insertion, while durable sweeps wait for capacity. See [task worker admission](docs/task-workers.md) for cancellation, retries and metrics.

The `signal` in the handler context fires when the runner detects a fence loss, exactly as for in-process handlers. The runner forwards an abort message to the worker; the worker translates it into a local `AbortController.abort()` so the handler can bail.

When *not* to use this:

- I/O-bound tasks (HTTP, database, Stripe). Workers add startup cost (~10ms cold, ~50MB memory) and connection-pool duplication; the event loop already handles I/O concurrency natively.
- Anything that needs to share in-memory state with the main process. Workers have separate memory.

When this *is* the right tool: a single handler that synchronously consumes the event loop for tens of milliseconds or more, where blocking the cluster instance's other work is unacceptable.

#### Redis fence provider (force-takeover detection)

Pass an optional `fence` provider to add a second source of truth for "is this attempt's fence still alive". The Postgres row remains the canonical record of task state; the provider mirrors the fence value to an external store with a short TTL refreshed by heartbeat. On every heartbeat tick the runner consults both sources - either reporting "lost" aborts the handler.

The primary value is force-takeover detection. If an operator manually deletes the fence key (or another instance forcibly releases it), the heartbeat sees the divergence and bails immediately, even if the Postgres `fence_expires_at` would still pass. Useful for ops scenarios like "drain this instance, kick its in-flight tasks off so the recovery sweep on a healthy instance picks them up faster than waiting for the Postgres deadline."

<!-- doc-code: ambient names="idempotency,pg,redis" -->
```js
import { createRedisFence } from 'svelte-adapter-uws-extensions/redis/fence';
import { createTaskRunner } from 'svelte-adapter-uws-extensions/postgres/tasks';

export const tasks = createTaskRunner(pg, {
  idempotency,
  fence: createRedisFence(redis, { keyPrefix: 'fence:' })
});
```

The provider exposes `acquire`/`heartbeat`/`release`. The runner pairs each with the matching Postgres operation: `acquire` runs after the row is inserted/rearmed; `heartbeat` runs before the Postgres heartbeat each tick and short-circuits the abort path on its own; `release` is best-effort after a terminal commit/fail.

`createRedisFence` options:

| Option | Default | Description |
|---|---|---|
| `keyPrefix` | `'fence:'` | Prefix prepended (after the client keyPrefix) to every fence key |

The Redis side uses two atomic Lua scripts: heartbeat is `if get == fence then pexpire end`, release is `if get == fence then del end`. No fence held by another owner can be released or refreshed by accident.

---

## Development dashboard

With `NODE_ENV=development`, active extensions contribute a `cluster-health`
section to the adapter dashboard at `/__uws/dashboard`. It shows Redis connection
and subscriber state, Postgres pool pressure, relay attachment and queue depth,
leadership, clock skew, and anonymous registry and presence counts. Backend
addresses, key prefixes, channel names, user identities and payloads are excluded.

Each component reports its most recently initialized instance; recreating it during
hot reload replaces its reading. `quit()`, `end()`, `deactivate()`, `stop()` and
`destroy()` remove their own readings, and an older instance stopping cannot remove
its replacement. The contributor makes no backend requests or background polls and
uses the same runtime values as the metrics exporter. Unmeasured values are `null`
rather than estimated. The adapter owns snapshot sequencing and rendering. Outside development, no contributor is registered.

## Prometheus metrics

Exposes extension metrics in Prometheus text exposition format. No external dependencies. Zero overhead when not enabled - every metric call uses optional chaining on a nullish reference, so V8 short-circuits on a single pointer check. Jobs, task attempts and durable dead-letter backlog share the [background work metric schema](docs/background-metrics.md) with svelte-realtime.

Built-in topic, group, tenant and lock/leader key labels collapse to `all` by default. Supply `mapTopic` (or the lock/leader `mapKey`) only when you can map identifiers to a small set of non-identifying classes. An explicit identity mapper restores raw labels and makes their privacy and retention your responsibility. Application-defined metric labels are also your responsibility. Erasing replay or other payloads cannot delete previously scraped time series; avoid recording personal identifiers in labels. Publish-rate gauges sum sampled topics in each mapped class; presence gauges sum per-topic user memberships in each class.

Registering a name again requires the same help text, labels, series cap and histogram configuration. Label order and bucket order do not matter; conflicting registrations throw before observations can use the wrong instrument. The name `prometheus_series_dropped_total` is reserved for registry drop accounting, including when a registry prefix is configured.

#### Setup

```js
// src/lib/server/metrics.js
import { createMetrics } from 'svelte-adapter-uws-extensions/prometheus';

export const metrics = createMetrics({
  prefix: 'myapp_',
  mapTopic: (topic) => topic.startsWith('room:') ? 'room' : 'other'
});
```

Pass the `metrics` object to any extension via its options:

```js
import { metrics } from './metrics.js';
import { redis } from './redis.js';
import { createPresence } from 'svelte-adapter-uws-extensions/redis/presence';
import { createPubSubBus } from 'svelte-adapter-uws-extensions/redis/pubsub';
import { createReplay } from 'svelte-adapter-uws-extensions/redis/replay';
import { createRateLimit } from 'svelte-adapter-uws-extensions/redis/ratelimit';
import { createGroup } from 'svelte-adapter-uws-extensions/redis/groups';
import { createCursor } from 'svelte-adapter-uws-extensions/redis/cursor';

export const bus = createPubSubBus(redis, { metrics });
export const presence = createPresence(redis, { metrics, key: 'id' });
export const replay = createReplay(redis, { metrics });
export const limiter = createRateLimit(redis, { points: 10, interval: 1000, metrics });
export const lobby = createGroup(redis, 'lobby', { metrics });
export const cursors = createCursor(redis, { metrics });
```

#### Mounting the endpoint

In SvelteKit, wire the registry into the adapter so its own upgrade-path counters (`upgrade_admitted_total`, `upgrade_rejected_total{reason}`, `upgrade_inflight`, ...) register into the same registry, then scrape it from a route via `platform.metrics`:

<!-- doc-code: ambient names="adapter" -->
```js
// svelte.config.js -- point the adapter at the metrics MODULE by path (a string),
// not an inline registry object: adapter options are serialized into the build, so
// a live object passed here never reaches the bundled runtime (silent no-op).
adapter({ websocket: { metrics: './src/lib/server/metrics.js' } });
```

```js
// src/routes/metrics/+server.js -- scrape via platform.metrics, the registry the
// adapter exposes on the platform. Do NOT re-import the metrics module in the route:
// in a production build that can resolve to a second, empty copy.
export const GET = ({ platform }) =>
  new Response(platform.metrics.serialize(), {
    headers: { 'content-type': 'text/plain; version=0.0.4' }
  });
```

On a standalone uWebSockets.js server you hold the raw `app`, so mount the bundled handler directly:

<!-- doc-code: ambient names="app,metrics" -->
```js
app.get('/metrics', metrics.handler);
```

Or use `metrics.serialize()` to get the raw text and serve it however you like. Gauge `collect()` callbacks run synchronously. If one throws or returns a promise, the scrape omits that gauge and includes the other metrics. The next scrape retries the callback. The first failure in a streak reports `EXTENSIONS-ERR-PROMETHEUS-COLLECTOR` with the metric name. Fetch remote values outside the callback and use the latest snapshot during collection.

**Recommended deployment shape:** mount the metrics endpoint behind a network barrier whenever possible - a private scrape-only port, an internal load balancer, or a sidecar scrape target. The default `metrics.handler` does no auth; the assumption is that your scraper is the only thing that can reach the listener.

When same-listener mount is unavoidable (the metrics endpoint shares its port with public traffic), use `metrics.authedHandler(predicate)`:

<!-- doc-code: ambient names="app,metrics" -->
```js
// Token-based auth, token from env. Compare with `metrics.tokenEquals`,
// never `===`: comparing a secret with `===` exits at the first differing
// byte, which is a timing oracle for the token.
const expectedToken = process.env.METRICS_SCRAPE_TOKEN;
app.get('/metrics', metrics.authedHandler(
  (res, req) => metrics.tokenEquals(req.getHeader('x-scrape-token'), expectedToken)
));
```

`metrics.tokenEquals(presented, expected)` is a constant-time string comparison (also exported as `tokenEquals` from the module). It compares fixed-width digests, so the work done does not depend on either side's length and the timing reveals nothing about the expected token - including its length. It returns `false` for any non-string input, and `false` whenever either side is the **empty string**: `process.env.METRICS_SCRAPE_TOKEN` is `''` when the variable is set-but-empty and `req.getHeader()` returns `''` for an absent header, so an empty-vs-empty comparison would otherwise authorize every unauthenticated scrape at exactly the moment you believed you had enabled auth. Set the variable to a real generated token, and treat "unset" as a deploy error rather than relying on this.

The predicate receives `(res, req)` and returns truthy to allow or falsy to deny. Async predicates are awaited. Predicate exceptions are caught and treated as denial. Denials return `401 Unauthorized` with no metrics body and no internal error info leaked.

#### Options

| Option | Default | Description |
|---|---|---|
| `prefix` | `''` | Prefix for all metric names |
| `mapTopic` | `() => 'all'` | Map topic, group and tenant identifiers to bounded, non-identifying label classes. |
| `defaultBuckets` | `[0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1]` | Duration buckets in seconds. Built-in Redis relay and PostgreSQL operation durations declare their own bounds through 10 and 60 seconds respectively. For count, byte or millisecond observations, supply explicit buckets (or retain the former `[1, 5, 10, 25, 50, 100, 250, 500, 1000]` via this option). Historical bucket counts cannot be converted to the new layout. |
| `maxSeries` | `10_000` | Per-metric series cap; past this, new labelsets are dropped and `prometheus_series_dropped_total{metric}` counts them. Pass `Infinity` to disable. |
| `maxBuckets` | `32` | Maximum buckets a histogram may declare. Throws at registration if exceeded. Pass `Infinity` to disable. |

Metric names must match `[a-zA-Z_:][a-zA-Z0-9_:]*` and label names must match `[a-zA-Z_][a-zA-Z0-9_]*` (no `__` prefix). Invalid names throw at registration time. HELP text containing backslashes or newlines is escaped automatically.

Use `gauge.remove(labels?)` when a sample becomes unavailable. It removes only the matching validated label set, leaves the metric family registered, and is safe to repeat. A later `set` recreates the sample; missing data is never published as zero or `NaN`.

#### Cardinality control

Identifier labels default to `all`. To distinguish a bounded set of non-identifying classes, use `mapTopic` with a safe fallback for every unmatched topic:

<!-- doc-code: ambient names="createMetrics" -->
```js
const metrics = createMetrics({
  mapTopic: (topic) => {
    if (topic.startsWith('room:')) return 'room:*';
    if (topic.startsWith('user:')) return 'user:*';
    return 'other';
  }
});
```

#### WebSocket observability helpers

Two drop-in wirers for adapter telemetry:

<!-- doc-code: ambient names="platform" -->
```js
import {
  createMetrics,
  wirePublishRateMetrics,
  connectionMetricsHook
} from 'svelte-adapter-uws-extensions/prometheus';

export const metrics = createMetrics({ prefix: 'myapp_' });

// In setup, once you have a `platform`:
wirePublishRateMetrics(platform, metrics, { topN: 10 });

// In hooks.ws.js:
export const close = connectionMetricsHook(metrics);
```

`wirePublishRateMetrics` registers `ws_topic_publish_rate{topic="..."}` and `ws_topic_publish_bytes{topic="..."}` gauges that read `platform.pressure.topPublishers` at scrape time - no continuous accounting on the publish hot path. The `topN` cap (default 10) bounds gauge cardinality; topic labels default to `all`, including custom registries without `mapTopic`. An explicit `mapTopic` (on the registry or inline) can opt into bounded topic categories.

`connectionMetricsHook(metrics, userClose?)` returns a close-hook that emits per-connection histograms (`ws_connection_duration_seconds`, `ws_connection_messages_in` / `_out`, `ws_connection_bytes_in` / `_out`) plus a `ws_connection_close_total{code}` counter from the close-ctx fields the adapter populates. Compose with your own close logic by passing a function as the second argument; it runs after the metrics are recorded:

<!-- doc-code: ambient names="connectionMetricsHook,metrics" -->
```js
export const close = connectionMetricsHook(metrics, async (ws, ctx) => {
  // your own teardown - runs after metrics, with the same ctx
});
```

The adapter provides `topPublishers` on the pressure snapshot and duration, message and byte counts in the close context.

#### Metrics reference

**Pub/sub bus** ([relay outcomes, delivery gaps and durations](docs/relay-metrics.md))

| Metric | Type | Description |
|---|---|---|
| `pubsub_messages_relayed_total` | counter | Messages relayed to Redis |
| `pubsub_messages_received_total` | counter | Messages received from Redis |
| `pubsub_echo_suppressed_total` | counter | Messages dropped by echo suppression |
| `pubsub_parse_errors_total` | counter | Malformed envelopes dropped on receive |
| `pubsub_relay_batch_size` | histogram | Relay batch size per flush |
| `pubsub_degraded_total` | counter | Auto-emitted `degraded` events |
| `pubsub_recovered_total` | counter | Auto-emitted `recovered` events, including the ones that only ask clients to refetch after lost delivery, so it can exceed `pubsub_degraded_total` |

**Sharded pub/sub bus**

| Metric | Type | Labels | Description |
|---|---|---|---|
| `sharded_pubsub_messages_relayed_total` | counter | `topic` | Messages SPUBLISHed |
| `sharded_pubsub_messages_received_total` | counter | `topic` | Messages received via SSUBSCRIBE |
| `sharded_pubsub_echo_suppressed_total` | counter | | Sharded messages dropped by echo suppression |
| `sharded_pubsub_parse_errors_total` | counter | | Malformed envelopes dropped on receive |
| `sharded_pubsub_ssubscribes_total` | counter | | SSUBSCRIBE calls (first follower per channel) |
| `sharded_pubsub_sunsubscribes_total` | counter | | SUNSUBSCRIBE calls (last follower out) |

**Adapter telemetry (`wirePublishRateMetrics` + `connectionMetricsHook`)**

| Metric | Type | Labels | Description |
|---|---|---|---|
| `ws_topic_publish_rate` | gauge | `topic` | Messages per second sampled from `platform.pressure.topPublishers` (top N) |
| `ws_topic_publish_bytes` | gauge | `topic` | Bytes per second sampled from `platform.pressure.topPublishers` (top N) |
| `ws_connection_duration_seconds` | histogram | | Connection duration in seconds at close |
| `ws_connection_messages_in` | histogram | | Messages received per connection at close |
| `ws_connection_messages_out` | histogram | | Messages sent per connection at close |
| `ws_connection_bytes_in` | histogram | | Bytes received per connection at close |
| `ws_connection_bytes_out` | histogram | | Bytes sent per connection at close |
| `ws_connection_close_total` | counter | `code` | Connections closed by close code (codes 3000-4999 share the label `app`) |

**Presence**

| Metric | Type | Labels | Description |
|---|---|---|---|
| `presence_joins_total` | counter | `topic` | Join events |
| `presence_joins_aborted_total` | counter | `topic`, `reason` | Joins rolled back or skipped (`ws_closed`, `rate_limited`, `subscription_refused`) |
| `presence_leaves_total` | counter | `topic` | Leave events |
| `presence_heartbeats_total` | counter | | Heartbeat refresh cycles |
| `presence_total_online` | gauge | `topic` | Sum of per-topic online user counts by mapped class on this instance |
| `presence_heartbeat_latency_ms` | gauge | | Duration of the most recent heartbeat tick in ms, or the age of the oldest refresh still outstanding |
| `presence_keyspace_cleanups_total` | counter | | Topic hash removals that triggered an empty-list emit (keyspace mode only) |

**Replay buffer (Redis and Postgres)** - [Redis corrupt-input counters and diagnostics](docs/input-drops.md)

| Metric | Type | Labels | Description |
|---|---|---|---|
| `replay_publishes_total` | counter | `topic` | Messages published |
| `replay_messages_replayed_total` | counter | `topic` | Messages replayed to clients |
| `replay_truncations_total` | counter | `topic` | Truncation events detected |
| `replay_resume_topic_overflows_total` | counter | | Resume frames whose topic set exceeded `MAX_RESUME_TOPICS`; increments per frame even while the warning is throttled |
| `replay_replications_total` | counter | | Publishes confirmed replicated within timeout (Redis only, `durability: 'replicated'` mode) |
| `replay_replication_timeouts_total` | counter | | Publishes that did not reach `minReplicas` within timeout |
| `replay_idmp_hits_total` | counter | `topic` | `publishIdempotent` calls served from the dedup cache (no XADD) |
| `replay_idmp_writes_total` | counter | `topic` | `publishIdempotent` calls that produced a new entry |
| `replay_corruptions_total` | counter | `topic` | Stored entries dropped on read as corrupt or an unknown envelope version (Redis only) |

**Rate limiting**

| Metric | Type | Description |
|---|---|---|
| `ratelimit_allowed_total` | counter | Requests allowed |
| `ratelimit_denied_total` | counter | Requests denied |
| `ratelimit_bans_total` | counter | Bans applied |

**Broadcast groups**

| Metric | Type | Labels | Description |
|---|---|---|---|
| `group_joins_total` | counter | `group` | Join events |
| `group_joins_rejected_total` | counter | `group` | Joins rejected (full) |
| `group_leaves_total` | counter | `group` | Leave events |
| `group_publishes_total` | counter | `group` | Publish events |

**Cursor** - [Input and background failure counters](docs/input-drops.md)

| Metric | Type | Labels | Description |
|---|---|---|---|
| `cursor_updates_total` | counter | `topic` | Cursor update calls |
| `cursor_broadcasts_total` | counter | `topic` | Broadcasts actually sent |
| `cursor_throttled_total` | counter | `topic` | Updates deferred by throttle |

**LISTEN/NOTIFY bridge**

| Metric | Type | Labels | Description |
|---|---|---|---|
| `notify_received_total` | counter | `channel` | Notifications received |
| `notify_parse_errors_total` | counter | `channel` | Parse failures |
| `notify_reconnects_total` | counter | | Reconnect attempts |

**Admission control**

| Metric | Type | Labels | Description |
|---|---|---|---|
| `admission_accepted_total` | counter | `class` | `shouldAccept` calls that returned `true` |
| `admission_rejected_total` | counter | `class`, `reason` | `shouldAccept` calls that returned `false`, labeled with the pressure reason that caused rejection |

**Per-IP upgrade bucket**

| Metric | Type | Labels | Description |
|---|---|---|---|
| `upgrade_bucket_admitted_total` | counter | | Upgrades admitted by the per-IP bucket |
| `upgrade_bucket_rejected_total` | counter | | Upgrades rejected by the per-IP bucket |
| `upgrade_bucket_fail_open_total` | counter | | Upgrades admitted because the Redis bucket was unavailable |
| `upgrade_bucket_evicted_total` | counter | | LRU evictions under the entry cap (local variant) |

**Capability cookie**

| Metric | Type | Labels | Description |
|---|---|---|---|
| `capability_cookie_misses_total` | counter | `reason` | Failed verifications: `missing` (absent while required) or `invalid` (presented but failed to verify; includes expired) |

The adapter's own upgrade-path counters and gauges (`upgrade_admitted_total`, `upgrade_rejected_total{reason}`, `upgrade_inflight`, `waiting_room_queue_depth`, `protection_posture_state`, `protection_posture_transitions_total{from,to}`) register through the same registry when you point the adapter at the metrics module by path - `adapter({ websocket: { metrics: './src/lib/server/metrics.js' } })`, see [Mounting the endpoint](#mounting-the-endpoint) and the adapter README's admission section. (Passing an inline registry object here is a silent no-op: adapter options are serialized into the build, so a live object never crosses into the bundled runtime.) One registry, one `/metrics` endpoint, the whole admission stack on one dashboard.

**Job queue**

| Metric | Type | Labels | Description |
|---|---|---|---|
| `jobs_enqueued_total` | counter | `queue` | Jobs enqueued |
| `jobs_claimed_total` | counter | `queue` | Jobs claimed (rows returned by `claim`) |
| `jobs_completed_total` | counter | `queue` | Jobs completed (deleted) |
| `jobs_failed_total` | counter | `queue` | Jobs released via `fail()` for retry |

**Redis Functions**

| Metric | Type | Labels | Description |
|---|---|---|---|
| `redis_function_loads_total` | counter | `library` | `FUNCTION LOAD` calls |
| `redis_function_calls_total` | counter | `library`, `function` | `FCALL` calls |
| `redis_function_errors_total` | counter | `library`, `function` | `FCALL` calls that threw |

---

## Sensitive data

Three helpers in [`shared/sensitive.js`](src/shared/sensitive.js) (re-exported from `svelte-adapter-uws-extensions/sensitive`) cover the recurring "this value might be a credential" problem so callers do not have to write a redactor per call site.

### `stripInternal(obj)` -- safe to spread, safe to log

Recursively strips sensitive and adapter-internal keys from a user-supplied object, returning a clone you can hand to `Object.assign`, `JSON.stringify`, or `console.log` without leaking credentials or polluting the prototype chain.

<!-- doc-code: ambient names="req,target" -->
```js
import { stripInternal } from 'svelte-adapter-uws-extensions/sensitive';

const userData = JSON.parse(req.body);
const safe = stripInternal(userData);

console.log('upload from', safe);   // safe to log
Object.assign(target, safe);        // safe to spread
JSON.stringify(safe);               // safe to serialize
```

**Safe to spread** (no prototype pollution at the target).

- Keys starting with `__` are dropped at every depth. Catches `__proto__` on a `JSON.parse('{"__proto__":{...}}')` payload before it can reach an `Object.assign` target.
- The literal own-property names `constructor` and `prototype` are dropped. Catches the parallel "shadow via own property on the target" class.
- The result is still a plain `{}` (not `Object.create(null)`) so callers depend on `.toString()`, `.hasOwnProperty()`, and `instanceof Object`. The spread-safety guarantee comes from filtering the dangerous keys at iteration, not from a null-prototype result.

**Safe to log** (no credentials in logs).

- Keys matching `/token|secret|password|passwd|passphrase|api[_-]?key|private[_-]?key|access[_-]?key|auth|session|cookie|jwt|credential/i` are dropped at every depth. Conservative substring match: a `session_id` field is dropped; a `payment_method` field is not. If your domain field name happens to contain one of those substrings, give the public-surface field a different name.
- Binary views (`Buffer`, `Uint8Array`, any `TypedArray`, `DataView`, raw `ArrayBuffer`) are replaced with the string `'[bytes: <byteLength>]'`. Naively walking a `Buffer` via `Object.keys` yields `{"0":byte0,"1":byte1,...}` which `JSON.stringify` happily serializes -- if those bytes were a JWT, the credential lands in stderr.

**Cycle-safe.** A per-call `WeakSet` tracks ancestors; the second visit to a node returns `undefined` rather than recursing forever.

**Not safe for** keys whose name does not match the conservative pattern. `account_balance`, `internal_billing_ref`, `medical_record_id` -- the helper does not know those are sensitive in your domain. If your app has domain-specific PII, layer a second redactor on top of `stripInternal`.

### `redactConnectionUrl(url)` -- safe to embed in logs and errors

Redacts the password segment of a connection URL so the URL is safe to include in error messages, structured log lines, or assertion context. Substitutes `:password@` userinfo and `password=` / `pass=` / `pwd=` / `sslpassword=` query params with `***`. A query password runs to the next `&` or `#`; with neither after it, everything to the end of the input is replaced. A userinfo password runs from the first `:` after `://` to the last `@` before the next `/`, `?` or `#`, so when a URL with no path, query or fragment is followed by text containing an `@`, everything from that `:` to the last such `@` is removed, host and port included. Other bytes pass through unchanged, except that a JSON string that held a password is re-encoded. The input can be a whole message or stack trace holding several URLs, and a valid JSON document is redacted string by string, keeping its structure and other fields. A string nested more than eight JSON string layers deep is replaced with `***` when it contains an `@`, a `?` or a `\u` escape. Non-string input passes through `String(url)` without scanning, so callers can pipe arbitrary error context through without a type guard. Used internally by every connection failure log so a leaked DSN cannot escape via an unwrapped `err.message`. The scanner also recognizes addresses without `://`, including Unix socket paths with query parameters and PostgreSQL scheme-only connection strings. For bare userinfo in free text, it uses the last authority `@` followed by a host byte. Text that resembles a bare connection address can be masked even when it came from prose. The byte-level scan handles three cases that a naive regex misses:

- **Passwords containing `@`** (`redis://user:p@ssword@host`) -- a first-`@` regex stops too early and leaks the password tail; the scan walks to the LAST `@` in the authority region.
- **IPv6 hosts** (`redis://:secret@[::1]:6379`) -- host brackets are kept, and brackets inside a password count as password bytes, since drivers accept them there.
- **Query-string passwords** (`postgres://host/db?password=hunter2`) -- pg accepts `password` and `sslpassword` as connection parameters; redaction matches `password`, `pass`, `pwd` and `sslpassword` case-insensitively, also when percent-encoded.

```js
import { redactConnectionUrl } from 'svelte-adapter-uws-extensions/sensitive';

const url = 'postgres://user:hunter2@db.internal:5432/app?sslmode=require';
console.error('connect failed:', redactConnectionUrl(url));
// connect failed: postgres://user:***@db.internal:5432/app?sslmode=require
```

### `createSensitiveWarner(prefix)` -- one-shot dev warning

Returns a function that scans a userData object (up to depth 3) and calls `console.warn` once if it finds a key matching `/token|secret|password|passwd|passphrase|key|auth|session|cookie|jwt|credential/i`. After the first warning the function latches and is a no-op. It skips binary views (`Buffer`, any `TypedArray`, `DataView`, raw `ArrayBuffer`) and stops after visiting 1000 objects, keys and array entries, so a large payload costs a bounded scan. Meant for an app's own broadcast surfaces: wire one warner per surface and it gives a one-time hint when a developer forgets to strip credentials from the data. The presence and cursor trackers do not use it; their default `select` copies only an identity field.

<!-- doc-code: ambient names="userData" -->
```js
import { createSensitiveWarner } from 'svelte-adapter-uws-extensions/sensitive';
const warn = createSensitiveWarner('chat-roster');
warn(userData); // logs once if userData has anything credential-shaped
warn(userData); // no-op after the latch
```

The warner uses the broader pattern (the bare substring `"key"` is included) because at the warning stage the cost of a false positive is just a developer-facing `console.warn` line, not silent data loss. The redaction pattern used by `stripInternal` deliberately omits `"key"` to avoid dropping legitimate id-like fields.

### What these helpers do not do

- **Inbound payload validation.** These helpers redact what flows OUT; they do not validate what comes IN. Use a schema validator (`zod`, `valibot`, custom) at the message-handler boundary.
- **Wire-format payloads to clients.** A handler that returns user data to the client should redact at the boundary explicitly. Piping through `stripInternal` works but is a heavy hammer -- a typed select projection is usually clearer.
- **Domain-specific PII filtering.** The conservative substring pattern catches generic credentials, not application-specific PII. If your domain has fields the helper cannot recognize, layer a second redactor.
- **Replace not logging sensitive data in the first place.** The cheapest credential leak is the one you never log. Default to redaction at the source.

---

## URL safety (SSRF)

A server-side handler that fetches a user-supplied URL -- an outbound webhook, a link preview, an avatar-from-URL import -- is a classic server-side request forgery (SSRF) target. An attacker submits a URL that points back inside the trust boundary: the cloud instance-metadata endpoint (`169.254.169.254`, which hands out IAM credentials), a loopback admin panel, or an RFC1918 service. `isSafeUrl` in [`shared/safe-url.js`](src/shared/safe-url.js) (re-exported from `svelte-adapter-uws-extensions/safe-url`) answers "is it safe to fetch this URL" with a single boolean, with a zero-config strict default.

<!-- doc-code: ambient names="userWebhookUrl" -->
```js
import { isSafeUrl } from 'svelte-adapter-uws-extensions/safe-url';

// Zero-config: strict mode. false for loopback, link-local, RFC1918,
// IPv6 ULA/link-local, and the cloud-metadata IP.
if (!isSafeUrl(userWebhookUrl)) {
	throw new Error('Webhook URL is not allowed');
}
await fetch(userWebhookUrl);
```

### What strict mode blocks

| Class | Range / host | `reason` |
| --- | --- | --- |
| Loopback | `127.0.0.0/8`, `::1`, `localhost`, `*.localhost`, `localhost.localdomain` | `loopback` |
| Unspecified | `0.0.0.0/8`, `::` | `unspecified` |
| Link-local IPv4 | `169.254.0.0/16` | `link-local` |
| Cloud metadata | `169.254.169.254`, `fd00:ec2::254`, `metadata`, `metadata.goog`, `metadata.google.internal`, `instance-data`, `instance-data.ec2.internal` | `metadata` |
| Shared address space | `100.64.0.0/10` | `cgnat` |
| Benchmarking | `198.18.0.0/15` | `benchmark` |
| Multicast | `224.0.0.0/4`, `ff00::/8` | `multicast` |
| Documentation | `192.0.2.0/24`, `198.51.100.0/24`, `203.0.113.0/24`, `2001:db8::/32` | `reserved` |
| Other reserved addresses | `192.0.0.0/24`, `240.0.0.0/4`, `100::/64`, `2001::/32` | `reserved` |
| Embedded user information | Credentials or an empty `@` in the authority | `userinfo` |
| Unknown mode | Any mode outside `strict`, `allowlist` and `off` | `invalid-mode` |
| RFC1918 | `10.0.0.0/8`, `172.16.0.0/12`, `192.168.0.0/16` | `rfc1918` |
| IPv6 ULA | `fc00::/7` (`fc00::/8` + `fd00::/8`) | `ula` |
| IPv6 link-local | `fe80::/10` | `link-local` |
| Non-http(s) scheme | `file:`, `gopher:`, `ftp:`, `data:`, `redis:`, ... | `bad-scheme` |
| Unparseable | URL parsing fails or the hostname contains only dots | `parse-error` |

IPv4-mapped / IPv4-compatible IPv6 forms (`::ffff:a.b.c.d`, `::a.b.c.d`) are unwrapped to their embedded IPv4 and re-checked against every IPv4 rule, so `::ffff:169.254.169.254` cannot smuggle the metadata IP past an IPv4-only check.

### Obfuscation evasions it normalises

A naive validator that matches on the raw string is bypassed by the many ways an IP can be spelled. `isSafeUrl` reads the parsed `URL.hostname` and normalises every encoding before matching:

- **Decimal / octal / hex / short-form IPv4.** `http://2130706433/`, `http://0x7f000001/`, `http://0x7f.0.0.1/`, `http://0177.0.0.1/`, `http://127.1/` all classify as loopback.
- **IPv4-mapped IPv6.** `http://[::ffff:169.254.169.254]/` classifies as `metadata`.
- **Embedded credentials.** Strict and allowlist modes reject embedded user information even on a public host. A blocked host still reports its range first.
- **Trailing dot and case.** `http://LOCALHOST./` is loopback.

### `checkUrl(url, options)` -- the reason a URL was rejected

When you need to log or branch on *why*, `checkUrl` returns `{ safe, reason }` with the same checks:

<!-- doc-code: ambient names="log,userWebhookUrl" -->
```js
import { checkUrl } from 'svelte-adapter-uws-extensions/safe-url';

const result = checkUrl(userWebhookUrl);
if (!result.safe) {
	log.warn('blocked outbound URL', { reason: result.reason });
}
```

### Modes

<!-- doc-code: ambient names="isSafeUrl,url" -->
```js
// Allowlist: only these hosts pass; everything else is blocked even if public.
// The SSRF ranges still win, so an allowlist of `localhost` does NOT re-open loopback.
isSafeUrl(url, { mode: 'allowlist', allow: ['hooks.partner.com', 'api.acme.io'] });

// Off: the explicit, reviewable opt-out for a trusted environment. Returns true
// for any parseable http(s) URL -- but still enforces the http(s) scheme gate,
// because a file:// fetch is never an intended outbound HTTP call.
isSafeUrl(url, { mode: 'off' });
```

### Resolved destinations: the check names the address you connect to

The synchronous checks inspect only the literal host. For a request, pass a
resolver to `checkUrlResolved`. In strict mode it checks every address and
returns a frozen array of approved addresses and the normalized hostname.
A resolver failure yields `unresolved-host`. IP literals skip DNS. With no
resolver or in `off` mode, the result has no address snapshot.

For HTTPS, bind a fresh connection to the approved addresses. The URL still
supplies the hostname for HTTP and TLS.

<!-- doc-code: ambient names="userWebhookUrl" -->
```js
import { checkUrlResolved, createPinnedLookup } from 'svelte-adapter-uws-extensions/safe-url';
import { lookup } from 'node:dns/promises';
import { get } from 'node:https';

const resolve = (host) => lookup(host, { all: true });
const checked = await checkUrlResolved(userWebhookUrl, { resolve });
if (!checked.safe || !checked.addresses || !checked.hostname) throw new Error('blocked destination');
const url = new URL(userWebhookUrl);
if (url.protocol !== 'https:') throw new Error('HTTPS required');
const pin = createPinnedLookup(checked.addresses, { hostname: checked.hostname });
await new Promise((done, reject) => {
	get(url, { lookup: pin, agent: false }, (response) => {
		response.on('error', reject).on('end', () => done(undefined));
		response.resume();
	}).on('error', reject);
});
```

This example follows no redirects. To follow one, call
`await validateRedirectHop(url.href, location, { resolve })` first. The helper
resolves relative locations and rejects HTTPS downgrades by default. Check
`safe`, apply your own destination policy, then pin the new `addresses` and
`hostname` for the returned `url`. Keep a finite redirect limit.

---

## Capacity model

Every internal `Map` / `Set` / queue of factory-or-module-level scope declares an explicit upper bound and a documented saturation behavior, so a runaway publisher, a subscribe-in-loop bug, or a topic-cardinality leak can no longer exhaust process memory silently. The adapter caps entries **per connection** at 1M. Extensions cap entries **per instance** at 10M (an instance can hold ~1M concurrent uWS connections with ~10 entries of state per connection on average), and **cluster-wide** warn-only caps land at 100M (beyond which the in-memory index itself becomes a real memory concern, ~3.2GB on each instance maintaining the index).

Saturation behavior is matched to each data structure's contract:

- **State the protocol depends on** (`userToInstance` for `sendTo` routing, the secondary index buckets, the cluster-wide user index): **warn-only**. Eviction would corrupt routing or matching, so a single structured `console.warn` fires the first time the cap is crossed - surfacing the leak shape - and the index keeps growing.
- **State with overwrite-by-key contract**: not currently used in extensions (this saturation shape lives in the adapter's `WS_COALESCED` and the throttle/debounce plugins).
- **State bounded by the caller** (registry pending requests, presence ws, cursor ws, sharded bus topics, groups local members): **reject new** - the adding caller surfaces an explicit error, and the saturated entry is not added.
- **Redis relay queues** (standard and sharded buses): **withhold newest relay** beyond 8,192 retained envelopes or 8 MiB encoded bytes, including unsettled submissions. One envelope above 8 MiB and within `maxEnvelopeBytes` can occupy an empty queue alone until it settles. Both buses also drop relay work that waited five seconds before submission. Local delivery remains intact for `publish`, `batch` and wire relays; a `publishBatched` call that does not fit throws `RangeError` before any delivery; bounded FIFO chunks yield between submissions. See [relay limits and metrics](docs/relay-metrics.md#bounded-admission-and-draining).

General caps live in `shared/caps.js`; relay queue limits are internal to the queue. These limits are not configurable per instance.

| Cap | Default | Saturation | Notes |
|---|---|---|---|
| `MAX_REGISTRY_SESSIONS_PER_INSTANCE` | 10_000_000 | reject new | `hooks.open` skips the registration past the cap |
| `MAX_REGISTRY_PENDING_REQUESTS` | 10_000_000 | reject new | `request(...)` rejects with "pending requests exceeded" |
| `MAX_REGISTRY_USER_INDEX` | 100_000_000 | warn-only | cluster-wide; eviction would mis-route `sendTo` |
| `MAX_REGISTRY_INDEX_VALUES_PER_KEY` | 10_000_000 | warn-only | per-attribute-key bucket in the secondary index |
| `MAX_SHARDED_BUS_TOPICS` | 10_000_000 | reject new | `follow` / `followBatch` reject distinct-new past the cap; a batch is refused whole |
| Redis relay envelopes per bus | 8_192 | withhold new relay | queued plus unsettled submissions; local delivery remains intact |
| Redis relay encoded bytes per bus | 8 MiB, or one larger allowed envelope | withhold new relay | exact UTF-8 bytes; chunks yield between submissions |
| `MAX_PRESENCE_WS` | 10_000_000 | reject new | per-instance ws joins |
| `MAX_PRESENCE_TOPICS` | 10_000_000 | reject new | per-instance topic count |
| `MAX_CURSOR_WS` | 10_000_000 | reject new | per-instance ws cursor activity |
| `MAX_CURSOR_TOPICS` | 10_000_000 | reject new | per-instance cursor topic count |
| `MAX_GROUPS_LOCAL_MEMBERS` | 10_000_000 | reject new | treated as "group full" |
| `MAX_TASK_HANDLERS` | 10_000 | reject new | bootstrap-time `register(name, handler)` calls |
| `MAX_REDIS_DUPLICATES_PER_CLIENT` | 1_000 | warn-only | duplicate ioredis connections per client wrapper |
| `MAX_AGGREGATOR_REMOTE_INSTANCES` | 10_000 | reject new | publish-rate aggregator; drops the forged newcomer (with a metric) unless a genuinely stale entry can be evicted |
| `MAX_REMOTE_SLICE_ENTRIES` | 1_000 | drop envelope | slice/subs entries accepted from one remote publish-rate instance |
| `MAX_RESUME_TOPICS` | 10_000 | truncate | topics accepted from one client resume frame; enumeration stops on overflow, every overflow is metriced, and its operator log is throttled |
| `MAX_REPLAY_EPOCH_CACHE_TOPICS` | 50_000 | evict LRU | per-store memoized topic epochs; sized against real deployments, not Map capacity |
| `MAX_BREAKER_LISTENERS` | 10_000 | reject new | listeners on a single breaker |

Aggregate-memory protection still belongs to the adapter's `upgradeAdmission.maxConcurrent` (see the adapter's "Layered admission" section); per-instance caps are not the right place to defend against a 10M-connection DoS.

---

## Production assertions

Critical invariants across the extensions are checked at runtime via a tiered assertion helper that mirrors the adapter's shape. Three helpers - `assert(cond, category, context)`, `fatal(cond, category, context)`, and `devAssert(cond, message, context)` - live in `shared/assert.js`. `assert` fires at a handful of invariant sites: the lock heartbeat-vs-signal-aborted invariant, publish-rate echo suppression, the pub/sub relay batch count, the registry's pending-request entry shape and its session-shadow consistency. Malformed input from a shared transport is not an invariant of this package and is never asserted: the pub/sub and sharded buses drop a relay envelope that fails validation and count it in their parse-error metric when `metrics` is configured.

#### How violations surface

| Mode | `assert` behavior (SOFT) | `fatal` behavior (HARD) | `devAssert` behavior |
|---|---|---|---|
| **Production** (`NODE_ENV === 'production'`) | counter++, package-attributed diagnostic with `severity=warn`, **does NOT throw** - a thrown exception inside a Redis pubsub callback or a publish hot-path microtask could leave a half-applied transaction or a corrupted local index | counter++, package-attributed diagnostic with `severity=fatal`, then a **deferred `process.exit(78)`** scheduled after the current callback frame unwinds (never a synchronous exit inside a callback) | full no-op |
| **Test** (`process.env.VITEST` or `NODE_ENV === 'test'`) | counter++, log, and throws so vitest surfaces the failure as a test error | counter++, log, and throws (the deferred exit is suppressed so the runner is not killed) | log, then throws |
| **Development** (otherwise) | counter++, log, no throw | counter++, log, then deferred `process.exit(78)` | log, then throws |

`devAssert` is for DX-shape checks that should stop a development run or a test; like the adapter's, it is a no-op in production and throws everywhere else, and the Error's `context` is the context with internal keys stripped. `assert` is for invariants whose violation indicates corrupted-but-recoverable internal state; `fatal` is the hard tier for genuinely unrecoverable state, where continuing would propagate the corruption (it terminates the worker with exit code 78 so a supervisor can restart it from a clean slate). The deferred exit is injectable via `setFatalSink` / `resetFatalSink` so a simulation harness can capture fatals instead of exiting. The DX framing matches the adapter's: hard assertions never fire on healthy code; if they fire, something is genuinely wrong.

All three helpers emit the ecosystem grammar the adapter prints, byte for byte:
`[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.assertion event=invariant.violated severity=...] <category> {json}`.
Collectors should use `parseDiagnostic()` from
`svelte-adapter-uws/observability`; it parses these canonical lines and still
recognizes the former `[extensions/*]`, `[redis/*]`, and `[postgres/*]`
families during the 0.6 compatibility window.

Diagnostic `message` text is fixed package-owned English. Redis groups,
Postgres channels, error details, and other external values remain in
structured `attributes` under stable `event` identities. The physical
console line uses visible ASCII escapes for controls, bidirectional formatting
characters, and non-ASCII text; parsing restores the exact attribute values.
HTML dashboards must escape each decoded value and wrap it in
`<bdi dir="auto">` before display.

#### Operational event sink

Every operational failure this package reports - connection and subscriber,
clock, leader, replay-storage, rate-limit, task-sweep, task-listener, bound and
metrics failures - is emitted through the process-wide operational event sink that
`svelte-adapter-uws/observability` owns. Configure it once, from the adapter's
entry point; every record this package emits arrives there, alongside the
adapter's and `svelte-realtime`'s. Without a sink, events are canonical
one-line JSON console diagnostics:

```js
import { setOperationalEventSink } from 'svelte-adapter-uws/observability';

const restore = setOperationalEventSink((record) => {
  logger[record.severity]({ operationalEvent: record });
});
```

Optional feature callbacks such as `onError` still run, but no longer
determine whether the framework-owned root-cause event exists. A throwing or rejecting custom
sink falls back to console so it cannot erase the original failure. The
returned disposer unregisters only its own installation: nested registrations
resume the newest sink that is still active, and disposing an older
registration out of order can never resurrect it later. Assertion violations
(`event=invariant.violated`) are the exception: as in the adapter, they are
written straight to the console with `console.error` and never reach an
installed sink. The three one-shot configuration advisories and the
diagnostic pipeline's own last-resort lines are console-only too. A caught
error is reported with its own text, connection-string passwords removed.
Where a backend error repeats what was sent or received - an unknown
command's arguments, or a reply ioredis could not match to a command - that
part is cut, as is a channel or key built from a topic or a client identity
where the reporting code knows it. A custom NOTIFY parser's error is reported
by name and code only, since its text can quote the payload. What an application callback
throws is reported as the application wrote it. Every failure event
this package can emit is indexed in the [error reference](./docs/errors.md)
with its cause, consequence, recovery, and next action, and `npm run check`
fails on a console failure line that is neither indexed nor recorded as a
deliberate exception.

#### Wiring the metric

```js
import { createMetrics } from 'svelte-adapter-uws-extensions/prometheus';
import { wireAssertionMetrics } from 'svelte-adapter-uws-extensions/prometheus';

const metrics = createMetrics();
wireAssertionMetrics(metrics);
```

After wiring, every `assert` violation increments `extensions_assertion_violations_total{category,severity="soft"}` and every `fatal` violation increments `extensions_assertion_violations_total{category,severity="fatal"}`. The label cardinality is bounded by the number of distinct categories declared in the source (times the two severities) - not user-input-driven.

If a counter goes non-zero in production: file an issue with the category name, the log entries, and a description of the workload. The category names follow the convention `<module>.<invariant>` (e.g. `registry.session-shadow.consistency`, `lock.heartbeat.signal-aborted-iff-lost`).

#### Reading counters in process

`getAssertionCounters()` from `shared/assert.js` returns the live counter Map. Mirrors the adapter's `platform.assertions` shape - the Map is the live state, not a snapshot, so consumers holding the reference see updates automatically.

```js
import { getAssertionCounters } from 'svelte-adapter-uws-extensions/assert';

if (getAssertionCounters().size > 0) {
  console.warn('extensions: invariant violations detected', getAssertionCounters());
}
```

---

## Failure handling

Every Redis and Postgres extension accepts an optional `breaker` option - a shared [circuit breaker](#circuit-breaker) that tracks backend health across all extensions wired to it. When the breaker trips, each extension degrades differently depending on whether the operation is critical or best-effort:

| Extension | Awaited operations (join, consume, publish) | Fire-and-forget operations |
|---|---|---|
| **Pub/sub bus** | `wrap().publish()` keeps local delivery | Relay flush is skipped; configured metrics record breaker refusal and affected messages |
| **Presence** | `join()` / `leave()` throw `CircuitBrokenError` | Heartbeat refresh and stale cleanup are skipped |
| **Replay buffer** | `publish()` / `replay()` / `seq()` throw `CircuitBrokenError` | - |
| **Rate limiting** | `consume()` throws `CircuitBrokenError` (fail-closed - requests are blocked, not allowed through) | - |
| **Broadcast groups** | `join()` throws `CircuitBrokenError`; `leave()` ends the local membership and leaves the roster removal to the heartbeat after recovery | Heartbeat refresh is skipped |
| **Cursor** | - | Hash writes and cross-instance relay are skipped; local throttle continues |
| **LISTEN/NOTIFY** | `activate()` throws; auto-reconnect retries on its own interval | - |

A **healthy** breaker admits requests. After `failureThreshold` consecutive failures, it becomes **broken** and throws `CircuitBrokenError` on new requests. After `resetTimeout`, it starts **probing** with up to `probeConcurrency` concurrent requests (default 1). A successful probe restores normal traffic. See [Circuit breaker](#circuit-breaker) for configuration.

A relay, snapshot, heartbeat or erasure batch that Redis answers with a refused command (READONLY after a failover, OOM, NOPERM) counts as a failure even though the pipeline itself resolves: the pub/sub and sharded relay flushes, cursor snapshot writes and removals, the registry and presence heartbeats and presence `purgeUser` report it to the breaker; the groups heartbeat reports a failed beat; presence and cursor `purgeUser` do not count what Redis refused to delete as erased; and relayed-message counters count only what went out. The group join TTL refresh stays best-effort.

#### Subscriptions across a reconnect

Every subscriber connection a module opens through the client's `duplicate()` restores its own channels after a reconnect instead of leaving that to ioredis. Redis disconnects a client that loses access to a channel it is subscribed to, so an ACL change is itself a reconnect, and the re-subscribe that follows is refused with `NOPERM`; left to ioredis, that refusal is an unhandled rejection, which ends a Node process in the default mode. Here the channels Redis still accepts come back at once, the refusal is reported once per failure streak as `redis.subscriber.resubscribe.failed` with the owning module and a count (never a channel name), and refused channels are retried with a backoff from 1 to 30 seconds while the connection stays up, so restoring the grant restores delivery without waiting for another reconnect. Connections you open yourself with `redis.duplicate()` keep ioredis's own behaviour.

On a Redis Cluster the client's `duplicate()` returns a Cluster, and the module keeps that Cluster (quitting it closes everything), but its subscriptions live on a connection the package opens to one cluster node instead of on ioredis's cluster subscriber, which re-subscribes each kind as one command when it moves to another node and drops a refusal without reporting or retrying it. A classic publish reaches every node, so any node serves; when that connection ends (an ACL change ends it too), or the Cluster refreshes its slot map and no longer lists the node, the subscriptions move to a new connection to a sampled node and are restored there exactly as above. The per-master connections of the sharded bus and of presence keyspace cleanup never reconnect (ioredis gives cluster node connections no retry strategy), so one the master drops is replaced: the sharded bus subscribes its channels again on whichever master owns each slot now, and presence opens a fresh keyspace subscriber. A master that refuses the keyspace subscription is retried with a backoff from 1 to 30 seconds, and each kind of failure is reported once per streak; a keyspace subscriber is dropped only once a refreshed slot map no longer lists its master. A subscriber connection that ends for good, because the client's `retryStrategy` (or a Cluster's `clusterRetryStrategy`) gave up or the connection was closed, is replaced by the pub/sub and sharded buses rather than left silent. The pub/sub bus reports itself inactive and activates again with a fresh connection after 1 second, backing off to 30 seconds while activations fail; the sharded bus opens a fresh subscriber on the same backoff and subscribes every channel it holds there. The end is reported once per streak (`redis.pubsub.subscriber.ended`, `redis.sharded-pubsub.subscriber.ended`, the latter also for a cluster master connection that held channels), and on a bus with a `breaker` the clients get a `recovered` event asking them to refetch once the channels are held again.

#### Notifying clients of degradation

When Redis pub/sub fails, live streams on other replicas stop receiving updates. Connected clients continue showing stale data with no indication that the stream is degraded. The pub/sub bus emits this directly: when the shared breaker leaves the healthy state, a `degraded` event fires on the bus's `systemChannel` (default `'__realtime'`); when it returns to healthy, a `recovered` event fires.

<!-- doc-code: ambient names="redis" -->
```js
// src/lib/server/bus.js
import { createCircuitBreaker } from 'svelte-adapter-uws-extensions/breaker';
import { createPubSubBus } from 'svelte-adapter-uws-extensions/redis/pubsub';

export const breaker = createCircuitBreaker({ failureThreshold: 5, resetTimeout: 30000 });

export const bus = createPubSubBus(redis, {
  breaker,
  // optional handlers for server-side reactions (logging, alerts):
  onDegraded: () => console.warn('pubsub bus degraded'),
  onRecovered: () => console.info('pubsub bus recovered')
});
```

```js
// src/hooks.ws.js
import { bus } from '$lib/server/bus';

// bus.hooks.open subscribes every connection to the systemChannel.
// Without this wiring, degraded / recovered events publish into an
// empty subscriber set and clients never hear about the outage.
// Your subscribe / subscribeBatch hook decides that subscribe too, so
// it must allow __realtime.
export const { open } = bus.hooks;
```

On the client, subscribe to the `__realtime` topic and identify the affected capability when `degraded` fires, for example "Live order updates are temporarily unavailable." This is a Redis-backed capability failure; the browser WebSocket may remain connected. Use the transport's own state to describe its connection. On `recovered`, update the notice and refetch stale data as required by your application.

The event's `at` field is an epoch timestamp for that breaker transition, not the last successful application operation. Store it as the capability's degraded-at time. A mitigation's `streams` and `rpcs` identify affected operations. If `retryAfterMs` is supplied, record a retry deadline once when the event arrives; it is a retry delay, not a recovery promise. Without that hint, show no countdown or estimated recovery time. Track last-success time from successful application operations, separately from breaker transitions.

Keep one persistent polite status region (`role="status"`) mounted before the event. Announce a meaningful capability change once, using the same notice shown visually. Keep focus where it is; associate unavailable controls with the notice using `aria-describedby`, and prevent activation while unavailable. A control kept focusable with `aria-disabled="true"` also needs its action handler to refuse activation. On recovery, restore availability without moving focus and announce the change once.

Any elapsed-time display belongs outside the live region. Prefer a static semantic `<time datetime="...">` timestamp; if relative time updates, update coarsely and offer pause, stop, or hide. Never rewrite the status region every second. An elapsed degradation time must not be labeled as a lost client connection.

Both the topic name and the auto-emission are configurable:

| Option | Default | Description |
|---|---|---|
| `systemChannel` | `'__realtime'` | Topic used for `degraded` / `recovered` events. Set to `null` or `false` to disable auto-emission. |
| `onDegraded` | - | Server-side handler invoked once on the healthy -> non-healthy transition |
| `onRecovered` | - | Server-side handler invoked once on the non-healthy -> healthy transition |

Auto-emission is local-only - Redis is what's degraded, so the event reaches local clients via the underlying platform without attempting a relay. Each instance reports its own breaker state to its own clients. If you need different semantics (cross-instance forwarding, custom payload, filtering by failure type), use `breaker.subscribe(handler)` to register your own listener and emit through whichever channel you prefer. Nothing lost during an outage is replayed. When messages may have been lost, on this instance or, through one relayed request, on others, a `recovered` event carries `recovery: { refetch: true }` so clients reload the affected state; the sharded bus does the same on `__realtime` when it has a breaker. Buses on one platform and topic announce together: one `degraded` when the first of their breakers opens, one `recovered` when the last is healthy, shaped by the most recently activated bus's degradation policy. See [Refetch after lost pub/sub delivery](docs/redis-outages.md#refetch-after-lost-pubsub-delivery). With or without a breaker, both buses also raise the adapter's `__realtime.gap` event on each application topic whose subscribers may have missed frames: on this instance after its subscriber reconnected (`reason: 'reconnected'`), and on the other instances for the topics whose relay this one could not get to Redis (`reason: 'relay-dropped'`); svelte-realtime streams on those topics load their state again on their own. See [Gap notices after lost pub/sub delivery](docs/redis-outages.md#gap-notices-after-lost-pubsub-delivery).

---

## Cluster publish-rate aggregator

`createPublishRateAggregator` (`svelte-adapter-uws-extensions/redis/publish-rate`) gives every instance a cluster-wide view of which topics are hottest across the whole deployment. Each instance broadcasts its own `platform.pressure.topPublishers` slice on a Redis pub/sub channel; every instance maintains a sliding-window view of all instances' slices and merges them into a cluster-wide top-N. No leader election - each instance is its own aggregator. Storage cost is `O(instances * topN)` per instance, bounded and small.

#### Setup

```js
// src/lib/server/publish-rate.js
import { redis } from './redis.js';
import { createPublishRateAggregator } from 'svelte-adapter-uws-extensions/redis/publish-rate';

export const aggregator = createPublishRateAggregator(redis, {
  publishInterval: 5000,
  staleAfter: 12000,
  topN: 20
});

// In the `init` hook of src/hooks.ws.js, which runs once at startup (a failed activation in `open` closes that connection with 1011):
export async function init({ platform }) {
  await aggregator.activate(platform);
}
```

#### API

| Member | Description |
|---|---|
| `instanceId` | Stable id for this instance, used as the from-tag on outbound slice envelopes. |
| `topPublishers` | Cluster-wide top publishers, merged from this instance's local slice (read fresh from `platform.pressure.topPublishers`) and the cached remote slices (stale entries dropped). Sorted descending by `messagesPerSec`, capped at `topN`. Each entry is `{topic, messagesPerSec, bytesPerSec, contributingInstances}`. Pure memory computation. |
| `rateOf(topic)` | Sampled messagesPerSec for a topic in the merged top-N, or 0 outside that display. A zero does not establish that the topic is idle. |
| `subscribersOf(topic)` | Cluster-wide subscriber count for a topic, summed across this instance's live local count (from the optional `subjects` callback) and cached non-stale remote contributions. Returns 0 when no `subjects` is wired and no remote instance has reported the topic. The sharded bus's `bus.subscribers(topic)` delegates here when an aggregator is wired. |
| `onPublishRate(cb)` | Register a callback that fires when topics cross the configured cluster-wide `topicPublishRatePerSec` threshold (the cluster mirror of the adapter's per-instance `platform.onPublishRate(cb)`). Evaluated once per broadcast tick over the merged view, **edge-triggered**: a topic fires the tick it rises to or above the threshold and re-arms only after it drops below and rises again, so a persistently-hot topic fires once rather than every tick. `cb` receives the array of crossing `{topic, messagesPerSec, bytesPerSec, contributingInstances}` entries; a throwing callback is contained (logged, never breaks the timer or sibling subscribers). Returns an unsubscribe function. No-op when `topicPublishRatePerSec` is `false`. The admission rule sheds continuously; this is the event-push hook for acting on a crossing (alert, scale, targeted backpressure). |
| `activate(platform)` | Open the subscriber and start the broadcast timer. Idempotent; overlapping calls share one activation. Rejects when the SUBSCRIBE fails, and the next call tries again; rejects with `BUS_DEACTIVATED` when `deactivate()` runs first. |
| `deactivate()` | Stop the timer, close the subscriber at once without waiting for Redis, clear cached slices. |

#### Wire envelope (internal)

```
Channel: {channel}                          (default: 'uws:pressure:rates')
Payload: {instanceId, ts, slice: [{topic, messagesPerSec, bytesPerSec}, ...], subs?: [{topic, count}, ...]}
```

Receivers merge into a per-`instanceId` map keyed on the broadcasting instance; entries older than `staleAfter` are dropped on the next merge. The `subs` field is omitted when no `subjects` callback is configured. Aggregators on either side of a version skew tolerate envelopes with or without `subs` (forward and backward compatible).

#### Options

| Option | Default | Description |
|---|---|---|
| `channel` | `'uws:pressure:rates'` | Redis channel for slice broadcasts. |
| `publishInterval` | `5000` | How often this instance broadcasts its slice (ms). |
| `staleAfter` | `12000` | Drop a remote instance's slice if no fresher one arrives within this window (ms). Should be at least `2 * publishInterval`. |
| `topN` | `20` | Cap on per-instance slice and merged result. Bounds storage cost. Also caps the `subs` slice (sorted descending by `count`). |
| `topicPublishRatePerSec` | `5000` | Cluster-wide per-topic messages/sec threshold for `onPublishRate` crossings (the cluster-wide SUM across instances, mirroring the adapter's `pressure.topicPublishRatePerSec`). Set `false` to disable crossing callbacks. Does not affect `topPublishers` / `rateOf`. |
| `subjects` | - | Optional `() => Array<{topic, count}>` contributor for cluster-wide subscriber counts. Called fresh on every broadcast tick. When wired, the envelope grows a `subs` field and `subscribersOf(topic)` returns the merged sum. Pair with the sharded bus via `subjects: () => bus.localSubjects(platform)`. |
| `breaker` | - | Optional circuit breaker for the publish call. |
| `metrics` | - | Optional Prometheus metrics registry. |

#### Pairing with admission control

`createAdmissionControl({ aggregator, classes: { hot: { clusterTopPublisher: { threshold } } } })` uses a separate conservative bound from the built-in aggregator. Each instance contributes its sampled topic rate when present. When it omits the topic, it contributes the smaller of its sampled `publishRate` and the rate of the slowest topic it lists: the adapter lists its fastest topics in descending order, so an omitted one published no faster than that. Missing or inconsistent totals, and a list that is not in descending order, have no finite bound and cause rejection. The display cap cannot turn a hot omitted topic into zero. See [Cluster-aware shedding](#cluster-aware-shedding-clustertoppublisher-rule).

#### Pairing with the sharded bus (cluster subscriber counts)

The aggregator's `subjects` option is the channel for cluster-wide subscriber counts. Wire the sharded bus's `localSubjects(platform)` helper as the contributor; the bus exposes a matching `bus.subscribers(topic)` that delegates to `aggregator.subscribersOf(topic)`:

<!-- doc-code: ambient names="platform,redis" -->
```js
import { createShardedBus } from 'svelte-adapter-uws-extensions/redis/sharded-pubsub';
import { createPublishRateAggregator } from 'svelte-adapter-uws-extensions/redis/publish-rate';

const bus = createShardedBus(redis);
const aggregator = createPublishRateAggregator(redis, {
  subjects: () => bus.localSubjects(platform)
});

// One option to also pass subscribersAggregator into the bus so
// bus.subscribers(topic) returns the cluster-wide count rather than
// just the local one:
const busWithCluster = createShardedBus(redis, { subscribersAggregator: aggregator });

await bus.activate(platform);
await aggregator.activate(platform);

const cluster = busWithCluster.subscribers('chat:room-7');
// Local count + sum from non-stale remote instances.
```

Without an aggregator wired, `bus.subscribers(topic)` returns the local count only - same number `platform.subscribers(topic)` reports. Each remote instance broadcasts its `topN` topics by subscriber count every `publishInterval`; expired samples are ignored. Local lookups read all topics from the live `subjects()` result, including those omitted from the broadcast. For exact counts (audit log, billing), track a Redis SET cluster-wide on subscribe / unsubscribe and `SCARD` it.

The unsharded `createPubSubBus` does not track per-topic state (it forwards every topic through a single Redis channel), so it does not expose `localSubjects` / `subscribers`. Apps that need cluster-wide subscriber counts on the unsharded bus thread their own per-topic state into the aggregator's `subjects` callback.

#### Pairing with prometheus

`wireClusterPublishRateMetrics(aggregator, metrics, { topN })` registers two gauges that scrape the merged top-N at collect time:

- `cluster_topic_publish_rate{topic}` - cluster-wide messagesPerSec, summed across instances
- `cluster_topic_publish_bytes{topic}` - cluster-wide bytesPerSec, summed across instances

Both wirers (per-instance via `wirePublishRateMetrics`, cluster via `wireClusterPublishRateMetrics`) can be active simultaneously. The local view shows hot-shard pressure; the cluster view shows global capacity.

#### Aggregator metrics

| Metric | Description |
|---|---|
| `cluster_publish_rate_broadcasts_total` | Slice envelopes published by this instance. |
| `cluster_publish_rate_received_total` | Slice envelopes received from sibling instances. |
| `cluster_publish_rate_parse_errors_total` | Malformed envelopes dropped on receive. |
| `cluster_publish_rate_instance_count` | Gauge: sibling instances contributing slices (excluding self) at scrape time. Useful for cluster-size monitoring. |

---

## Circuit breaker

Prevents thundering herd when a backend goes down. When Redis or Postgres becomes unreachable, every extension that uses the breaker fails fast instead of queueing up timeouts, and fire-and-forget operations (heartbeats, relay flushes, cursor broadcasts) are skipped entirely. See [breaker metrics wiring](docs/breaker-metrics.md) for aggregate state and transitions. It has three states:

- **healthy** - everything works, requests go through
- **broken** - too many failures, requests fail fast via `CircuitBrokenError`
- **probing** - up to `probeConcurrency` requests at a time test recovery (default 1). A success restores healthy operation. A failure during probing breaks the circuit again.

#### Setup

```js
// src/lib/server/breaker.js
import { createCircuitBreaker } from 'svelte-adapter-uws-extensions/breaker';

export const breaker = createCircuitBreaker({
  failureThreshold: 5,
  resetTimeout: 30000,
  onStateChange: (from, to) => console.log(`circuit: ${from} -> ${to}`)
});
```

Pass the same breaker to all extensions that share a backend:

```js
import { breaker } from './breaker.js';

export const bus = createPubSubBus(redis, { breaker });
export const presence = createPresence(redis, { breaker, key: 'id' });
export const replay = createReplay(redis, { breaker });
export const limiter = createRateLimit(redis, { points: 10, interval: 1000, breaker });
```

Failures from any extension contribute to the same breaker. When one trips it, all others fail fast.

#### Options

| Option | Default | Description |
|---|---|---|
| `failureThreshold` | `5` | Consecutive failures before breaking |
| `resetTimeout` | `30000` | Ms before transitioning from broken to probing |
| `probeConcurrency` | `1` | Maximum simultaneous probes per breaker key during recovery. Must be a positive integer. |
| `probeTimeout` | `0` | Ms an admitted half-open probe may stay unsettled before the circuit re-opens; `0` disables the timeout |
| `onStateChange` | - | Called on state transitions: `(from, to, key) => void`, where `key` is the partition (`''` for the default) |

#### API

| Method / Property | Description |
|---|---|
| `breaker.state` | `'healthy'`, `'broken'`, or `'probing'` |
| `breaker.isHealthy` | `true` only when state is `'healthy'` |
| `breaker.failures` | Current consecutive failure count |
| `breaker.guard(key?)` | Throws `CircuitBrokenError` when admission is refused. An admitted call returns a release function. Call it when the operation supplies no backend verdict. It returns one probe slot only in its original probing window and is safe to call again or after destroy. |
| `breaker.success()` | Record a successful operation |
| `breaker.failure()` | Record a failed operation |
| `breaker.reset()` | Force back to healthy |
| `breaker.destroy()` | Clear internal timers, drop every state-change listener (including `onStateChange` and metrics wiring) and stop re-probing for good |

#### How extensions use it

Awaited operations (join, consume, publish) call `guard()` before the Redis/Postgres call, `success()` after, and `failure()` in the catch block. When the circuit is broken, `guard()` throws `CircuitBrokenError` and the operation never reaches the backend.

Fire-and-forget operations (heartbeat refresh, relay flush, cursor broadcast) are skipped entirely while the circuit is broken. This prevents piling up commands on a dead connection. While it is probing, the presence and registry heartbeats, cursor snapshot flushes, relay flushes and cursor broadcasts take a probe through `guard()` like awaited operations, so that work can close the circuit by itself; a heartbeat or snapshot flush that reaches no Redis owner returns its probe. The groups heartbeat waits until the circuit is healthy.

#### Error handling

<!-- doc-code: ambient names="data,platform,replay" -->
```js
import { CircuitBrokenError } from 'svelte-adapter-uws-extensions/breaker';

try {
  await replay.publish(platform, 'chat', 'msg', data);
} catch (err) {
  if (err instanceof CircuitBrokenError) {
    // Backend is down - degrade gracefully
    platform.publish('chat', 'msg', data); // local-only delivery
  }
}
```

---

## Admission control

Pressure-aware companion to the [circuit breaker](#circuit-breaker). Where the breaker answers "is the backend up?", admission control answers "are we OK to take more work right now?" - using the adapter's `platform.pressure` signal (memory, protection capacity, host stalls/quota, publish rate, and subscriber ratio) to gate non-critical work before it ever reaches a backend.

Admission reads all seven `platform.pressure` reasons from `svelte-adapter-uws/observability`.

#### Setup

```js
// src/lib/server/admission.js
import { createAdmissionControl, PRESSURE_REASONS } from 'svelte-adapter-uws-extensions/admission';

const ACTIVE_PRESSURE_REASONS = PRESSURE_REASONS.filter((reason) => reason !== 'NONE');

export const ac = createAdmissionControl({
  classes: {
    critical:   ['MEMORY'],                              // refuse only on memory pressure
    normal:     ['MEMORY', 'PUBLISH_RATE'],              // refuse on memory or publish rate
    background: ACTIVE_PRESSURE_REASONS                   // refuse on any active pressure
  }
});
```

#### Usage

```js
// In a server endpoint or RPC handler:
import { ac } from '$lib/server/admission';

export async function POST({ platform, request }) {
  if (!ac.shouldAccept('background', platform)) {
    return new Response('busy', { status: 503 });
  }
  // ...proceed with the request...
}
```

Each class is independently configured. The adapter has already collapsed concurrent signals into a single most-urgent `reason` - this controller just maps the resolved reason to a per-class accept/reject decision. `PRESSURE_REASONS` is the frozen, least-to-most-severe contract shared by validation and the exported `PressureReason` type.

#### Class rule shapes

A class rule is either an array of pressure reasons that should block this class, or a predicate function:

```js
const classes = {
  // Array form: block when reason is in this list
  critical: ['MEMORY'],

  // Predicate form: block when the predicate returns truthy
  streaming: (snapshot) => snapshot.subscriberRatio > 50
}
```

Predicates receive the full `PressureSnapshot` so they can apply custom thresholds (e.g. block above a specific publish-rate that's tighter than the adapter's). Array form is the simple-case shorthand and is what 90% of callers should use.

Valid reason strings: `'NONE'`, `'SUBSCRIBERS'`, `'PUBLISH_RATE'`, `'PSI'`, `'CPU_QUOTA'`, `'CAPACITY'`, `'MEMORY'`. Including `'NONE'` in a block list means "always block this class," which is occasionally useful for kill-switching a class without removing the wiring. For "any active pressure," use `PRESSURE_REASONS.filter((reason) => reason !== 'NONE')` so future call sites do not silently omit the host-pressure reasons.

#### Options

| Option | Default | Description |
|---|---|---|
| `classes` | (required) | Map of class name to admission rule. Must define at least one class. |
| `metrics` | - | Prometheus metrics registry. |

#### API

| Method | Description |
|---|---|
| `shouldAccept(className, platform)` | Returns `true` to admit, `false` to shed. Throws on unknown class name (typo defense) or missing `platform.pressure`. |

`shouldAccept` reads `platform.pressure` via a property access - no I/O, safe to call on every request hot path. The reason-precedence math (memory > publish rate > subscribers > none) lives in the adapter; this method only checks the resolved `reason` against the configured rule.

#### Composition with the breaker

Admission control and the circuit breaker check independent signals. Use them together:

<!-- doc-code: ambient names="CircuitBrokenError,ac,data,replay" -->
```js
export async function POST({ platform, request }) {
  // Local pressure check first - cheaper, no Redis call.
  if (!ac.shouldAccept('normal', platform)) {
    return new Response('busy', { status: 503 });
  }
  // Then attempt the backend call. CircuitBrokenError surfaces if the
  // breaker is open.
  try {
    await replay.publish(platform, 'chat', 'msg', data);
  } catch (err) {
    if (err instanceof CircuitBrokenError) {
      return new Response('backend unavailable', { status: 503 });
    }
    throw err;
  }
}
```

The two layers complement each other: admission control prevents new work from piling up under server-local pressure; the breaker prevents thundering-herd retries against a dead backend.

#### Cluster-aware shedding (`clusterTopPublisher` rule)

`platform.pressure.topPublishers` is per-instance. In an N-instance cluster, a topic that's hot across every instance simultaneously looks the same locally as one that's only hot here - but it warrants a different response. The `clusterTopPublisher` rule consults a `createPublishRateAggregator` (`redis/publish-rate`) to shed at the cluster layer:

<!-- doc-code: fragment reason="Request-handler body: redis and platform come from setup; the early return rejects this request." -->
```js
import { createPublishRateAggregator } from 'svelte-adapter-uws-extensions/redis/publish-rate';
import { createAdmissionControl } from 'svelte-adapter-uws-extensions/admission';

const aggregator = createPublishRateAggregator(redis);
await aggregator.activate(platform);

export const ac = createAdmissionControl({
  aggregator,
  classes: {
    nonCritical: { clusterTopPublisher: { threshold: 5000 } }
  }
});

// In a request handler that publishes to a hot topic:
if (!ac.shouldAccept('nonCritical', platform, { topic: 'org:42:audit' })) {
  return new Response('busy', { status: 503 });
}
```

The built-in aggregator sums sampled rates and, for an instance that omits the topic, the smaller of that instance's total and its slowest listed rate; a cold topic is charged at most what the slowest listed topic published, so it is shed only when listed topics are near the threshold themselves. Legacy peers without a total fail closed for topics they omit until upgraded. Bounds use only the current local sample and non-stale remote samples, so this remains sampled load shedding, not a distributed quota or a guarantee during delivery gaps. Reads use memory only; cached topic entries are limited to the bounded sample, so unknown-topic lookups cannot grow it. Custom aggregators still supply their own `rateOf(topic)` and must return conservative enforcement values. Rejected admissions surface in `admission_rejected_total{class, reason="CLUSTER_TOP_PUBLISHER"}`. See [Cluster publish-rate aggregator](#cluster-publish-rate-aggregator) for setup.

#### Two-tier admission (handshake + message)

The adapter ships a separate admission layer at the WebSocket handshake path - before any TLS / header work - via the `upgradeAdmission` option on its `wsOptions` (and on `createTestServer` for test harnesses). The two layers operate at different points in the connection lifecycle and are configured independently:

| Layer | Where | Sheds | Configured via |
|---|---|---|---|
| Handshake | Adapter, before `res.upgrade()` | Concurrent in-flight upgrades and per-tick handshake budget | `wsOptions.upgradeAdmission = { maxConcurrent, perTickBudget }` |
| Message / RPC | Extensions, in your handler | Per-class load-shedding against `platform.pressure` | `createAdmissionControl({ classes })` plus a `shouldAccept(...)` check |

Wire both for full coverage of "new connections under storm" and "established connections under pressure":

```js
// svelte.config.js (or wherever you configure the adapter)
import adapter from 'svelte-adapter-uws';

export default {
  kit: {
    adapter: adapter({
      websocket: {
        upgradeAdmission: { maxConcurrent: 200, perTickBudget: 50 }
      }
    })
  }
};
```

```js
// In your message / RPC handler
import { ac } from '$lib/server/admission';

export function message(ws, { data, platform }) {
  if (!ac.shouldAccept('background', platform)) {
    ws.send(JSON.stringify({ error: 'overloaded' }));
    return;
  }
  // ...handle the message...
}
```

Connections that make it past the handshake are not exempt from message-tier shedding, and message-tier shedding cannot rescue a connection that lost the handshake race - the layers compose without overlap. See the adapter's [Layered admission](https://github.com/lanteanio/svelte-adapter-uws#layered-admission-upgrade-path--message-path) section for the handshake-tier reference.

---

## Upgrade admission

Two composable defenses for the WebSocket upgrade path, wired inside your `upgrade` hook. Both take a posture **string** you pass in, so they gate harder when the server is under pressure and stay relaxed when it is quiet. They are independent of any backend state machine - you forward whatever live posture your app has (commonly `'normal'` / `'elevated'` / `'siege'`).

The adapter already ships an in-process per-IP limiter and a concurrent-upgrade gate (the zero-config defaults, which stay). These modules add cluster-wide per-IP accounting and a page-load proof-of-work credential on top.

<a id="per-ip-token-bucket"></a>

### Per-IP upgrade limits

`createUpgradeBucket` (`svelte-adapter-uws-extensions/redis/upgrade-bucket`) shares one upgrade budget per IP across all workers. It uses the [rate limiter](#rate-limiting)'s atomic fixed-window script with a one-minute window. The [circuit breaker](#circuit-breaker) **fails open** during a Redis outage so clients can still connect.

```js
// src/lib/server/upgrade-bucket.js
import { redis } from './redis.js';
import { createUpgradeBucket } from 'svelte-adapter-uws-extensions/redis/upgrade-bucket';

export const bucket = createUpgradeBucket(redis, {
  // Budget when posture is 'normal'. NAT/CGNAT deployments raise this or skip
  // the gate, since NAT-shared IPs share a bucket.
  perMinute: 60,
  // Posture overrides. An omitted state inherits the next-looser state's budget.
  elevated: { perMinute: 20 },
  siege:    { perMinute: 5 }
});
```

```js
// src/hooks.ws.js
import { bucket } from '$lib/server/upgrade-bucket';

export async function upgrade({ remoteAddress, platform }) {
  // One Redis roundtrip. Returns false to reject; the adapter maps false to a
  // clean rejection, so this composes with your auth.
  if (!(await bucket.admit(remoteAddress, platform.protection))) return false;
  // ... normal auth / session work ...
}
```

For deployments without Redis, `createLocalUpgradeBucket` is a pure in-process bucket with the same posture-keyed budgets, a hard map-size cap (default `100000` IPs) and LRU eviction among IPs with tokens left, so the bucket map itself cannot become a memory-exhaustion vector under a spoofed-IP flood. When only spent or banned entries remain, new IPs are refused until an expired slot is found.

```js
import { createLocalUpgradeBucket } from 'svelte-adapter-uws-extensions/redis/upgrade-bucket';

export const bucket = createLocalUpgradeBucket({ perMinute: 60, maxEntries: 100000 });
```

#### Options (`createUpgradeBucket` / `createLocalUpgradeBucket`)

| Option | Default | Description |
|---|---|---|
| `perMinute` | *required* | Upgrades permitted per IP per minute in the `normal` posture. Positive integer. |
| `blockDuration` | `0` | Auto-ban duration in ms once a budget is spent. 0 = no ban. |
| `elevated` | inherits `normal` | `{ perMinute, blockDuration? }` for the `elevated` posture. |
| `siege` | inherits `elevated` | `{ perMinute, blockDuration? }` for the `siege` posture. |
| `breaker` | - | Fail-open circuit breaker wrapping the Redis call (`createUpgradeBucket` only). |
| `maxEntries` | `100000` | Local IP map cap. The least recently used eligible entry can be evicted. If all slots are spent or banned, new IPs are refused until a slot expires. |
| `metrics` | - | Prometheus metrics registry. |

#### API

| Method | Description |
|---|---|
| `admit(ip, posture?)` | `true` to admit, `false` to reject. The Redis variant fails open (admits) when the backend is unavailable. |
| `reset(ip)` | Clear the bucket for one IP. |
| `clear()` | Reset all per-IP state. |

An unknown posture string degrades to the `normal` budget, so forwarding an unexpected posture never throws on the upgrade hot path.

### Capability cookie

`capabilityCookie` (`svelte-adapter-uws-extensions/capability-cookie`) issues a
short-lived signed cookie on a page response. The upgrade hook can require it
before a backend lookup. Anyone who can fetch the page can obtain a cookie.
Keep application authentication in the upgrade hook. Each issue or refresh
signs a fresh random nonce with HMAC and carries no application session ID.

The default `__Host-sauws_cap` cookie is secure, has path `/` and omits the
Domain attribute. In browsers that enforce the prefix, a sibling domain cannot
plant a matching cookie that remains after the host cookie expires. A custom
name without `__Host-`, an insecure cookie or a narrower path loses this
protection. See the [migration steps](./MIGRATION.md#capability-cookie-name-and-browser-requirements)
before rolling out the new name.

Generate the secret once and keep it out of the repo. Both current and previous secrets require at least 16 characters with at least 8 distinct characters. These startup checks detect common placeholders; they cannot measure entropy. Generate a random key because an observer holds both the cookie's message and its signature and can guess a weak key offline:

```sh
node -e "console.log(require('crypto').randomBytes(32).toString('hex'))"
```

<!-- doc-code: no-run reason="app-context: CAP_SECRET and the HTTP framework event are supplied by the application" -->
```js
// src/hooks.server.js - set the cookie on the HTML page response.
import { capabilityCookie } from 'svelte-adapter-uws-extensions/capability-cookie';

export const cap = capabilityCookie({ secret: process.env.CAP_SECRET, ttlSeconds: 300 });

export const handle = async ({ event, resolve }) => {
  const response = await resolve(event);
  cap.issue(event, response); // adds the Set-Cookie
  return response;
};
```

```js
// src/hooks.ws.js - verify before any backend work.
import { cap } from '$lib/server/cap';

export function upgrade({ headers, platform }) {
  // Optional in 'normal' (verify if present, never reject on absence) so a
  // fresh first-time visitor is never locked out; required under pressure.
  if (!cap.verify(headers.cookie, { required: platform.protection !== 'normal' })) {
    return false;
  }
  // ... normal auth ...
}
```

`required` keys off the live posture you pass: optional in `normal` so the zero-config first-visit case never breaks, required only when the server is actually under pressure.

#### Secret rotation

To keep reconnects working across key rotation and expiry, refresh on page responses and allow a short overlap between keys.

- `cap.refresh(event, response)` issues a fresh nonce under the current secret. Existing cookies remain verifiable until expiry, but their payload is never copied into a refreshed cookie.
- The verifier accepts cookies signed by either the current **or** the immediately-previous secret during a rotation window. Configure the old secret as `previousSecret` for the duration of the window, then drop it.

<!-- doc-code: ambient names="capabilityCookie" -->
```js
const cap = capabilityCookie({
  secret: process.env.CAP_SECRET,          // current
  previousSecret: process.env.CAP_SECRET_PREV, // accepted during the window
  ttlSeconds: 300
});
```

#### Options

| Option | Default | Description |
|---|---|---|
| `secret` | *required* | HMAC secret. At least 16 characters with at least 8 distinct ones - length is not entropy, and a padded placeholder is the shape a weak secret takes. Generate one with `node -e "console.log(require('crypto').randomBytes(32).toString('hex'))"`. |
| `ttlSeconds` | `300` | Cookie lifetime in seconds, at least 1. Server-side expiry retains fractions. The cookie's `Max-Age` rounds down. An expired cookie is invalid even under the current secret. |
| `previousSecret` | - | Immediately-previous secret, accepted during a rotation window. The same strength checks as `secret` apply. When replacing a weak old key, omit it: existing capability cookies are reissued on the next page response; application sessions are independent. |
| `cookieName` | `'__Host-sauws_cap'` when secure at `/`, otherwise `'sauws_cap'` | Use an RFC 6265 token. Both `__Secure-` and `__Host-` require `secure: true`. The latter also requires `path: '/'`. |
| `secure` | `true` | Set the `Secure` attribute. |
| `sameSite` | `'Lax'` | SameSite policy (`'Strict'` / `'Lax'` / `'None'`). Matched case-insensitively and normalized. `'None'` requires `secure: true`. |
| `path` | `'/'` | Cookie path. Must start with `/` and contain only printable ASCII other than whitespace, `;`, `,` and `"`. Percent-encode anything outside that set: a header value is bytes, and a raw NUL or non-ASCII path makes the header layer throw on every issued cookie. |
| `metrics` | - | Prometheus registry. Registers `capability_cookie_misses_total{reason}`: `missing` counts an absent cookie only when `required` (a first visit in normal posture is not a miss), `invalid` counts every presented cookie that fails to verify, required or not. Expired cookies land under `invalid`, sharing the same admission failure signal as unauthentic cookies; `refresh()` on page responses keeps live users out of that bucket. |

#### API

| Method | Description |
|---|---|
| `issue(event, response)` | Set the capability cookie on a fresh page response. |
| `refresh(event, response)` | Issue a new nonce under the current secret, independent of the presented cookie. |
| `verify(cookieHeader, { required })` | Validate a presented `Cookie` header. Accepts the current or previous secret. Returns `true` to admit. |

Verification checks up to eight well-formed candidates against every configured
key using constant-time signature comparison until one succeeds. Malformed or
oversized values do not consume those slots. A header containing only malformed
matches incurs one dummy check per key. A missing cookie passes unless required.
If matching cookies are present and none verifies, admission fails in either mode.

---

## Right to erasure (`live.forget` durable layer)

svelte-realtime's `live.forget(userId)` erases a user from the framework's in-memory state on its own; to erase the user's DURABLE rows across a cluster, compose the backend stores you already wired into one store via `createForgetStore` and hand it to `configureForget`. Aggregates declared with `forget: 'reset'` also need one reset generation shared by every worker, or each worker re-keys its privacy noise on its own and two workers' values can be differenced: pass `createAggregateGenerationStore(redis, { namespace })` from `svelte-adapter-uws-extensions/redis/aggregate-generations` or its PostgreSQL counterpart from `svelte-adapter-uws-extensions/postgres/aggregate-generations` as `realtime({ aggregateGenerationStore })`, and see [aggregate reset generations](docs/aggregate-generations.md) for issuing erasure tokens, capacity and durability. Configure `jobs: createForgetJobStore(client)` to retain erasure requests and resume interrupted shared steps. See [Redis erasure jobs](docs/redis-erasure-jobs.md) or [PostgreSQL erasure jobs](docs/postgres-erasure-jobs.md).

```js
import { createForgetStore } from 'svelte-adapter-uws-extensions/forget-store';
import { configureForget } from 'svelte-realtime/server';

configureForget({
  store: createForgetStore(
    { registry, idempotency, presence, cursor, session },
    { redis }  // the same client you stash on platform.redis - opts into the cluster room-state erasure below
  ),
  platform   // the Redis handle the presence purge needs
});
```

`createForgetStore` attempts every store even if one fails, then rejects if any failed (svelte-realtime maps that to `FORGET_STORE_FAILED` - retry the erasure), and returns a per-store removal-count breakdown. Each store exposes `purgeUser(tenantId, userId)`:

Session erasure reads only the purged user's reverse index. Every session write and TTL refresh updates that index before the record, so it covers every session written or refreshed before the purge reads the index, and the purge never scans the keyspace; a session written while its user's purge runs can survive that purge, and when it reuses a token the purge was erasing it also loses its index field until its next refresh or expiry. An indexed record is deleted only while its stored value still names that user, which needs Redis scripting permission. Redis failures, unreadable or unattributable records in that user's index, and records that keep changing during the purge reject with `code: 'ERASURE_INDEX_INCOMPLETE'` and `erasureIndexIncomplete: true` after the user's other reachable sessions are revoked (none are when the index read itself fails); retry after repair. With `forgetUserId`, session user IDs remain globally unique and `tenantId` does not partition this store; `forgetIdentity` erases exactly `(tenantId, userId)` instead ([tenant-qualified erasure identity](docs/tenant-erasure-identity.md)).

**`tenantId` format.** Use `null` for the untenanted scope. For svelte-realtime, choose 1 to 64 ASCII letters, digits, `_` or `-`. Direct store calls also accept `.` and `:` within this limit, including `acme.com` and `acme:eu`. The scope is decided by a prefix match on the wire topic (`@t/<tenantId>/<topic>`), which is why `/` is refused: it would make tenant `a` and tenant `a/b` both match `@t/a/b/x`, and one tenant's erasure would reach another's rooms. A non-string is refused rather than coerced - on an erasure path a silent miss is worse than a loud failure, because the data was written under whatever representation the writer used. Stringify at the call site with that same representation.

- **Connection registry, idempotency, rate-limit, presence, cursor** are keyed by (or derive) the userId directly, so `purgeUser` works with no extra configuration. Registry deletes `conns:{userId}` unconditionally and broadcasts a `forget` event so every replica drops the user (a replica that held the user also deletes any row it still owns, so a restore racing the erasure does not survive it); presence and cursor scan their per-topic keys cluster-correctly (per-node scans, `execMultiSlot`), restricting erasure to `@t/<tenantId>/` topics for a tenant or to topics outside `@t/` for null.
- **Stores whose payload is app-defined** - the distributed session, the dead-letter DLQ, the replay buffer, and the Postgres task runner - cannot see the userId inside your value, so each takes an optional `forgetUserId(payload) => userId`:

<!-- doc-code: ambient names="createDeadLetter,createDistributedSession,createReplay,createTaskRunner,pg,redis" -->
```js
const session = createDistributedSession(redis, { forgetUserId: (data) => data.userId });
const dlq     = createDeadLetter(redis,         { forgetUserId: (rec) => rec.data?.userId });
const replay  = createReplay(redis,             { forgetUserId: ({ data }) => data.userId });
const tasks   = createTaskRunner(pg,            { forgetUserId: (input) => input.userId });
```

With the extractor, the session indexes each token per user at write time, the Redis DLQ / replay buffers scan their bounded collections at purge time, and the Postgres dead-letter / replay / task stores stamp a `user_id` column at write time and `DELETE WHERE` (tables forward-migrate via `ADD COLUMN IF NOT EXISTS`). Without it, those stores are a documented no-op. The session store and the task runner also accept `forgetIdentity(payload) => ({ tenantId, userId })` instead, and the registry `identifyIdentity`: these store the exact tenant-qualified identity, erase only it, and reject with `legacyResidue: true` while records written without it may still hold the user ([tenant-qualified erasure identity](docs/tenant-erasure-identity.md)). A replay buffer or dead-letter store created with neither a TTL (`ttl`, or `ttlMs` for dead letters) nor `forgetUserId` keeps payloads it can neither expire nor erase, and reports that once per process per store kind as a warning (see the [error reference](docs/errors.md#extensions-err-redis-replay-retention-unbounded)).

The Redis and Postgres dead-letter stores also close the in-flight-delivery race (the Postgres store under a per-user lock with a fixed 10-minute window, see [Dead-letter store](#dead-letter-store-redis); the rest of this paragraph describes Redis): a webhook whose delivery was already running when `purgeUser` swept the store would otherwise re-insert the erased payload when it fails moments later. `purgeUser` writes a forget tombstone for the user in the purged tenant scope (server time at purge, a window set by `forgetTombstoneMs`, default 10 minutes) before deleting, and `add` drops a record of that user whose topic is in that scope and whose delivery started before that purge; another tenant's capture for the same user id is kept. Both dead-letter stores require the direct store tenant format above and throw a `TypeError` for invalid ids, including the empty string. The purge time and the delivery start are compared on the shared Redis server clock, so it holds across a cluster where the delivering and purging instances differ. A delivery started after the purge is unaffected. The residual: a single delivery whose total retry duration outlives the tombstone window resurrects the payload once the tombstone expires - raise `forgetTombstoneMs` above your max retry budget to close it.

The session and idempotency per-user indexes stay in lockstep with their entries, with per-field `HPEXPIRE` on Redis 7.4+ / Valkey 9.0+ and a whole-key sliding TTL fallback on older servers. Qualified session erasure extends its index fence atomically without shortening a longer index TTL; this fallback also works on Redis 6.2. Every path that slides an entry's TTL - `set`, `get`, `touch`, a lifecycle load - refreshes its index field too. A session index field is written or refreshed before its record is written or slid and lives one minute longer than the record; `set`, `create` and `touch` reject rather than store or extend a session whose index write failed, while `get` and lifecycle loads return the session without extending it. A session kept alive by activity therefore always remains addressable by `purgeUser`, at the cost of one extra index write per refresh, one read per `touch`, and one parse of the serialized value per `set` or `create`, when the extractor is configured. CRDT documents are not purgeable here - merged edits in a shared document are not surgically erasable; use svelte-realtime's `onForget` hook to delete app-owned documents. Needs `svelte-realtime >= 0.6.0-next.51`.

### Cluster room state: owner succession and presence rosters

`live.forget` runs on ONE instance, but svelte-realtime's clustered room state lives in Redis for every instance: `__live-room-owner:<topic>` hashes (the owner role, the join order that decides succession, per-identity connection counts) and `__live-presence:<topic>` rosters. An erased user who owned a room through ANOTHER instance - or was merely a member there - is invisible to the forgetting instance's local purge: the room would keep the erased user as owner both live and on resume, and a leftover join-sequence field could even elect the erased user as a LATER succession's winner.

Passing `{ redis }` (the same client the app stashes on `platform.redis` - a raw ioredis instance, or a wrapper exposing one on `.redis`) closes this cluster-wide. During `purgeUser` the store scans both key families (cluster-correct: one SCAN per master; an ioredis `keyPrefix` is honored), scoped to the purged tenant, and:

- **force-evicts the user from every room-owner hash** with one atomic per-room script: the membership fields are removed unconditionally, and where the user held the owner role the script picks the successor by the same rule as a normal leave (the remaining member with the lowest join sequence) or clears the role when the room emptied. The ownership check runs inside the script, so a room whose owner already changed concurrently is skipped without a conflicting handoff.
- **removes the user's presence-roster fields** from every roster, so remote-instance refs stop appearing in snapshots. A roster a still-connected remote instance later decrements self-heals to empty. Cursor-only publishers live in the same key family under the reserved control topic `__live-presence:\0cursors:<topic>` and are erased by the same sweep; the tenant scope applies to the wire topic behind the control prefix.

With `{ redis }` the resolved shape becomes the envelope `{ rowsAffected, ownerSuccessions, presenceTopics, cursorTopics }`: the counts carry two extra labels (`roomOwners`, `presenceRoster`) and each `ownerSuccessions` entry is `{ topic, owner, reason }` (`owner` null with reason `'vacated'` when the room emptied). `presenceTopics` and `cursorTopics` are sorted, deduplicated wire topic names (tenant prefix included, control prefix stripped) whose roster or cursor-publisher entry the sweep actually erased - a topic whose HDEL failed or removed nothing is not listed. They tell a caller which topics still need a presence leave or a cursor removal sent to peers; no released svelte-realtime version reads them yet. svelte-realtime `>= 0.6.0-next.87` publishes each owner entry on the room's `:owner` stream through the replay buffer, so live subscribers on every replica and resumers see the successor; on older versions the erasure still runs but the counts report as 0 and no successor is announced, so pair the option with the matching realtime floor. GDPR forgets are rare, so the O(rooms) scan needs no reverse index; without `{ redis }` nothing changes - the plain breakdown stays byte-identical.

Each room's eviction is independent and retry-safe: if one room hands off but a sibling room's transient error aborts the sweep, `purgeUser` still rejects (so the erasure retries) yet carries the already-committed successions (and the erased `presenceTopics` / `cursorTopics`) on the thrown error, so svelte-realtime announces the successions even on the failure path. The retry re-drives only the work that failed - committed work reports nothing the second time - so each succession reaches the wire exactly once and no owner change is lost under partial failure.

---

## Redis Functions

`createFunctionLibrary` (`svelte-adapter-uws-extensions/redis/functions`) is a thin wrapper over Redis 7+ `FUNCTION LOAD` / `FCALL`. Versioned, hot-reloadable server-side scripts: ship a new library version and `load()` swaps it in atomically without an app redeploy.

Use letters, digits and underscores for the library name. The library code is plain Lua and must start with `#!lua name=<libname>` - the wrapper parses the name from the shebang. Inside the library, declare functions via `redis.register_function(...)`. Function names are global on the Redis server (not namespaced by library), which is why `call(funcName, ...)` keys on function name only.

<!-- doc-code: ambient names="redis" -->
```js
import { createFunctionLibrary } from 'svelte-adapter-uws-extensions/redis/functions';

const lib = createFunctionLibrary(redis, `#!lua name=ws_presence
redis.register_function('cleanup', function(keys, args)
  -- args[1] = now (ms), args[2] = ttl (ms)
  local now = tonumber(args[1])
  local ttl = tonumber(args[2])
  local removed = 0
  -- Add your cleanup logic here. This example leaves the data unchanged.
  return removed
end)
`);

await lib.load();
const removed = await lib.call('cleanup', {
  keys: ['presence:room1'],
  args: [Date.now(), 90000]
});

await lib.delete();  // FUNCTION DELETE
```

#### Options

| Option | Default | Description |
|---|---|---|
| `metrics` | - | Prometheus metrics registry. |
| `breaker` | - | Circuit breaker instance. |

#### API

| Method / Property | Description |
|---|---|
| `lib.name` | Library name parsed from the shebang |
| `lib.load()` | `FUNCTION LOAD REPLACE`. Runs `INFO server` on first call and throws on Redis < 7. Idempotent. |
| `lib.call(funcName, { keys?, args? })` | `FCALL` returns the function's value. After a successful load, a missing-function error restores absent libraries for subsequent calls. The failed call is never replayed. |
| `lib.delete()` | `FUNCTION DELETE <libname>` |

#### When to use this vs `redis.eval`

`redis.eval` is fine for one-off scripts that ship inside the app code. Use `createFunctionLibrary` when:

- Scripts have meaningful versions and ops want to roll forward without an app deploy.
- Multiple scripts belong together as a coherent library (shared helpers, etc.).
- Scripts are large enough that parsing + caching them per `eval` becomes a measurable cost.

Requires Redis 7+. There is no built-in fallback to `EVALSHA` for older servers because that would require maintaining each function in two forms (library function + plain Lua); on Redis 6 just call `redis.eval` directly with your own SHA caching.

---

## Graceful shutdown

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

---

<a id="operational-notes-for-shared-redis-tenancy"></a>

## Multi-tenant deployments

When two or more tenants share one Redis (or one Postgres) instance, the defaults will collide silently. The failure mode is the worst-case shape: cross-tenant data leakage on subscribe, cross-tenant cache hits on idempotency keys, cross-tenant lock contention on lock keys. Nothing throws; the wrong tenant just sees the wrong data.

The package gives you the knobs to fix this, but the defaults are tuned for the single-tenant 80% case. Multi-tenant deployments must explicitly opt in. Two namespaces matter: **keys** and **channels**. They are separate concerns and need separate handling.

### Keys (`keyPrefix`)

Every Redis extension that stores state in keys honors a `keyPrefix` option that stacks on top of the underlying client's `keyPrefix`. Setting the client's prefix once isolates **all** key-based extensions for that client at the same time:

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

### Channels (`channel` / `channelPrefix`)

ioredis's `keyPrefix` does NOT apply to pub/sub commands (`PUBLISH`, `SUBSCRIBE`, `SSUBSCRIBE`). Redis channels are a separate namespace from keys, and ioredis only rewrites the key-shaped commands. **Channels are not auto-prefixed.** A `createPubSubBus(redis)` call on a `keyPrefix: 'tenant-A:'` client still publishes on the literal channel name `uws:pubsub` -- the same channel every other tenant on the same Redis is subscribed to.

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

### Topic-name collisions on the sharded bus

`createShardedBus` uses **one Redis channel per topic** (after the `channelPrefix`). Topic names are user-supplied. Two tenants that both use a topic literally called `'alerts'` -- even with different `channelPrefix` values -- still land on different channels because the prefix is part of the channel name. But topic names that travel through your client API (e.g. a URL path or a wire field) and a subscriber that re-uses one bus across tenants would re-introduce the collision. Keep one bus per tenant, or build the per-tenant tenancy into the topic name itself if you must share a bus.

### Postgres LISTEN/NOTIFY

The LISTEN/NOTIFY channel name is supplied by the caller (`createNotifyBridge(pg, { channel: '...' })`). It is NOT auto-prefixed. Multi-tenant deployments must either run one channel per tenant (`` channel: `tenant_${tenantKey}_changes` ``, where `tenantKey` is a short key of letters, digits and underscores, because a channel name takes nothing else) or have the trigger emit a payload that carries the tenant id and gate the forward path on the subscriber side. The former is cleaner; the latter is necessary only when a single trigger has to fan out to multiple subscribers AND the trigger cannot encode the tenant in the channel name.

### Per-database isolation (alternative)

If your Redis is configured with multiple databases (the `db` option on the connection string), each tenant can use a different `db` number for full isolation without any per-extension overrides. Costs: limited to 16 databases by default, more complex to monitor, and Redis Cluster does not support multiple databases at all. Per-prefix isolation is the recommended approach for any deployment that might scale past 16 tenants or onto Cluster.

### Full multi-tenant example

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

Route each request through the tenant-specific stack. If you use the [connection registry](#connection-registry), forward the socket's open and close hooks to that same stack's registry.

```js
// hooks.ws.js
import { tenantStack } from '$lib/server/redis-per-tenant.js';

const stacks = new Map();
function stackFor(tenantId) {
  let s = stacks.get(tenantId);
  if (!s) { s = tenantStack(tenantId); stacks.set(tenantId, s); }
  return s;
}

export async function upgrade({ cookies }) {
  const { tenantId, userId } = await getSession(cookies);
  if (!tenantId) return false;
  // ws.getUserData() gets tenantId so every message handler can find its stack
  return { tenantId, userId };
}

export async function message(ws, { data, platform }) {
  const { tenantId } = ws.getUserData();
  const { bus, lock } = stackFor(tenantId);
  // ...use bus / lock / idem from THIS tenant's stack only.
}
```

A handler that pulls extensions from the wrong tenant's stack -- e.g. by reading `tenantId` from the wire payload instead of from `ws.getUserData()` -- defeats the isolation. Treat the tenantId on the socket as the trust anchor; `ws.getUserData().tenantId` is server-trusted because you put it there in `upgrade()`. The same trust contract as `live.push` ([Trust model](https://github.com/lanteanio/svelte-realtime#server-initiated-push)) applies here.

### Costs

Per-tenant prefixes add a handful of bytes to every key name and every published message. Redis pricing is dominated by op count and memory, not channel-name length, so the overhead is unmeasurable on production workloads. The bigger cost is operational: per-tenant prefixes require operator discipline to apply consistently, and a missed override surfaces only as silent cross-tenant data. The default-permissive shape is a deliberate trade -- single-tenant deployments are the 80% case; multi-tenant deployments are an explicit opt-in.

---

## Webhook delivery controls

Import `createWebhookAdmission`, `createRetryBudget` and `createWebhookBreaker` from `svelte-adapter-uws-extensions/redis/webhook-controls` to share allowances and endpoint ejection across replicas.
Each accepts the adapter control's options and a Redis client.
Starting with svelte-realtime 0.6.0-next.93, `configureWebhooks` forwards
all three controls. Admission limits first attempts by pinned destination
address. The retry budget and breaker use the webhook registration ID.

<!-- doc-code: ambient names="redisClient" -->
```js
import { configureWebhooks } from 'svelte-realtime/server';
import { createWebhookAdmission, createRetryBudget, createWebhookBreaker } from 'svelte-adapter-uws-extensions/redis/webhook-controls';

configureWebhooks({
	admission: createWebhookAdmission(redisClient),
	budget: createRetryBudget(redisClient),
	breaker: createWebhookBreaker(redisClient)
});
```

For direct adapter calls, pass the controls in the fifth argument to
`deliverWebhook(config, topic, event, data, { admission, budget, breaker, key })`,
using the registration ID as `key`. Earlier svelte-realtime releases that support
budget and breaker require direct adapter calls for admission.

Authorize registrations and validate destination URLs first. Delivery admits and retries when Redis cannot answer.
The breaker's synchronous `guard()` returns a release function that makes an unused half-open probe available immediately, with its shared failure count intact. The adapter's `deliverWebhook` calls it when a delivery ends without a verdict. See the [control interfaces](./src/redis/webhook-controls.d.ts).

Each gate or budget uses one Redis Cluster slot to enforce its fleet-wide `maxKeys` atomically. For independent limits on separate slots, use distinct client key prefixes with different hash tags. Redis looks up refilled buckets by score on each miss and can reuse a slot during the in-process control's scan backoff. A no-argument `take()` reserves the unnamed slot until `reset()` clears the control. `reset('')` refills that slot. Redis keeps the shared keys while the unnamed reservation exists. Named-only controls expire after full refill.

## Bus envelope validation

`svelte-adapter-uws-extensions/bus-validate` is a supported advanced API for
custom shared-transport integrations. Existing buses already use it. Validate
raw bytes before parsing with `acceptRaw`, then topic/event fields with
`acceptEnvelope`; the helper is defense in depth and does not authorize
application actions. Its [declarations](./src/shared/bus-validate.d.ts) define
size limits and the explicit system-topic allowlist.

## Testing

For seeded cross-instance faults, import `runRedisSim` or `runPgSim` from
`svelte-adapter-uws-extensions/sim`. The simulation backend controls delivery
loss, duplication, corruption and delay without a live server. Use it for
repeatable protocol tests, then run the real-backend lanes before deploying; simulation is not evidence for Redis or Postgres command behavior. See the [simulation declarations](./src/sim.d.ts) for scenario and result shapes.

This repo runs tests in two layers; the integration layer additionally mirrors the Redis suites against a real Redis Cluster. All stay green; you can run each independently.

```bash
npm test                                  # mock layer (no services needed)
npm run test:integration                  # loopback UDP plus real storage backends in Docker
npm run test:integration:cluster-mirror   # the same Redis suites against a real 3-master Redis Cluster
```

### Mock layer (`test/`)

In-memory mocks for Redis and Postgres that mirror the public APIs closely enough to drive the extensions through their happy paths and edge cases. Fast feedback (~15s for the full suite), no Docker required.

The mocks live at `testing/mock-redis.js` and `testing/mock-pg.js` and are exported as `svelte-adapter-uws-extensions/testing` so consumers of this package can use them too. See [Testing your own code](#testing-your-own-code) below.

### Integration layer (`test/integration/`)

Exercises the same modules against real services in `docker compose`, plus NTP against ephemeral loopback UDP responders. Picks up cases the mocks can only approximate: Lua atomicity inside Redis EVAL, Postgres LISTEN/NOTIFY cross-connection delivery, real TTL/EXPIRE behaviour, partial-index plans on the job queue.

Each storage command runs one backend suite. The Redis-backed plugins (`redis/**`) and the Postgres-backed plugins (`postgres/**`) are independent - neither suite opens the other's connection - so they have separate commands and start only the container they need; NTP uses no container:

| Command | Suite | Backend |
| --- | --- | --- |
| `npm run test:integration:ntp` | `ntp-source.test.js` | loopback UDP |
| `npm run test:integration:redis` | `redis/**` | standalone Redis |
| `npm run test:integration:postgres` | `postgres/**` | standalone Postgres |
| `npm run test:integration:pgbouncer` | `pgbouncer/**` | Postgres through PgBouncer |
| `npm run test:integration:valkey` | `redis/**` | standalone Valkey |
| `npm run test:integration:cluster` | `redis-cluster/**` | Redis Cluster (native) |
| `npm run test:integration:cluster-mirror` | `redis/**` | Redis Cluster |
| `npm run test:integration:valkey-cluster` | `redis-cluster/**` | Valkey Cluster (native) |
| `npm run test:integration:valkey-cluster-mirror` | `redis/**` | Valkey Cluster |
| `npm run test:integration` | umbrella - runs every integration tier | loopback UDP and all storage backends |

The Redis-backed plugins are tested across `{Redis, Valkey} x {solo, cluster}` for backend parity; Postgres also runs through PgBouncer. Storage commands use the appropriate Compose stack under [`test/integration/`](https://github.com/lanteanio/svelte-adapter-uws-extensions/tree/dev/test/integration), starting only the services needed for that tier (standalone Redis on `26379`, Postgres on `25432` by default). Each storage tier's `global-setup-*.js` starts its stack, exports its connection variables, and tears the stack down with `docker compose down -v` afterwards. The NTP suite binds and closes its own loopback sockets without contacting public servers.

The host ports and compose project name are env-var overridable for running multiple stacks side-by-side on the same machine. The Redis and Postgres tiers use `INTEGRATION_COMPOSE_PROJECT` as given; the Valkey, Redis Cluster, Valkey Cluster and PgBouncer stacks append `-valkey`, `-cluster`, `-valkey-cluster` and `-pgbouncer`, so one exported value never names two compose projects:

```bash
INTEGRATION_REDIS_HOST_PORT=26380 \
INTEGRATION_COMPOSE_PROJECT=my-slice \
npm run test:integration:redis
```

Project name auto-derives from the port when overridden, so unique ports also mean unique container names.

#### Adding a new integration test

1. Drop a `*.test.js` file under `test/integration/redis/` or `test/integration/postgres/`.
2. In `beforeAll`, build a client. For a Redis suite use `createBackendClient` (from `test/integration/helpers/backend.js`) so the suite also runs against the cluster mirror; it is a drop-in for `createRedisClient` that resolves the standalone URL or the cluster node list from the active backend:

   ```js
   import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
   // Postgres suites: import { createPgClient } from '../../../postgres/index.js';

   beforeAll(() => {
     client = createBackendClient({ keyPrefix: 'inttest-yourmodule:' }); // namespace per file
   });
   ```
3. In `beforeEach`, wipe state under your prefix. For Redis, call `await resetBackendKeys(client)` (a cluster-aware SCAN+UNLINK that also works on standalone); for Postgres, `TRUNCATE` your test tables or use distinct LISTEN/NOTIFY channels.
4. In `afterAll`, `await client.quit()` / `await client.end()`.

The integration layer is additive: the mock-based test for a module stays in place when you add the integration counterpart. They cover different failure modes.

### Cluster mirror (`test:integration:cluster-mirror`)

The Redis integration suites run a second time against a real 3-master + 3-replica Redis Cluster, through a DRY env-switched backend ([`test/integration/helpers/backend.js`](https://github.com/lanteanio/svelte-adapter-uws-extensions/blob/dev/test/integration/helpers/backend.js)): the same test bodies, with `createBackendClient` resolving to an `ioredis.Cluster` when `INTEGRATION_BACKEND=cluster`. This keeps an honest, continuously-verified map of cluster behaviour, and **every Redis-backed plugin is exercised on the mirror**. The [CI support matrix](./docs/ci-support.md) records server lines, feature floors, client profiles and scheduled cross-products.

Getting there took a key-layout pass so a cluster routes each operation correctly:

- **Single-key / broadcast plugins** (`fence`, `lock`, `leader`, `idempotency`, `ratelimit`, `pubsub`, `publish-rate`) were cluster-safe from the start - single-key lease/bucket operations or broadcast pub/sub.
- **Multi-key plugins** (`presence`, `groups`, `replay`, `replay-stream`, `cursor`) co-locate each entity's keys on one slot via a `{hash-tag}`, so their multi-key Lua scripts no longer `CROSSSLOT`; cross-entity pipelines fan out per owning node via `execMultiSlot`.
- **Node-scoped plugins** load/subscribe per node: `functions` loads the library on every master, `sharded-pubsub` keeps a subscriber per master (and `SSUBSCRIBE`s each channel on its slot owner), and the `presence` keyspace-cleanup `psubscribe`s the del keyevent on every master (keyspace events are node-local).

A handful of timing-band assertions (a tight PTTL/refill/lease window, an acquire-order race) use backend-adaptive bounds on the cluster, where per-command latency variance is higher; the behaviour itself is asserted on every tier.

Every plugin works on a single Redis, a primary with replicas, and a Redis or Valkey Cluster; this mirror is how that stays true as the code evolves.

### Testing your own code

The `svelte-adapter-uws-extensions/testing` entry point exports the same in-memory mocks used by the extensions' own test suite. Install the test runner and Lua interpreter with `npm install -D vitest fengari@0.1.5` to run these examples without Redis or Postgres.

```js
import { mockRedisClient, mockPlatform, mockWs } from 'svelte-adapter-uws-extensions/testing';
import { createPresence } from 'svelte-adapter-uws-extensions/redis/presence';
import { createRateLimit } from 'svelte-adapter-uws-extensions/redis/ratelimit';
import { describe, it, expect } from 'vitest';

describe('presence', () => {
  it('tracks users across topics', async () => {
    const client = mockRedisClient();
    const ws = mockWs({ id: 'user-1', name: 'Alice' });
    const platform = mockPlatform({ sockets: [ws] });
    const presence = createPresence(client, { key: 'id' });
    try {
      await presence.join(ws, 'room:lobby', platform);
      presence.flushDiffs();

      expect(await presence.count('room:lobby')).toBe(1);
      expect(platform.subscribers('__presence:room:lobby')).toBe(1);
      const diff = platform.published.find(
        p => p.topic === '__presence:room:lobby' && p.event === 'diff'
      );
      expect(diff.data.joins['user-1']).toMatchObject({ id: 'user-1' });
    } finally {
      presence.destroy();
    }
  });
});

describe('rate limiting', () => {
  it('blocks after exhausting points', async () => {
    const client = mockRedisClient();
    const limiter = createRateLimit(client, { points: 3, interval: 10000 });
    const ws = mockWs({ remoteAddress: '1.2.3.4' });

    for (let i = 0; i < 3; i++) {
      expect((await limiter.consume(ws)).allowed).toBe(true);
    }
    expect((await limiter.consume(ws)).allowed).toBe(false);
  });
});
```

#### Available mocks

| Export | What it mocks | Supports |
|---|---|---|
| `mockRedisClient(prefix?)` | `createRedisClient()` | Strings, hashes, sorted sets, pub/sub, pipelines, scan, Lua and Redis Functions with `fengari@0.1.5` |
| `mockPlatform({ sockets }?)` | Platform API | Seed live mock sockets so `sendTo()` and plugin-installed subscriptions follow the adapter's membership rules. Records publishes and sends and refuses names and values the adapter cannot serialize. |
| `mockWs(userData?)` | uWS WebSocket | Tracks subscriptions. Sends, fragments and pings report success. No other peers receive `publish()`, which returns false. The remote address is 127.0.0.1 with port 0. Both `end()` and `close()` close the socket. |
| `mockPgClient()` | `createPgClient()` | SQL parsing for replay buffer operations, sequence counters |

The circuit breaker (`createCircuitBreaker()`) is pure logic with no I/O - use it directly in tests, no mock needed.

#### Adapter wire-shape helpers

`svelte-adapter-uws-extensions/testing` also re-exports the curated wire-protocol helpers and `userData` slot constants the adapter exposes from `svelte-adapter-uws/testing`, so test code asserting on the wire format or per-connection state has one import location alongside the mocks:

```js
import {
  // Wire-protocol helpers
  esc, completeEnvelope, wrapBatchEnvelope, isValidWireTopic, createScopedTopic,
  // Behavior helpers
  collapseByCoalesceKey, resolveRequestId, createChaosState,
  // userData slot constants
  WS_SUBSCRIPTIONS, WS_COALESCED, WS_SESSION_ID, WS_PENDING_REQUESTS,
  WS_STATS, WS_PLATFORM, WS_CAPS,
  // Plus the in-memory mocks
  mockRedisClient, mockPlatform, mockWs, mockPgClient
} from 'svelte-adapter-uws-extensions/testing';
```

`WS_REQUEST_ID_KEY` remains available as a deprecated compatibility constant for the adapter's internal request-ID carrier, which may change independently of public APIs. Read `userData[WS_PLATFORM].requestId` instead. The re-exported names are the exact same identities as the adapter source (`expect(extensionsTesting.wrapBatchEnvelope).toBe(adapterTesting.wrapBatchEnvelope)`); a surface-lock test in this package pins the set so a future adapter refactor that drops one fails here. See the adapter's [testing entry point docs](https://github.com/lanteanio/svelte-adapter-uws#testing) for the per-helper reference.

`createTestServer` is intentionally not re-exported - it boots a real uWebSockets.js instance, which is the adapter's responsibility; import it directly from `svelte-adapter-uws/testing` if you need it.

The adapter's `__chaos` harness on `createTestServer` covers the WS-frame outbound path (drop / delay frames going to connected clients). It does **not** reach traffic on other transports - ioredis, pg, NATS, custom HTTP backends - because each of those goes through its own client, not through the test server's outbound chokepoint. To inject faults at those wires, wrap the transport client in a chaos proxy: `createChaosState` is re-exported above and composes with any client method via a small `Proxy` wrapper. See the adapter's [Wrap your own transport for cross-wire chaos](https://github.com/lanteanio/svelte-adapter-uws#wrap-your-own-transport-for-cross-wire-chaos) section for the pattern. The `__chaos` JSDoc on the adapter's [testing.d.ts](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/src/testing.d.ts) names the WS-only scope explicitly so tests reaching for cross-wire coverage see the boundary at the type level.

---

## Related projects

- [svelte-adapter-uws](https://github.com/lanteanio/svelte-adapter-uws) - The core adapter this package extends. Single-process WebSocket pub/sub, presence, replay, and more for SvelteKit on uWebSockets.js.
- [svelte-realtime](https://github.com/lanteanio/svelte-realtime) - Realtime RPC and reactive subscriptions for SvelteKit, built on svelte-adapter-uws.
- [svelte-realtime-demo](https://github.com/lanteanio/svelte-realtime-demo) - Live demo of svelte-realtime. [Try it here.](https://svelte-realtime-demo.lantean.io/)

---

## License

MIT

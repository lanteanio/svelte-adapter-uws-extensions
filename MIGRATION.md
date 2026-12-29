# Migration guide: svelte-adapter-uws-extensions

[Package overview](./README.md) | [Release history](./CHANGELOG.md)

- **[0.5.x to 0.6.x](#05x-to-06x)** - current prerelease migration (includes [From 0.6.0-next.66](#from-060-next66)).
- **[0.4.x to 0.5.x](#04x-to-05x)** - previous release.

---

# 0.5.x to 0.6.x

**Stop every worker before upgrading**, including when moving from
`0.6.0-next.66`. Drain producers first. Old and new workers cannot safely
mix CRDT envelopes, cursor positions or health frames. Restart together
after the steps below.

Start with the [prerequisites](#prerequisites-and-upgrade-order). Then check
the changes in the order they affect your application. Review operational
steps before you start any new workers, even if construction succeeds.

- [From 0.6.0-next.66](#from-060-next66)
- [Startup failures](#1-fails-at-startup)
- [Operational steps](#2-needs-an-operational-step)
- [Calls that can now fail](#3-fails-on-a-call-that-used-to-succeed)
- [Silent behaviour changes](#4-silent-behaviour-changes-to-audit)
- [Test changes](#5-test-only)
- [Optional features](#6-new-no-action-required)

## From 0.6.0-next.66

If you are already running `0.6.0-next.66`, start here instead of reading the
full 0.5-to-0.6 sections below. A full stop-and-upgrade from `0.6.0-next.66`
was tested on PostgreSQL, Redis, and a 6-node Redis Cluster.

**Before stopping workers**, drain traffic and
[list active Redis rate-limit bans](#rate-limiters-keep-their-buckets-under-their-own-limits).
Allowances start full and old bans no longer apply, including tenant budgets
and composite limits. Reapply bans before admitting traffic. Check the
[IPv6 network size](#limits-per-address-count-ipv6-by-network) before banning an address.

1. **Stop every worker and upgrade peers together.** Stop all workers before
   restarting on this release so old and new workers do not mix CRDT
   envelopes, cursor positions, or health frames. Upgrade `svelte-adapter-uws`,
   `svelte-adapter-uws-extensions`, and `svelte-realtime` together in one
   install so replay `rehydrate` handling, `Uint8Array` CRDT state vectors,
   and room erasure forwarding stay aligned. See
   [Prerequisites and upgrade order](#prerequisites-and-upgrade-order).
   If your app exports an `upgrade` hook, also
   [allow the topics clients subscribe to](#client-topics-behind-an-upgrade-hook).
2. **Rename `ttl` to `ttlSeconds` (seconds).** Update Redis `createPresence`,
   `createCursor`, `createConnectionRegistry`, and Redis/PostgreSQL
   `createReplay` and `createIdempotencyStore` (keep the same numeric value;
   `createDistributedSession` keeps `ttl` in milliseconds). Passing `ttl`
   (including `ttl: undefined`) now throws at construction, or on the first
   request for lazily built stores. If you roll back to `0.6.0-next.66`,
   restore `ttl` too because `0.6.0-next.66` ignores `ttlSeconds`, and run the
   [PostgreSQL statements for the way back](#postgresql-back-to-060-next66). See
   [Expiry options in seconds](#expiry-options-in-seconds).
3. **Update `replay.publish()` callers and error handling.** `publish()` now
   resolves a structured outcome instead of a boolean and no longer throws on
   storage, replication, or delivery failures (`catch` still fires for invalid
   input and refused caller sequences). Remove `publishOutcome()` and
   `features.publishOutcome`. With `localFanoutOnStorageFailure: true`, live
   fallback runs once only after a confirmed storage refusal (never after a
   lost reply or ambiguous error) across Redis standalone, Redis Cluster,
   `autoResendUnfulfilledCommands: true`, application-owned Redis connections,
   and PostgreSQL `publish()` / `publishBatch()`. See
   [Replay publish validation and caller numbering](#replay-publish-validation-and-caller-numbering).
4. **Replay stale-epoch `rehydrate` wire frames.** Reconnecting against a
   stale or cleared generation now emits `rehydrate` with `{ epoch, reqId? }`
   (`epoch: null` when absent or cleared) instead of `end { truncated: true }`.
   Upgrade the adapter replay client together with this package. Cold
   subscribe acknowledgements omit `epoch` without reading the replay store.
   See [Replay epochs are opaque random integers](#replay-epochs-are-opaque-random-integers).
   A Redis topic now also gets a new epoch
   [after an event that was not stored](docs/replay-publish-outcomes.md#when-an-event-is-lost).
   A worker of an older version left running does not know that, and its
   `publishIdempotent` then stores a repeated request a second time.
5. **Multiple adapters and CommonJS.** When more than one adapter is
   installed, set `SVELTE_REALTIME_ADAPTER` in the environment before static
   imports and builds. On Node `require()` of an entry keeps working, on Bun
   load entries with `import`. If CommonJS code
   requires an ES module of your own that imports `redis/pubsub`,
   `redis/sharded-pubsub`, `redis/presence`, `redis/cursor`,
   `redis/ratelimit`, `redis/registry`, `redis/groups`, `redis/publish-rate`,
   `redis/revocation`, `postgres/notify`, `admission` or `safe-url`, load that
   module with `await import()` instead. Rollup, and Vite outside production,
   need extra options to bundle these entries as CommonJS. See
   [CommonJS and server bundles](docs/setup.md#commonjs-and-server-bundles).
6. **Replace degradation `bannerCopy` with `messageKey`.** Static `bannerCopy`
   throws at construction. A dynamic callback that returns `bannerCopy` drops
   only that field, keeps `streams`, `rpcs`, `retryAfterMs`, `clearCache`, and
   jitter, and reports one diagnostic per streak. See
   [Degradation display text uses `messageKey`](#degradation-display-text-uses-messagekey).
7. **Capability cookie default name.** Secure cookies at path `/` now use
   `__Host-svti-capability` by default. All other configurations default to
   `svti-capability`. To keep existing cookies working during rollout, set
   `cookieName: 'sauws_cap'` on both page issuers and upgrade hooks. See
   [Capability cookie name and browser requirements](#capability-cookie-name-and-browser-requirements).
8. **CRDT v2 envelopes and `Uint8Array` views.** Workers send and accept only
   version 2 base64 envelopes (other versions are dropped, counted, and
   reported once per streak) and pass `Uint8Array` views to `onUpdate`,
   `onSyncRequest`, and `onSyncReply`. See
   [Redis CRDT bus envelopes](#redis-crdt-bus-envelopes).
9. **Database error wrapping.** Redis and PostgreSQL outages and timeouts now
   reject with `ConnectionError` (`CONNECTION_FAILED`) or `TimeoutError`
   (`OPERATION_TIMEOUT`) with the redacted driver error in `error.cause`
   if the driver reported one. Missing connection settings and a malformed
   Redis URL throw a `TypeError` without a `code`. See
   [Database error codes](#database-error-codes).
10. **Shared circuit breaker admission.** On an open circuit or a Redis
    failure, `registry.request()` and `requestSession()` deliver to a socket
    on the calling instance or reject with `REGISTRY_LOOKUP_FAILED` and the
    underlying error in `cause`. `REGISTRY_TARGET_OFFLINE` now only means
    that the target has no entry or that its socket is gone. `lookup()` still
    returns `null` in both cases. See
    [Lookups that fail](docs/extensions/registry.md#registry-failed-lookups).
    Redis sessions, locks, leader
    election, clock and skew samples, and publish-rate broadcasts still
    reach Redis. They report outcomes only when admitted, leaving another
    caller's recovery probe alone. See [breaker behavior](docs/extensions/breaker.md).
11. **Room erasure and cursor ACLs.** `createForgetStore`'s
    `purgeUser(..., context)` accepts `context.roomStore = { redis, key }` from
    Realtime (and forwards `context` to composed stores); without it, a
    prefixed wrapper sweeps both its prefixed and unprefixed room keys and
    deduplicates owner successions. For Redis cursors, ensure ACLs allow
    renaming and retiring generation keys. See
    [Room keys when `platform.redis` becomes the wrapper](#room-keys-when-platformredis-becomes-the-wrapper)
    and [Redis cursor erasure receipts](#redis-cursor-erasure-receipts).
12. **Publish middleware, validation, metrics, and TypeScript.**
    - Middleware below `bus.wrap()` keeps receiving the original application
      `data`; use `bus.resolvePublishData(data)` when inspecting publishes that
      carry an `onCommit` callback.
    - `createPgClient({ connectionString: process.env.DATABASE_URL })`
      compiles under strict TypeScript; `createPgClient({})` stays a compile
      error. Extend `PgClientOptions` or `NotifyBridgeOptions` with `&`
      intersections. `ws` parameters use `WebSocket<any>` (type custom fields
      on `ws` or store them in `ws.getUserData()`).
    - If you wrap `group.hooks.subscribe` for a Redis group, return its
      result unchanged. When the client [cancels a pending rejoin](docs/extensions/groups.md#how-often-a-page-can-join),
      the hook can return `'RATE_LIMITED'` so the bundled client can retry
      if it still wants the topic.
      It treats `false` as a refusal. Let TypeScript infer the return type,
      or replace an explicit `Promise<false | void>` with this type:

      ```ts
      import type { RedisGroup } from 'svelte-adapter-uws-extensions/redis/groups';
      type GroupSubscription = ReturnType<RedisGroup['hooks']['subscribe']>;
      ```

    - Named webhook control keys must be strings (numeric keys throw).
      `attachClockFence` refuses a sampler created without `fence`.
    - Direct `purgeUser(tenantId, userId)` calls on Redis presence, Redis
      cursor, Redis replay (sorted-set and stream), and PostgreSQL replay now
      require `null` (for the untenanted scope) or 1-64 characters of
      `[a-zA-Z0-9_.:-]` and reject `''`, `undefined`, non-strings, `/`, and
      longer values with `TypeError`. The idempotency stores reject `''` and
      `undefined`. See
      [Direct `purgeUser` tenant validation](#direct-purgeuser-tenant-validation).
    - Prometheus async `gauge.collect()` keeps samples set before the first
      `await` and omits the gauge with a diagnostic otherwise;
      `upgrade_bucket_rejected_total` stays unlabelled and
      `upgrade_bucket_capacity_rejected_total` tracks local-capacity refusals.
    - PostgreSQL notifications preserve gap reason `'reconnect'`.
    - The PostgreSQL idempotency store refuses keys, user IDs and tenant IDs
      that contain NUL or unpaired surrogates or exceed the
      [byte limits](docs/extensions/idempotency.md). `commit()` can store one
      result per acquisition. A second call rejects with
      `IdempotencyLeaseLostError`, and `abort()` after a commit keeps the result.

    - Redis presence, the connection registry, topic broadcasts, publish rates
      and the cluster clock refuse
      [a heartbeat that is not shorter than the lifetime](#a-heartbeat-must-be-shorter-than-the-lifetime-it-renews).
    - Test helpers: replace `_resetCountersForTesting` from `/assert` with
      [a fresh module instance](#isolate-assertion-counters-in-tests).
      You can still call `close()` twice on a [mock socket](#mockplatform-and-mockws-match-the-adapter-test-platform-and-uws-sockets).
      Use `end(1000, 'done')` to test a close code and reason.
13. **Sharded follows during Redis outages.** On an active `createShardedBus`,
    `follow()`, `followBatch()` and both subscribe hooks now resolve during an
    outage or open circuit. Resolution means the local count was retained.
    For manual follows, remove retries of successful calls and call
    `unfollow()` once per counted topic. The hooks track socket departures.
    Redis refusals such as `NOPERM` during admission still reject. Reload
    current state on `__realtime.gap` after automatic repair. This change
    adds no option or wire format. See [sharded subscriptions](docs/extensions/sharded-pubsub.md).
14. **PostgreSQL tasks, alarms and replay.** Tasks migration 9 adds `fence_seq`,
    migration 10 adds the function `<table>_admit` and three list indexes,
    alarm-store migration 7 indexes `(fire_at, topic)`, and replay migration 6
    indexes the topics in use. The other stores of
    `0.6.0-next.66` have no new migration. With `autoMigrate: false` these three
    refuse to start (`incomplete ledger`) until the deployment role has run
    `await migrate(client, { store: 'tasks' })`,
    `await migrate(client, { store: 'alarm-store' })` and
    `await migrate(client, { store: 'replay' })`, once for each of your
    tables (`table`). Stop the older workers first, they refuse the newer
    ledger. An index build waits for the transactions that are open in the
    database and gives up after 5 seconds. So run no backup and no other long
    transaction in the database during the first start, or run
    `migrate(client, { store, lockTimeoutMs })` with a longer limit before it.
    After a build that gave up, the store refuses its calls until `ready()`
    succeeds or the worker is restarted. `due(nowMs)` of the PostgreSQL alarm
    store now takes a finite number of epoch milliseconds only. Use
    `due(date.getTime())` for a `Date`.
15. **Task takeover and lost fences.** `takeover(taskId)` now ends the running
    attempt for good, its heartbeat can no longer renew the task. If a worker
    cannot renew its fence, `run()` rejects with `TaskFenceLostError`
    (`TASK_FENCE_LOST`) and keeps the earlier error in `cause`. Check
    `error.code` instead of the text `fence lost` and retry. If the row was
    deleted meanwhile, `run()` rejects with `TASK_NOT_FOUND`. Do not retry that
    one. A result the idempotency store refuses no longer rejects `run()`, which
    returns the committed result and logs a warning. See
    [task errors](docs/extensions/tasks.md#errors).
16. **Replay positions the store does not know.** `gap()` and `replay()` without
    an epoch now report truncation when the client's position is above the
    stored counter, for example after Redis lost data. They used to report that
    nothing was missing. Reload the state, as for any other truncation.
17. **Limits on client requests.** Redis presence and cursors answer one snapshot
    request per topic and socket every 250 ms and up to 240 in a burst. Set
    `snapshotRateLimit` if your clients need more. See
    [snapshot requests](docs/extensions/presence.md#snapshot-requests). A server
    that does not own a smooth room forwards up to 256 command batches per
    player and room every 400 ms and drops the rest. The bundled client sends
    about a tenth of that. Only a client of your own that sends more has to put
    several commands into [one batch](docs/extensions/smooth.md).
18. **Numeric ids in the connection registry.** `identify` and
    `sessionIdentify` may return a finite number or a `bigint` and register its
    text. `identify` returning `0` used to mean anonymous, return `null` for
    that. In TypeScript, code that calls the `identify` of a
    `RegistryOptions` value now gets `string | number | bigint`.
19. **Outbound URLs.** `safe-url` refuses embedded credentials, unknown modes and
    more reserved address ranges. See
    [Outbound URLs with embedded credentials](#outbound-urls-with-embedded-credentials).
20. **Shutdown and envelope sizes.** `deactivate()` on both Redis buses sends
    what is still queued before it closes. Allow it up to 2.5 seconds when
    Redis does not answer. Presence messages between workers are a few bytes
    longer. Raise a `maxEnvelopeBytes` that you set just above your largest
    member.
21. **Erasure in shared streams with tenants.** This concerns replay stores with
    `forgetUserId` that hold shared streams (`scope: 'shared'`). An erasure for
    a tenant's user now rejects with `ERASURE_INCOMPLETE`, and `live.forget`
    with `FORGET_STORE_FAILED`, while a shared topic holds an event of that user
    ID whose tenant the store cannot tell. Before, it left the event behind and
    reported success. Put the author's tenant into the event on the server,
    upgrade every instance, then add `forgetTenantId` to the replay store:

    <!-- doc-code: ambient names="createReplay,redis" -->
    ```js
    const forgetTenantId = ({ data }) => data.authorTenant; // null for an author without a tenant
    const replay = createReplay(redis, { forgetUserId: ({ data }) => data.authorId, forgetTenantId });
    ```

    A publish to a shared topic that names a user but no tenant then rejects.
    Events stored without a tenant, and on PostgreSQL all shared events stored
    with a user ID before, keep such an erasure incomplete until they expire,
    newer events push them out or you call `clearTopic`. See
    [Shared replay topics](docs/extensions/erasure.md#shared-replay-topics).
22. **Cursor moves from users who only watch.** If users may read a room
    (through your `subscribe` hook, `platform.subscribe` or public topics) and
    only editors get `attach`, the readers can now move a cursor too. Drop their
    `cursor` frames in your `message` hook. See
    [Cursor moves from users who only watch](#cursor-moves-from-users-who-only-watch).
23. **Changes you may notice without touching your code.**
    - Presence heartbeats now reach the viewers on every server. A client gets
      one heartbeat frame per server and interval, and Redis carries them.
    - A connection registry rejects with `REGISTRY_DESTROYED` after `destroy()`,
      no longer with `REGISTRY_TARGET_OFFLINE`.
    - If Redis loses the leader key, the next leader starts after up to one
      `leaseMs`, so that two never lead at once.
    - Failed renewals of a leader's own lease and a failed cursor erasure no
      longer count against a shared circuit breaker.
    - `purgeUser(null, '*')` erases the user whose id is `*`. It used to throw.

### PostgreSQL JSON values

No schema change is needed. PostgreSQL stores JSON containing NUL or an
unpaired surrogate in a key or value as `{"svti:json":"v1:<JSON text>"}`.
Only a single-key object with the exact canonical JSON spelling and content
that needs wrapping is decoded. The stores protect new values matching
that shape and unwrap one layer on read. Check for existing objects
identical to a stored wrapper before upgrading. Older workers and direct
SQL see the wrapper. Other values keep their usual `jsonb` paths.

Update application triggers, constraints and row policies to accept the
wrapper before enabling writes. For example, a trigger requiring
`NEW.result->>'preview'` can suppress a wrapped task result. Read the
original value through the store. Casting the enclosed text to `jsonb`
would encounter the same unsupported characters.

Displayed task and dead-letter error text uses U+FFFD for these characters.
Task error fields such as `code` and `cause` are wrapped individually so
`error->>'message'` remains searchable. Alarms retain the exact `meta.tenantId` and leave
the optional `tenant` column null if the id cannot fit PostgreSQL text.
Tenant scope still comes from the wire topic.

## Prerequisites and upgrade order

Use Node.js 22 or later, the adapter's matching native addon, and the versions
one dist-tag names for your series in the [version table](docs/setup.md#matching-versions).
The three packages of a series are qualified and published together; a peer
range alone is the floor npm enforces, not a jointly qualified set. PostgreSQL 16 is the tested database baseline. Use the
Redis/Valkey backend tier you actually deploy when rehearsing the upgrade. The
`ioredis` dependency floor rose from `^5.0.0` to `^5.10.1`; raise any
`overrides` or `resolutions` pin that holds it lower.

Save the current lockfile, application configuration, database backup and Redis
persistence snapshot before changing versions. Stop application producers and
drain active task/job handlers before the idempotency transition below. Follow
the [ecosystem upgrade sequence](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/docs/migrations/ecosystem-0.5-to-0.6.md).
Apply the [adapter changes for 0.5.x to 0.6.x](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/docs/migrations/0.5-to-0.6.md)
first, then this guide, then the [svelte-realtime guide](https://github.com/lanteanio/svelte-realtime/blob/dev/docs/0.6-upgrade.md).
That order applies to source edits and verification. Install all three peers
in one transaction so npm can resolve their new ranges together.

```sh
npm install svelte-adapter-uws@next svelte-adapter-uws-extensions@next svelte-realtime@next
```

Save the resulting lockfile. Before testing the build, check these breaking changes.

- **Multiple adapters.** With more than one installed, entries that use an
  adapter throw at import unless you select one. Set `SVELTE_REALTIME_ADAPTER`
  to its package name, for example `svelte-adapter-uws`, in the environment
  for the build and every worker. Setting it after static imports is too late.
  Match the [TypeScript condition](docs/setup.md#multiple-adapters) to that name.
- **PostgreSQL in TypeScript.** Pass a pool or a `connectionString` property.
  `createPgClient({ connectionString: process.env.DATABASE_URL })` still
  compiles under strict settings. A missing variable fails at construction
  without a pool. For an earlier configuration error, use
  `if (!process.env.DATABASE_URL) throw new Error('DATABASE_URL is required')`.
- **Prometheus.** Async gauge collectors keep samples set before the first
  `await`. Without a synchronous sample the scrape omits the gauge and reports
  the first failure in a streak. The unlabelled `upgrade_bucket_rejected_total`
  still includes all refusals. Use `upgrade_bucket_capacity_rejected_total`
  for the subset caused by local capacity.
- **PostgreSQL notifications.** Keep matching `reconnect` when LISTEN resumes.
  The Redis buses use `reconnected`. For advisory mode supply both `lockId`
  and `gapTopics`. Extend the new options union with an intersection such as
  `type Settings = NotifyBridgeOptions & { appName: string }`.
- **Webhook controls.** Numeric keys throw. Use stable, distinct string keys.
- **Clock fencing.** Create the sampler with `fence: true` or a fence
  configuration before calling `attachClockFence`. It now rejects an unfenced sampler.
- **Redis breaker observers.** Sessions, locks, leader election, clock and
  skew samples and publish-rate broadcasts accept `{ success, failure }` in
  JavaScript and TypeScript. A throwing `guard()` suppresses the outcome for
  that call. Redis operations still run, including upgrade loads and
  revocations. When wrapping a shared breaker, use
  `guard(key) { return circuit.guard(key); }` to preserve probe ownership.
  See [custom Redis observers](docs/extensions/breaker.md#custom-redis-observers).

The local [packed schema rehearsal](#executable-rehearsal) covers this package's
additive PostgreSQL transition. It does not certify application authorization,
Redis data conversion, native addon loading, or a mixed-version fleet.

### PostgreSQL schema and migration preflight

Automatic initialization now uses a versioned migration ledger named
`svti_schema_migrations` in the store's schema and validates the complete
catalog. Back up the ledger with its stores. Use a direct connection or a
session-pooled DSN for both explicit `migrate()` and the default
`autoMigrate: true`: session advisory locks and timeout settings cannot be
preserved by transaction pooling. Custom clients must provide `connect()`
returning a dedicated checkout with `query()` and `release(true)`.

Before upgrading existing tables, reconcile duplicate replay `(topic, seq)`
identities, unsupported task/idempotency statuses, negative attempts and
inconsistent job claim timestamps. Migration rejects these rows without
removing them. It also rejects extra CHECK/UNIQUE/foreign-key/exclusion
restrictions, unexpected required or computed columns and changed defaults.
Review operator-added constraints before rollout; nullable columns without
defaults and ordinary nonunique indexes remain permitted.

Servers that start together migrate one after the other. Await `ready()` of each
store: it [waits for the others](docs/postgres-support.md#schema-transitions-and-readiness)
and does not wait when the tables are finished.

For large tables, run `migrate()` before traffic using an owner connection and
explicit `statementTimeoutMs` / `lockTimeoutMs` suited to the rehearsed DDL.
Automatic migration uses 30-second statement and 5-second lock limits; changing
pool timeouts does not change these migration limits. Start runtime stores with
`autoMigrate: false` and await every `ready()` gate. This also separates DDL
privileges from runtime access and permits transaction pooling for ordinary
queries, subject to the client's connection settings. Notification bridges still
need their own persistent session.

An automatic migration that fails schema, data or privilege validation is latched for ordinary store operations, as is a migration statement cancelled by its statement deadline, or a concurrent index build that scanned the table and then hit its lock deadline waiting for a long-running transaction: a large table needs an explicit `migrate()` with a raised `statementTimeoutMs` or `lockTimeoutMs`, not repeated rebuilds under the default bounds. Recognized transient admission, connection (including `EAI_AGAIN` and `ECONNABORTED`), resource, transaction, driver read deadline, other lock deadline and catalog-query deadline failures retry with shared exponential backoff from 100 ms to five seconds. After
repairing the cause, explicitly retry `ready()` or recreate the store; requests
and retention ticks do not repeatedly rebuild an invalid index. Successful
readiness remains cached. See [PostgreSQL support](docs/postgres-support.md#schema-transitions-and-readiness)
for the catalog contract, migration limits and role setup.

## 1. Fails at startup

These fail at install, at import, or from a factory, so they fail on the
deploy rather than in production traffic. Fix them before you ship.

### Platform capability contracts during activation

**Symptom.** `createPubSubBus`, `createShardedBus`, `createNotifyBridge`, or `createPublishRateAggregator` rejects `activate(platform)` with `TypeError` (`code: 'PLATFORM_ACTIVATION_FAILED'`) before opening its subscriber or `LISTEN` connection when given an incomplete uWS platform, a `createTestServer` platform without `TEST_PLATFORM_CONTRACT`, or an alternate adapter platform without its declared contract.

**Action.** Production uWS platforms work with no configuration change (default `PLATFORM_CONTRACT`). Under `createTestServer`, pass `platformContract: TEST_PLATFORM_CONTRACT` from `svelte-adapter-uws/platform-contract` to the factory. For `svelte-adapter-bunserve` or another adapter, pass that adapter's declared contract.

### Redis Cluster key prefixes

Before creating a group or replay store, check the combined driver and application
key prefix. If it contains a `{`, its first tag must be closed and nonempty.
Prefixes like `app{` and `app{}:` now fail at construction, including for groups
whose keys happened to share a slot. Prefer `app:` for per-entity distribution.
A fixed tag such as `{app}:` puts all keys on one slot. Changing the prefix changes
the physical keys, so move existing data before switching clients.

### Redis authentication during startup

**Symptom.** A password-only `createRedisClient()` connection or duplicate fails to become ready when Redis reports that its default user has no password. Waiting commands reject with `ConnectionError` instead of proceeding after the driver warning. Other authentication refusals also reject waiting commands with `ConnectionError`. Inspect `error.cause` for the redacted server refusal.

**Action.** Configure matching Redis ACL credentials. For an intentionally passwordless development server, remove the password from the URL and client options. The authentication gate covers `createRedisClient()` and its duplicates. Application-owned connections, including node connections derived from an application-built Redis Cluster, rely on their driver and Redis ACL configuration. See the [Redis outage guide](docs/redis-outages.md#authentication-during-startup).

### Degradation display text uses `messageKey`

**Symptom.** A policy with a static `bannerCopy` throws at construction. A
callback that returns it loses only that text and keeps its other fields and
the jitter. The bus reports the retired field once per failure streak.

**Action.** Replace `bannerCopy` with `messageKey` and optional
`messageParams`. The application turns the key into display text.

### Degradation policy affected streams and RPCs

**Symptom.** A degradation policy throws if a `mitigation` or `recovery` value
lists more than 256 entries in `streams` or `rpcs`, or an entry longer than
256 UTF-16 code units (the adapter's topic length limit). It also throws for
a value with a `__proto__`, `constructor` or `prototype` key at any depth, a
value that cannot be serialized (a cycle or a `BigInt`), and a value that
serializes to something other than an object, such as a `Date`. Static values
are checked when the policy is created. Callback results are checked when the
policy runs, and a refused result announces the event without an envelope.

**Action.** Limit each list to 256 entries of at most 256 UTF-16 code units,
and pass an object that serializes to a JSON object. Other fields still pass
through to clients unchanged. Redis bus receivers drop health events that fail the
same checks.

### PostgreSQL notify advisory gapTopics

**Symptom.** `createNotifyBridge(pg, { channel, multiListener: 'advisory', lockId })` throws `notify bridge: gapTopics is required when multiListener is 'advisory'` at construction.

**Action.** Pass `gapTopics` with the concrete application topics (or a sync/async function returning them) that the channel can affect across all workers, including topics served only by peers. Advisory followers do not listen, so without a catalog a handover has no observed topic history to notify. Pass `gapTopics: []` only if you intentionally opt out of handover gap notices.

### Redis leader and clock identifiers must be strings

**Symptom.** `leader: key must be a string`, `leader: instanceId must be a string`
or `cluster clock: leaderKey must be a string`, thrown at construction.

**Why.** Earlier versions coerced non-string identifiers to strings, hiding
configuration mistakes such as passing a numeric port or object.

**Action.** Pass strings for `createLeader` options `key` and `instanceId`, and
for the cluster clock's `leaderKey`. Convert intended numeric identifiers
explicitly with `String(...)` before construction.

### Redis session option validation

**Symptom.** `session: ttl and ttlMs are one option under two names and give
different lifetimes - set only one of them`, or a type/range error on `ttl`,
`ttlMs` or `maxEntries`, thrown from `createDistributedSession`.

**Why.** `createDistributedSession` now reads the adapter's `ttl` option in
milliseconds (a positive finite number, rounded up to whole milliseconds for
Redis) instead of silently ignoring it and using the 24-hour default. It also
validates `maxEntries` as a positive integer with an advisory because the
distributed store relies on Redis expiry rather than an in-process map cap.

**Action.** Pass `ttl` (or the legacy `ttlMs` alone); if both are supplied,
ensure they resolve to the same lifetime, and ensure any `maxEntries` passed
from shared configuration is a positive integer.

### Upgrade the adapter peer dependency

**Symptom.** `npm ERR! ERESOLVE unable to resolve dependency tree` (or a peer
warning under `--legacy-peer-deps`) naming `svelte-adapter-uws`, at install
time. With a newer adapter than this release knows, the server does not start:
`Platform activation failed for svelte-adapter-uws (worker): ... missing
function`. On an older adapter that slipped past the peer check, `import` of
`svelte-adapter-uws-extensions/admission` fails with
`ERR_PACKAGE_PATH_NOT_EXPORTED` for `svelte-adapter-uws/observability`.

**Why.** Several releases raised the floor. `0.6.0-next.87` implements the
observer-lane mode `{ requireGrant: true }` that the presence and cursor
snapshot lanes pass to `checkSubscribe`; an older adapter silently ignores
the option and re-opens the pure-grant roster exposure. `0.6.0-next.91` ships
`svelte-adapter-uws/observability`, and admission control reads the adapter's
pressure-reason table from that entry point. `0.6.0-next.95` supplies the
sequence authority contract for explicit `null` and `bigint` choices, keeping
local and relayed publications consistent.

**Action.** Upgrade the adapter and extensions together. Check the adapter
peer range in [package.json](package.json).

### PostgreSQL client options require a connection source

**Symptom.** TypeScript rejects `createPgClient({})` and interfaces that extend
`PgClientOptions`. The client needs a connection string or an existing pool
at runtime, and its options now express those alternatives as a union.

**Action.** Supply `connectionString`, `pool` or both. To add application fields,
replace `interface AppOptions extends PgClientOptions { label: string }` with
`type AppOptions = PgClientOptions & { label: string }`. Keep application
fields separate when passing the options to the factory.

### PostgreSQL custom table names are limited to 42 bytes

**Symptom.** A PostgreSQL store factory rejects a custom `table` name longer
than 42 ASCII bytes, before its first database operation.

**Why.** Generated index names add prefixes and suffixes; longer table names
can make PostgreSQL silently truncate distinct index names to the same value.
The existing ASCII identifier and reserved-namespace checks still apply.

**Action.** Keep default names, or choose a shorter custom name. For an existing
store, rehearse a coordinated database migration with all writers stopped;
account for its generated indexes, companion tables and migration-ledger identity,
then run the schema readiness check. Changing only the option points at another
table and does not move existing rows. Keep the previous mapping and backup for
rollback; never restart old writers against a separate stale table.

### `capabilityCookie` refuses a weak secret

**Symptom.** `capability-cookie: secret must be at least 16 characters` or
`... has too few distinct characters to be generated key material; it looks
like a placeholder`, thrown from `capabilityCookie(...)` at module load.

**Why.** The cookie's entire security property is that a client cannot forge the
signature. An observer holding both the message and the tag can brute-force a
short key offline at memory speed, and only non-emptiness was checked before -
so `'dev'` was accepted.

**Action.** Generate a real secret and put it in the environment:

```
node -e "console.log(require('crypto').randomBytes(32).toString('hex'))"
```

The same strength checks apply to `previousSecret`: accepting a forged old-key
cookie would bypass the new signing key. Rotate between strong keys in
[three steps](docs/extensions/upgrade-admission.md#secret-rotation); when replacing a weak key, omit it and require clients to
obtain a new cookie. Both keys need at least 16 characters, at least eight
distinct characters, and must not be recognized placeholders.

### `capabilityCookie` refuses a malformed `cookieName` / `path` / `sameSite`

**Symptom.** `capability-cookie: cookieName must be an RFC 6265 token`, or
`capability-cookie: path must start with "/" and contain only printable ASCII
except whitespace, ";", "," and '"'`, thrown at construction.

**Why.** All three are serialized verbatim into the `Set-Cookie` header. A name
like `my cookie` produced a header the browser silently dropped, so the
capability check degraded to permanently-absent with nothing logged anywhere. A
`path` carrying NUL or a non-ASCII byte is worse: the header layer throws
`invalid header value`, turning every issued cookie into a per-request 500.

**Action.** Use an RFC 6265 token for `cookieName` (letters, digits and
``!#$%&'*+-.^_`|~``), and percent-encode anything in `path` outside printable
ASCII. `sameSite` is now matched case-insensitively, so `'lax'` and `'none'`
keep working.

### Capability cookie name and browser requirements

**Symptom.** A client holding only the next.66 cookie (`sauws_cap`) fails
`verify(headers.cookie, { required: true })` on upgrade or reconnect until
a page response issues the new cookie. The verifier treats the old name as
missing, so an optional check still passes.

With `secure: true` and `path: '/'` (the defaults), `capabilityCookie` now
uses `__Host-svti-capability`. With `secure: false` or any other path it uses
`svti-capability`. An explicit `cookieName` still takes precedence.

**Action.** To keep existing cookies working during rollout, set
`cookieName: 'sauws_cap'` on both page issuers and upgrade hooks. This name
lacks the browser's host-prefix protection. To switch to the new defaults,
remove the override on both sides together and call `issue` or `refresh` on
page responses before requiring the new cookie.

Since next.66, these browser requirements are checked at construction.

- Set `ttlSeconds` to at least 1 so the cookie survives whole-second rounding.
- Use `secure: true` for `sameSite: 'None'` and for either cookie name prefix
  `__Secure-` or `__Host-`.
- Set `path: '/'` with `__Host-`.

### Every bus module refuses an invalid `maxEnvelopeBytes`

**Symptom.** `<module>: maxEnvelopeBytes must be a positive integer (bytes), got
<kind>`, thrown from `createConnectionRegistry` / `createGroup` /
`createCursor` / `createCrdtCluster` / `createPubSubBus` / `createShardedBus` /
`createSmoothCluster` / `createTopicBroadcast` / `createNotifyBridge`.

**Why.** `0`, `-1`, `NaN` and `'65536'` all fell through to the 1MB default, so
a deployment that believed it had set a 64KB bound ran with 1MB and nothing
reported the difference. `NaN` is the sharp one: it *is* a number, and every
`bytes > NaN` comparison is false, which disables the cap it configures.

**Action.** Pass an integer, or drop the option to take the default. If you are
reading the value from an environment variable, `Number(process.env.X)` yields
`NaN` for an unset one - use a fallback.

### Expiry options in seconds

Rename `ttl` to `ttlSeconds` and keep the same numeric value for each of the following factories.

- Redis `createPresence`, `createCursor` and `createConnectionRegistry`
- Redis and PostgreSQL `createReplay`, including Redis stream storage
- Redis and PostgreSQL `createIdempotencyStore`

For example, change `createReplay(redis, { ttl: 3600 })` to
`createReplay(redis, { ttlSeconds: 3600 })` for one hour of retention.
The old key throws at construction, including `ttl: undefined` and when you supply both names.
For a lazily created store this happens on the first request. If you roll
back to next.66, restore `ttl` too. That version ignores `ttlSeconds`,
which can leave replay data without a time limit.
Omitting the expiry keeps replay entries indefinitely. Existing stored data
needs no conversion.

Keep `createDistributedSession(redis, { ttl: 3600000 })` for a one-hour
session. That option continues to use milliseconds.

### Factory options refuse values they cannot honor

**Symptom.** The factory throws an error naming the option and what it accepts.
If it describes the input, the message reports its kind. For example, passing
`autoMigrate: 'false'` produces `postgres jobs: autoMigrate must be true or false
- got a string of 5 UTF-16 code units.` Timer errors name the delay limit,
and fractional Redis expiry errors name the required unit.
Separately, a `console.warn` starting
`[extensions] unknown <factory> option(s):` names keys the factory ignores.

**Why.** Each refused value used to be accepted and then did something other
than what it said: a string flag read as its opposite (`autoMigrate: 'false'`
still migrated), a string or zero lease fell back to the default, an interval
above 2147483647 ms made Node fire the timer every millisecond, and a
fractional Redis lifetime failed every write that set it. A `keyPrefix` that
is not a string was used as its string form by the lock, the session store,
the connection registry and the topic broadcast, so `keyPrefix: 5` wrote keys
under `5` and an object under `[object Object]`. The
[changelog](CHANGELOG.md) lists every option. `undefined` and `null` are
"not set", and a falsy `breaker` or `metrics` is still none. Options the
adapter's in-memory presence, cursor, groups and rate-limit plugins also read
accept exactly the values those plugins accept and refuse the others, so
swapping one for its Redis counterpart never meets a refusal only one side
makes. The refusals those plugins added in svelte-adapter-uws 0.6.0-next.97
carry their message inside ours, among them a presence `select` that is not a function,
presence `transient` and `clientUpdateFields` that are not arrays of strings,
cursor `viewport.enabled` and `backpressure.enabled` that are not booleans,
presence and cursor timers above 2147483647 ms, and a group `meta` that is not
a plain object. The one exception is presence
`heartbeat: 0`, which the in-memory plugin reads as "no heartbeat" and the Redis
presence refuses: its heartbeat also renews every local entry's Redis TTL, so
without it every present user would expire after `ttlSeconds` seconds. Keep a
positive `heartbeat` in milliseconds when moving to Redis.

**Action.** Pass the type the message names. Convert environment values
explicitly (`process.env.AUTO_MIGRATE !== 'false'`, `Number(process.env.TTL_MS)`),
round lifetimes to whole milliseconds, keep intervals at or below 2147483647 ms
(about 24.8 days), and disable the presence consistency auditor with `0`
rather than a negative number. For the warning, fix the spelling it suggests or
drop the key; it never stops startup. Removed webhook-control options
(`intervalMs` on `createRetryBudget` and `probeConcurrency` on
`createWebhookBreaker`) throw instead of warning (see below).

### A heartbeat must be shorter than the lifetime it renews

**Symptom.** A factory throws, for example, `redis presence: heartbeat (30000 ms)
must be shorter than ttlSeconds (20 s), otherwise entries expire between two
renewals`. This affects `heartbeat` with `ttlSeconds` on `createPresence` and
`createConnectionRegistry`, `heartbeat` with `presenceTtlMs` on
`createTopicBroadcast`, `publishInterval` with `staleAfter` on
`createPublishRateAggregator`, and `intervalMs` with `leaderTtlMs` on
`createClusterClock` with a `leader`. For the clock, the default `intervalMs`
of 30000 counts as well.

**Why.** Such a pair used to start, and then connected people disappeared from
the other servers for part of the time.

**Action.** Set only one of the two, and the other follows. For the clock, leave
`leaderTtlMs` out. If you need both, make the lifetime three times as long as
the heartbeat. An option given alone that contradicted the default of the other
no longer has gaps: `ttlSeconds: 20` now sends a heartbeat every 6.7 seconds,
and `heartbeat: 120000` keeps entries for 360 seconds. See
[a lifetime and its heartbeat](docs/factory-options.md#a-lifetime-and-its-heartbeat).

### `redis/ratelimit` no longer exports its in-process floor helpers

**Symptom.** `SyntaxError: The requested module
'svelte-adapter-uws-extensions/redis/ratelimit' does not provide an export
named 'createWindowFloor'` (or `createSlidingFloor`, `createGcraFloor`,
`createLocalFloorBucket`) when the importing module loads.

**Why.** These were implementation helpers of the rate limiter's storage-outage
floor. They were never declared in the type definitions or documented, and the
type gate now fails any runtime export its declaration omits.

**Action.** Configure the floor through the limiter instead:
`createRateLimit(client, { ..., localFloorOnStorageFailure: true })` (or
`{ points, interval }` for a tighter per-instance budget).

### Redis webhook controls refuse `intervalMs` and `probeConcurrency`

**Symptom.** `redis retry budget: intervalMs was removed. The budget refills
continuously, as the adapter's createRetryBudget does: pass refillPerSec:
capacity * 1000 / intervalMs for the same rate` from `createRetryBudget`, or
`redis webhook breaker: probeConcurrency was removed. The breaker admits one
half-open probe per reset window, as the adapter's createWebhookBreaker does`
from `createWebhookBreaker`, thrown at construction.

**Why.** The Redis controls take the options of the adapter's in-process
`createRetryBudget` and `createWebhookBreaker`, so one webhook configuration
runs on either. The adapter's budget is a continuously refilled token bucket
and its breaker admits exactly one probe, so neither option has a meaning
there. A delivery control is a safety limit: a configuration that names a
removed option is refused rather than run on a warning.

**Action.** Replace `intervalMs` with `refillPerSec: capacity * 1000 /
intervalMs`, so `{ capacity: 100, intervalMs: 10000 }` becomes
`{ capacity: 100, refillPerSec: 10 }`. The average rate stays; the shape
changes: the fixed window refilled all at once and let up to twice `capacity`
retries through around a window edge, while the bucket allows `capacity` in a
burst and `refillPerSec` per second after that. Drop `probeConcurrency`.

## 2. Needs an operational step

### Redis CRDT bus envelopes

**Symptom.** Workers using different wire formats cannot exchange updates.
Version 2 envelopes carry base64 payloads. Stored documents are unchanged.

**Action.** Pause edits, wait for pending writes to reach durable storage and
resolve any failed writes. Stop all workers sharing a Redis channel before
restarting them together on the same prerelease.

The `onUpdate`, `onSyncRequest` and `onSyncReply` handlers receive a
`Uint8Array`. Pass the view directly to your document library. A handler
that checks only `Array.isArray(sv)` can discard a valid state vector and
send the full document. Use `sv instanceof Uint8Array` to recognize it.

### Room keys when `platform.redis` becomes the wrapper

**Symptom.** After `platform.redis` changes from `client.redis` to the
`createRedisClient` wrapper with a `keyPrefix`, rooms live under the prefix.
An erasure covers the prefixed rooms and misses rows that were written before
the change. Realtime lets such rows expire an hour after their last update.

**Action.** Nothing changes while you keep the raw client on `platform.redis`.
The wrapper there needs a svelte-realtime release after `0.6.0-next.93`; that
version and earlier keep rooms in each worker's memory when they get the
wrapper. To switch, finish outstanding erasures, stop every worker, change
`platform.redis` and start all workers again. An erasure that removes a member
from an old `__live-room-owner:*` row restarts that row's hour, so repeat every
erasure with a store built on the raw client,
`createForgetStore({}, { redis: client.redis }).purgeUser(tenantId, userId)`,
until no unprefixed `__live-room-owner:*` or `__live-presence:*` keys remain.

### Redis dead-letter maintenance

**Symptom.** Capture or repair can fail with `NOPERM` under a restrictive Redis ACL.

**Action.** Deployments with narrow ACLs must permit the temporary string key `dlq:repair:{dlq}` and the page index sequence key `dlq:page-seq:{dlq}` under the configured prefix, and the `HSCAN`, `ZSCAN` and `UNLINK` commands on the dead-letter collection, with `ttlMs: 0` (the default) also `PERSIST`. Existing `dlq:*` grants cover the new keys. Logical backups can exclude the repair token. The next capture reconstructs incomplete tenant indexes in batches.

### Redis alarm clear permissions

**Symptom.** A restricted Redis account can fail to publish the staged alarm state during `clear()`.

**Action.** Grant `RENAME` from the staged authority hashes to the live reservation and commit hashes, and `PERSIST` on both live hashes. Redis 6.2 also uses `PERSIST` on staging to verify the command before publication.

### Connection registry session routing moves to `regsess:`

**Symptom.** During a rolling deploy, `requestSession(sessionId, ...)` reports
a session offline when an instance of the other version owns it.

**Why.** With `sessionIdentify`, the registry stored its session owner hash at
`sess:<sessionId>` under its own prefix (empty by default), the same key the
session store writes for a token under its default `sess:` prefix. When
`sessionIdentify` returned the session-store token, the two wrote one key with
different types. Routing hashes now live at `regsess:<sessionId>`.

**Action.** If your Redis ACL users list key patterns, add `~regsess:*` (under
the client `keyPrefix` and the registry's own `keyPrefix`) before upgrading;
without it every session routing write is refused. Nothing else is needed for
data: routing entries are rebuilt from live connections and the old
`sess:<sessionId>` hashes expire within the registry `ttlSeconds` (90 seconds by
default). Finish the rollout before relying on
`requestSession` across instances, or let clients reconnect once every
instance runs this version. A recovery verification of a backup taken before
the upgrade reports those old hashes as session keys of the wrong type; delete
them or verify a backup taken after the upgrade.

### Redis keys now use Cluster hash tags

**Symptom.** Presence, groups and cursors appear empty after upgrading; replay
cannot serve the previous history even though old Redis keys remain.

**Why.** Presence, groups, sorted-set replay, stream replay and cursor storage
now use hash-tagged keys so each entity's multi-key scripts run on one Cluster
slot. For example, `replay:seq:room` becomes `replay:seq:{room}` and
`replay:buf:room` becomes `replay:buf:{room}`, under the same configured
prefix. The package does not automatically discover or convert old namespaces.
Sorted-set and stream replay default to no TTL, so their old buffers never
expire on their own; neither do old group metadata and closed tombstones. An
[erasure](./docs/extensions/erasure.md#data-stored-by-05) of a user finds this
user's events in the old buffers, and `clearTopic(topic)` deletes the old buffer
of that topic. Everything else in them stays until you delete it. The
groups event channel moved with its keys, from `group:<name>:events` to
`group:{<name>}:events`, so 0.5 and 0.6 instances miss each other's group
events while both run.

**Action.** Stop all old writers and disconnect their clients before switching
namespaces. Snapshot the old data, prefixes and topic mapping. For ephemeral
presence, groups and cursors, deliberately rebuild membership from reconnected
clients. Preserve or deliberately recreate group metadata and closed-state
tombstones under application policy before reopening group traffic. For retained
replay, choose either a rehearsed data migration or an
explicit history reset with client rehydration. Migrate history together with
its sequence and any existing epoch/dedup authority; copying only buffer entries
can reuse sequence numbers or repeat a producer's publish. Resetting history
also requires invalidating saved client offsets; do not let a new sequence space
silently continue an old one.

Inventory the exact key families for both installed versions. A Cluster rename
across old/new slots is not a general migration strategy; use an operator-owned
copy/restore procedure that preserves values and expiration semantics, validate
it with writes paused, then switch the whole fleet. Keep old keys isolated until
rollback is no longer needed and delete them through an explicit retention plan.
No data conversion is needed on a fresh Redis namespace. The PostgreSQL rehearsal
below does not exercise this Redis transition.

### Smooth cluster ownership is epoch-numbered and uses new keys

**Symptom.** Clustered `live.smooth` entities stop moving on instances that are
not the topic owner, and the log shows `EXTENSIONS-ERR-SMOOTH-EPOCH-MISSING`; or,
while old and new instances run side by side, a topic is ticked twice and its
events repeat.

**Why.** `createSmoothCluster` implements the `svelte-realtime` `SmoothCluster`
contract with `ownershipVersion: 1`: leases carry an epoch, and every broadcast,
ack, sync reply and snapshot write is published only while the epoch it names
holds the lease. `svelte-realtime` before `0.6.0-next.92` calls the coordinator
without epochs, and those calls are refused. The lease moved from
`smooth:owner:<topic>` to `smooth:lease:{<topic>}` (with the epoch counter at
`smooth:epoch:{<topic>}`), and the snapshot from `smooth:snap:<topic>` to
`smooth:snap:{<topic>}`, so an old coordinator and a new one do not see each
other's leases.

**Action.** If the app uses `live.smooth` with `createSmoothCluster`, upgrade
`svelte-realtime` and this package together using the [supported peer
range](package.json). Stop every old instance before a new one takes traffic. With
`live.smooth({ snapshot: true })`, the first owner after the upgrade starts
entities from their declared initial state, because a snapshot under the old key
is not read. No data conversion is needed; the old `smooth:owner:*` and
`smooth:snap:*` keys expire on their own. With Redis ACLs, the user also needs
`+time`: the acquire script reads the server clock to number epochs, and a
refused acquire leaves every instance a non-owner, reported as
`EXTENSIONS-ERR-SMOOTH-LEASE-FAILED`.

### Smooth room and inbox channels

**Symptom.** A worker missing its room or inbox subscriptions can miss room broadcasts, acknowledgements or sync replies.

**Action.** For a fleet already using ownership version 1, upgrade the coordinator on every instance with `roomTopics` omitted. Room traffic continues on the legacy `smooth:events` channel. Each upgraded instance listens to its own `smooth:inbox:<id>`, the legacy channel, and the `smooth:room:*` pattern. Existing passive consumers still see all rooms. Give the Redis ACL account `SUBSCRIBE`, `PSUBSCRIBE`, and `PUBLISH` access to these app-prefixed channels before the rollout. Previously deployed owners and requesters continue to exchange acknowledgements and sync replies on the legacy channel.

After upgrading every participant in a room, configure `roomTopics: ['__smooth:arena']` on each instance that hosts that room. List the exact logical wire topics, including every topic a visitor of that instance can join. A base topic covers its cells. The list is fixed at construction. An unlisted topic is neither owned nor received on that instance, so visitors connected there get an empty world, and the instance reports [`EXTENSIONS-ERR-SMOOTH-ROOM-UNLISTED`](docs/errors.md#extensions-err-smooth-room-unlisted). Topics created at run time (per board, match or tenant) cannot be listed; leave `roomTopics` unset on every server whose visitors can join such worlds so the wildcard subscription receives every room. An empty list creates an inbox-only coordinator.

For Redis 7+ shard routing, first deploy `shardedRooms: 'receive'` and an explicit room list to **every** participant, including passive consumers, of each room the instance will publish to. Grant `SSUBSCRIBE` and `SPUBLISH` on the prefixed `smooth:shard:*` channels. Then switch publishers to `shardedRooms: 'publish'`. Room broadcasts and room-scoped recipient inboxes share the lease's Redis Cluster slot, so a single fenced call preserves base, cell and acknowledgement order. On rollback, return publishers to `'receive'` before removing shard subscriptions. Return room publishers to the default before reintroducing older ownership-version-1 coordinators.

### Redis ACLs must cover the 0.6 key families and channels

**Symptom.** `NOPERM` from joins, publishes, replay, idempotency, sessions or
rate limits for a Redis user whose key and channel patterns were written for 0.5.

**Why.** Hash-tagged keys change the per-entity key strings, and 0.6 adds key
families: `replay:vacant:{<topic>}`, `replay:epoch:{<topic>}`, `replay:used:{<topic>}`,
`replay:seed:{replay-topics}`, `replay:topics:{replay-topics}` and
`replay:dropped:{replay-topics}`;
`presence:pending:{<topic>}`, the private
identity generations and committed-identity fence that every join writes
(excluded from roster reads), and `presence:grace:{<topic>}:<userKey>`, the
colocated grace-lease witness written when `grace > 0`; the idempotency and session erasure indexes under
`<keyPrefix>byuser:` (`idem:byuser:v2...` and `sess:byuser:...` with the default
prefixes) when erasure is wired; `lock-fences:<key>` for fenced locks;
`v1:ratelimit-tenant:`, `v1:ratelimits-tenant:` and `v1:ratelimitg-tenant:` for
`budget: 'tenant'` rate limits; `v1:ratelimit-control:emergency` for the
emergency scale; and `aggregate-generation:{<namespace>}:counter` and
`aggregate-generation:{<namespace>}:marks` for aggregate reset generations.

Redis writers and backups need the vacant key family above. This key also stores the active numbering mode, any caller retention floor, and the number and epoch of a dropped topic.

**Action.** Grant the families your deployment uses. Key patterns sit under the
client `keyPrefix`; where a factory has its own `keyPrefix` option, its default
is shown and a custom value replaces it:

| Module | Key patterns |
|---|---|
| Replay (sorted set and stream) | `replay:*` (sequence, buffer, stream buffer, epoch, last use, producer cache, seed state, topic registry) |
| Presence | `presence:*` (roster, per-user connections, pending identity, grace witnesses) |
| Cursor, groups | `cursor:*`, `group:*` |
| CRDT, smooth cluster | `crdt:*`, `smooth:*` |
| Dead letters | `dlq:*` |
| Alarms | `alarm:{alarms}:*` |
| Idempotency, sessions | `idem:*`, `sess:*` (records and their `byuser:` erasure indexes) |
| Connection registry | `conns:*`, `regsess:*` (factory `keyPrefix` defaults to empty) |
| Locks, leader, task fences | `lock:*`, `lock-fences:*`, `leader`, `leader:*`, `fence:*` |
| Cluster clock, topic broadcast | `clock:leader-offset`, `{topic-broadcast}:instances` |
| Rate limits | `v2:ratelimit:*`, `v2:ratelimits:*`, `v2:ratelimitg:*` (per principal), `v1:ratelimit-tenant:*`, `v1:ratelimits-tenant:*`, `v1:ratelimitg-tenant:*` (`budget: 'tenant'`), `v1:ratelimitc:*` (composite), `v1:ratelimit-control:*`, `v1:ratelimit:*` for erasure of old buckets (otherwise just `v1:ratelimit:emergency` for the legacy factor), `v1:upgrade-bucket:*` |
| Webhook controls | `whbudget:*`, `whbreaker:*`, `whadmission:*` |
| Aggregate reset generations | `aggregate-generation:*` |

Channels need their own `&` patterns. The bus `channel` (`uws:pubsub`), the
sharded bus `channelPrefix` (`uws:sharded:*`) and the publish-rate aggregator's
`uws:pressure:rates` take no client prefix. Under the client prefix:
`presence:events:*`, `group:*` (each group's `group:{<name>}:events`),
`cursor:events`, `crdt:events`, `smooth:events`, `topic-broadcast:events`, and
the registry's `__registry-events` and `__push:*`. `keyspaceNotifications` also
needs `+psubscribe` and `&__keyevent@*__:del`. Back up `presence:pending` with
the other presence keys; [storage recovery](./docs/recovery.md#restore-scope)
gives each family's restore rule.

When using `createTopicBroadcast`, allow `EVALSHA`, `EVAL`, `TIME`, `PTTL` and
`PEXPIRE` alongside the sorted-set commands for `{topic-broadcast}:instances`.
Presence checks and expiry now run on the owning Redis server. If Redis
refuses discovery, the coordinator reuses the peer list known within
`presenceTtlMs` when a prior read or full-timeout wait covered `timeoutMs`;
otherwise it waits out one full `timeoutMs` after a successful publish so
answering peers are discovered and remembered for the next `presenceTtlMs`
window.

### Presence keyspace cleanup listens for `del` events

**Symptom.** With `keyspaceNotifications: true`, a topic whose last instance
died keeps its stale roster on subscribers, and `redis.presence.keyspace-events.off`
reports the server's flags where `CONFIG GET` is permitted.

**Why.** The per-topic roster hash is now removed with a `del`, so the cleanup
psubscribes `__keyevent@*__:del` on every master. 0.5 listened for `expired`
and asked for `notify-keyspace-events Ex`, which carries no generic `del` event.

**Action.** Run `CONFIG SET notify-keyspace-events Eg` on every master (or add
`E` and `g` to the flags it has) and set it in `redis.conf`. During a rolling
upgrade or rollback window, `Egx` serves both versions.

### Redis relay queues are bounded

**Symptom.** Under a publish burst, local subscribers receive a publication and
other instances do not. `<bus>_messages_local_only_total{reason="queue_full"}`
increments, and `redis.pubsub.relay-batch.burst` (or
`redis.sharded-pubsub.relay-batch.channel-burst`) is reported once per bus.

**Why.** Each pub/sub and sharded bus retains at most 8,192 relay envelopes or
8 MiB of encoded bytes, including submissions Redis has not settled, so a Redis
stall cannot grow process memory without bound. The limits are not configurable.

**Action.** Alert on the counter and the event, keep bursts within the relay's
throughput, and carry state that must reach every instance in a store with
recovery (replay, presence) rather than in a bare publication. See
[relay limits and metrics](./docs/relay-metrics.md#bounded-admission-and-draining).

### The presence consistency auditor can restart a process

**Symptom.** A production process exits with code 78 shortly after
`redis.presence.local-index-desync` assertion lines.

**Why.** Each Redis presence tracker audits its local member counts against its
local reverse index every 5 seconds by default. A desync that persists across
two consecutive audits of the same window is treated as unrecoverable
bookkeeping and ends the process after the current callback unwinds; a single
desync only logs and counts.

**Action.** Run under a supervisor that restarts the process, and alert on exit
code 78 and the assertion category. `consistencyAuditIntervalMs: 0` disables
the auditor.

### Mixed 0.5 and 0.6 fleets shed `clusterTopPublisher` classes

**Symptom.** While any 0.5 instance still reports to the publish-rate
aggregator, an admission class using `clusterTopPublisher` rejects every topic
that 0.5 instance's sample does not list, cold ones included.

**Why.** A 0.6 instance bounds a topic missing from a peer's sample by the
smaller of that peer's total `publishRate` and its slowest listed topic's rate.
A 0.5 peer sends no total, so the bound is unknown and the rule fails closed.

**Action.** Enable `clusterTopPublisher` only after the whole fleet runs 0.6,
or accept the shedding for the length of the rollout. A stopped 0.5 instance's
slice stops counting after `staleAfter`.

### Rate-limit no-key bucket encoding and admin validation

**Symptom.** Existing allowances or bans for callers whose custom `keyBy` returned `null` or `undefined` start fresh after upgrading; passing `undefined` as `key`, a non-number (including `null` or a string) as `duration`, a non-finite/non-positive/overflowing `duration`, an object/function/symbol as `key`, or extra positional arguments to `reset`, `ban`, `unban`, or `clear` rejects with a `TypeError`, `RangeError`, or `Error`. Redis checks the deadline against its own clock before storing a ban.

**Action.** [List active bans](#rate-limiters-keep-their-buckets-under-their-own-limits) before the rollout and reapply them to the new keys after upgrading. Check admin calls for invalid or missing arguments.

`createRateLimit` now keys the shared no-key bucket as `[tenantId, null]` and `createCompositeRateLimit` encodes it as a lone `\0` while prefixing NUL-leading string keys with `\0\0`, replacing the old `'\0no-key'` sentinel so no string key can collide with it. Reapply active bans after upgrading with `ban(null, duration, tenant?)` (or `ban(dimension, null, duration, tenant?)`) for keyless calls, or pass the corresponding string to ban a literal bucket. Pass `keyBy(ws) ?? null` when forwarding a `keyBy` result to `reset`, `ban`, or `unban`, and pass `undefined` explicitly as `duration` before `tenant` when requesting the default ban duration for a tenant-scoped call.

Composite rate limiters and single limiters using `budget: 'tenant'` now
encode lone UTF-16 surrogates separately from well-formed Unicode, which Redis
stored as the replacement character (U+FFFD). A single limiter keeps well-formed
tenant IDs unchanged and prefixes the JSON encoding of a malformed ID with a NUL
byte. Reapply active bans for the affected IDs after upgrading every worker.

### Rate-limit principal identities use version-2 tuples

**Symptom.** After the upgrade every principal starts with a full allowance and
earlier bans no longer apply. Redis refuses principal `consume()`, `peek()` and
the admin calls for a user whose ACL lacks the `v2:` patterns. While old and
new instances run together each meters its own budget, so a principal can be
admitted up to twice its allowance.

**Why.** Principal buckets are keyed by a JSON `[tenantId or null, key]` tuple
under `v2:ratelimit:`, `v2:ratelimits:` and `v2:ratelimitg:`. The `v1:` keys
joined tenant and key with NUL and sent them as raw UTF-8, so an unscoped key
containing NUL could share a tenant principal's bucket, and keys that differed
only in lone UTF-16 surrogates shared one. Old buckets cannot be translated,
because the tenant and key cannot be recovered from them. The tuple only
affects principal buckets; [the limits in the key](#rate-limiters-keep-their-buckets-under-their-own-limits)
affect every bucket.

**Action.** Grant `v2:ratelimit:*`, `v2:ratelimits:*` and `v2:ratelimitg:*`
under the client prefix, and keep `v1:ratelimit-control:*` plus the exact key
`v1:ratelimit:emergency`, which `emergency.set()`, `emergency.clear()`,
`emergency.get()` and every limiter's background factor read still touch.
Without that grant, `set()` and `clear()` reject after writing or deleting the
new key, `get()` rejects while no factor is set there, and limiters keep
applying the last factor they read once it expires or is cleared. Stop old
instances before starting new ones and reapply any bans you need before
admitting traffic. Old principal hashes under `v1:ratelimit:*`,
`v1:ratelimits:*` and `v1:ratelimitg:*` are never read and expire by their TTL;
delete the ones without a TTL by hand (an `unban()` of an expired bucket leaves
one), leaving the string at `v1:ratelimit:emergency`. For principal buckets,
`clear` and `reset` use the new layout. `purgeUser` also removes the old
`v1:ratelimit:<userId>` bucket. When restoring from a backup, restore the
`v2:` buckets with their original expiry and leave the `v1:` principal hashes
out.

### Rate limiters keep their buckets under their own limits

**Symptom.** Every allowance of `createRateLimit` and
`createCompositeRateLimit` starts full once after the upgrade and earlier bans
no longer apply, also with `budget: 'tenant'`, for composite dimensions, and
when you come from 0.6.0-next.66. A script or admin page that calls `ban`,
`unban`, `reset`, `clear` or `purgeUser` on a limiter built with other limits
than the app's no longer reaches the app's current buckets. While old and new instances
run together each group meters its own budget, so a caller can be admitted up to
twice the allowance, and a ban placed on one side does not hold on the other.
Do not run `clear()` on an old server during a rolling upgrade. Its broader
key pattern can also remove the new servers' buckets and bans.

**Why.** The key now holds `points/interval/blockDuration`, for example
`v2:ratelimit:5/900000/0:[null,"203.0.113.7"]`, and a composite dimension is
kept as `name:points/interval/blockDuration`. Two limiters with different limits
on one client used to count in one bucket, so the shorter window refilled the
longer one. An old bucket does not say which limiter it belonged to, so its
state is not carried over.

**Action.** List the bans that are running before you stop the old instances:

```js
// list-bans.mjs - print each banned bucket and its expiry in Unix milliseconds.
// On Redis Cluster, run it once for each master.
import Redis from 'ioredis';

const redis = new Redis(process.env.REDIS_URL);
const [seconds, micros] = await redis.time();
const now = Number(seconds) * 1000 + Math.floor(Number(micros) / 1000);
for await (const keys of redis.scanStream({ match: '*v[12]:ratelimit*', type: 'hash' })) {
	for (const key of keys) {
		const bannedUntil = Number(await redis.hget(key, 'bannedUntil'));
		if (bannedUntil > now) console.log(JSON.stringify({ key, bannedUntil }));
	}
}
await redis.quit();
```

Keep the output private. A scan can return a key more than once. Keep one
entry per key, then identify the original principal, tenant or composite
dimension from the bucket name. On the new version, subtract the current Redis
time in milliseconds from `bannedUntil`. Skip expired bans. Pass the remaining
milliseconds to `ban(principal, duration, tenant?)` on each matching limiter,
or `ban(dimension, principal, duration, tenant?)` for a composite limit.
For a tenant budget, call `ban(null, duration, tenant)`. Do not call `clear()`
or `purgeUser()` during the migration. They can remove the bans you just restored.

**Routine administration.** Register each limiter with your
[erasure store](./docs/extensions/erasure.md). When clearing limits or erasing a
user, call `clear()` or `purgeUser()` on each affected limiter. The ACL patterns
above still match. For a principal, `purgeUser` also
removes the bucket from 0.6.0-next.66 in the same tenant and refill mode.
Other old buckets expire by their TTL.

### Limits per address count IPv6 by network

**Symptom.** Visitors with IPv6 that share a /64, for example an office, share
one budget of a limiter with `keyBy: 'ip'` (the default) and one ban, and one
upgrade budget. `ban(address)`, `unban` and `reset` act on the whole network.

**Why.** One line or server holds 2^64 addresses, so a limit per IPv6 address
held nobody back. A global address now counts as its /64 and a 6to4 address as
its /48, as in the adapter's built-in limits. IPv4 is unchanged.

**Action.** Raise a limit that is too small for a whole office, or count by user
id. On a trusted network, `keyBy: (ws) => ws.getUserData().remoteAddress` counts
single addresses as before. If you pass explicit keys that are not addresses but
read like one (`feed::42`) to a limiter with `keyBy: 'ip'`, give it a `keyBy`
function. See [IPv6 visitors](./docs/extensions/ratelimit.md#ipv6-visitors).

### The rate-limit emergency factor moved to its own key

**Symptom.** A Redis ACL that permits only `v1:ratelimit:*` refuses
`emergency.set()` and `emergency.clear()`, and a backup that lists only the old
key misses the factor. During a rolling upgrade, instances still on the earlier
version ignore a factor set from an upgraded instance, and one they were already
applying drops back to `1` (the full budget) as soon as an upgraded instance
calls `emergency.set()` or `emergency.clear()`.

**Why.** The fleet-wide factor moved from `v1:ratelimit:emergency`, inside the
fixed-window bucket keyspace, to `v1:ratelimit-control:emergency`, so a bucket
named `emergency` and a limiter `clear()` can no longer reach it. Upgraded
instances read the new key first and fall back to a factor stored at the old
key while no new factor is set. Instances on the earlier version read only the
old key, and an upgraded `set()` or `clear()` deletes a factor stored there, so
mid-incident a factor set from an upgraded instance lifts the clamp on every
instance not yet upgraded.

**Action.** Permit `v1:ratelimit-control:*` under the client prefix in Redis ACL
key patterns and backup scope before upgrading. Finish the rollout before
changing the factor. If a factor has to change while both versions run, set it
from an upgraded instance first and then from an instance on the earlier
version, which writes the old key again. A `clear()` from an upgraded instance
removes the factor at both keys.

### Redis cursor erasure receipts

**Symptom.** Cursor snapshots and erasure can fail with `NOPERM` when the
Redis or Valkey role only allows the original room hash.

**Action.** Grant the cursor role access to `<keyPrefix>cursor:*`, including
`cursor:{<topic>}`, its `:erase` companion and its generation keys with a
random suffix. Permit `GET`, `SET`, `EXPIRE`, `EXISTS`, `RENAME`, `DEL`, `HMGET`,
`PTTL`, `PEXPIRE` and `TIME` alongside the existing hash, scripting and relay commands. Upgrade
all workers together. Keep the existing hashes and receipts in place.

New rooms with a nonempty first Cluster hash tag store the active generation in
a reserved field of the room hash. Cursor writers sample the owning primary's
clock and write positions to the generation's hash. Erasure moves the surviving
positions back into the room hash, then retires the generation. A delayed
write to that key cannot become visible in this room or in a later room with
the same name. The reader follows the current generation on every snapshot.

Redis keeps a retirement marker for two cursor TTLs. A refused write refreshes
the marker once the worker confirms the refusal. A write delayed beyond the
marker can recreate an orphan hash for one cursor TTL after the late write.
Readers and erasure scans never follow orphan keys. They expire on Redis.

An existing room hash keeps its positions and checks individual receipts.
This also applies after an erasure and when the key has no usable hash tag.
A receipt contains the tenant and user digest, an operation identifier,
the movement generation, a timestamp, an expiry and the removal state. It
contains no position or user projection. Cleanup honors the erasing worker's
expiry even when a different worker uses a shorter cursor TTL. The first
write reserves the room and reads primary time before sending positions. A
reservation that takes a second or longer can miss that update. The next
movement starts a new reservation.
The roster and `list()` omit receipts and generation metadata.

After a partial Redis failure, retry `purgeUser` for the same tenant and user.
The error's `removed` count identifies how many removals that call confirmed.
The retry also erases a newly observed position belonging to the same user.
Workers use the erased movement generation to keep a delayed notification
from withdrawing a later join for the same connection key.

### Replay buffers keep at most `maxTopics` topics

**Symptom.** After the upgrade, topics that have not been used recently lose
their replay history: `seq(topic)` reads 0, `since` returns nothing, and a
resuming client gets `rehydrate` (or `truncated` when it never received an
epoch) instead of a gap-fill. A store that already holds more topics than the
cap logs `EXTENSIONS-ERR-REDIS-REPLAY-TOPICS-OVER-CAP` or
`EXTENSIONS-ERR-POSTGRES-REPLAY-TOPICS-OVER-CAP` once per process.

**Why.** The Redis (sorted-set and stream) and Postgres replay buffers enforce
the core plugin's `maxTopics` option with its default, 100, its validation and
its eviction: creating a topic past the cap drops the least recently used
topic, deleting its events. Its number and epoch stay for 24 hours. Publishes,
`clearTopic` and reads (`seq`, `since`, `gap`, `replay`) count as use. The cap
is per store - every instance sharing a Redis key prefix or a Postgres table:
the core plugin refuses multi-worker runtimes, so it keeps exactly one buffer of
`maxTopics` topics, and the shared store is the one buffer here. Topics stored
before the upgrade count, ranked by their last use as far as it is known:
Postgres takes each topic's newest event's `created_at`; Redis stores no time
per entry. With `ttlSeconds > 0`, Redis ranks existing topics by the remaining
lifetime of their events. Otherwise it ranks them all as least recently used, evicted in
topic-name order; a publish or read after the upgrade stamps a topic and keeps
it. The Redis scan deletes leftover epoch and use keys of topics whose seq key
is gone instead of enrolling them. A deployment with more topics than the cap
therefore loses the buffers of all but the topics it keeps.

**Action.** Before upgrading, count the topics the deployment keeps replay
history for (Redis: `replay:seq:{*}` keys under the client prefix; Postgres:
rows in `svti_replay_seq`) and pass `maxTopics` at least that large, with room
for growth, to every `createReplay` call. Watch `replay_topic_evictions_total`:
a sustained rate means the cap is too small. A larger cap costs nothing per
publish; on Postgres, creating a topic and each cleanup pass read the rows of the
topics in use, which the cap bounds.

### Replay epochs are opaque random integers

**Stop replay writers of the previous release before writers of this release
start.** They number a topic's epochs 1, 2, ... instead of drawing them, so a
topic they recreate can repeat an epoch a client holds. On Postgres an earlier
writer that starts after version 3 is in the ledger refuses to run, but one
already running keeps writing; on Redis an earlier writer cannot be detected.

**Symptom.** Epoch values are no longer small consecutive numbers per topic;
they look random. A topic's epoch can read 0 again after `clear()`. Postgres readiness with `autoMigrate: false` fails with an incomplete
ledger until replay schema version 3 is applied.

**Why.** As in the adapter, a topic's epoch is an opaque random 32-bit integer
drawn from the runtime RNG when its seq space is created or recreated, compared
only for equality and carrying no time and no count; a draw equal to the epoch
still stored for the topic is replaced by the next value. Per-topic metadata can
then be deleted. A topic that `maxTopics` drops, or whose events expired after
`ttlSeconds`, keeps its number and epoch for 24 hours. `clear()` deletes every
epoch and the topic registry. A topic forgotten that way draws anew, so a client
holding the old epoch rehydrates. `clearTopic` sets a new epoch
which the topic's next publish continues under, on every backend. `gap()` from a
nonzero position on a topic with no seq space reports truncation. For the wire
reply, see [Replay publish validation and caller numbering](#replay-publish-validation-and-caller-numbering).
On Redis one instance scans the `replay:*` keys once per deployment
under a lease, resuming from its stored cursor after a failure, to enroll the
existing topics. Publishing never waits for the scan. Until it finishes the store
can hold more than `maxTopics` topics, and it evicts the surplus afterwards.
Postgres version 3 adds `last_used_at TIMESTAMPTZ NOT NULL DEFAULT now()` to
`svti_replay_seq`, seeded from each topic's newest event. `migrate()` now checks
the columns of a manually provisioned schema against every version's
definitions before it runs any DDL.

**Action.** With the default `autoMigrate: true` version 3 is applied on first
use. With `autoMigrate: false`, apply it (`postgresMigrations({ store: 'replay' })`)
before writers of this release start. The Redis user needs the `SCAN`, `TIME` and
`HDEL` commands, for example `+scan +time +hdel`, and the `replay:seed:{replay-topics}`,
`replay:topics:{replay-topics}`, `replay:dropped:{replay-topics}` and
`replay:used:{*}` keys where replay keys are
listed explicitly; with `SCAN` denied the existing topics are never enrolled.
Back up and restore a topic's epoch with its sequence and buffer.

### Replay publish validation and caller numbering

**Retention on upgrade.** Upgrade all PostgreSQL replay readers before
starting the new writers. Older readers can see rows awaiting a grouped
delete. Keep `size` identical across the deployment. Before widening the
window or reverting readers, stop writers and remove rows beyond the old
window to avoid making truncated events readable again. For the default
tables and previous size 1000, run the following with your previous size
and table names. Caller-numbered topics keep their own floor.

```sql
DELETE FROM svti_replay r USING svti_replay_seq s
WHERE r.topic = s.topic AND s.caller_floor IS NULL
  AND r.seq <= s.seq - 1000;
```

Redis replay needs `PTTL` and `PEXPIREAT` for shared topic deadlines.
When switching an expiring topic to unlimited retention, allow `PERSIST`
as well. The first new publish with `ttlSeconds: 0` removes the old deadline.
Idle expiry can now run up to 5% late, with a maximum of 250 ms extra.

**Symptom.** Redis and PostgreSQL `publish(platform, topic, event, data, options)`
reject with `TypeError` for a non-string topic or event, or when the fifth argument
is anything other than `undefined`, `null`, or a plain object with no own keys
other than `seq`. An absent or `undefined` sequence uses the store's counter.
An explicit sequence must be a positive safe integer or a bigint between 1 and
9007199254740991 inclusive. The first publish selects the generation's mode.
Mixing modes rejects with `REPLAY_SEQ_MODE`, and an explicit sequence at or
below the current sequence rejects with `REPLAY_SEQ_NOT_INCREASING`.

**Action.** Await `buffer.publish()` and inspect `result.outcome`. Replace
`publishOutcome()` calls with `publish()` and remove boolean checks on
the return value. Remove checks for the retired `features.publishOutcome`.
The object is truthy even when storage rejected a write.
`result.broadcasted` reports live delivery separately. An unknown commit
or a failed delivery after persistence needs reconciliation before retrying.

Move storage and delivery error handling out of the `catch` around
`replay.publish()`. A Redis or PostgreSQL outage, a missing replication
acknowledgement or a throwing transport now **resolves** with a
[publish outcome](docs/replay-publish-outcomes.md). A transport returning
`false` can still mean `committed` with `broadcasted: false`. Keep the
`catch` for invalid input and refused caller sequences.

With `localFanoutOnStorageFailure: true`, a confirmed rejection such as a
failed PostgreSQL checkout or a disconnected Redis client that never sent
the write still sends the event once with `{ seq: false }`, also to the other
instances when you publish on the bus-wrapped platform. Do not repeat a
fallback reported as `degraded`. A full replication writer, a lost write
reply or a missing replication acknowledgement never triggers this fallback.
Reconcile an `indeterminate` result before sending again.

Stream `publishIdempotent()` keeps its contract. PostgreSQL `publishBatch()`
keeps its boolean result and its rejection with `ReplayStorageError`. With
fallback enabled it used to deliver the batch even after a lost reply, so
clients could receive a stored batch twice. It now rejects in that case.
Check whether the events are stored before sending them again.

Remove extra publish options, and validate topic and event before
calling replay `publish()`. Check `buffer.features?.callerSeq === true`
on the installed buffer or wrapper before depending on explicit numbering. Keep numbering and authority stable
for each topic name across clears, expiry, eviction and restarts. See
[caller-numbered topics](docs/replay-topics.md#caller-numbered-topics).

Stop earlier writers before upgrading. PostgreSQL migration 4 stores expiring
vacant generations, migration 5 stores the caller floor and adds the
four-bigint `<table>_next_seq` function, and migration 6 indexes the topics in
use. With `autoMigrate: false`, apply them
before startup and grant the runtime role `EXECUTE` on that function.
A client carrying the old empty-topic epoch of 0 rehydrates once.

A vacant counter-numbered topic (never published, cleared or forgotten)
now sends a plain `end` for wire replay without an epoch, and reports truncation
when an explicit epoch matches a generation whose sequence counter is below the
requested offset. `gap()` still reports truncation for a nonzero position when
the store has no current sequence. Carry the epoch with a cursor and use
`read(topic, sinceSeq, epoch)` to verify that retained history can resume it.

Do not bind `replay.cachedEpoch` directly to `platform.topicEpoch`: a cold cache
returns `0`, which causes clients to reject live frames carrying the topic's real
generation and miss their first reconnect gap. Attach `platform.replay = replay`
when activating a Redis bus (initial `subscribed` acknowledgements omit `epoch`
without reading the store, and `resumeHook()` confirms the generation on
reconnect), or set `platform.topicEpoch = () => undefined` without a bus.
Attach it on workers that only receive as well. `platform.topicEpoch(topic)`
then answers `undefined` outside a resume; read a number with
`replay.cachedEpoch(topic)` or `bus.wrap(platform).topicEpoch(topic)`, which
answer `0` for a topic the worker has not observed, as in `0.6.0-next.66`.

### Ordered alarm generations

Alarm stores now require `nextGeneration(topic)`, generation-aware
`set(topic, at, meta, generation)` and `delete(topic, generation)`, plus
`get(topic)`. Stop old topic-only writers before deploying the matching realtime
runtime. PostgreSQL migration version 3 retains allocator and commit watermarks
in the companion `_generations` table and assigns generation `1` to legacy rows.
Redis retains authority in three hashes alongside schedule and metadata keys.
Restore authority together with alarms and the PostgreSQL migration ledger,
including counters for deleted or pending topics. See [the generation contract
and rollout guide](docs/alarm-generations.md).

### Redis alarm bucket floors

**Symptom.** An older allocator can reuse a generation after compaction because it does not consult the floor hash.

**Action.** Stop Redis alarm writers before upgrading to the bucket-floor allocator. Back up the durable `{alarms}:floors` hash with the existing alarm keys. Grant the runtime access to this hash and the three temporary clear keys. After the upgrade, call `compactHistory()` to reclaim settled legacy authority. The [durable alarm guide](docs/alarm-generations.md) lists the required Redis commands and restore steps.

### PostgreSQL alarm counts and generation floors

**Symptom.** Startup can fail on missing counter or watermark tables. Older writers do not consult the new generation floors.

**Action.** Stop older alarm writers before applying alarm migrations 5 and 6. Migration 5 adds tenant-scoped execution counters. Migration 6 folds idle generation records into 256 durable watermarks. Back up the schedules, executions, counters, generation authority and watermarks together. Grant runtime DELETE on the authority, SELECT/INSERT/UPDATE on `<table>_floors` and SELECT/INSERT/UPDATE/DELETE on `<table>_counts`. See [durable alarm generations](docs/alarm-generations.md).

### PostgreSQL sampler tables for jobs, tasks and dead letters

**Symptom.** Store readiness fails on missing sampler tables or privileges, even when metrics are disabled.

**Action.** Apply the store migrations before deploying with `autoMigrate: false`. Grant the runtime role SELECT, INSERT, UPDATE and DELETE on each `<table>_sampler` companion. A metrics-enabled store takes an expiring lease in that table, including through PgBouncer transaction pooling.

### PostgreSQL job payload and retry limits

**What changed.** Producers reject JSON payloads larger than 256 KiB in UTF-8 by
default. Jobs migration 4 adds `max_attempts`. New jobs store a limit of 10
claims by default. Existing rows keep the PostgreSQL integer ceiling.

**Symptom.** Oversized enqueues reject with a `RangeError`. After the last
claim fails or expires, the row stays in PostgreSQL for inspection. Workers
skip it, and `pending()` and the queue depth gauge exclude it.

**Action.** Set `maxPayloadBytes` and `maxAttempts` on each producer's
`createJobQueue()` before enqueuing jobs that need larger limits. Include the
first claim in the attempt count. If your worker archives a failed job after
more than ten attempts, raise the producer limit to cover that claim or
archive earlier. Changing the producer does not change existing rows.

### Jobs and tasks tables gain trace columns; tasks gain erasure identity

Only for tables created or migrated outside the package, with
`autoMigrate: false`. With the default `autoMigrate: true` the columns are
added on first use.

**Symptom.** `column "traceparent" does not exist` from `jobs.claim`, task
`list`, and the task runner's dispatch and recovery sweeps, which report it as
`postgres.tasks.sweep.failed` once per failure streak; from `jobs.enqueue`
and task `run` / `enqueue` too whenever the call carries a trace context.

**Why.** Jobs and tasks persist the W3C trace context of the call that
created them, in two nullable columns. Tasks also persist `user_id` for erasure;
without it, task inserts fail even when no trace context is supplied.

**Action.** Run `migrate(client, { store: 'jobs' })` and
`migrate(client, { store: 'tasks' })` with the deployment role before disabling
automatic migration. Pass `table` for custom names. This applies the complete
versioned schema, including constraints and indexes; see
[schema transitions and readiness](docs/postgres-support.md#schema-transitions-and-readiness).
The historical nullable-column additions are:

```sql
ALTER TABLE svti_jobs  ADD COLUMN IF NOT EXISTS traceparent TEXT;
ALTER TABLE svti_jobs  ADD COLUMN IF NOT EXISTS tracestate  TEXT;
ALTER TABLE svti_tasks ADD COLUMN IF NOT EXISTS traceparent TEXT;
ALTER TABLE svti_tasks ADD COLUMN IF NOT EXISTS tracestate  TEXT;
ALTER TABLE svti_tasks ADD COLUMN IF NOT EXISTS user_id     TEXT;
CREATE INDEX IF NOT EXISTS idx_svti_tasks_user ON svti_tasks (user_id);
```

These nullable additions preserve existing rows and can be applied repeatedly.
Old column-only readers continue to work; this is not a whole-fleet compatibility
guarantee. Existing task rows have null `user_id`. With `forgetUserId` an erasure
reads their input and finds the user's rows. With `forgetIdentity` it rejects
while such rows exist, because they name no tenant.

### Tasks schema version 4: identity stamp and per-tenant dispatch

Only for tables migrated outside the package, with `autoMigrate: false`. With
the default `autoMigrate: true` version 4 is applied on first use.

**Symptom.** `column "identity_version" does not exist` from task `run` and
`enqueue`, and `postgres.tasks.sweep.failed` from the dispatch sweep, on every
call.

**Why.** Every task insert writes the identity stamp (`identity_version`,
`tenant_id`), and the dispatch claim reads the new
`idx_svti_tasks_pending_scope` index to serve tenants fairly instead of in one
global creation-order queue.

**Action.** Run `migrate(client, { store: 'tasks' })` before deploying. Version 4
adds two nullable columns, a check that an unstamped row has no tenant,
`idx_svti_tasks_identity` and `idx_svti_tasks_pending_scope`, and drops
`idx_svti_tasks_pending_created`. Existing rows stay unstamped. Stop runners of
the earlier release first: their task purge deletes by raw user id, including
rows stamped for other tenants. To use `forgetIdentity`, follow the
[tenant-qualified erasure rollout](docs/tenant-erasure-identity.md#rollout).

### Tasks schema version 5: enqueue receipts

Only for tables migrated outside the package, with `autoMigrate: false`. With
the default `autoMigrate: true` version 5 is applied on first use.

**Symptom.** `relation "svti_tasks_receipts" does not exist` from task
`purgeUser`, `postgres.tasks.sweep.failed` from the cleanup sweep, and a
rejected `ready()`.

**Why.** `enqueueOnce()` stores its receipts in `<table>_receipts`, the cleanup
sweep deletes expired receipts, and erasure deletes a user's receipts with
their task rows.

**Action.** Run `migrate(client, { store: 'tasks' })` before deploying, and
grant runtime roles SELECT, INSERT, UPDATE and DELETE on `svti_tasks_receipts`.
Existing task rows get no receipts. Earlier releases neither read nor erase
receipts, so stop them before relying on `enqueueOnce()` erasure, and keep the
table through a rollback ([durable enqueue receipts](docs/durable-enqueue-receipts.md#migration)).

### PostgreSQL task enqueue capacity

**Symptom.** Task readiness can fail on a missing pending counter or trigger. After the upgrade, `enqueue()` and `enqueueOnce()` can reject new submissions with `TASK_ENQUEUE_CAPACITY`.

Tasks migration 6 adds `<table>_pending`, the pending-age index and statement triggers.

**Action.** Apply `migrate(client, { store: 'tasks', table })` with the deployment role before starting runners configured with `autoMigrate: false`. Grant the runtime role SELECT, INSERT, UPDATE and DELETE on the companion. Back up and restore it together with the task and receipt tables, triggers and migration ledger. The migration briefly blocks task writes while it counts existing pending rows. It charges their UTF-8 PostgreSQL JSON representation, including any JSONB formatting spaces. New writes charge the exact submitted JSON bytes.

Task migration 7 keeps quota accounting atomic when dispatchers claim different pending rows concurrently. A claim releases its quota for other workers at commit. A rollback restores the task and its quota together. Run `migrate(client, { store: 'tasks' })` with the deployment role before starting runners configured with `autoMigrate: false`. Restore the deferred trigger on the pending counter table alongside the task-table triggers.

Task migration 10 installs the function `<table>_admit`. `enqueue()` and `enqueueOnce()` call it to check the limits and insert in one round trip, so with `autoMigrate: false` they fail with `function svti_tasks_admit(...) does not exist` until the migration ran. The runtime role needs EXECUTE on the function. PostgreSQL grants that to PUBLIC unless you changed the default privileges, and `runner.ready()` checks it. Producers of 0.6.0-next.66 that are already running keep working after the migration, and both versions count towards the same limits.

The same migration builds three indexes for `tasks.list()` without blocking writes, and then runs `ANALYZE`. Plan time and disk space for them on a large table, about 11 MB per 200,000 rows.

Use the same limits on each producer for a table. Stop old producers before relying on finite admission. Old producers contribute to the counters but do not consult them. A populated queue above its new limit keeps its rows and can accept work after sufficient pending work leaves. `maxPending` defaults to 100000 and `maxPendingBytes` to 268435456. `maxPendingPerTenant` and `maxPendingPerUser` default to unlimited. Supply a positive safe integer for a finite limit, or `Infinity` to opt out. As with other task options, `null` and `undefined` select the default. Set `forgetIdentity` from authenticated application context for tenant and user quotas. Unstamped submissions share a single tenant quota. A user quota requires a stamped user.

Handle `TaskEnqueueCapacityError` where the application calls `enqueue()` or `enqueueOnce()`. Its `code` is `TASK_ENQUEUE_CAPACITY` and `limit` names the first exhausted bound. A rejected item has no receipt, task ID or state-change event. A matching live receipt is still recoverable when the queue is full. `pendingStats()` reads cluster-wide pending depth, charged input bytes and oldest pending age. `tasks_enqueue_capacity_rejections_total{limit}` counts refusals per process. The background owner reports charged bytes through `tasks_pending_input_bytes` alongside queue depth and age. Existing `postgres_cleanup_runs_total`, `postgres_cleanup_rows_total` and `postgres_cleanup_duration_seconds` report cleanup progress with `store="tasks"`.

### Job queue acknowledgements take claim handles

**Symptom.** `postgres jobs: complete() takes the claim handles claim()
returned ({ id, claimToken }), not bare ids`, and the same for `fail()` and
`extend()`. With `autoMigrate: false` and an unmigrated table, a rejected
`ready()` and `column "claim_token" does not exist` from `claim()`.

**Why.** `complete`, `fail` and `extend` acted on a job id alone. A worker
whose visibility timeout ran out while it was still working could complete,
release or extend the job after another worker had claimed it. Every claim now
writes a new `claimToken` on the row and the three methods act only while it
still matches.

**Action.**

- Pass the claimed job, or `{ id: job.id, claimToken: job.claimToken }`, where
  the worker passed `job.id`; for bulk calls, an array of them. Each method
  resolves the number of rows it changed instead of `undefined`. `0` means the
  job was completed, released or claimed again since this claim; when `extend`
  resolves `0`, stop work that depends on holding the job.
- Stop every worker of an earlier release before jobs schema version 3 applies.
  It acknowledges by id, so it can still complete or extend a claim a new worker
  holds. The version 3 check refuses its `fail()`, and its `claim()` with
  error 23514 whenever the batch includes an unclaimed or released row; a
  claim of an expired row succeeds but keeps the token of the previous
  claim, so that claim's holder can still acknowledge it. Producers can keep
  enqueuing meanwhile. If 0.5 workers report 23514 after a rollback, run the
  [statements for the way back](#postgresql-back-to-05). With `autoMigrate: false`, run
  `migrate(client, { store: 'jobs' })` with the deployment role first.
- Rows claimed when version 3 applies keep their deadline and get a token no
  worker holds, so they are claimed again once the deadline passes.
- The token fences queue rows only. A handler can still run more than once, so
  keep deduplicating external side effects by the stable job id, never by the
  token, which changes on every claim.

### Other PostgreSQL stores and readiness

Replay adds a user identity and sequence epoch; idempotency adds erasure identity
and owner tokens. Alarms and dead letters add PostgreSQL stores. Review the
[per-store migration matrix](./docs/postgres-support.md#schema-transitions-and-readiness)
and deployment migrations before disabling automatic migration. Every store's
`ready()` with `autoMigrate: false` verifies its schema and runtime privileges
read-only; a present migration ledger also requires SELECT access and known
versions/checksums. Await this gate before serving traffic.

### Erasing what 0.5 stored

**Action.** Give replay stores and task runners `forgetUserId` before you rely on
`live.forget` or `purgeUser`. It must not throw for an event or a task without a
user: write `({ data }) => data?.userId`, or erasures reject with
`ERASURE_INCOMPLETE`. An erasure then also finds the user in rows that 0.5
stored. Two things it cannot find, and it does not report them: sessions nobody
has used since the upgrade (gone after 24 hours by default) and stored results of
idempotent calls (48 hours). Repeat an erasure from the first two days after they
have expired. See [data stored by 0.5](./docs/extensions/erasure.md#data-stored-by-05).

## 3. Fails on a call that used to succeed

### Client topics behind an upgrade hook

**Symptom.** After the adapter update, clients of an app that exports
`upgrade` receive `subscribe-denied` with the reason `FORBIDDEN`, and presence
and cursor rosters stay empty. The hook returned by `sessions.withHooks()`
counts as well.

**Why.** Adapters after 0.6.0-next.99 require a server grant for each topic
when the app exports `upgrade` and no subscribe hook of its own. Exporting
`presence.hooks`, `cursors.hooks` or the `bus.hooks` of the sharded bus
unchanged does not decide.

**Action.** Check the topic in a `subscribe` hook of your own, grant it with
`platform.subscribe(ws, topic)`, or declare every topic public. See
[the three ways with an example](docs/operations/authorization.md#client-subscriptions-behind-an-upgrade-hook).
If your `subscribe` hook follows the earlier usage examples of presence or
groups, every client can join every topic, so add a check of the topic there too.
If `runRedisSim` or `runPgSim` runs such a handler with public topics, pass
`authorizeWireSubscribe: false`.

### Lower replay numbers after the events are gone

**Symptom.** `publish()` with your own `{ seq }` rejects with
`REPLAY_SEQ_NOT_INCREASING`, or without one with `REPLAY_SEQ_MODE`, on a topic
whose events `ttlSeconds` or `maxTopics` removed within the last 24 hours. In
`0.6.0-next.66` such a topic started over and took any number.

**Why.** The number of a topic now outlives its events by 24 hours, so clients
that missed nothing need not reload.

**Action.** Keep the numbers rising across restarts. An app that counts from 1
again with each run calls `clearTopic(topic)` before its first event, or uses a
new topic name. See [caller-numbered topics](docs/replay-topics.md#caller-numbered-topics).

### Cursor moves from users who only watch

**Symptom.** A user who may read a room, but for whom the app never called
`cursors.attach()`, can move a cursor there. The frame used to be ignored.

**Why.** A client that asks for the cursors of a room it may read is now
subscribed to them, as with the in-memory cursor plugin of the adapter, and
that subscription also accepts moves. Before, only `attach` created one, so
calling it for editors only worked as a write permission.

**Action.** If all your readers may show a cursor, nothing is to do. Otherwise
drop the `cursor` frames of the others in your `message` hook:

```js
// src/hooks.ws.js
import { cursors } from '#lib/server/cursors.js';
import { mayMoveOn } from '#lib/server/boards.js';

export function message(ws, { msg, platform }) {
  // `msg` is missing on frames the adapter did not parse. Passing those on
  // would let a reader through who only changes the order of the fields.
  if (!msg || (msg.type === 'cursor' && !mayMoveOn(ws.getUserData(), msg.topic))) return;
  return cursors.hooks.message(ws, { msg, platform });
}

export const { close } = cursors.hooks;
```

See [viewers who do not join](docs/extensions/cursor.md#viewers-who-do-not-join),
also for taking access away from a connected user.

### Direct `purgeUser` tenant validation

**Symptom.** Direct `purgeUser(tenantId, userId)` calls on Redis presence,
Redis cursor, Redis replay (sorted-set and stream), and PostgreSQL replay now
reject with `TypeError` when `tenantId` is `''`, `undefined`, a non-string,
longer than 64 characters, or contains characters outside `[a-zA-Z0-9_.:-]`
(such as `/`).

**Why.** Those stores previously checked `if (tenantId)` on the unvalidated
argument, so a missing or empty tenant erased the untenanted scope instead of
failing, a number was coerced to a string tenant, and a tenant containing `/`
matched another tenant's topic namespace. They now enforce the same tenant
identifier rule as `createForgetStore` and both dead-letter stores.

**Idempotency stores.** On Redis and PostgreSQL they refuse only `undefined` and
`''`. The tenant is an exact part of the stored key there, so a number still
matches its text and `'a/b'` cannot reach tenant `a`. PostgreSQL now stores a
result acquired with tenant `''` in the untenanted scope, as Redis does, and
`purgeUser(null, userId)` also removes older rows with an empty tenant.

**Action.** Pass `null` explicitly for the untenanted scope instead of `''` or
`undefined`, and pass validated tenant strings (`1-64` characters of
`[a-zA-Z0-9_.:-]`, so values such as `acme.com` and `acme:eu` continue to
work). Callers going through `createForgetStore` or `live.forget` already
validated `tenantId` and need no change.

### Shared dead-letter records

**Symptom.** A direct `add()` on a Redis or PostgreSQL dead-letter store throws
`Shared dead letters require forgetUserId and forgetTenantId` for an `@s/`
topic. Until `0.6.0-next.66` the record was stored as if it had no tenant.

**Action.** Configure [both extractors](docs/extensions/dead-letter.md#shared-outbound-webhooks).
For events that belong to no user, return `null` from `forgetUserId`. Webhooks
registered through Realtime are not affected, it refuses shared ones without
the extractors.

### Database error codes

Redis and PostgreSQL operations report terminal connection failures as `CONNECTION_FAILED` and deadlines as `OPERATION_TIMEOUT`. If you matched a driver's error name, message or SQLSTATE for these failures, branch on the wrapper's `code` and inspect `error.cause` for the redacted driver failure. A PostgreSQL statement timeout moves SQLSTATE `57014` to the cause. An explicit cancellation keeps `57014` on the original error. Caller-provided abort signals still reject with the caller's reason.

Missing connection settings and invalid connection URLs no longer produce `CONNECTION_FAILED`. Correct the configuration before starting the service. When an operation loses its reply, check the outcome before retrying a write.

### Outbound URLs with embedded credentials

**Symptom.** The `safe-url` entry now rejects embedded user information in
strict and allowlist modes, including an empty `@`. An unknown mode returns
`invalid-mode`. Some previously accepted hosts and address ranges are blocked.

**Action.** Remove credentials from the URL. Supply authentication separately
only for the intended destination. Check the [blocked ranges](docs/extensions/safe-url.md)
and [pin resolved addresses](docs/extensions/safe-url.md#resolved-destinations-the-check-names-the-address-you-connect-to)
on each request and redirect.

### WebSocket arguments

TypeScript now checks socket arguments against the adapter's `WebSocket<T>`. Pass the socket from the hook, as in `presence.join(ws, topic, platform)`. Passing `ws.getUserData()` or the platform in place of the socket is a type error, and reading or assigning custom fields directly on `ws` inside hooks requires typing the socket or storing per-connection data on `ws.getUserData()`. For tests, use `mockWs(userData)` from `svelte-adapter-uws-extensions/testing` in place of a partial socket.

### `withHooks()` refuses an upgrade that names nobody

**Symptom.** WebSocket connections get `401`, and the log shows
`EXTENSIONS-ERR-SESSION-UPGRADE-ANSWER`.

**Why.** `null`, `undefined`, `0`, `NaN` and `''` are what a lookup that found
nobody answers. `withHooks()` of the Redis session store used to let such a
visitor connect as anonymous. The adapters refuse these answers as well.

**Action.** End your own `upgrade` with an object: `return {}` to accept without
data of your own, `return user ?? {}` when guests are welcome. This also applies
to hooks that follow the earlier upgrade bucket, capability cookie and clock
examples, which returned nothing to accept.

### Presence selection must return an object

**Symptom.** `presence.join()` throws `TypeError` when `select` returns
`null`, `undefined`, a string or another non-object value.

**Why.** The selected value becomes public roster data; a scalar entry cannot
be read back as the expected roster record.

**Action.** Return a non-null object with explicitly allowed public fields,
including the configured identity key, and ensure it is JSON-serializable. Use
an empty object when no selected fields are needed. The default selector already
satisfies the contract; no change is needed unless a custom selector returns an
invalid value. Deploy the corrected selector before the package upgrade.

`select` also has to return the field named by `key`. Without it every tab counts
as a person of its own; 0.5 took the key from the user data and sent it to every
peer all the same. Add it, for example
`select: (user) => ({ id: user.id, name: user.name })`. Outside production the
first join without it logs a warning.

### Presence and cursor inputs have finite default bounds

**Symptom.** Oversized presence updates or excess joins are ignored, diffs arrive
in small batches, or cursor updates disappear before publication.

**Why.** Presence defaults to `maxFieldsBytes: 8192` per update,
`maxTotalFieldsBytes: 65536` per user's accumulated fields,
`maxTopicsPerConnection: 100` and `topicThrottle: 16` milliseconds. Cursor
`maxDataBytes` defaults to `8192` UTF-8 JSON bytes. Unserializable, oversized
or excessively nested cursor update data is dropped before staging. An invalid
`maxDataBytes` throws at construction; it must be a positive integer.

**Action.** Measure real payloads and topic fan-out before rollout, trim public
fields, and split application state from cursor movement. Set explicit positive
integer presence budgets or cursor `maxDataBytes` only after sizing them for
your workload; raising the byte bound does not remove depth or serialization
checks. Presence `topicThrottle: 0` requests a next-timer-turn flush rather
than synchronous delivery. Valid smaller inputs need no change. Retain explicit
configuration across rollback; already dropped updates cannot be recovered by
changing versions, so refresh state from its application authority.

### Oversized batched publications throw before delivery

**Symptom.** A wrapped Redis pub/sub or sharded bus `publishBatched()` call
throws `RangeError` when its encoded relay envelope exceeds
`maxEnvelopeBytes`, before the batch is delivered locally.

The same call throws the serializer's `TypeError` before local delivery when an
entry's `data` cannot be encoded as JSON (a `bigint`, a cycle); 0.5 delivered
the batch locally first and then threw.

**Why.** Admitting only part of a batch would let local and remote recipients
observe different publications.

**Action.** Bound batches by encoded bytes, including envelope overhead, split
large batches where application ordering permits, and handle rejection at the
publisher (`code` is `RELAY_ENVELOPE_TOO_LARGE`). A `RangeError` with `code`
`RELAY_QUEUE_FULL` is thrown, again before local delivery, when
the bus's relay queue cannot admit the call because earlier relays still
occupy it; that refusal is transient, so retry or shed the call once the queue
drains (`*_batch_rejected_total{reason="queue_full"}` counts it). On the sharded
bus a call whose shard envelopes together exceed `max(8 MiB, maxEnvelopeBytes)`,
or that needs more than 8,192 shard envelopes, is always refused; split it. Ordinary non-batched oversize relay handling is a separate contract;
do not rely on it to accept a batched call. Small batches need no change.
Keep the same application limits during rollback to avoid restoring divergent
local/remote behavior.

### `clusterTopPublisher` sheds topics missing from the sampled lists

**Symptom.** `shouldAccept(class, platform, { topic })` on a class with a
`clusterTopPublisher` rule returns `false` for a topic that no instance lists
among its top publishers, where it used to return `true`; admission rejections
rise in `admission_rejected_total{reason="CLUSTER_TOP_PUBLISHER"}`.

**Why.** Each instance reports only its fastest topics. An omitted topic used
to count as zero, so traffic spread over more topics than the sample holds was
never shed. The built-in aggregator now charges an omitted topic, per instance,
the smaller of that instance's sampled `publishRate` and its slowest listed
topic's rate. A peer without a valid `publishRate` (an older release) gives no
finite bound, so topics it omits are rejected until it is upgraded.

**Action.** Upgrade every instance that shares the aggregator channel before
relying on the rule, or expect the rule to shed omitted topics during the
rollout. If cold topics are rejected afterwards, the listed topics are close to
the threshold themselves: raise the threshold or spread that load. A custom
aggregator keeps supplying its own `rateOf(topic)`.

### Conflicting metric registration fails immediately

**Symptom.** Creating an instrument with an existing metric name throws an
`already registered with different ...` error during module setup.

**Why.** One name in a registry must retain its type, labels, help text, limits
and histogram buckets. Reusing an incompatible instrument previously concealed
the mismatch until observation or produced misleading series.

**Action.** Centralize each metric definition and make repeated registrations
identical, or give different instruments distinct names. Review custom
histogram defaults alongside the [duration migration](#duration-metric-migration)
and the metric-label defaults below. Matching re-registration remains supported.
Keep the reconciled definitions on rollback; a version change does not reconcile
historical series or make conflicting definitions equivalent.

### Task heartbeat intervals must fit the lease

`heartbeatInterval` must be an integer from `0` up to, but not including,
`fenceTtl * 1000`; negative, fractional, non-finite and lease-length intervals
now throw at construction. Zero retains the default interval. Replace invalid
values with a positive integer below the lease lifetime and leave time for
backend latency.

A missed renewal confidence deadline aborts the handler and abandons the current
attempt without permanently failing its durable row or spending handler retries.
Recovery can reclaim it after the database lease expires. Handlers must stop on
the abort signal and keep effects idempotent; a late local success is discarded.
An existing successor still supplies the canonical outcome. See [task renewal
confidence](./docs/task-workers.md#fence-renewal-confidence).

### Redis idempotency identities must not contain NUL

**Symptom.** `redis idempotency: tenant id must not contain a NUL byte (it is
the index-key delimiter)` or the same for the user id, from a call that carries
an erasure identity.

**Why.** The erasure index joins tenant and user with NUL, so `('a\0b', 'c')`
and `('a', 'b\0c')` would share one index and one identity's purge would delete
another's results. A numeric tenant is coerced to a string on every path.

**Action.** Keep NUL out of tenant and user ids. Result keys are unchanged:
the primary key is still the factory `keyPrefix` plus your key, so 0.6 reads
committed and pending entries written by 0.5 and no drain is needed for the key
itself. The erasure index and committed-envelope format are covered in the next
two sections.

### Redis idempotency retains pending ownership through erasure

User-indexed acquisitions now register ownership before exposing a handler lease.
`purgeUser` revokes pending claims as well as committed results; late commits
reject with `IDEMPOTENCY_LEASE_LOST`. Index and erasure failures reject for retry.
Primary keys retain their locations, but committed envelopes and ownership
indexes have a new format. Stop old writers and drain handlers before deploying;
legacy JSON reads remain supported, while mixed writers and rollback need an
operator-led reconciliation plan. See [ownership, failure and upgrade rules](./docs/idempotency-erasure.md).

### Redis idempotency reserves its erasure-index namespace

Redis `acquire()` and `purge()` now reject caller keys beginning with the exact
prefix `byuser:`. Normal cache/index layouts remain unchanged. Stop callers using
that reserved prefix before upgrading, and drain pending work before changing
application keys: a renamed key can repeat an effect. Previously overwritten or
deleted reverse indices require paused-writer inspection and reconciliation;
the upgrade never automatically deletes retained data or repairs historical
erasure mappings. See [key rules and existing data](./docs/idempotency-keys.md).

### Redis sessions reserve their erasure-index namespace

All token operations reject tokens beginning with the exact prefix `byuser:`
before Redis access. Lifecycle cookie loads apply `onLoadError` to these invalid
tokens; the default rejects the upgrade. Server-minted tokens are unaffected.
Stop issuing reserved tokens before upgrading. A legacy reverse index containing
a reserved token now makes `purgeUser` reject before deleting any sessions. With
writers paused, reconcile those tokens and affected index hashes against trusted
application records; the upgrade does not reconstruct missing ownership mappings
or automatically delete colliding data. See [session token rules](./docs/session-tokens.md).

### Redis sessions reserve the `identity:` token prefix

All token operations also reject tokens beginning with `identity:`, with or
without an erasure extractor; that namespace holds the tenant-qualified erasure
index. Server-minted tokens are unaffected. Stop issuing such tokens before
upgrading.

### Redis sessions switching to `forgetIdentity`

**Symptom.** Session `purgeUser` rejects with `code: 'ERASURE_INCOMPLETE'` and
`legacyResidue: true` while sessions without a tenant may still exist: for
`ttlMs` after the first qualified purge found sessions written before the
switch, and for up to `1.5 * ttlMs` after the last coverage renewal of any
store without `forgetIdentity`, even when that store no longer holds a session.

**Why.** Sessions written without `forgetIdentity` carry no tenant and, without
`forgetUserId`, no index, so the purge cannot show that none of them belongs to
the user until every one of them has either been adopted or expired. Two keys
under the session prefix record when that can be the case.

`sess:identity:v1:legacy` holds the result of one scan for sessions written
before the switch, made by the first qualified purge. The scan reads one SCAN
page of 100 keys at a time and, per page, one pipelined 15-byte `GETRANGE` per
key, which identifies a qualified session; only other values are read in full.
A legacy session is recognised by its value: JSON that is neither a qualified
session nor one of these keys, so a store on a nested prefix (`sess:admin:`) is
not mistaken for one, though its own legacy sessions count. The scan stops at
the first legacy session, runs for at most 5 seconds, and records `residue`
when it runs out of time or, on a Redis Cluster, when slot ownership changed or
a slot was migrating while it ran; `residue` keeps purges incomplete for
`ttlMs`. While it runs the key says `scanning` under a 15-second lease, and a
scan that fails gives it back. A scan that finds nothing records `clean`.

`sess:identity:v1:legacy-active` covers sessions written later by a store
without `forgetIdentity`. Such a store keeps the key alive with
`SET <key> <value> NX PX <1.5 * ttlMs>` and `PEXPIRE <key> <1.5 * ttlMs> GT`,
sent together in one round trip and needing no scripting permission, so a
renewal only ever moves the expiry forward, whatever the renewing store's
`ttlMs`. A server older than Redis 7 rejects `GT`; after SET NX finds
existing coverage, the store extends it with a keyed script that reads the
remaining TTL first, so it preserves longer lifetimes too. A runtime role
without scripting permission, whose script Redis refuses with `NOPERM`, renews
with WATCH, PTTL and MULTI/EXEC on a short-lived dedicated connection pinned to
the key's master instead, and then needs WATCH, PTTL, MULTI and EXEC as well as
the ordinary session commands. Each such attempt adds up to three command
round trips after connecting; contention retries at most eight times, and each
connect or command has a one-second timeout. A slot move or connection loss
fails the renewal without replaying a transaction on an unwatched connection.
Before a write or TTL slide (`set`, `create`, the close-time persist, `touch`,
a refreshing `get` or load) it waits for that SET when less than
`1.25 * ttlMs` of the coverage it knows of is left, so a write delayed by up to
`ttlMs / 4` still lands inside the coverage, and it sends the SET in the
background, without waiting, when less than `1.375 * ttlMs` is left. One renewal
is in flight at a time, shared by concurrent calls; a background SET that
fails is not repeated in the background for a second (`ttlMs / 4` when
shorter). A legacy write or slide also sends one `EXISTS` of the key, not
awaited, at most one at a time and at most once per second (`ttlMs / 16` when
shorter) per instance. Together that costs each store instance one renewal per
`ttlMs / 8`, awaited only when the background ones did not keep up (at start
and after an outage), and at most one EXISTS per second, whatever its session
traffic; every other operation is a plain command as before. A qualified purge
reports `legacyResidue` while the key exists. The key appears in every
deployment that uses the Redis session store, with or without
`forgetIdentity`, and `clear()` keeps it.

When the awaited renewal fails, the session write or slide is not sent and
rejects with that Redis error, so no legacy session lands before its coverage
is in place; the next call tries again. This is the one new way a store
without `forgetIdentity` can fail: a write or slide that is due for a renewal
(an instance's first, then any after the background SETs failed for
`ttlMs / 8`) while the coverage key's node refuses writes (down, read-only
during a failover, out of memory under `noeviction`). On a Redis Cluster that
node is the one master owning the key's slot, which may differ from the
session's own. While the key cannot be read, qualified purges fail and report
the erasure incomplete. A refreshing `get` or lifecycle load returns the
session without extending it. An admitted renewal that fails
reports a single failure even when both commands fail. Repeated failures
can open the shared breaker (five in a row at the default threshold) even
while the sessions' own masters are healthy. A refused renewal still runs
without reporting an outcome.

Keep both keys under a memory policy that does not evict them: `noeviction`,
or `volatile-ttl`, which evicts the soonest-expiring keys first, and the
coverage key outlives every session it covers. Reads do not refresh a key's
access time, so an LRU or LFU policy evicts the coverage key early. Once the
key is lost (evicted, flushed, or dropped by a failover that lost the last
renewal), purges miss every live legacy session until an instance without
`forgetIdentity` writes or slides a session again and its next `EXISTS`, at
most a second (`ttlMs / 16`) after the previous one, notices the loss and
renews the key. An instance that stays idle keeps the gap open
until its sessions expire. Eviction is the only way to lose the key in normal
operation, which the memory policy above rules out; after a flush or a
failover that lost writes, delete `sess:identity:v1:legacy` as well so the
next purge scans again. A session write still in flight from a request when a
purge runs can likewise land after it, as with any store: stop the writes for
a user before erasing them.

To end the window early once no instance without `forgetIdentity` runs and
the remaining legacy sessions are gone or adopted, delete
`sess:identity:v1:legacy-active` and `sess:identity:v1:legacy`; the next
qualified purge scans again.

**Action.** Stop instances of the earlier release first, and keep `ttlMs` at
least as long as before the switch. Active sessions are adopted on their next
`touch`, refreshing `get` or lifecycle load: the extractor reads their data,
they are indexed and rewritten in the qualified layout with a fresh TTL, and
their users stay signed in. With `refreshOnGet: false` and no `touch` calls a
legacy session is not adopted and expires within its TTL. A legacy session
whose data the extractor rejects is never extended. Retry erasures that report
`legacyResidue` after the window.

### `createForgetStore` requires an explicit tenant

**Symptom.** `forget-store: tenant id is required - pass null for the
untenanted scope` from `purgeUser(undefined, userId)`.

**Why.** An omitted tenant was read as the untenanted scope, so a qualified
store erased only the `null`-tenant identity and reported success.
svelte-realtime's `live.forget` already passes `null` or a tenant id.

**Action.** Pass `null` for the untenanted scope in direct calls.

### Presence join and cursor attach reject when the socket closes mid-call

`presence.join()` and `cursor.attach()` reject with `WsClosedError`
(`err.code === 'WS_CLOSED'`) when the connection closes before the call commits;
releases before 0.5.5 returned without an error. State is rolled
back before the rejection. Await both calls and handle that code, usually by
ignoring it: a call left unawaited in an `open` or `subscribe` hook turns a client
hanging up mid-join into an unhandled rejection, which ends a Node process in the
default mode.

### Redis sessions index before writing

With `forgetUserId`, `set`, `create` and `touch` reject with
`code: 'ERASURE_INDEX_INCOMPLETE'` when the extractor throws, returns anything
other than a string, `null` or `undefined`, or the index write fails, and then
store or extend nothing. Nothing was written, so retrying is safe; `err.cause`
holds the underlying error. Return a numeric user id as a string and keep `null`
for anonymous data, for example `(d) => d?.userId == null ? null : String(d.userId)`.
The extractor receives the session data as stored, after a JSON round trip (no
class methods or prototype getters, dates as strings), when a session is written
as well as when it is purged.

`get` and lifecycle loads never reject because of the index. `purgeUser` reads
only the user's index: a session the index does not list, such as one written by
an earlier release whose index write failed or while `forgetUserId` was unset,
gains an index field on its next `set`, `touch`, sliding `get` or lifecycle
load, and otherwise expires within `ttlMs`. The store cannot list tokens; if the
application keeps a record of issued tokens, touch each live one once after all
writers run this release to make it addressable sooner (`touch` also extends that
session by `ttlMs`). Index fields expire one minute after their record.

### Redis locks reserve the `lock-fences:` namespace

`withLock()` rejects a key when the factory `keyPrefix` followed by the key begins
with `lock-fences:`, the namespace under the client prefix that holds the durable
fence counters. The check applies even to calls without fencing. The
default factory prefix `lock:` never reaches it; only a factory `keyPrefix` such as
`''` or `lock-` combined with a matching key does. Deploy the renamed keys on the
current release before upgrading.

### Redis clients bound waits and disconnected buffering

Owned clients default to 5-second command, connection and socket timeouts,
one retry per request, and at most 4096 offline queued commands per connection.
Once the main connection first becomes ready, offline queuing is disabled unless
explicitly enabled in driver options; subscriber duplicates keep bounded buffering. Review long-running commands and outage behavior before rollout; see
[Redis outage behavior](./docs/redis-outages.md) for overrides and ambiguous
write outcomes. A timeout after a write was sent does not prove it was rejected.

A server still starts while Redis is away: `await bus.activate(platform)` in
`init` waits as in 0.5, and says so in the log. See [starting while Redis is
away](./docs/redis-outages.md#starting-while-redis-is-away). Other Redis calls you
await in `init` reject. Make them after the bus is active.

**Check your `open` and `message` hooks.** In 0.5 a call made while Redis was
away waited until it came back. Now it throws at once, and an error the hook does
not catch closes the connection of that client with 1011. This includes the
`await limiter.consume(ws)` of the 0.5 README. Set
`localFloorOnStorageFailure: true` on the limiter, so that each process counts on
its own while Redis is away, or catch the error and drop the message. Catch the
errors of other Redis calls in these hooks.

### Worker admission and fence confidence are bounded

Worker pools reserve jobs and input bytes before durable claims. Saturated foreground worker
calls reject before inserting a task; enqueue work that should wait durably.
Queued workers expire after 30 seconds. Handlers must honor their abort signal:
a lost-fence handler cannot commit a returned success even if it ignores abort.
Review heartbeat intervals against backend latency and lease lifetime; see
[worker admission and fence renewal](./docs/task-workers.md) for exact limits.

### PostgreSQL notification startup is awaited

Await bridge activation in application initialization. It [waits for a PostgreSQL
that is not there yet](./docs/extensions/notify.md#starting-while-postgresql-is-away)
and rejects when PostgreSQL refuses the connection. An owned PostgreSQL client
now stops its bridges and standalone sessions before closing its pool; await
shutdown too. LISTEN and advisory ownership need a dedicated session-compatible
connection, not transaction pooling. Budget these sessions separately from the
query pool; see [PostgreSQL support](./docs/postgres-support.md).

### Owned PostgreSQL pools bound admission and waits

**Symptom.** A burst beyond 100 unsettled wrapper queries/checkouts rejects
with `ConnectionError.code === 'PG_CAPACITY_EXCEEDED'`. A checkout wait can
expire after 10 seconds, and a query read or server statement after 30 seconds.

**Why.** Driver pool size limits connections, but its queue and wait duration
were unlimited by default. Owned pools now bound both admission and native
connection/query/statement waits.

**Action.** Size `maxInFlight` for deliberate fan-out and override
`options.connectionTimeoutMillis`, `options.query_timeout` and
`options.statement_timeout` for long-running operations. Each accepts `0`
to opt out. Timeout overrides must be integer milliseconds from `0` through
`2147483647`; strings such as `"30000"` now throw instead of being coerced.
Supplied pools retain their settings and default to unbounded
wrapper admission; configure the original pool and opt into `maxInFlight`
explicitly. See [pool operation bounds](./docs/postgres-support.md#pool-operation-bounds)
for cancellation, capacity accounting, metrics and direct-pool bypasses.

Replay publishes are not refused at this limit. They [wait](./docs/replay-topics.md#waits)
as in 0.5, up to 100,000 of them or 256 MiB for each store (`maxPending`,
`maxPendingBytes`). A `publish()` past that resolves with `storage-rejected`
and stores nothing, where 0.5 had no limit.

PgBouncer rejects the default `statement_timeout` startup parameter unless its
configuration accounts for it, in both session and transaction modes. Configure
a finite backend-role deadline and use `options: { statement_timeout: 0 }` to
omit the startup parameter, then verify the inherited deadline through the
proxy before admitting traffic. See the tested [PgBouncer configuration](./docs/postgres-support.md#pgbouncer-startup-parameters).
Local `PG_CAPACITY_EXCEEDED` rejections do not change store breaker health.

### Scope arguments that cannot be scoped are refused

**Symptom.** `redis ratelimit: clear tenant id must not contain glob
metacharacters (* ? [ ] \)`, the same from `compositeRateLimit.clear`, `redis
presence: purgeUser user id must not contain NUL or glob metacharacters`, or
`forget-store: tenant id must be ...`.

**Why.** Each of these interpolates its argument into a `SCAN MATCH` glob.
`clear('*')` and `clear('')` wiped **every** tenant's buckets through a
nominally tenant-scoped call.

**Action.** Call `clear()` with no argument for the deliberate global sweep.
`createForgetStore` and direct `purgeUser` calls on Redis presence, Redis
cursor, Redis/PostgreSQL replay, and dead-letter stores accept `null` or 1 to
64 characters from `[a-zA-Z0-9_.:-]`. For svelte-realtime tenant resolution,
use only letters, digits, `_` and `-`. If a direct caller passed
`purgeUser('', userId)` or `purgeUser(undefined, userId)` for the untenanted
scope, change it to `purgeUser(null, userId)`. An empty or invalid tenant id
now throws a `TypeError`. See
[Direct `purgeUser` tenant validation](#direct-purgeuser-tenant-validation).

### Postgres boundary inputs are bounded

**Symptom.** `postgres tasks: input is N bytes, past the 262144-byte payload
cap`, `postgres replay: data exceeds maxDataBytes`, `postgres jobs: batchSize
must be at most 1000`, `postgres jobs: at most 1000 claims per call, got N` from
`complete`, `fail` or `extend`, or a job id rejected as not a digit string.

**Why.** Finishing calls now take at most 1000 claims, one statement's worth, and
`jobs.claim` is held to the same size: a larger claim could only expire and be
redelivered - re-running each job's side effects every cycle.

**Action.** The task cap is now configurable: pass `maxPayloadBytes` to
`createTaskRunner`. Read the [task size limits](docs/extensions/tasks.md#options)
before raising it. An oversized
**result** is terminal and not retried, and by then your handler has already run
and its side effects have landed. A task that returns a report or an export sits
under the 256KB default on an ordinary run and passes it on a large one, so
either raise the bound to cover the largest result the task can produce, or
return a reference (an object-store key, a row id) and keep the bytes out of the
row. The minimum is 80 bytes, enough to retain a valid terminal error shape.
`bigserial` ids beyond 2^53 - which pg returns as strings - are accepted.
Split `complete` / `fail` / `extend` calls into chunks of at most 1000 ids.

### Redis replay refuses payloads over 256 KiB

**Symptom.** `replay.publish()` (and the stream backend's `publishIdempotent()`)
rejects with `ReplaySerializationError` wrapping `redis replay: data exceeds
maxDataBytes (262144 bytes)` (or `redis stream replay: ...`), where 0.5 stored
the entry.

**Why.** One bound on every replay backend keeps a single entry from growing
Redis memory and the read-back cost of every resume. The check runs before
storage is touched, so `localFanoutOnStorageFailure` does not apply to it and
nothing is published.

**Action.** Keep replayed payloads small (store a reference to large content),
or set `maxDataBytes` on `createReplay` to the largest entry you intend to keep.

### Registry and groups throw on an oversized outbound envelope

**Symptom.** `registry: outbound "send" envelope exceeds maxEnvelopeBytes` or
`groups: "<event>" envelope exceeds maxEnvelopeBytes`, from a call that
previously resolved.

**Why.** Publishing past the bound resolved as though delivered while every peer
dropped the frame on receipt - a silent split-brain only the sender could
detect.

`registry.sendTo()` refuses the same way for a cross-instance match, after it has
already delivered to the matching connections on the calling instance; a
retry with a smaller payload delivers to those local users a second time.

**Action.** `await` these calls, or attach a `.catch`. An unhandled rejection
terminates the worker under Node's default, and the registry's own examples were
previously written unawaited. **Presence is deliberately the exception**: it
warns and drops rather than throwing, because its envelopes originate on the
connection-lifecycle path where a throw surfaces as a failed connection. That
does mean an oversized presence envelope is reported only in the log.

### `cursor.attach()` throws on a refused topic

**Symptom.** `SubscribeDeniedError` with `err.code === 'SUBSCRIBE_DENIED'`.

**Why.** It previously subscribed the socket and only then discovered the
denial, leaving a refused client subscribed to the room's cursor channel and
able to write to it.

**Action.** Catch `err.code === 'SUBSCRIBE_DENIED'` in the join-room RPC that
calls `attach`.

### `cursor.attach()` runs your `subscribe` hook

**Symptom.** A `subscribe` hook that calls `cursor.attach()`, next to
`presence.join()`, runs twice for one subscribe frame.

**Why.** `attach()` asks the adapter whether the connection may have the topic,
and the adapter runs your `subscribe` hook to answer. A hook that calls
`attach()` for the topic it is deciding is entered a second time by that
check. The call inside that second run returns at once, and the first call
grants the cursor channel when the hook has answered.

**Action.** Keep what the hook does safe to run twice, or call `attach` from
the join-room RPC instead of the hook.

### `devAssert` throws outside production

**Symptom.** `Error: extensions devAssert: <message>` from a `devAssert` call
imported from `svelte-adapter-uws-extensions/assert`, in development or a test
run, right after the `severity=error` line it already printed.

**Why.** The adapter's `devAssert` throws in every mode but production, so
the same check behaved differently depending on which package it was imported
from.

**Action.** Fix the violated condition, or catch the error where a violation is
expected; `err.context` carries the context passed to the call, with internal
keys stripped. Production (`NODE_ENV=production`) is unaffected: `devAssert`
stays a no-op there.

### Notification startup and dedicated session shutdown

**Symptom.** Awaited advisory-mode notification activation now rejects a real
connection or LISTEN failure; a healthy follower still resolves. Owned
PostgreSQL factory shutdown also closes its standalone clients and notification
bridges and destroys its task runners, so none of them survive the pool that
created them.

**Action.** Await notification activation in the adapter's init hook and handle
startup failure before serving traffic. Keep standalone sessions under the
owning factory's lifetime. With an external pool, explicitly await bridge
deactivation, the wrapper's `end()` and standalone client closure before closing
that pool; `end()` leaves it open and only waits, up to five seconds, for claims
that destroyed task runners return. Use direct or session-pooled PostgreSQL connections for
LISTEN/advisory locks. See [session budgets and shutdown](docs/postgres-support.md#notification-sessions-and-shutdown).

### Idempotent replay retries are confirmed under `replicated`

**Symptom.** With `durability: 'replicated'`, a `publishIdempotent` retry
that the dedup cache answers throws `ReplicationTimeoutError` while the
replicas lag, where it resolved `{ seq, isDuplicate: true }` before.

**Why.** The retry was reported as published without any replication check,
so a producer retrying after a `ReplicationTimeoutError` was told it succeeded
although no replica held the entry. The retry now writes the topic's seq
counter back unchanged and confirms that write with `WAIT`, which confirms the
stored entry too.

**Action.** Treat `ReplicationTimeoutError` from a retry like the first one:
retry again later or fail the request. Nothing is published twice; the entry
and its seq stay as stored. The retry runs `INCRBY` (by 0) on the seq key, so a
Redis ACL user restricted by command needs `+incrby`. On a Cluster it also needs
`+asking` when a write goes to an importing primary during a slot move. Each
replicated store opens its own Redis connection (one per primary on a Cluster).
Count these against `maxclients`.

### Direct replay requires confirmed membership

Grant the room before calling `replay()` from server code. A client may send a replay request immediately after subscribing. The Redis sorted-set, Redis stream and PostgreSQL stores wait for the pending subscribe and require the grant to survive the authorization hook. This applies with every wire-subscribe setting. A refused request receives `denied` on `__replay:{topic}`. Use `resumeHook()` for adapter-managed recovery on subscribe.

### Composite rate limits refuse a `keyBy` result that names no caller

**Symptom.** `consume()` and `peek()` of a `createCompositeRateLimit` reject
with `redis composite ratelimit: dimension '<name>' keyBy must return a string
(or a number) - got an object.` when that dimension's `keyBy` returns an
object, an array, a function or a symbol. Callers for whom a `keyBy` returns
`undefined` or `null` start once with a full allowance, and an earlier ban on
them no longer applies.

**Why.** Plain objects used the bucket `[object Object]`. Arrays and objects
with a custom string representation used that representation as their key, and
`undefined` and `null` were metered together with the callers keyed by the
strings `'undefined'` and `'null'`. A result is now keyed as `createRateLimit`
keys it: a number by its string form, and `undefined` and `null` in one no-key
bucket per dimension, apart from those two strings. The buckets they used
before are not read again and expire on their own.

**Action.** Return one string per caller from every dimension's `keyBy`,
joining the parts yourself (`${tenant}:${user}`). If an array or custom object
previously provided a distinct key, return its intended string explicitly.
`reset`, `ban` and `unban`
called with the key `'undefined'` or `'null'` address the callers whose
`keyBy` returns that string, so stop using them for callers without a key.

### The Redis webhook breaker has `reset()` instead of `destroy()`

**Symptom.** `TypeError: <name>.destroy is not a function` where code calls
`destroy()` on a breaker from `createWebhookBreaker`.

**Why.** `destroy()` existed only on the Redis breaker and emptied the
instance's view of the circuits. The breaker has the adapter's `reset(key?)`
instead.

**Action.** Remove the call: the breaker holds no timer or connection, so
nothing needs releasing at shutdown. To return endpoints to healthy, await
`breaker.reset(key)` for one or `breaker.reset()` for all. Unlike `destroy()`,
it also deletes the shared failure counts every instance adds to; another
instance keeps its own view of an open circuit until its probe succeeds or it
is reset there.

## 4. Silent behaviour changes to audit

### Topics can carry the `__realtime.gap` notice

**Symptom.** After Redis or the database connection was away for a moment, a page
that handles every event of a topic, for example a chat list fed by `on('chat')`,
shows an extra empty entry.

**Why.** The Redis buses and the NOTIFY bridge tell pages that they may have
missed something. That [notice](./docs/redis-outages.md#gap-notices-after-lost-pubsub-delivery)
is an event named `__realtime.gap` on your own topics. In advisory mode the
NOTIFY bridge also sends one each time a server becomes the leader, so with
every deploy. Streams of svelte-realtime load their state again by themselves
and never show it. `on(topic, event)`, `crud()` and `count()` are not affected.

**Action.** Where the code reads every event of a topic, look at `sourceGap`:
skip the event, or load the data again.

```js
import { on } from 'svelte-adapter-uws/client';

on('chat').subscribe((event) => {
  if (!event) return;
  if (event.sourceGap) return reloadMessages();
  addMessage(event.data);
});
```

### Pages that only watch a room stay empty

**Symptom.** A page shows who is in a room, or where people point, without
being in that room: an overview, a spectator view, a cursor layer. After the
upgrade from 0.5 it lists nobody. The page gets no error.

**Why.** Redis presence and cursors now ask the adapter before they answer a
`presence-snapshot` or `cursor-snapshot` request, and 0.5 answered everybody.
The connection has to hold the room's topic itself if `src/hooks.ws.js` exports
a `subscribe` hook of your own (a wrapper around a plugin hook counts), or an
`upgrade` hook without `websocket.authorizeWireSubscribe: false`.

**Action.** Choose who may watch:

| Watching | What to do |
| --- | --- |
| People who may join the room | Read the topic on the page too, with `on(topic)`, if your `subscribe` hook allows it. Without a `subscribe` hook, call `platform.subscribe(ws, topic)` on the server, for example in `open`. If your `subscribe` hook calls `presence.hooks.subscribe`, the watcher appears in the list. If a subscribe hook waits for Redis or a database, the page must not ask for the topic itself before that call is done. |
| Watchers who stay out of the list | Call `trackedSubscribe(ws, topic)` from `svelte-adapter-uws/subscriptions` once you have checked them, for example in `open`. They also receive the events of the topic. |
| Everybody. This makes every topic of the app public. | Export the `subscribe` hook of the plugin unchanged, or mark a hook of yours that refuses nobody with `markSideEffectHooks(hooks, ['subscribe'], { observerCheck: true })` from `svelte-adapter-uws/subscriptions`. A marked hook passes its whole `ctx` on to the plugin hook and does nothing else if `ctx.authorizationOnly` is set. Set [`authorizeWireSubscribe: false`](docs/operations/authorization.md#client-subscriptions-behind-an-upgrade-hook) as well if you export `upgrade`. |

`ws.subscribe(topic)` and `ws.subscribe('__cursor:' + topic)` do not replace
these. They receive later events but give no right to the current state.

### PostgreSQL task list and state-change errors

**Symptom.** A failed task returned by `tasks.list()` or emitted on `onStateChange` exposes its error `name`, `message`, string or finite numeric `code`, and any boolean flags (`truncated`, `unserialisable`) by default, omitting `stack` and `cause`.

**Action.** To read the stored diagnostic stack (and any saved cause when `serializeErrorCause: true`) in an operator view, pass `includeStack: true` to `tasks.list({ includeStack: true })` or to `createTaskRunner(..., { includeStack: true })` for `onStateChange`. Existing rows support both views.

### Redis sessions honor a configured `ttl`

Earlier versions ignored `ttl`. If you supplied it alone, sessions used the default sliding lifetime of 24 hours. Before upgrading, check the configured value in milliseconds. To keep the earlier lifetime, remove the option or set it to `86_400_000`.

### Redis groups cap members at 1,000,000 and refuse before `onJoin`

**Symptom.** `group.join()` resolves `false` and `onFull` fires once a group
holds 1,000,000 members, where it used to keep admitting. On a full group
`onJoin` is no longer called, and `onFull` receives the role the caller
asked for rather than the one `onJoin` would have returned.

**Why.** `createGroup` takes the in-memory groups plugin's default cap and
hook order, so a group behaves the same whichever implementation backs it.
`group.maxMembers` reports the cap in effect. A capped group with `onJoin`
checks the members hash length before calling it (one HLEN; the full live
count runs only when the stored entries reach the cap). The atomic join that
follows still has the final word, so `onJoin` has run for a join that then
ends full (with `onFull` called) in two cases: a concurrent join fills the
group in between, or this instance already holds its per-instance member cap.

**Action.** Pass `maxMembers` explicitly for a group that should hold more,
or `maxMembers: Infinity` for no cap (which also skips the count read). Code
that counted joins in `onJoin` should count successful `join()` results, or
subtract the `onFull` calls, to stay exact under that race.

### Application WebSocket close codes share one series

**Symptom.** A dashboard or alert selecting `ws_connection_close_total{code="4001"}`
stops seeing new samples. Codes 3000 through 4999 share one series to limit the
number of values a client can introduce.

**Action.** Select `ws_connection_close_total{code="app"}` and adjust alert
thresholds for all application closes combined. The aggregate cannot identify
a specific code. Standard close codes keep their numeric labels.

### Metric identifiers collapse to bounded classes

**Symptom.** Dashboards and alerts selecting a raw topic, group, tenant or lock
key stop matching new series. `createMetrics().mapTopic` and the lock/leader
`mapKey` defaults now return `all` instead of the identifier. Built-in topic,
group and rate-limit `tenant_id` labels use that mapping, including a custom
registry without `mapTopic`.

**Action.** Update selectors to the aggregate label, or supply an explicit
mapper that returns a fixed set of non-identifying classes with a safe fallback
for every other value. Lock and leader use their own `mapKey` option. An explicit
identity mapper restores raw labels, but also restores disclosure and unbounded
cardinality; use it only as a deliberate operator decision.

`presence_total_online` sums per-topic online user counts across mapped topics
and attached trackers, so the same user on two topics counts twice.
`ws_topic_publish_rate` and `ws_topic_publish_bytes` sum sampled topics within
each mapped class. Update dashboards that assumed a series represented one
raw topic. Purging payloads does not erase previously scraped series; apply
your monitoring backend's retention or deletion policy to historical labels.
See [cardinality control](docs/reference/metrics.md#cardinality-control) for a bounded mapper.

### Redis buses accept `__signal:<userId>`

Both Redis buses now deliver a signal another instance published, where they
dropped it like every other `__` topic. `allowSystemTopics: false` still refuses
signals; a bus that sets it only because it was the default can drop it for
`ctx.signal` to reach users on other instances. If you set
`allowSystemTopics: true` for signals alone, remove it, since `true` admits every
`__` topic. See [signals](docs/extensions/pubsub.md#signals).

### Malformed relay envelopes are parse errors, not assertion violations

An inbound pub/sub or sharded envelope without a string `instanceId` printed an
`invariant.violated` line per envelope under `pubsub.envelope.shape` /
`sharded-bus.envelope.shape` and counted in
`extensions_assertion_violations_total`. It is now dropped without a line and
counted in `pubsub_parse_errors_total` / `sharded_pubsub_parse_errors_total`,
like every other malformed envelope. Move an alert on those two assertion
categories to the parse-error counters.

### A command Redis refuses inside a batch now reaches the breaker

The pub/sub and sharded relay flushes, cursor snapshot writes and removals
(every cursor close, and cursor `purgeUser`), the connection-registry
heartbeat and presence `purgeUser` report a batch with a refused command
(READONLY after a failover, OOM, NOPERM) to the breaker as a failure, where they
counted it as a success. During a failover window a breaker shared with other
modules can therefore open, and their awaited calls throw `CircuitBrokenError`
until it probes healthy again. The relayed-message counters now count only what
went out. Size `failureThreshold` for this, or give the busiest modules (the
relay buses, cursor) their own breaker.

### Admission rules recognize all seven adapter pressure reasons

**Symptom.** An admission class intended to shed under any pressure keeps
accepting while the adapter reports `PSI`, `CPU_QUOTA`, or `CAPACITY`.

**Why.** Those host and protection signals joined the adapter pressure enum
after the original four-value admission validator was written. The extensions
runtime and type now derive from the exported frozen `PRESSURE_REASONS` tuple.

**Action.** Replace hand-maintained "all pressure" arrays with
`PRESSURE_REASONS.filter((reason) => reason !== 'NONE')`. Explicit policies may
instead add only the new reasons they intend to shed. Registration now accepts
all seven values and still rejects unknown strings.

### Redis rate-limit proxy diagnostics omit the keyed IP

The one-shot proxy-collapse warning no longer includes the private or loopback
address that triggered it. Collectors should route the stable
`redis.ratelimit.proxy-collapse-risk` event and its
`addressClass=private-or-loopback` attribute instead of extracting an IP
from English text. Rate-limit verdicts and bucket keys are unchanged.

### Thrown error messages end with a stable ID and reference route

**What changed.** Errors thrown through the error registry - the connection
registry's `request()` and `requestSession()` errors for an invalid target or
event, an offline target, the pending cap and a cross-instance timeout, the
invalid-target errors of `send()` and `sendCoalesced()`, and the circuit
breaker's `CircuitBrokenError` - end with ` [EXTENSIONS-ERR-...] See:
https://svti.me/...`. The text before the suffix is unchanged, except that the
offline error no longer names the user or session: `target user "42" is offline`
is now `target user is offline`. Other registry
errors, including the other `send()`, `sendCoalesced()` and `sendTo()`
validation errors, carry no suffix.

**How to migrate.** Code that compares `err.message` for equality breaks
silently, and so does a match on the offline text of 0.5. Match on `err.code`:
`REGISTRY_TARGET_OFFLINE` when the target is not connected,
`REGISTRY_PENDING_LIMIT` at the pending cap and `REGISTRY_REQUEST_TIMEOUT` when
no answer came in time. For errors without a code use the stable ID or the class.

### Diagnostics print the adapter's canonical grammar

**What changed.** Assertion lines and every operational failure this package
reports now start with
`[lantean/diagnostic source=svelte-adapter-uws-extensions component=... event=... severity=...]`
followed by a fixed message and a one-line JSON record, the same grammar the
adapter prints. Values the old prose interpolated - error text, request ids,
counts, bounds - are fields of that record's `attributes`; raw topics and user
ids are not logged, nor is the text of an error a custom NOTIFY parser throws,
since it can quote the payload. Cursor cleanup and group heartbeat failures are
reported once per failure streak rather than on every tick. The former
`[extensions/assert]`, `[extensions/fatal]`, `[extensions/devAssert]` heads and
every per-module prose prefix are gone: `[redis]`, `[redis replay]`,
`[redis stream replay]`, `[postgres replay]`, `[postgres tasks]`,
`[postgres/notify]`, `[prometheus]`, `[pubsub]`, `[sharded-bus]`,
`[registry]`, `[redis/registry]`, `[publish-rate]`, `[redis/presence]`,
`[redis/smooth]`, and the untagged `redis ratelimit:`, `redis composite
ratelimit:`, `presence:`, `replay resume:`, `capability-cookie:`,
`postgres:`, `groups ...`, `cursor ...`, `presence ...` and `sharded bus
...` lines. `devAssert` reports at `severity=error` under
`event=invariant.violated` with `category=development.assertion`. Operational
failures reach the process-wide sink installed through
`svelte-adapter-uws/observability`; assertion lines, as in the adapter, print
to the console directly and do not reach it. Every failure event is indexed
in `docs/errors.md`.

**How to migrate.** Route on the `event=` key (or on the parsed record's
`event` field) instead of on the old prefixes; the error reference lists every
event. `parseDiagnostic()` from `svelte-adapter-uws/observability` parses the
new lines as canonical records and still recognizes the old prefix families
during the 0.6 window, so a collector that already uses it needs no change.
A `See: https://svti.me/...` shortlink a line used to print is in its error
reference entry. Connection errors on the Redis and Postgres connections this
package creates are reported the same way (`redis.client.failed`,
`redis.*.subscriber.failed`, `postgres.notify.connection.failed`) instead of
ioredis's `[ioredis] Unhandled error event` line. Three one-shot configuration
advisories keep their prose under a new tag: the presence private-key-field
warning and the sensitive-`userData`-key warning now start with
`[extensions] `, and the cursor `hooks.message` wiring warning with
`[redis/cursor] `. Each names its own remedy and parses as a legacy record.
The diagnostic pipeline's own last-resort lines, printed when a record cannot
be rendered or delivered, start with `[extensions] ` and end with their
stable ID.

### Redis presence/cursor defaults carry only the identity

**Symptom.** A zero-config presence roster entry is just `{ id }` (the
configured `key` field) and a zero-config cursor catalog user is just
`{ id }`: `name`, `avatarUrl`, `role` and every other field the upgrade
hook returned are gone. If `presence.key` names a credential-shaped or
transport field such as `sessionId` or `email`, the tracker warns and uses one
opaque per-instance anonymous entry (`__conn:<scope>:<n>`) per connection
instead of multi-tab dedup. Selected presence keys starting with `__conn:` are
escaped as `__conn:user:<key>` so they cannot collide with generated connection
keys.

**Why.** Whatever the upgrade hook returned reached every topic peer and the
Redis presence/cursor hashes, minus a denylist of names. A denylist cannot know
which fields of an app's user record are private, so the default now copies the
identity only, as the adapter's in-memory plugins do. A presence key is also a
roster property/hash-field name, so a private key is never copied either.

**Action.** Pass an explicit allowlist containing only what the UI needs, for
example `select: (ud) => ({ id: ud.id, name: ud.name })`. An explicit select is
used as-is: it receives the connection's userData unchanged, `remoteAddress`
included, and its result is no longer passed through `stripInternal`, so return
only what peers should see. Presence alone drops top-level `__`-prefixed,
`constructor` and `prototype` names from it. Keep `presence.key` on a
non-secret selected identifier.

### Redis presence updates from clients need `clientUpdateFields`

**Symptom.** Typing indicators, selections or other state a client sends as a
`presence-update` frame stop reaching peers. A server-side `presence.update()`
that sets `id`, `role`, the key field, or a credential, personal-data or
transport name such as `email` drops that field, with a one-time warning per
identity name outside production. `presence.list()` entries gain the durable
`update()` fields.

**Why.** A client frame could write any field name, `id` and `role` included.
It was stored in Redis, relayed to every instance and rendered by every peer,
so a client could change the identity peers saw for it or publish private
data under its own entry. The in-memory plugin refuses the same names.

**Action.** List the fields clients may write:
`createPresence(redis, { clientUpdateFields: ['typing', 'selection'] })`.
That list is then also the whole rule for server calls, and every name on it
is one clients can write. A server `update()` that set `role` during a
session no longer does. `select` runs when a connection joins a topic, so a
server-owned value that changes while the user stays there goes under a name
of its own that is not reserved, such as `isHost`, written with `update()`
while `clientUpdateFields` is unset. Code that read only the identity from `list()` should pick the
fields it needs.

### Authorization now fails closed

`presence.sync`, `cursor.snapshot` / `cursor.attach` and the replay resume gate
previously skipped authorization entirely when the platform had no
`checkSubscribe` - the gate disappeared rather than denying. They now deny. The
adapter peer floor has provided `checkSubscribe` for many releases. If you
wrote a **custom platform**, implement it there. With the adapter's own platform
this affects [pages that only watch a room](#pages-that-only-watch-a-room-stay-empty).

### `presence.hooks.subscribe` returns a denial reason

It now resolves to the platform's denial reason (a string) rather than
`undefined` when the topic is refused. If you wrap the hook, **return** its
result - `return presence.hooks.subscribe(ws, topic, ctx)` - or the socket stays
subscribed to a topic the platform refused. `cursor.hooks.subscribe` is the
same. Both are typed `Promise<string | undefined>` now.

`presence.sync` resolves `undefined` in every case, matching the bundled
presence plugin: a refused topic sends no roster. A wrapper that returned
`presence.sync(...)` to refuse a `__presence:*` subscribe returns
`presence.hooks.subscribe(...)` instead.

The `subscribe` hooks of presence, cursor and groups are marked as plugin side
effects. Exporting them as-is no longer counts as the app taking over the topic
decision, so with `authorizeWireSubscribe` armed the server-grant gate refuses
a subscribe to any application topic the server did not grant. An app that
relied on the plugin hook to let every topic through grants topics server-side
or exports its own `subscribe` function.

The sharded bus's `hooks.subscribe` and `hooks.subscribeBatch` are marked the
same way. With the gate armed (non-strict) and these hooks exported as-is, a
client subscribe to a topic the server did not grant is answered
`subscribe-denied` with `FORBIDDEN`, and a `resume` frame returns replay only
for topics the connection holds. Grant topics with `platform.subscribe`, or
export your own `subscribe` function that decides and then calls
`bus.hooks.subscribe`.

Groups keep working under the armed gate: `__group:` is a plugin-owned
namespace, so a client subscribe to `__group:<name>` reaches the groups hook
(without `allowSystemTopicSubscribe`) and lands when `join()` admitted the
socket; a full or closed group is refused. Client subscribes to
`__presence:<topic>` and `__cursor:<topic>` are refused while the gate is
armed, even with `allowSystemTopicSubscribe`. Join sockets to those channels
server-side with `presence.join` / `presence.sync` or `cursor.attach` from an
RPC or a granted application topic.

### Dead-letter continuation

PostgreSQL dead-letter migration 6 adds global and topic ordering indexes and a cursor identity in `<table>_pages`. With `autoMigrate: false`, run `migrate(client, { store: 'dead-letter' })` before serving pages. Grant the runtime role SELECT on this companion and restore it with the queue. An ordinary clear keeps the PostgreSQL sequence and identity. Recreating the collection requires a fresh identity before it accepts page requests.

Stop all Redis writers before the upgrade. Restore all `dlq:*` collection keys
together. Await `store.ready()` before serving pages or topic counts for an
existing queue. Preparation checks that the index sequence belongs to the
current queue generation. It rebuilds untrusted indexes in bounded groups from
the retained records and order, refreshing known payload sizes. Preparation can
resume after an interruption. Only Redis command failures count against the
store's circuit breaker. A record whose JSON does not parse is indexed in the
global order only. Pages skip it as `get()` and `list()` do.

An index rebuild, `clear()` or idle expiry invalidates outstanding cursors.
Restart the listing with no `after` value. New captures index themselves
atomically. Incomplete indexes cause page and topic count requests to reject.
Call `ready()` again before retrying. The svelte-realtime admin route shares
preparation across concurrent requests and retries it after a failed listing.

Both stores return a legacy payload with unknown byte length alone. A full or byte-limited page can have a continuation whose next page is empty. Continue until `next === null`.

### Dead-letter trace context

Redis and PostgreSQL dead-letter stores persist validated W3C `traceContext` (`{ traceparent, tracestate? }`) on each capture and return it from `get()`, `list()`, and `page()` (with `null` for records written before this release or captures without a valid context). `traceContext` is excluded from keyed-capture receipt identity and omitted from diagnostics.

PostgreSQL dead-letter migration 7 adds nullable `traceparent TEXT` and `tracestate TEXT` columns to `svti_dead_letter`. With `autoMigrate: false`, run `migrate(client, { store: 'dead-letter' })` with the deployment role before deploying; captures write those columns and fail until version 7 is applied.

### Replay and dead-letter erasure uses the tenant topic namespace

Redis and Postgres replay buffers and dead-letter queues now restrict deletion
to topics beginning with `@t/<tenantId>/`. A null tenant matches only topics
outside `@t/`; it does not mean all tenants. Verify that stored wire topics
use the intended namespace before relying on tenant-specific erasure.

This is not a blanket guarantee for every store: task rows have no tenant
column and task `purgeUser` ignores its tenant argument. Use a tenant-qualified
user identity there and audit the application's erasure fan-out. Stores whose
identity is not topic-derived must also be checked against their own contract.

The Redis dead-letter forget tombstone follows the same scope. It is written
at `dlq:tombstone:v2:{dlq}:<JSON [tenantId or null, userId]>` alongside a
co-expiring `:generation` companion key (`dlq:tombstone:v2:{dlq}:<JSON [tenantId or null, userId]>:generation`),
and checked against the tenant of the captured record's topic. The JSON tuple gives every
(tenant, user) pair its own key, so purging `user` in tenant `one` no longer
drops an untenanted capture of user `one/user`, and user ids that differ only
in lone surrogates no longer share a tombstone. Tombstones of the earlier
`dlq:purged:` layout are not read, because a bare `dlq:purged:<userId>` key
cannot tell an untenanted user from a tenant's, and none are written.
Upgrade as a cutover: stop delivery and erasure work on the old processes,
let deliveries already running finish their retries and captures, stop the old
processes, then start the new ones. Otherwise a purge on one version does not
drop a late capture on the other, and the erased payload is captured again.
The old tombstones expire on their own TTL; stored records are untouched.
Rolling back to an earlier release needs the same stop-then-start order.

### Postgres dead-letter schema version 3 and erasure fences

Dead-letter migration version 3 creates `<table>_purges`
(`svti_dead_letter_purges` by default), one erasure fence per tenant scope and
user. With the default `autoMigrate: true` it is applied on first use. With
`autoMigrate: false`, apply version 3
(`postgresMigrations({ store: 'dead-letter' })`) before starting writers of
this release and grant the runtime role SELECT, INSERT, UPDATE and DELETE on the new table; until then
`ready()` fails validation, and `purgeUser` and every capture of a record with
a user id reject.

`purgeUser` writes the fence and deletes the records in one transaction, and
`add()` now resolves `null` instead of an id for a record of the purged user,
in the purged scope, whose delivery started before the purge, the same
contract as the Redis and in-memory stores. Code that reads the result of
`add()` handles `null`. The fence window is fixed at 10 minutes. As on Redis,
`purgeUser` requires `null` or 1 to 64 characters from `[a-zA-Z0-9_.:-]`.

Writers of an earlier release do not take the erasure lock or read fences:
stop them before writers of this release start, and stop writers of this
release and drain in-flight deliveries before a downgrade, or an earlier
writer can capture an erased payload after the purge. Back up and restore
`<table>` and `<table>_purges` together. The recovery verifier treats them as
one restore group: a PostgreSQL scope file that lists `dead-letter` must also
list `dead-letter-erasure` (and the reverse), or validation fails with
`incomplete_restore_group`; add the entry to existing scope files.

### Dead-letter capture keys: Postgres schema version 5 and new Redis keys

Applies to Redis and Postgres deployments upgrading a dead-letter store.

**Symptom.** `column "data_bytes" of relation "svti_dead_letter" does not
exist` from every capture, and a rejected `ready()`.

**Why.** Both dead-letter stores accept capture keys (`keyedAdd: true`), and
every capture records the size of its data. Version 5 adds the nullable
`capture_key`, `capture_identity`, `capture_hash` and `data_bytes` columns, a
check that the three capture columns are set together, and a unique partial
index on `capture_hash`.

**Action.** Stop all earlier writers before deploying the new store. On Redis an
earlier `clear()` can reset record IDs while leaving receipts that refer to them.
On Postgres an earlier writer leaves `data_bytes` unset. Existing rows keep NULL
in all four columns. With `autoMigrate: false`, `ready()` validates the schema
read-only, so run `migrate(client, { store: 'dead-letter' })` before deploying.
On Redis the store adds
`dlq:capture:{dlq}`, `dlq:capture-owner:{dlq}` and `dlq:bytes:{dlq}`, which the
`dlq:*` ACL pattern already covers; restore them together with the other
`{dlq}` keys.

### Dead-letter eviction is fair-share across tenants

Above `max`, both dead-letter stores now evict the oldest record of the tenant
scope holding the most records instead of the oldest record overall. Between
equally large scopes, the one holding the oldest record pays, so a capture is
never evicted while an older record of an equally large scope exists. The scope
is the one erasure uses: the tenant of an `@t/<tenant>/` topic, `~` for
untenanted topics, `''` for a malformed tenant topic. Records stored before
this release get the scope of their stored topic during the upgrade. A
dashboard or test that expected the globally oldest record to go first sees a
different record evicted; `dead_letter_evicted_total` counts evictions.

On Redis four keys join the `{dlq}` slot under `dlq:*`: `dlq:tenant:{dlq}`,
`dlq:tenant-order:{dlq}`, `dlq:tenant-size:{dlq}` and `dlq:tenant-rank:{dlq}`.
Back them up and restore them with the records. The next capture rebuilds them
when they disagree with the records, reading the topic of each record stored
without them, for example by an earlier release.

Postgres dead-letter migration version 4 adds `scope TEXT NOT NULL DEFAULT ''`
to `<table>`, an index on `(scope, <table>_id)`, the `<table>_scopes` table
(record count and oldest id per scope), and statement triggers on `<table>`
that keep it for every INSERT, UPDATE, DELETE and TRUNCATE. Under a SHARE ROW
EXCLUSIVE lock on `<table>` the migration derives the scope of existing rows
from their topics, which rewrites every row with a tenant or untenanted topic,
and counts them; writers wait for that rewrite and its WAL, so size the
maintenance window by the row count. The trigger function lives in the schema of `<table>`, names its tables
with that schema and pins `search_path`, so writers with any search path update
the same counts.

The triggers run as the writing role. When the role that runs the migration is
not the runtime role (`autoMigrate: false`), grant the runtime role the count
table in the same maintenance step that applies version 4
(`postgresMigrations({ store: 'dead-letter' })`); between the two, every
INSERT and DELETE on `<table>`, by writers of this release and of earlier ones,
fails with `permission denied`:

```sql
GRANT SELECT, INSERT, UPDATE, DELETE ON svti_dead_letter_scopes TO runtime_role;
```

Substitute the configured table name and role, or grant it ahead of time with
`ALTER DEFAULT PRIVILEGES ... GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES`.
`ready()` fails while a trigger is missing or disabled. With the grant in place,
writers of an earlier release keep working and store their rows in the `''`
scope.

Back up and restore `<table>_scopes` with the other two tables: a PostgreSQL
recovery scope file that lists `dead-letter` must also list
`dead-letter-tenants`, and the verifier checks the counts against the rows
(`scope_counts`). A data-only restore into existing tables with triggers
enabled counts the restored records as they load: the COPY into `<table>_scopes`
then fails on a duplicate key, or, when that table loads first, the records
are counted twice. Restore with `pg_restore --data-only --disable-triggers`.
`ready()` compares the counts with the rows and rebuilds them when they differ,
so a store that starts after a double-counting restore repairs them; when
captures keep the count rows locked, `ready()` resolves and the next cleanup
pass rebuilds them.

### `createClusterClock` prefixes `leaderKey`

`leaderKey` is now relative to the client key prefix, so two apps sharing one
Redis stop colliding on the well-known `clock:leader-offset` key. Pass the bare
name. During a rolling upgrade, `legacyLeaderKeyFallback: true` reads the
unprefixed key - opt-in, because the unprefixed name is the shared one the
prefixing exists to escape. Left off, a follower ahead of its leader degrades to
`consistent()` for one key lifetime.

### Persisted task errors omit `cause`

Handlers routinely attach config-bearing causes (a connection error carries its
DSN) and the stored row is re-served to dashboards by `await()` / `list()`. Set
`serializeErrorCause: true` on `createTaskRunner` to restore the old shape. The
same applies to the error handed to `onStateChange`, so a listener doing
`e.error.cause?.retryable` now reads `undefined` unless you opt in.

### `deadLetter.summary().byTopic` is null-prototype

Property reads are unchanged, but `byTopic.hasOwnProperty(...)`,
`byTopic.toString()` and `byTopic instanceof Object` no longer work. Use
`Object.hasOwn(byTopic, t)` and `Object.keys(byTopic)`. A stored topic named
`__proto__` previously hit the prototype setter instead of counting as data.

### Module frames carry no sequence number

Presence, cursor and groups frames, the bus's `degraded` / `recovered` frames,
a coalesced value a bus delivers to a platform without `sendCoalesced`, and the
local frames replay sends under `localFanoutOnStorageFailure` while storage is
down are published with `seq: false`, as the adapter's bundled plugins' frames
are. Clients rebuild these from snapshots and heartbeats; a client that read
`seq` on them gets none and must stop relying on it.

### Presence holds sockets that died without a close

When one heartbeat finds that at least 15% of an instance's tracked sockets have
died without a close reaching presence, and it tracks at least 8, their leaves
are held for up to 90 seconds with their cluster TTLs refreshed. A user who does
not return is evicted when the hold ends. This only concerns sockets the close
hook did not report. If your app exports `presence.hooks.close`, every reported
close is still a leave at once, however many close together, unless you set
`grace`. A test that lets sockets die without calling the hook, and expects the
leave at the next heartbeat, needs `selfPreservation: false`.

### Cursor frames are membership-gated in `hooks.message`

`cursor` and `cursor-viewport` frames from a client now require the membership
that `attach` or the subscribe handshake grants. The gate lives in
`cursors.hooks.message`; a `message` handler that calls `cursors.update()`
directly, as earlier README examples did, skips it. Route those frames through
`cursors.hooks.message`.

### `recovered` frames ask for a refetch after lost delivery

On a pub/sub bus with a breaker, a `recovered` frame carries
`recovery: { refetch: true }` when the instance's subscriber may have missed
messages, and an instance whose relays were dropped publishes one
`recovered` envelope on `systemChannel` to the other instances, when its
breaker recovers or after its next successful relay, so their clients get such
a frame too. A client that treated every `recovered` frame as the end of its
own instance's outage now also sees one without a `degraded` before it. A
frame that asks for a refetch is published at least one second late, so
requests from several instances merge into it, and at most one such frame per
ten seconds; a breaker `recovered` frame whose policy sets `refetch: true`
waits the one second too. Buses with a breaker on one platform and topic
announce together: one `degraded` / `recovered` per transition of all their
breakers, shaped by the most recently activated bus's policy. While a bus's
breaker is probing, the bus publishes an empty batch envelope, which peers
drop, on its own channel through the breaker, so the breaker recovers without
application traffic; a test that
holds a breaker in `probing` with such a bus active sees it close. A degradation policy whose `recovery`
envelope sets `refetch` keeps its value, and its `recovery` fields and
`recoveryJitterMs` apply to every `recovered` frame. `pubsub_recovered_total`
counts the refetch-only frames too, so it no longer pairs with
`pubsub_degraded_total`.

During a rolling deploy an instance of the previous release delivers that
envelope to its clients unchanged, even while its own breaker is open, so they
can read it as that instance's recovery. Instances that disagree on
`systemChannel` also deliver it unchanged, or drop it as a `__` topic.

A sharded bus given a `breaker` now publishes `degraded` / `recovered` on
`__realtime` and subscribes that topic's shard channel after activation
(`uws:sharded:__realtime` with the default prefix and shard key). Allow the
Redis user that channel; a refusal is reported as
`EXTENSIONS-ERR-SHARDED-HEALTH-CHANNEL`. Tests that count a sharded bus's
platform publishes with a breaker see these events.

### Redis webhook budgets and breakers follow the adapter's controls

**Symptom.** With the default options, a retry burst to one endpoint stops at
100 retries instead of up to 200 around a window edge, and refills at 10 per
second. Once 1024 endpoints are spending their budgets at the same time, a
retry for a further endpoint is refused. A breaker opens on failures spaced
further apart than `resetMs`, and `stateOf` answers `'broken'` after `resetMs`
until a `guard` lets the probe through.

**Why.** `createRetryBudget` and `createWebhookBreaker` take the meaning of the
adapter's in-process controls. The budget is a continuous token bucket with a
fleet-wide `maxKeys` (default 1024), stored in `whbudget:{budget}:tokens` and
`whbudget:{budget}:full` instead of one hash per endpoint; buckets of the
earlier layout are not read and expire on their own. The breaker's shared
failure count is cleared by a success and kept `max(resetMs, 24 h)` past the
latest failure, where it expired after `resetMs`; the breaker also takes
`maxKeys`, the instance's bound on tracked endpoints. The default is now 1024,
where earlier versions evicted the oldest entry at 4096. When 1024 tracked
endpoints are failing, a new endpoint goes untracked on that instance and its
circuit stays healthy. Set `maxKeys` for the number of failing endpoints the
instance needs to eject at once.

**Action.** Size `capacity`, `refillPerSec` and `maxKeys` for the retry rate
and endpoint count you expect; the `whbudget:*` ACL pattern already covers the
new keys. Grant the breaker's Redis user `+multi` and `+exec` along with
`+incr` and `+pexpire` so it can record each failure and expiry together.
Read `'broken'` from `stateOf` as open whether or not `resetMs` has
passed.

## 5. Test-only

### Redis test double Lua execution

**Symptom.** Tests using `mockRedisClient()` to run an extension's Redis scripts, `EVAL`, `SCRIPT LOAD`, or `FUNCTION LOAD` report that Fengari is required if it is missing. The double executes script bodies against its in-memory keyspace.

**Action.** Run `npm install --save-dev fengari@0.1.5` in the project that runs those tests. Ordinary mock Redis commands and production Redis clients work without Fengari.

### Isolate assertion counters in tests

**Symptom.** Importing `_resetCountersForTesting` from
`svelte-adapter-uws-extensions/assert` fails. This test helper has been removed.

**Action.** To exercise counters, the metrics binding and the fatal sink in
isolation, load a fresh module instance per test. In Vitest, call
`vi.resetModules()` before dynamically importing the assertion module and any
code that uses it. Top-level imports retain their original instance.
If only the fatal sink needs restoring, call `resetFatalSink()`.

### `mockPlatform` and `mockWs` match the adapter test platform and uWS sockets

Test cleanup can close a socket that the handler has already closed.
`getUserData()` still works. A valid `end()` does nothing on a closed socket.
An invalid close code or reason still throws `TypeError`.

```js
import assert from 'node:assert/strict';
import { mockWs } from 'svelte-adapter-uws-extensions/testing';

const ws = mockWs({ id: 1 });
ws.close();
ws.close();
ws.end(1000, 'done');
assert.equal(ws._closed, true);
assert.equal(ws.getUserData().id, 1);
assert.throws(() => ws.end(1006), TypeError);
assert.throws(() => ws.isSubscribed('room'));
```

- **Closed socket access.** Other socket operations, including `getTopics()`
  and `isSubscribed()`, throw after `close()` or `end()`. Inspect `ws._topics`
  and `ws._closed` in tests. In a close hook, read `ctx.subscriptions`.
- **Closed-socket platform calls return abort results and record nothing.** `send`,
  `sendWire`, and `sendWireBatch` to a closed `mockWs` return `2`, increment
  `closedWsAborts`, and do not append to `sent`. `sendCoalesced` returns `undefined`
  (previously `1`) and latches per socket after the first closed-socket abort. `request`
  rejects with `ADAPTER-ERR-REQUEST-CLOSED` (`connection closed; the request frame was
  never sent`), increments `closedWsAborts`, and does not append to `requested`.
- **Sequence, topic, and codec refusals match the adapter.** `publish`, `publishWire`,
  `send`, `sendWire`, `batch`, `publishBatched`, and `publishWireBatch` now throw `TypeError`
  on invalid `seq` values (and `publishWireBatch` validates `options` before returning
  `false` for an empty batch). `publishWire`, `publishBatched`, `publishGame`, and
  `subscribers` throw the uWS topic `Error` for non-string topics. `publishWire`, non-empty
  `publishWireBatch`, and `sendWire` throw `TypeError` when `wire` is `null` or
  `undefined` (pass a codec object such as `{ capability: 'c', schemaVersion: 1, encode: () => null }`).
- **Delivery, subscription, and sequence state.** `subscribe` and `checkSubscribe`
  return `Promise<string | null>` and validate topic names (returning `'INVALID_TOPIC'`
  for invalid names). `unsubscribe` returns `true` when the socket held the topic and
  `false` otherwise (and clears a matching `grantPublish` binding). `subscribers()` and
  `forEachSubscriber()` track live subscriptions. Pass sockets in
  `mockPlatform({ sockets: [ws] })` when a plugin subscribes them directly. As on the
  adapter, `publish`, `topic()` helpers, `publishWire`, and `publishWireBatch` now return
  `true` only when the topic has a live recipient (`false` with no subscribers), and
  `batch` returns the corresponding `boolean[]`, while still appending every valid publish
  to `published`. If a test asserts a `true` return value, use `platform.subscribe(ws, topic)`
  or pass an already subscribed socket in `sockets`. A spy on `publish` no longer sees
  `publishWire` and `publishWireBatch`, which presence and cursors use. Check `published`
  instead. All publish lanes and
  `publishGame` now advance one shared per-topic sequence counter (cleared by `reset()`),
  and `requestTopic` dispatches through `request()` to each live subscriber.

### `mockRedisClient` SCAN matches the real matcher

`MATCH` now runs a port of Redis's own `stringmatchlen()` rather than a
translation into a JavaScript regular expression. A purge-scope or
tenant-isolation test that passed against the old matching **may now fail** -
which is the point, since it was passing against semantics production does not
have. Three cases changed direction: a reversed range (`[c-a]`) used to throw
`Range out of order`, an unescaped leading `]` was read as a literal member
where Redis closes the class, and `[a-]` is the range `a`..`]` with the
endpoints swapped rather than the two members `a` and `-`.

`mockRedisClient` also gained `xdel`, so the streams replay backend's
right-to-erasure purge now actually erases against the double instead of
swallowing a missing command and reporting success.

### The sim swarm's fault-enablement knob is renamed `faultMode`

On `runRedisSimSwarm` and `runPgSimSwarm`, three options and one summary
counter change name. The old names are given here so a migrating caller can
find them: <!-- vocabulary-allow: a rename note must name the superseded option so migrating callers can find it -->

| Was | Now |
|---|---|
| `buggify` | `faultMode` | <!-- vocabulary-allow: rename table, superseded option name -->
| `buggifyProbability` | `faultProbability` | <!-- vocabulary-allow: rename table, superseded option name -->
| `buggified` (per-run flag and summary counter) | `faulted` | <!-- vocabulary-allow: rename table, superseded option name -->

## 6. New, no action required

### Redis identity revocation

**What changed.** Applications replacing a custom logout or erasure broadcaster can use [Redis identity revocation](docs/redis-revocation.md).

**How to migrate.** Deploy the open and close hooks on every worker and await registration before switching publishers.

### Distributed locks can hand out monotonic fences

**What changed.** `createDistributedLock` accepts `fence: true` on the factory or a call; the callback then receives a durable, increasing integer as its second argument. Callers that do not opt in make no extra Redis round trip; the only change for them is the reserved `lock-fences:` namespace (see "Redis locks reserve the `lock-fences:` namespace").

**How to migrate.** No action. Before enabling it, read the [fencing contract](./docs/distributed-locks.md#monotonic-fencing): counters have no TTL, must survive eviction, failover and restore alongside the protected resource's history, and every holder must share one client `keyPrefix`. A rollback below 0.6.0-next.64 ignores the option, and callbacks then receive `undefined`; make the protected resource reject a missing fence before relying on it.

### The lease Lua scripts are public at `redis/lease-scripts`

**What changed.** The compare-and-renew and compare-and-release scripts shared by `createDistributedLock`, `createLeader`, the smooth-cluster relay and the CRDT relay are exported as `LEASE_RENEW_SCRIPT` and `LEASE_RELEASE_SCRIPT` from `svelte-adapter-uws-extensions/redis/lease-scripts`. That subpath is the only supported import; the implementation file under `shared/` is not in the export map and never was.

**How to migrate.** No action for callers of the lock, leader, or smooth-cluster APIs. Tooling that copied the script text out of `redis/lock` to call `redis.eval` itself can import the constants instead:

```js
import { LEASE_RENEW_SCRIPT, LEASE_RELEASE_SCRIPT } from 'svelte-adapter-uws-extensions/redis/lease-scripts';
```

## Executable rehearsal

From this checkout with dependencies installed and Docker running:

```sh
npm exec -- vitest run test/migration-imports.test.js
npm exec -- vitest run --config vitest.config.integration.postgres.js test/integration/postgres/migration-rehearsal.test.js
npm exec -- vitest run --config vitest.config.integration.postgres.js test/integration/postgres/migration-rollback.test.js
```

The PostgreSQL test packs the current checkout, imports only that extracted
package, and supplies the installed dependency tree. It starts an isolated real
PostgreSQL service through the integration harness. It seeds the jobs/tasks
schema from stable 0.5.10, tests automatic migration and deployment migrations,
then verifies old rows survive, new trace context round-trips, and a legacy
column-only query still reads the same data. Removing a trace-column migration
must fail the corresponding rehearsal. The second PostgreSQL test runs the
[rollback statements](#postgresql-back-to-05) of this guide, then the SQL of
0.5.11 and the schema checks of `0.6.0-next.66`, and upgrades again. Neither
test runs an entire old binary or
proves all old/new wire combinations interoperable.

For concurrent local suites, set `INTEGRATION_COMPOSE_PROJECT` and
`INTEGRATION_POSTGRES_HOST_PORT` to unused values. The harness removes only its
named stack. Run the remaining backend integration lanes used by your application
before production rollout.

## Rollback and fleet compatibility

When the last 0.5 [leader](./docs/extensions/leader.md) stops, a 0.6 server takes
over after up to 40 seconds with the default lease. Cron jobs due in that time are
left out, so do not deploy across a minute that matters. Between servers of the
same version a clean stop takes up to 10 seconds.

Keep the pre-upgrade lockfile and artifact digests until the deployment passes
its application canary. Roll back dependants in reverse order: realtime,
extensions, then adapter. Stop producers and drain handlers first; restoring an
old process while a new handler still owns work can duplicate side effects.

The added nullable trace columns can remain when rolling back. Do not drop them
while any 0.6 instance is running. PostgreSQL tables need a few statements
before an earlier version can use them again, see
[back to 0.5](#postgresql-back-to-05) and
[back to 0.6.0-next.66](#postgresql-back-to-060-next66). Redis idempotency
results keep their keys, but
committed envelopes and ownership indexes written by 0.6 need the reconciliation
plan in [ownership, failure and upgrade rules](./docs/idempotency-erasure.md)
before 0.5 writers return. A snapshot restore can discard
post-snapshot writes; reconcile those with downstream side effects before use.

The hash-tagged Redis namespaces need their own rollback plan. Old binaries
read the old, now stale keys; leaving those keys in place is not a safe rollback.
Pause all writers, reconcile post-upgrade history and sequence/epoch authority
back into a verified old-format dataset, or restore a coordinated snapshot and
account for lost writes and downstream effects. A deliberate replay reset must
force clients to rehydrate. Never mix old and new writers or automatically
revive stranded no-TTL replay buffers.

Do not assume rolling wire compatibility merely because sockets connect.
Selected presence identity is now carried separately from durable fields;
update all receivers for its full identity guarantee. Module frames carry
`seq: false` on 0.6 and a counter seq on 0.5, so clients see both while the
fleet is mixed. The groups event channel differs between the versions, so group
events do not cross between them. Confirm relayed compression,
sequence authority, authorization denials and reconnect/replay behavior on the
exact deployment tuple. Preserve prefixes, table names and tenant topic mapping
unless you separately migrate their data.

### PostgreSQL: back to 0.5

The job queue of 0.5 writes no claim token, and the 0.6 table refuses a claimed
row without one. `enqueue()` keeps working, but every `claim()` that meets a new
or released job fails with error 23514, so jobs pile up. Stop every worker and
producer, run these statements as the owner of the tables, then start 0.5.

```sql
BEGIN;
-- Jobs. Dropping the column also drops the check on it.
ALTER TABLE svti_jobs DROP COLUMN claim_token;
CREATE TABLE svti_jobs_exhausted AS SELECT * FROM svti_jobs WHERE attempts >= max_attempts;
DELETE FROM svti_jobs WHERE attempts >= max_attempts;
UPDATE svti_jobs SET max_attempts = DEFAULT;
-- Replay. These topics hold a reserved epoch and no events.
DELETE FROM svti_replay_seq WHERE vacant_until IS NOT NULL;
-- 0.5 does not read the ledger. The next upgrade repeats these migrations.
DELETE FROM svti_schema_migrations WHERE store IN ('jobs', 'replay');
COMMIT;
```

The names are the defaults. Repeat the statements for each of your tables and
leave out the stores you do not use. All other added columns, indexes and tables
can stay. 0.5 has no PostgreSQL alarms, dead letters or erasure jobs, so theirs
wait for the next upgrade.

- **Jobs that 0.6 has given up.** 0.6 keeps a job in the table when its claims
  are used up (`maxAttempts`, 10 by default) and skips it. 0.5 does not know the
  limit and would claim these jobs again, before all younger ones. The statements
  move them to `svti_jobs_exhausted`. If that table is left from an earlier
  rollback, choose another name. To run a job again under 0.5, copy it back:

  ```sql
  INSERT INTO svti_jobs SELECT * FROM svti_jobs_exhausted WHERE svti_jobs_id = 42;
  UPDATE svti_jobs SET max_attempts = DEFAULT WHERE svti_jobs_id = 42;
  ```

- **The limit of waiting jobs.** 0.5 counts claims but knows no limit. A job that
  it claims more often than its old limit would never be claimed again after the
  next upgrade. The `UPDATE` therefore removes the limit of every waiting job,
  also one you chose yourself, as if 0.5 had written the job. To limit these jobs
  again, stop 0.5 and run this before you start 0.6. It allows ten more claims:

  ```sql
  UPDATE svti_jobs SET max_attempts = attempts + 10;
  ```

- **The next upgrade.** It works like the first one from 0.5, with all jobs and
  events in place. If you leave out the replay statements, it takes the topics
  that 0.5 published to for unused. It can then delete them with their events, or
  delete only the counter and refuse every new event of the topic.

### Redis replay: back to 0.6.0-next.66

This concerns replay with `ttlSeconds` on topics that you number yourself with
`{ seq }`. The number of a topic now outlives its events by 24 hours.
`0.6.0-next.66` takes such a topic for complete, so a client that missed an
event before the switch gets no sign of it. Stop every worker, then call
`clearTopic(topic)` for these topics with the newer version, or `clear()`, before
you start `0.6.0-next.66`. Clients then load the full data once. All other topics
need nothing.

### PostgreSQL: back to 0.6.0-next.66

The task runner, the alarm store and replay of `0.6.0-next.66` refuse tables with schema
versions they do not know (`incompatible ledger`). Stop every worker, run these
statements as the owner of the tables, change `ttlSeconds`
[back to `ttl`](#expiry-options-in-seconds) in your code, then start
`0.6.0-next.66`.

```sql
BEGIN;
ALTER TABLE svti_tasks DROP COLUMN fence_seq;
DELETE FROM svti_schema_migrations
 WHERE store = 'tasks' OR (store = 'alarm-store' AND version > 6)
    OR (store = 'replay' AND version > 5);
COMMIT;
```

Repeat the first statement for each of your task tables. Leave it out if you do
not use the task runner: without the table it fails with error 42P01, and nothing
is changed. The other stores need nothing. `0.6.0-next.66` then runs its own task
migrations again, which keeps the rows and puts back its functions and indexes.
The function `<table>_admit`, the three list indexes and the index of the replay
topics in use can stay. `0.6.0-next.66` does not use them, and the next upgrade takes them over.
If you use `autoMigrate: false`, run its `migrate(client, { store: 'tasks' })`
first.

The next upgrade adds `fence_seq` again and counts from 0. `createRedisFence`
refuses a lower number than the one it holds for a task, and it holds a number
for `fenceTtl` (60 seconds by default). Wait at least that long after the last
worker of the newer version has stopped before you upgrade again. If your own
`fence` provider remembers the highest number for longer, reset it.

In both directions, an older version returns
[JSON values with unsupported characters](#postgresql-json-values) in their
stored wrapper.

## After upgrading to 0.6

Run your test suite, then check:

- Anything wrapping `presence.hooks.subscribe` or `cursor.hooks.subscribe`
  returns the hook's result.
- Task handlers whose result size scales with input - the cap is terminal on
  that path.
- `registry.send` / `sendCoalesced` / `group.publish` call sites are awaited.
- Purge-scope and tenant-isolation tests, against the corrected SCAN matcher.
- A custom platform implements `checkSubscribe`.
- Jobs and tasks tables you migrate yourself have `traceparent` and
  `tracestate`; tasks also have `user_id` and its lookup index.
- Job workers pass the claimed job to `complete`, `fail` and `extend`, and no
  worker of an earlier release runs against jobs schema version 3.
- Log routing and alerting keyed on the old prose prefixes route on `event=`.
- Redis ACLs cover the 0.6 key families and channels, and every master has
  `notify-keyspace-events` with `E` and `g` when `keyspaceNotifications` is on.
- Alerts exist for relay `queue_full` drops and for exit code 78.

---

## Duration metric migration

Generic histogram defaults now describe seconds with fractional bounds from
`0.001` through `1`. Supply explicit buckets for count, byte or millisecond
observations, or set `defaultBuckets` to the former
`[1, 5, 10, 25, 50, 100, 250, 500, 1000]` for application histograms that need it.
Built-in Redis relay durations use explicit bounds through 10 seconds and
PostgreSQL operations through 60 seconds, independently of that default.

Replace `lock_acquire_wait_ms` queries with `lock_acquire_wait_seconds` and
convert millisecond alert thresholds to seconds by dividing by 1000. The new
metric's `_sum` already reports seconds; `_count` is unchanged.
Historical bucket counts cannot be converted to a new layout. Use matching
bounds across producers before comparing histogram quantiles during a rollout.

# 0.4.x to 0.5.x

This guide is organized by **tier**. Most apps only need to read the first two sections.

- **[Critical](#critical-read-first)** - security-class behavior changes; audit required.
- **[Required source changes](#required-source-changes)** - won't run cleanly without these.
- **[Notable defaults and behaviors](#notable-defaults-and-behaviors)** - probably fine, but you may notice.
- **[Cosmetic](#cosmetic)** - type-only, internal refactors, niche edge cases.

`svelte-adapter-uws-extensions` 0.5 requires `svelte-adapter-uws` version `^0.5.0`. See the [adapter migration index](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/MIGRATION.md) for the 0.4.x to 0.5.x guide.

---

## Critical (read first)

These close real security bugs in idiomatic 0.4 code paths.

### `createPresence` requires Redis 7.4+ (was 7.0+)

**What changed.** `createPresence` was rewritten to use Redis 7.4+'s per-field hash TTL primitive (`HEXPIRE` family) so a single LEAVE_SCRIPT call is now O(1) Redis-blocked Lua time rather than O(M) where M is the topic's total presence-field count. Mass-disconnect of N users on instance restart is now O(N) rather than O(N x M); the previous quadratic behavior was reachable at realistic auctions/chat scale (10k users x 10 instances) and could block Redis for seconds during a server restart. The new code probes `INFO server` on first use and throws on older Redis with the message `redis presence: requires Redis 7.4+ for per-field TTL (HEXPIRE); got X.Y.Z`.

**Storage layout.** The pre-fix per-topic hash was `presence:{topic}` with fields keyed by `{instanceId}|{userKey}`. The new layout splits storage:

- `presence:topic:{topic}` HASH, field=`userKey`, value=JSON `{data, ts}`. One field per unique user on the topic. Backs `list()` / `count()`.
- `presence:user:{topic}:{userKey}` HASH, field=`instanceId`, value=`ts`. One field per instance currently presenting this user. Backs the leave HLEN check.

Both hashes have per-field TTLs via `HPEXPIRE`. The pre-fix whole-key EXPIRE is gone; keys implicitly disappear when their last field expires.

**How to migrate.**

1. **Upgrade Redis to 7.4 or newer.** Every major managed Redis (AWS ElastiCache, Upstash, Redis Cloud, MemoryDB) supports it. Self-hosters bump the image tag (`redis:7.4-alpine` is the canonical pin).

2. **Rolling deploy.** Old (0.4) and new (0.5) instances coexist by writing to disjoint key namespaces. Old keys at `presence:{topic}` are ignored by the new code and expire naturally as the old instances drain. During the rollout window, `list()` / `count()` from new instances miss old-instance presence; convergence completes within one TTL of full rollout. If your TTL is the default 90 seconds, plan a ~2-minute rollout completion before relying on accurate presence counts.

3. **`metrics().staleCleanedTotal` is now always 0.** Per-field staleness is enforced atomically by Redis HPEXPIRE rather than by an application-side cleanup script, so there is nothing to count. The field stays in the return shape for backward-compatibility. The corresponding Prometheus counter `presence_stale_cleaned_total` is no longer registered.

4. **`keyspaceNotifications: true` scope is narrower.** Pre-fix, the option subscribed to whole-key `__keyevent@*__:expired` for `presence:{topic}` keys and emitted an empty `state` when one fired. Same shape in 0.5 (the per-topic hash whole-key expiry only fires when every field has expired, i.e. no live instances). Per-field expiry (a single crashed instance) does NOT trigger this notification; users disappear from `list()` / `count()` results lazily. If you need explicit per-field-expiry events, subscribe to `__keyevent@*__:hexpired` separately (separate Redis CONFIG flag).

5. **Falling back to single-instance.** If you can't upgrade Redis, switch to the in-memory `createPresence` plugin from `svelte-adapter-uws/plugins/presence`. This changes the storage and call contract: the bundled tracker is process-local and its roster reads are synchronous, while Redis operations require `await` and backend failure handling. Review the plugin's declarations and adapt the caller before replacing it.

If your app uses `createPresence` and you cannot upgrade Redis immediately, pin `svelte-adapter-uws-extensions` to the last 0.5.x release before this change.

### Replay backends consult `platform.checkSubscribe` before reading history

**What changed.** Every `replay()` implementation (Redis sorted-set, Redis streams, Postgres) now calls `platform.checkSubscribe(ws, topic)` first. On denial, it sends a single `{event:'denied', data:{code:<denial>, reqId}}` frame on `__replay:{topic}` and returns without reading the buffer. Pre-fix, an attacker could send a crafted `lastSeenSeqs` map and read history for a topic they could not subscribe to live.

**How to migrate.** Track denial separately from truncation: authorization failed, so automatic retries cannot make the cached content current. Preserve the denial code and request ID for support, mark the affected content stale, stop replay-dependent writes, and expose a visible, politely announced notice with an ordinary keyboard-accessible recovery link. Use your application's actual account/access route and localized copy.

Mount the notice before replay starts so later text updates are announced:

<!-- replay-denial-markup -->
```html
<p id="replay-notice" role="status" aria-live="polite" aria-atomic="true"></p>
<p id="replay-action" hidden><a href="/account">Review sign-in and access</a></p>
<section id="replay-content" data-stale="false" aria-describedby="replay-notice">Cached content</section>
```

<!-- replay-denial-consumer -->
```js
// One state/controller per topic. Set reqId when starting that topic's replay.
const replayState = { status: 'loading', reqId: 'resume-1', code: null, stale: true, canWrite: false };
const notice = document.querySelector('#replay-notice');
const action = document.querySelector('#replay-action');
const content = document.querySelector('#replay-content');
content.dataset.stale = 'true';

function onReplayFrame(event, data) {
  // An older replay response must not overwrite the current request's state.
  if (data.reqId !== replayState.reqId || event !== 'denied') return;
  Object.assign(replayState, { status: 'denied', code: data.code, reqId: data.reqId, stale: true, canWrite: false });
  content.dataset.stale = 'true';
  notice.textContent = 'Updates are unavailable because access was denied. Displayed content may be out of date. Review your sign-in and access before trying again.';
  action.hidden = false;
}
```

Bind replay-dependent editing controls to `canWrite`. Keep the notice and stale marker until a newly authorized replay or snapshot has actually completed; an old `end` frame or a restored WebSocket connection alone does not prove that content is current. Do not move focus when the notice appears. The link remains available in the normal tab order.

Custom platforms without `checkSubscribe` fail closed and receive a denial; implement the documented authorization hook before enabling replay.

### Tasks `idempotencyKey` is now namespaced by task name, with a 256-char cap

**In-flight cache entries become invisible after deploy.**

**What changed.** The cache key passed to `idempotency.acquire(...)` for `tasks.run` is now `'task:' + name + ':' + idempotencyKey` (was the bare `idempotencyKey`). Pre-fix, two tasks sharing one client-supplied key shared one cache slot, which let a privileged task's cached result leak to a public task. Both `tasks.run` and `tasks.enqueue` reject `idempotencyKey` longer than 256 characters; the underlying stores cap `acquire(key)` at 1024 chars as defense in depth.

**How to migrate.** No source change at call sites. In-flight cached entries from before the upgrade become invisible after deploy because the namespaced key does not match the old un-namespaced key. For Redis stores the old keys TTL out; for Postgres the cleanup interval handles them. Audit any code that supplies long `idempotencyKey` strings (request bodies, opaque tokens) and shorten them if they exceed 256 chars.

### Inbound bus envelopes are validated before republish

**What changed.** Every bus subscriber (`createPubSubBus`, `createShardedBus`, `createNotifyBridge`, `createCursor`) now gates inbound envelopes on raw byte size, topic shape, event shape, and a `__`-prefix denylist before republishing. Default `maxEnvelopeBytes` is 1 MB; default `allowSystemTopics` is `false` (secure-by-default - the wire-level `__`-subscribe gate alone does not cover bus-republish). The bus's own configured `systemChannel` (default `__realtime`) remains in an explicit allowlist so degraded / recovered events still flow.

**How to migrate.** No code change required for default deployments. If your application publishes envelopes larger than 1 MB on the bus, raise `maxEnvelopeBytes` explicitly:

```js
createPubSubBus(redis, { maxEnvelopeBytes: 4 * 1024 * 1024 });
createShardedBus(redis, { maxEnvelopeBytes: 4 * 1024 * 1024 });
createNotifyBridge(pg, { maxEnvelopeBytes: 4 * 1024 * 1024 });
createCursor(redis, { maxEnvelopeBytes: 4 * 1024 * 1024 });
```

If your app legitimately bus-relays user-defined `__`-prefixed topics (uncommon), opt back in:

```js
createPubSubBus(redis, { allowSystemTopics: true });
```

Topics longer than 256 chars or containing control characters are also rejected; review any code that constructs topic names dynamically.

---

## Required source changes

These won't run cleanly until you make the change.

### Runtime: Node.js 22+ required (was Node 20+)

**What changed.** `package.json#engines.node` moved from `>=20.0.0` to `>=22.0.0`. Tracks the adapter's bump, which in turn tracks `uWebSockets.js` v20.67.0 dropping Node 20 support upstream.

**How to migrate.** See the [adapter migration index](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/MIGRATION.md) for the native runtime requirements. Upgrade to Node 22 or later.

### Peer dependency on `svelte-adapter-uws` raised to `^0.5.0`

**What changed.** The peerDep range moved from `>=0.4.0` (0.4.x) to `^0.5.0`. `bus.wrap()` now binds adapter members (`maxPayloadLength`, `bufferedAmount`, `subscribe`, `unsubscribe`, `checkSubscribe`, `sendCoalesced`, `request`, `requestId`, `pressure`, `onPressure`, `onPublishRate`, `publishBatched`) unconditionally; an older adapter without these members crashes at wrap-construction time.

**How to migrate.** Upgrade the adapter first, then this package:

```sh
npm install svelte-adapter-uws@0.5 svelte-adapter-uws-extensions@0.5
```

See the [adapter migration index](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/MIGRATION.md) for adapter-side breaking changes.

### Postgres table prefix changed from `ws_` to `svti_`

**What changed.** All Postgres factories (`createReplay`, `createIdempotencyStore`, `createJobQueue`, `createTaskRunner`) now default to `svti_*` table names: `svti_replay`, `svti_replay_seq`, `svti_idempotency`, `svti_jobs`, `svti_tasks`. Primary key columns follow the `[tablename]_id` rule (`svti_replay_id`, `svti_jobs_id`, `svti_tasks_id`, `svti_idempotency_key`). The replay timestamp column was renamed `created_date` to `created_at`. JS-level field names on row objects are preserved via SQL `AS` aliases (`job.id`, `task.id`, `task.idempotency_key` are unchanged).

**How to migrate.** Pick one of:

Option A (zero-downtime, no SQL): override the `table` option on each module to keep the old names.

```js
createReplay(pg, { table: 'ws_replay' });
createIdempotencyStore(pg, { table: 'ws_idempotency' });
createJobQueue(pg, { table: 'ws_jobs' });
createTaskRunner(pg, { table: 'ws_tasks' });
```

Option B (rename in place):

```sql
ALTER TABLE ws_replay RENAME TO svti_replay;
ALTER TABLE ws_replay RENAME COLUMN id TO svti_replay_id;
ALTER TABLE ws_replay RENAME COLUMN created_date TO created_at;
ALTER TABLE ws_replay_seq RENAME TO svti_replay_seq;
ALTER TABLE ws_idempotency RENAME TO svti_idempotency;
ALTER TABLE svti_idempotency RENAME COLUMN key TO svti_idempotency_key;
ALTER TABLE ws_jobs RENAME TO svti_jobs;
ALTER TABLE svti_jobs RENAME COLUMN id TO svti_jobs_id;
ALTER TABLE ws_tasks RENAME TO svti_tasks;
ALTER TABLE svti_tasks RENAME COLUMN task_id TO svti_tasks_id;
ALTER TABLE svti_tasks RENAME COLUMN idempotency_key TO svti_idempotency_key;
```

### Presence `hooks` now includes `unsubscribe`

**What changed.** `presence.hooks` exports a `unsubscribe` hook in addition to `subscribe` and `close`. Required for correct single-topic leave when a client unsubscribes from a topic without disconnecting.

**How to migrate.** Update destructuring:

```js
export const { subscribe, unsubscribe, close } = presence.hooks;
```

### Sharded pub/sub bus and Redis Functions wrapper require Redis 7+

**What changed.** `createShardedBus` (uses SPUBLISH/SSUBSCRIBE) and `createFunctionLibrary` (uses Redis Functions) run `INFO server` on activate and throw on Redis < 7. No EVALSHA or PUBLISH fallback is provided.

**How to migrate.** On Redis 6 or older Valkey, use `createPubSubBus` instead of `createShardedBus` and use `redis.eval` directly instead of `createFunctionLibrary`. Upgrade Redis to 7+ to use the new modules.

### Pub/sub bus `systemChannel` delivery requires `bus.hooks.open`

**What changed.** `svelte-adapter-uws@0.5.0-next.21` closed the wire-level path that put connections into `__`-prefixed subscriber sets. Pre-next.21, the `svelte-realtime` client store wire-subscribed to `__realtime` and the server-side subscriber set was populated as a side effect; the pub/sub bus's auto-emitted `degraded` / `recovered` events reached every connected client through that membership. After the wire-gate change, nothing populated the subscriber set on the server, so the bus published into an empty set and clients never saw the events - any `{#if $health === 'degraded'}` banner was silently dead. `bus.hooks.open` (new in this release) puts every connection into `systemChannel`'s subscriber set via the platform-trust path (`platform.subscribe`), which intentionally bypasses the wire-level gate.

**How to migrate.** If you use `createPubSubBus` with a `breaker` and show a degradation banner, replace this open hook:

```js
// before
export function open(ws, { platform }) {
  bus.activate(platform);
}
```

to:

```js
// after
export const { open } = bus.hooks;
```

or, if your open hook does additional work:

```js
export async function open(ws, ctx) {
  await bus.hooks.open(ws, ctx);
  // ... other open-hook work
}
```

`bus.activate(platform)` still works for the subscriber-half; the difference is that `bus.hooks.open` ALSO subscribes the connection to `systemChannel`. If you set `systemChannel: null` or `false`, no migration is required - `bus.hooks.open` still activates the subscriber and skips the per-WS subscribe. Bump the `svelte-adapter-uws` peer minimum to `>=0.5.0-next.23` to also clear the cosmetic `[ws] subscribe denied topic=__realtime` console warn on every page mount; the `bus.hooks.open` fix itself works against any 0.5 adapter.

### Cursor delivery requires `tracker.attach(ws, topic, platform)`

**What changed.** Same regression class as the pubsub `systemChannel` issue above. `svelte-adapter-uws@0.5.0-next.21` closed the wire-level path that put connections into `__`-prefixed subscriber sets; pre-next.21, the client store's wire subscribe to `__cursor:{topic}` populated the subscriber set as a side effect. After next.21, the wire frame is denied; after next.23, the client does not send it. The cursor extension publishes to `__cursor:{topic}` from `update` / the bulk-flush tick / `remove`, but nothing else subscribed connections to that channel server-side, so every cursor frame fanned out into an empty subscriber set and cross-tab / cross-user cursors were silently dropped. `tracker.attach(ws, topic, platform)` (new in this release) owns membership via the platform-trust path (`platform.subscribe`), which intentionally bypasses the wire-level gate, and folds the snapshot send into the same call.

**How to migrate.** Call `cursors.attach(ws, topic, platform)` from your "join room" RPC (the same place you call `presence.join`), and `cursors.detach` with `cursors.remove` from your "leave room" RPC if the user stays connected:

```js
export async function joinBoard(ws, { topic, platform }) {
  await presence.join(ws, topic, platform);
  await cursors.attach(ws, topic, platform);
}

export async function leaveBoard(ws, { topic, platform }) {
  cursors.detach(ws, topic, platform);
  await presence.leave(ws, platform, topic);
  await cursors.remove(ws, platform, topic);
}
```

No `close`-hook change required: uWS releases all per-`ws` subscriptions on disconnect, so `cursors.remove(ws, platform)` in your `close` hook still handles cleanup. The legacy `cursors.hooks.subscribe` slot is now a no-op (the adapter's wire gate prevents it from ever firing); it stays exported for source-compat but new code should not rely on it.

### Presence wire shape on `__presence:{topic}` migrated to `state` / `diff`

**Only impacts apps with hand-rolled WebSocket clients consuming the wire directly.**

**What changed.** The `redis/presence` channel previously emitted `list` / `join` / `leave` / `updated` / `heartbeat` events. It now emits:

- `state` (sent once on subscribe to a single connection): payload is `{[userKey]: data}` - a flat snapshot.
- `diff` (broadcast to topic subscribers, microtask-batched): payload is `{joins: {[key]: data}, leaves: {[key]: data}}`. Same-tick joins+leaves on the same key collapse to the latest op; updates appear as a `joins` entry with the new data.
- `heartbeat` is unchanged.

The public JS API on `createPresence` is unchanged (`join`, `leave`, `sync`, `list`, `count`, `metrics`, `clear`, `destroy`, `hooks` keep their signatures). The cross-instance Redis pub/sub envelope on `presence:events:{topic}` is also unchanged. The `keyspaceNotifications: true` mode now emits an empty `state` event (was an empty `list` event) on hash expiry.

**How to migrate.** Apps with a custom WebSocket client decoding presence frames must swap their decoder from the four legacy event names to `state` / `diff`:

```js
switch (event) {
case 'state':
  state.clear();
  for (const k of Object.keys(payload)) state.set(k, payload[k]);
  break;
case 'diff':
  for (const k of Object.keys(payload.joins)) state.set(k, payload.joins[k]);
  for (const k of Object.keys(payload.leaves)) state.delete(k);
  break;
}
```

Apps using `svelte-realtime` get the new shape automatically. Apps using only the adapter's bundled in-memory `createPresence` plugin are unaffected; that plugin already used the new shape.

---

## Notable defaults and behaviors

These change observable runtime behavior. Most apps are unaffected; a few will notice.

### Postgres factories reject reserved-namespace table names

**What changed.** The `idempotency`, `jobs`, `replay`, and `tasks` factories now reject `table` values whose lowercase form starts with `pg_` or `information_schema` with an explicit "reserved Postgres schema" error. Pre-fix, these names passed the identifier-shape regex and could clash with Postgres internals.

**How to migrate.** Rename any custom `table` value that matches `pg_*` or `information_schema*` (extremely uncommon in practice). Standard prefixes are unaffected.

### Redis `ConnectionError` no longer leaks the URL password

**What changed.** When `new Redis(url, ...)` throws (DNS failure, malformed URL, bad TLS), the resulting `ConnectionError` message previously included the raw connection string with embedded password. The redis client factory now redacts the password segment to `***` via the new `shared/sensitive.js#redactConnectionUrl(url)` helper before interpolating into the error.

**How to migrate.** No source change. Error-tracker hooks and log pipelines that searched for the raw connection string must update their queries; the redacted form is `redis://:***@host:port`. Other URL forms (no userinfo, no password, query string with `@`, path-segment colons) pass through untouched.

### `replay()` end event data changed from `null` to `{ reqId }`

**What changed.** The end marker on `__replay:{topic}` now sends `{ reqId: undefined }` (or `{ reqId: 'some-id' }` when a correlation ID is passed) instead of `null`. The signature also accepts an optional `reqId` parameter: `replay(ws, topic, sinceSeq, platform, reqId?)`. A new `truncated` event is sent before replay messages when the buffer has been trimmed past the client's `sinceSeq`. (This change shipped in 0.4.0 but is repeated here because client-side decoders are commonly out of date.)

**How to migrate.** Update any client-side end-marker check from `data === null` to an object check. Handle or ignore the new `truncated` event in your replay store.

### `replay.publish()` storage failures throw `ReplayStorageError`

**0.5 only.** In 0.6 the storage failure resolves with a
[publish outcome](docs/replay-publish-outcomes.md). The catch below will
no longer handle it.

**What changed.** Storage failures in `publish()` (and `publishIdempotent` on the stream backend) now throw `ReplayStorageError` with the original error preserved on `.cause`. Pre-fix the underlying error propagated raw. Affects `redis/replay`, `redis/replay-stream`, and `postgres/replay`.

**How to migrate.** Any consumer that catches a specific underlying class (ioredis errors, `CircuitBrokenError`) must either catch `ReplayStorageError` and inspect `.cause`:

```js
try {
  await replay.publish(platform, topic, event, data);
} catch (err) {
  if (err instanceof ReplayStorageError) {
    const root = err.cause;
  }
  throw err;
}
```

Or set `localFanoutOnStorageFailure: true` on the factory to opt into a best-effort `platform.publish` fallback (pure live frames; durability is sacrificed):

```js
createReplay(redis, { localFanoutOnStorageFailure: true });
```

`publishIdempotent` always throws `ReplayStorageError` on storage failure even when this option is set, since silent fanout would break the exactly-once contract.

### `createCursor` defaults flipped to a 60Hz world-state tick

**What changed.** `throttle` defaults to `16` (was `50`) and `topicThrottle` defaults to `16` (was `0`). Out of the box the broadcast path is now a 60Hz world-state tick: each topic emits at most one bulk frame per 16ms window carrying the latest position for every cursor that moved.

**How to migrate.** No action for apps that want the new default. To restore previous behavior:

```js
// previous "every update broadcasts immediately" behavior
createCursor(redis, { topicThrottle: 0 });

// previous 50ms per-cursor floor
createCursor(redis, { throttle: 50 });
```

For high-density rooms (>200 active movers) raise `topicThrottle` to 33 (30Hz).

### Pub/sub bus auto-emits `degraded` / `recovered` system events

**What changed.** When `createPubSubBus` shares a circuit breaker with the rest of the extensions, the bus subscribes to the breaker and auto-emits `degraded` / `recovered` events on a configurable system topic (default `'__realtime'`). Replaces the manually wired `breaker.onStateChange` to `distributed.publish('__system', ...)` pattern that the README previously documented.

**How to migrate.** Remove any manual wiring of breaker state to a `__system` topic if you previously followed the README pattern. To disable auto-emission, set `systemChannel: null` or `false`. To use a different topic, set `systemChannel: 'my-status-topic'`. The `onDegraded` / `onRecovered` callbacks remain available for server-side reactions regardless. **Delivery to clients also requires wiring `bus.hooks.open` in your `hooks.ws.js`** - see [Pub/sub bus `systemChannel` delivery requires `bus.hooks.open`](#pubsub-bus-systemchannel-delivery-requires-bushooksopen) under Required source changes.

### Default `select` strips `__`-prefixed and sensitive keys on presence and cursor

**What changed.** The default `select` on `createPresence` and `createCursor` was the identity function in earlier 0.3.x. Since 0.4.0 it strips keys starting with `__` (e.g. `__subscriptions`, `remoteAddress`) and keys matching `/token|secret|password|auth|session|cookie|jwt|credential/i`. Repeated here because it remains the most common upgrade trip-hazard. Presence and cursor also warn once (per-process) if userData contains keys matching the sensitive-key pattern even when not selected. Notify bridge warns when payload approaches Postgres ~8000 byte NOTIFY limit.

**How to migrate.** If you relied on any of these fields in presence or cursor data, pass an explicit `select` function:

```js
createPresence(redis, { select: (ud) => ({ name: ud.name, role: ud.role, token: ud.token }) });
```

Treat the warnings as actionable: either rename the offending field, exclude it from upstream user data, or pass a custom `select` that intentionally retains it. Warnings do not throw or alter behavior.

### New parse-error counters

**What changed.** The Redis pub/sub bus and sharded pub/sub bus previously swallowed malformed envelopes silently on receive. They now bump a `pubsub_parse_errors_total` / `sharded_pubsub_parse_errors_total` counter so a stream of bad messages becomes observable in Prometheus. Not a code break per se, but alert thresholds that assumed zero parse errors must be updated.

**How to migrate.** Add the new counters to your dashboards next to the existing `notify_parse_errors_total` on `createNotifyBridge`. No source change.

---

## Cosmetic

Type-only changes, internal refactors, niche edge cases. No action required for most apps.

### Lua scripts reject non-numeric ARGV with `redis.error_reply`

**What changed.** Defensive `tonumber(x) ~= nil` checks were added at the top of every Lua script (`shared/scripts.js` CLEANUP/COUNT/COUNT_DEDUP/LIST, `redis/groups.js` JOIN, `redis/presence.js` JOIN/LEAVE, `redis/ratelimit.js` CONSUME/BAN, `redis/replay.js` PUBLISH, `redis/replay-stream.js` IDMP_PUBLISH/PUBLISH). Pre-fix, bypassing the JS validation layer (direct `redis.eval`, poisoned hash entries) would crash the script.

**How to migrate.** No source change for code that uses the public JS APIs. Code that calls `redis.eval` against extension scripts directly must pass numeric ARGV strings (`'1700000000'`, not `'now'`). Poisoned hash entries with non-numeric `ts` fields are now treated as stale rather than crashing iteration.

### `idempotency.acquire(key)` parameter renamed to `idempotencyKey`

**What changed.** The first argument of `idempotency.acquire(...)` and `idempotency.purge(...)` is now named `idempotencyKey` instead of `key`, matching the existing `idempotencyKey` option on the task runner.

**How to migrate.** Function-argument rename, transparent at call sites that pass positionally. Code that destructures the parameter name from a wrapper signature should update accordingly.

### `JOIN_SCRIPT` in groups returns `[status, ...liveMembers]`

**What changed.** Internal change since 0.4.0, but affects anyone calling the Lua script directly. The wire contract on the public groups API is unchanged.

**How to migrate.** If you do not call `JOIN_SCRIPT` directly via `redis.eval`, no action. Direct callers must read the array form.

---

## After upgrading

Run your test suite. Pay particular attention to:

- Custom WebSocket clients decoding `__presence:{topic}` and `__replay:{topic}` frames.
- Code that catches storage errors on `replay.publish()`.
- Postgres deployments that relied on `ws_*` table names.
- Redis deployments with versioned rate limiter keys (no action needed; old `ratelimit:*` keys expire on their own).
- Bus subscribers receiving envelopes larger than 1 MB.
- Tasks paths that pass long `idempotencyKey` strings (now capped at 256 chars).

Report regressions against the changelog entry the issue maps to.

# PostgreSQL support

For connection budgets, backups, failover and autovacuum, see
[PostgreSQL operations](./postgres-operations.md).

For replacing credentials, draining pools and preserving emergency access, see
[Database credential rotation](./credential-rotation.md).

For workload plans, statement I/O and maintenance measurements, see
[PostgreSQL query and maintenance evidence](./postgres-plans.md).

The supported server floor and the local integration baseline are PostgreSQL 16. The [CI support matrix](./ci-support.md) lists the upstream-supported majors that run the full database suites and the older majors that exercise the refusal contract. Use a current minor release and consult the [PostgreSQL support policy](https://www.postgresql.org/support/versioning/). Qualify provider-specific behavior with the same affected integration suites before deployment.

| Import suffix | Server floor | Additional requirement |
| --- | --- | --- |
| `postgres` | 16 | Ordinary PostgreSQL connection/pool access. |
| `postgres/replay` | 16 | Table/index access; schema creation privileges when automatic initialization is enabled. |
| `postgres/dead-letter` | 16 | Table/index access; schema creation privileges when automatic initialization is enabled. |
| `postgres/aggregate-generations` | 16 | Primary connection, row locks and durable WAL commits. See [aggregate reset generations](aggregate-generations.md). |
| `postgres/forget-jobs` | 16 | Row locks, transaction advisory locks and serial sequence access; deployment migrations or schema creation for automatic initialization. |
| `postgres/alarm-store` | 16 | Table/index access; schema creation privileges when automatic initialization is enabled. |
| `postgres/idempotency` | 16 | Table/index access; schema creation privileges when automatic initialization is enabled. |
| `postgres/tasks` | 16 | Table/index access and `SKIP LOCKED`; run the complete versioned migration before disabling automatic migration. |
| `postgres/jobs` | 16 | Table/index access and `SKIP LOCKED`; run the complete versioned migration before disabling automatic migration. No queue extension is required. |
| `postgres/notify` | 16 | A dedicated session for `LISTEN`; transaction-pooling proxies cannot preserve session subscriptions. |

All suffixes are under `svelte-adapter-uws-extensions/`. PostgreSQL versions below 16 are not supported.

## Read-only preflight

Before enabling stores, inspect the actual destination database. From this repository with dependencies installed and `DATABASE_URL` configured, run:

```sh
npm run preflight:postgres
```

The command issues only `SHOW server_version_num`, refuses a missing/malformed identity or a version below 16, and closes its single connection. Connection and query waits are bounded to five seconds. It prints the numeric server version and the tested baseline, never the connection URL. The standalone Postgres integration setup performs the same check before any store tests initialize tables.

For an application using the installed package, use the bounded read-only client check:

```js
import { createPgClient } from 'svelte-adapter-uws-extensions/postgres';

const database = createPgClient({
  connectionString: process.env.DATABASE_URL,
  autoShutdown: false,
  options: { max: 1, connectionTimeoutMillis: 5000, query_timeout: 5000, statement_timeout: 5000 }
});
try {
  const { serverVersionNum } = await database.check();
  console.log(serverVersionNum);
} finally {
  await database.end();
}
```

This verifies the server floor, not schema readiness, migration privileges, pool sizing, backup/restore, or proxy behavior. Apply the schema described by each store before using `autoMigrate: false`; version acceptance cannot replace those operational checks.

## Pool operation bounds

`createPgClient({ connectionString })` owns its pool and applies these defaults:

| Setting | Default | Scope |
| --- | --- | --- |
| `options.connectionTimeoutMillis` | `10000` | Maximum wait for pool checkout or a new connection. On owned pools, an `onConnect` hook has this same limit starting when the hook runs. |
| `options.query_timeout` | `30000` | Driver query read deadline after checkout. The statement [can have run](#after-a-query-timeout). |
| `options.statement_timeout` | `30000` | PostgreSQL execution deadline per statement. |
| `maxInFlight` | `100` | Total unsettled wrapper `query()` and `connect()` operations, including those of the replay store, which [wait for a slot](replay-topics.md#waits) instead of being refused. |

Each setting accepts `0` to disable its bound. Timeout values must be integers from `0` through `2147483647` milliseconds; `maxInFlight` must be a non-negative safe integer. Choose overrides for long migrations or deliberate long-running statements; finite deadlines are a behavior change from the driver's unlimited defaults. Pool checkout and query execution are separate phases, so a query can consume both budgets. Configure timeout opt-outs on the factory's `options`; node-postgres does not treat a per-query `query_timeout: 0` as an override of a positive pool default.

Admission happens before entering the driver queue. Excess calls reject with a `ConnectionError` whose `code` is `PG_CAPACITY_EXCEEDED`. A task that is already running is the exception: the task runner may renew its lease, start its next attempt, store its outcome and read the outcome of a worker that took the task over at the limit, so each running task can add up to two operations. So may the other stores for work that is done: the result or `abort()` of an idempotent call, `complete()`, `fail()` and `extend()` of a claimed job, the outcome of an alarm, and a dead letter. Each of them belongs to work that was admitted before. A wrapper you put around the client has to pass on the third argument of `query()` for this. Store and notification-bridge breakers leave dependency health unchanged for these local rejections and release a held half-open probe; they still count actual driver failures. A query holds admission through checkout and query settlement. `connect()` holds admission only until checkout settles; the caller then owns the lease and must release it. The driver's pool `max` still bounds checked-out connections. Direct calls through `client.pool`, acquired-client queries, and standalone `createClient()` sessions bypass wrapper admission. Owned timeout defaults also apply to standalone sessions.

A supplied `pool` retains its original settings and lifecycle. Its default `maxInFlight` is `0`; opt into admission with `createPgClient({ pool, maxInFlight: 100 })`. Configure `connectionTimeoutMillis`, `query_timeout` and `statement_timeout` on the original `pg.Pool` before passing it in. `options` does not reconfigure that pool, and `end()` leaves that pool open. If a connection string is also supplied for `createClient()`, the standalone connection uses the supplied `options`. TCP keepalive defaults to enabled with a 30000 ms initial delay for standalone connections in both pool modes. Set `keepAlive: false` to disable it, or set `keepAliveInitialDelayMillis` to change the delay.

### After a query timeout

A statement that is rejected with `query timed out` can have run: PostgreSQL may
have executed it before the deadline, with only the reply lost. After a timeout
outside a transaction the owned pool resets the connection. What PostgreSQL had
not received yet is dropped, so the statement cannot commit after a newer one
that a new connection confirmed. It can still run later in these cases:

- It had reached the database machine before the deadline.
- A proxy in between, such as PgBouncer, a load balancer or a TLS tunnel,
  delivers it late. So does the operating system after the server process was
  killed.
- The connection closes the ordinary way: a pool you hand in, your own `Client`
  or `stream` option, the native driver, a Unix socket, a `createClient()`
  session, a checkout you release without its error, and a checkout with pg's
  `pipeline` option.

For a write that must not go back, compare a version column:

```sql
UPDATE settings SET theme = 'dark', version = version + 1
WHERE user_id = 42 AND version = 7;
```

Inside a transaction nothing is committed without a `COMMIT`. If the `COMMIT`
itself times out, it can still arrive after a read that did not see the result.
Repeat such work only with a unique or [idempotency key](extensions/idempotency.md),
so that a second run changes nothing.

The reset can get lost as well. PostgreSQL then keeps the session, with its
connection slot and advisory locks, until TCP keepalive notices. New connections
of an owned pool therefore set `tcp_keepalives_idle` to 60, `tcp_keepalives_interval`
to 10 and `tcp_keepalives_count` to 3, which ends such a session within two
minutes if it was idle. One that still has a reply to deliver stays until the
operating system gives up on that reply, which takes about 15 minutes on Linux
by default. Lower values of the server or role stay. If `options` names one of the
three (`options: '-c tcp_keepalives_count=9'`), none is set. Your `onConnect` hook
runs afterwards and can change them. This takes one round trip per new connection,
within the limit of `connectionTimeoutMillis`. The settings are not sent over a
Unix socket, to a pooler recognized by port `6432` or `6543`, its host name or
`pgbouncer=true`, to an endpoint of Amazon RDS Proxy
(`*.proxy-*.rds.amazonaws.com`), which would then
[stop sharing the connection](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/rds-proxy-pinning.html),
or with `preparedStatements: false`. Use that option if your proxy has a host name
of its own. Other pools: see the
[connection budget](postgres-operations.md#connection-budget).

### PgBouncer startup parameters

The owned client's default `statement_timeout` is sent as a PostgreSQL startup parameter. PgBouncer rejects unsupported startup parameters in both session and transaction modes, including this one in its default configuration. A plain owned factory can therefore fail with `08P01: unsupported startup parameter: statement_timeout`. See [PgBouncer startup parameter handling](https://www.pgbouncer.org/config.html#ignore_startup_parameters).

For a proxy route, configure a finite execution deadline on the actual backend login role, reconnect existing backend sessions, and omit the factory startup parameter:

```sql
ALTER ROLE application_runtime SET statement_timeout = '30s';
```

```js
const runtime = createPgClient({
  connectionString: process.env.DATABASE_PROXY_URL,
  preparedStatements: false,
  options: { statement_timeout: 0 }
});
const { rows } = await runtime.query('SHOW statement_timeout');
// Verify the expected server deadline before admitting application traffic.
```

Here `statement_timeout: 0` omits that startup parameter; it does not clear a role/database default. The factory still supplies its 10-second connection deadline, 30-second query-read deadline and 100-operation admission bound. PostgreSQL applies [role defaults at login](https://www.postgresql.org/docs/16/sql-alterrole.html); if PgBouncer forces a backend user, configure that role. Verify `SHOW statement_timeout` through every application route and test a server-cancelled statement. Merely adding `statement_timeout` to PgBouncer's `ignore_startup_parameters` discards it without installing an execution limit; a client read timeout alone does not establish server cancellation.

Set `preparedStatements: false` when PgBouncer transaction pooling has
`max_prepared_statements = 0` or when avoiding named statements on RDS Proxy.
The default is `true`. With it disabled, `query()`, checkouts from `connect()`
and standalone clients from `createClient()` omit the statement name and keep
the bound values. A checkout restores naming on `release()`. Direct calls to
the underlying `pool` bypass the wrapper.

Use a separate direct/session route for deployment migrations and runtime `autoMigrate: false` through transaction pooling. Notification bridges still require their own direct/session route. A session-mode proxy also needs the startup-parameter adjustment for `createClient()`; supply the corresponding standalone `options` when wrapping an external pool.

Run `npm run test:integration:pgbouncer` for the isolated native proxy regression. It verifies rejection under the default proxy configuration, runtime store readiness/writes with the documented configuration, inherited role deadlines, server cancellation and standalone clients in both modes, plus notification startup, delivery and owned shutdown through the session route and the refusal of both bridge modes through the transaction route. Host ports and the Compose project can be overridden with `INTEGRATION_POSTGRES_HOST_PORT`, `INTEGRATION_PGBOUNCER_SESSION_PORT`, `INTEGRATION_PGBOUNCER_TRANSACTION_PORT` and `INTEGRATION_COMPOSE_PROJECT`.

### Caller cancellation and deadlines

`query(textOrConfig, values, { signal })` and `connect({ signal })` accept an `AbortSignal`. `AbortSignal.timeout(ms)` provides a caller deadline; pass `undefined` as `values` when a query has no positional values. A pre-aborted signal rejects before driver admission. Abort rejects with the signal's original reason and removes its listener.

Cancellation stops the caller's wait. It does not cancel SQL, remove a queued checkout from node-postgres, roll back a transaction, or free admission early. A cancelled query can still execute and commit. Before retrying a write, reconcile its durable result or use an idempotency key. An abandoned checkout is returned exactly once when the driver eventually acquires it. A successfully returned lease remains the caller's responsibility even if the signal later aborts.

The wrapper reserves admission until the actual driver operation settles, including after caller cancellation. A custom external pool that never settles can therefore consume its configured capacity permanently; new operations fail fast at the bound. Keep native pool deadlines enabled to terminate real driver waits. Circuit-breaker wrappers observe timeout or cancellation rejections and can open while abandoned work is still accounted for. Redis clients have their own command and teardown deadline settings; see [Redis connection options](extensions/redis.md).

### Pool metrics

Pass the existing Prometheus registry as `metrics`. Labels use only the fixed operation names `query` and `connect`, result classes, and rejection reasons; SQL, connection strings and caller identifiers are excluded.

| Metric | Meaning |
| --- | --- |
| `postgres_operations_in_flight{operation}` | Actual unsettled wrapper work, including cancelled caller waits. |
| `postgres_pool_waiters` | Driver checkout queue depth at scrape time; shared pools are counted once per returned gauge. |
| `postgres_pool_connections{state}` | Native connections in fixed `active` and `idle` states, including direct pool checkouts. |
| `postgres_pool_capacity` | Sum of configured pool connection limits. |
| `postgres_operation_duration_seconds{operation,result}` | Underlying settlement latency in seconds; result is `ok`, `error` or `timeout`. |
| `postgres_operation_timeouts_total{operation}` | Recognized driver checkout, query-read and server statement timeout failures. |
| `postgres_admission_rejected_total{operation,reason}` | Capacity rejection or caller cancellation; reason is `capacity` or `aborted`. |

Duration and timeout metrics follow actual settlement, so an aborted caller can leave the in-flight gauge positive without producing a duration observation yet. Driver queue depth also includes direct use of the underlying pool. Metrics are optional; the uninstrumented path does not read a clock or scrape pool state.

If a metric of your own registry throws, queries and checkouts still settle with the result or error of the database. The first failure of each metric is reported as [`EXTENSIONS-ERR-POSTGRES-POOL-METRICS`](errors.md#extensions-err-postgres-pool-metrics).

Pool gauges count each native pool once per returned gauge, including registry facades such as `{ ...metrics }` and facades that share only some instruments. They omit ended or collected pools, clean up collected registration handles without requiring a scrape, and exclude unavailable fields on custom pool implementations. A checked-out client remains active after the wrapper's connect operation has settled; use these gauges for pool utilization rather than the wrapper in-flight count. Pool names and connection strings are never labels.

Operation durations declare explicit seconds buckets `[0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60]`, independently of registry defaults. The upper bounds cover the default checkout plus query deadlines; durations above 60 seconds remain in `+Inf`. A custom registry bucket cap must allow at least 14 bounds for this instrument.

## Notification sessions and shutdown

`createNotifyBridge()` needs a persistent PostgreSQL session. Use a direct database DSN or a PgBouncer pool configured in **session** mode. Transaction and statement pooling cannot preserve `LISTEN` subscriptions or session-scoped advisory locks. A transaction-pooled DSN may still be suitable for ordinary application queries after separate deployment migrations and with runtime stores using `autoMigrate: false`, but it must not be reused for this bridge. Pass a separate direct/session DSN alongside an external query pool when the two routes differ.

The bridge confirms each new session, including reconnects, before listening
for application traffic or taking an advisory lock. It listens on a private
`svti_notify_probe_*` channel, sends one `pg_notify` through the ordinary
`query()` route while the session is idle, and waits for that notification.
A healthy probe costs a `LISTEN`, one pool round trip and an `UNLISTEN`.

Reserve one free pool slot and one admission on the query route during startup.
One five-second deadline covers admission, checkout, the query and receipt.

| Probe result | Effect on startup and the breaker |
| --- | --- |
| Send still pending at the deadline | The bridge abandons the attempt with a `ConnectionError`. The breaker counts this like any unanswered query. |
| Notification never arrives or the route is read-only | `activate()` rejects with a `ConnectionError` coded `PG_NOTIFY_SESSION_UNSTABLE`. The bridge closes the session without taking an advisory lock. The breaker ignores this routing failure. |
| Admission refused with `PG_CAPACITY_EXCEEDED` | The breaker ignores the refusal and returns a half-open probe lease. |

For `PG_NOTIFY_SESSION_UNSTABLE`, check whether transaction or statement pooling
returned the listening backend to the proxy before delivery. A rejected probe
can leave its private listener on that backend until recycling. Nothing else
sends to that channel.

Also check that the query and session routes reach the same database and
server. A read-only route such as a hot standby cannot send `pg_notify`. The
driver error is available as `cause`. With `autoReconnect`, the bridge retries
at its reconnect interval and recovers after you correct the DSN.

Each active bridge consumes one standalone database session outside `pool.max`. In both `multiListener: 'all'` and `'advisory'`, N replicas with B bridges consume N x B additional sessions. Advisory election reduces active LISTEN consumers to one per lock, while every follower retains a session to attempt the lock. Budget pooled connections, these dedicated sessions, administrative access, migrations and other services against the server/proxy connection limits. Reconnects wait for the old session to close before creating its replacement.

Initialize in the adapter's awaited `init({ platform })` hook, before WebSocket traffic is served. Await the Redis bus first when using advisory mode, then await `bridge.activate(bus.wrap(platform))`. Startup resolves once the dedicated session is established and confirmed, and either LISTEN succeeds or another advisory session owns the lock. A connection or setup failure rejects in both modes, including a socket error emitted before the connect, lock or LISTEN promise settles; a healthy follower is not a startup error. Concurrent activation calls share work.

PostgreSQL delivers notifications at most once. Changes committed before LISTEN, during a disconnect or during a leader handover cannot be replayed by the bridge. Load current state from the tables when a client subscribes or resumes.

In `multiListener: 'all'` mode, restoring LISTEN sends a [recovery notice](extensions/notify.md#recovery-after-a-lost-connection) on every tracked local application topic and up to 8192 recently forwarded topics per recovery (up to 16384 across stacked recoveries). This includes the first successful LISTEN after failed startup. If clients subscribed before a first LISTEN that simply came late, only the topics they held at that moment get the notice. New traffic and replacing the platform leave pending recovery intact. Use `gapTopics` to filter the combined list or provide a fixed list. In `'advisory'` mode, every possible leader must supply a complete catalog across workers. The leader calls a provider without arguments.

Only the affected worker asks its clients to reload. Local delivery through `deliverReceived` preserves recipient authorization and the application's publish allowance. Each bridge spaces rounds at least ten seconds apart. Bridges scanning the same platform object combine overlapping notices within a one-second window. For [one channel per tenant](operations/multi-tenant.md#postgres-listennotify), restrict each bridge to the topics its channel feeds.

The bridge retries a failed topic provider while LISTEN is active, with a delay that grows from 100 ms to 30 seconds. After five consecutive failures it emits `EXTENSIONS-ERR-POSTGRES-NOTIFY-GAP-TOPICS` once for that recovery round. The failure record names the channel and reason and omits the provider's error text. Both Redis buses treat a queued recovery notice as a successful publish when there are no local subscribers.

Owned `createPgClient({ connectionString })` instances stop registered bridges and task runners, cancel their timers, wait up to five seconds for unstarted task claims to return to the queue, close every tracked `createClient()` session, then close the pool. `await pg.end()` waits for all of this, and repeated calls share the same shutdown. The existing `sveltekit:shutdown` registration invokes the same cleanup unless `autoShutdown: false` is set. Call `await bridge.deactivate()` to stop a bridge independently. Shutdown interrupts startup waits; a late connect or LISTEN result cannot reactivate the bridge. New standalone sessions and bridge activation are refused after owned shutdown begins.

An externally supplied `pool` remains caller-owned: wrapper `end()` closes neither the pool nor its standalone sessions. It only waits, for up to five seconds, until destroyed task runners have returned their unstarted claims. In your application shutdown hook, await each `bridge.deactivate()`, the wrapper's `end()` and each manually created standalone client's `end()` before awaiting the external `pool.end()`. Do not create a new standalone client only to close it. Pool checkout leases still require the caller's `release()` before a pool can finish closing.

Reconnect and election operations never overlap within one bridge. Failed connections use a jittered delay from `reconnectInterval` up to twice that baseline; `0` requests immediate retries. Both intervals must fit the native timer maximum of `2147483647` ms, and jitter is capped at that maximum. Healthy advisory followers poll at `pollInterval`; a leader checks liveness without repeatedly acquiring its already-held advisory lock. A retry waiting on its jitter timer is not bypassed by election polling. `autoReconnect: false` stops automatic retries after loss; an explicit awaited `activate()` can retry. Keep the owned connection/query deadlines enabled, or provide equivalent finite standalone options when using an external pool, so backend waits have a deadline.

## Schema transitions and readiness

The [schema transition manifest](./postgres-schema.v1.json) describes the
changes from 0.5.10 to 0.6. Applied migrations are recorded in
`svti_schema_migrations` in the configured schema. PostgreSQL 16 is the minimum
server for every store. `ready()` is a check and rejects while PostgreSQL is
away; the store works again on its own. Do not await it in `init` if the server
should [start without PostgreSQL](extensions/notify.md#starting-while-postgresql-is-away).

| Store | Change from 0.5.10 | Initialization with `autoMigrate: true` | Startup gate |
| --- | --- | --- | --- |
| Replay | Adds event `user_id`, unique identity and retention indexes, sequence `epoch` with default 0 (the store writes a random value per seq space), sequence `last_used_at`, `vacant_until` for vacant topic generations, and `caller_floor` plus `<table>_next_seq` for caller-numbered topics. | First store operation or `ready()`. | Await `store.ready()`. |
| Idempotency | Adds `user_id`, `tenant_id`, `owner_token` and tenant/user index. | Starts at construction. | Await `store.ready()`. |
| Jobs | Adds nullable trace columns, nonnegative attempts, consistent claim timestamps and the version 3 `claim_token`. Stop workers of an earlier release before version 3. | First store operation or `ready()`. | Await `queue.ready()`. |
| Tasks | Adds nullable trace columns, `user_id` and user index, the identity stamp, the `<table>_receipts` table for `enqueueOnce()` receipts, and `<table>_pending` with statement triggers and the deferred release trigger for atomic queue limits under concurrent claims. Version 10 installs `<table>_admit` for pending tasks and three indexes for `list()`. | Starts at construction. | Await `runner.ready()` before producers and handlers. |
| Dead letter | New PostgreSQL store in this release series. | First store operation or `ready()`. | Await `store.ready()`. |
| Alarms | New PostgreSQL store in this release series. | Starts at construction. | Await `store.ready()` before scheduling. |
| Erasure jobs | Stores durable erasure intents and progress. | First store operation or `ready()`. | Await `store.ready()`. |
| Cluster erasure | Stores worker ownership, pending requests and receipts. | First store operation or `ready()`. | Await `store.ready()` before [starting workers](extensions/erasure.md#confirm-erasure-on-every-worker). |
| Aggregate generations | Stores the shared erasure counter and per-topic marks. | First store operation or `ready()`. | Await `store.ready()`. |

Every durable store exposes `ready()` and `status()`. With automatic migration
enabled, readiness migrates and validates the schema. If the ledger holds every
version of the store's table and the catalog matches, it only reads and takes no
migration lock, so a server with finished tables starts while another one
migrates. A ledger outside the current schema does not count. With
`autoMigrate: false`, readiness issues only catalog reads: required columns, types, nullability,
defaults, primary keys, valid indexes, CHECK expressions, operation privileges
and serial-sequence privileges must match. When a ledger exists, readiness also
verifies its selected table's versions and checksums; grant runtime SELECT on
the ledger. Compatible manually provisioned schemas may have no ledger.

While tables are unfinished, one server at a time migrates and the others wait. `ready()` returns
its connection to the pool between two tries and rejects with `55P03` 60 seconds
after the last version any server added to the ledger. An ordinary operation
or `recheck()` that meets a store still waiting for the lock rejects with `55P03` after five
seconds, and the start goes on. A table that another session holds exclusively
for five seconds rejects them all. A health check that awaits `ready()` or
`postgresReadiness()` waits with the start, so give it a time limit of its own.

Readiness rejects unknown required columns, CHECK constraints, unique indexes,
foreign keys and exclusion constraints because they can reject valid store writes.
This conservative policy also rejects required extra columns with automatic defaults.
Extra columns must be nullable ordinary columns without defaults, identity or
generated expressions; ordinary nonunique indexes are allowed.

Migration
checkpoints permit already installed constraints from this package's later known
versions, so complete manual provisioning and interrupted upgrades remain adoptable.
Ordinary operations with automatic migration disabled
retain their existing behavior; explicitly await readiness before traffic.

`status()` returns `{ state, error }`, where state is `idle`, `checking`, `ready`
or `failed`. Concurrent readiness calls share work. Schema, data and privilege failures are latched for ordinary operations, including retention ticks; they reject the stored error without repeating DDL.

A migration statement (index build, constraint validation or column change) cancelled by the statement deadline is latched the same way: retrying it under the same thirty-second bound would rebuild the same work on every attempt, so run `migrate()` with a measured `statementTimeoutMs` instead. A concurrent index build that has scanned the table and then hits the five-second lock deadline while waiting for older transactions to finish is latched too, since the next attempt would drop and rebuild the index; end the long-running transaction (`pg_stat_activity` shows it) or run `migrate()` with a larger `lockTimeoutMs`. After repairing the cause, explicitly retry `ready()` or recreate the store.

Recognized temporary admission, connection (including `EAI_AGAIN` name resolution and `ECONNABORTED`), resource, transaction, shutdown, lock deadline before an index build scans the table, driver read deadline and catalog-query deadline failures return to `idle`; the next operation retries the resumable migration through the same single flight, with exponential backoff from 100 ms to five seconds.

Successful readiness is cached for that store instance. Use
`validateSchema(client, { store, table })` for a fresh read-only validation, with
a ten-second bound per catalog operation. This is a point-in-time check, not a
continuous availability guarantee.
It checks the declared schema and direct privileges, not deployment-specific
trigger behavior or row-level security policies.

Use `client.check({ timeoutMs: 5000 })` for a bounded server preflight returning
`{ serverVersionNum }`. `postgresReadiness(client, stores)` checks the server,
then awaits every store and reports all store failures in an `AggregateError`.
Notification bridges retain their separate awaited `activate()` gate for their
dedicated session and LISTEN/election.

### Separate deployment and runtime roles

Run migrations with an owner/deployment role before starting runtime stores:

```js
import { createPgClient, migrate, postgresReadiness } from 'svelte-adapter-uws-extensions/postgres';
import { createJobQueue } from 'svelte-adapter-uws-extensions/postgres/jobs';

const deployment = createPgClient({ connectionString: process.env.DATABASE_MIGRATION_URL });
try {
  await migrate(deployment, { store: 'jobs', table: 'svti_jobs' });
} finally {
  await deployment.end();
}
// Grant the runtime role access to jobs, its sampler, sequence and
// migration ledger before running the application code below.
const runtime = createPgClient({ connectionString: process.env.DATABASE_URL });
const jobs = createJobQueue(runtime, { autoMigrate: false });
await postgresReadiness(runtime, [jobs]);
```

Choose a `store` from `replay`, `idempotency`, `jobs`, `tasks`, `forget-jobs`,
`forget-cluster`, `aggregate-generations`, `dead-letter` or `alarm-store`.
The `postgres/forget-jobs` import provides both erasure stores. Migrate
`forget-jobs` for `createForgetJobStore` and `forget-cluster` for
`createForgetClusterStore`.

`table` defaults to the documented store table. Keep the same
table names and `search_path` in deployment and runtime. Grant the runtime role
schema USAGE and required table DML, plus USAGE or UPDATE on serial sequences;
grant SELECT on an existing migration ledger, without DDL ownership. Use a direct/session-pooled
connection for migrations because migration coordination uses a session lock.
This requirement also applies to default `autoMigrate: true` initialization,
which uses the same migration path and session timeout settings. Custom clients
must expose `connect()` with a dedicated `query()` / `release(true)` checkout;
a query-only client is insufficient for automatic initialization.

### Runtime grants

The deployment role owns the schema, store tables, indexes and migration ledger.
Use a distinct login for runtime, grant schema `USAGE` without `CREATE`, and
start stores with `autoMigrate: false`. Readiness requires these privileges:

| Relation (default name) | Runtime table privileges |
| --- | --- |
| Replay events `svti_replay` and counters `svti_replay_seq` | SELECT, INSERT, UPDATE, DELETE (plus EXECUTE on `svti_replay_next_seq` if `PUBLIC` execute is revoked) |
| Jobs `svti_jobs` and sampler `svti_jobs_sampler` | SELECT, INSERT, UPDATE, DELETE |
| Aggregate counters `svti_aggregate_generations` and marks `svti_aggregate_generations_marks` | SELECT, INSERT, UPDATE |
| Erasure intents `svti_forget_jobs` | SELECT, INSERT, UPDATE, DELETE |
| Cluster worker ownership `svti_forget_cluster`, requests `svti_forget_cluster_requests` and erased documents `svti_forget_cluster_documents` | SELECT, INSERT, UPDATE |
| Tasks `svti_tasks`, enqueue receipts `svti_tasks_receipts`, capacity counters `svti_tasks_pending` and sampler `svti_tasks_sampler` | SELECT, INSERT, UPDATE, DELETE and EXECUTE on `svti_tasks_admit` |
| Idempotency `svti_idempotency` | SELECT, INSERT, UPDATE, DELETE |
| Dead letters `svti_dead_letter`, erasure fences `svti_dead_letter_purges`, scope counts `svti_dead_letter_scopes` and sampler `svti_dead_letter_sampler` | SELECT, INSERT, UPDATE, DELETE |
| Dead-letter page cursors `svti_dead_letter_pages` | SELECT |
| Alarm schedules `svti_alarms` | SELECT, INSERT, UPDATE, DELETE |
| Alarm authority `svti_alarms_generations` and counts `svti_alarms_counts` | SELECT, INSERT, UPDATE, DELETE |
| Alarm watermarks `svti_alarms_floors` | SELECT, INSERT, UPDATE |
| Alarm executions `svti_alarms_executions` | SELECT, INSERT, UPDATE, DELETE |
| Migration ledger `svti_schema_migrations` | SELECT |

Grant `USAGE` (or `UPDATE`) on the owned serial sequences for replay, jobs,
erasure intents, cluster requests and dead letters. For `forget-cluster`, the
sequence belongs to `svti_forget_cluster_requests.sequence`. Keep all three tables
and the sequence logged, with an ascending sequence, `NO CYCLE` and `CACHE 1`.
Substitute configured names and grant only the stores in use.
Readiness checks the sampler privileges even when metrics are disabled.

Replay and dead-letter cleanup select rows with `FOR UPDATE SKIP LOCKED`, so
`UPDATE` is required even though their public event operations insert and delete
rather than updating stored payloads. The dead-letter scope-count triggers run as the
writing role, so a role that changes dead-letter rows also needs its grants on
`svti_dead_letter_scopes`. Test readiness and maintenance through the
actual runtime login: testing with the owner or superuser can conceal missing
grants. Trigger behavior and row-level policies still need application tests.

### Observing schema and sweeps after startup

Every PostgreSQL store exposes `status()` and `recheck()`. Read `status()` freely on an admin or health endpoint. It returns the latest initialization or completed schema observation without querying PostgreSQL. Do not serialize `status().error` verbatim to an HTTP response: when initialization failed before a catalog comparison completed, `error` is the raw driver `Error` and can carry enumerable driver properties; project safe fields such as `state`, `name` and `code` instead. Call `await store.recheck()` after DDL, or on an operator's request, to compare the live catalogs, grants and ledger. A confirmed difference resolves to `{ state: 'failed', error }`. A successful comparison returns `{ state: 'ready', error: null }`. If the connection or a catalog query fails before the comparison completes, the call rejects and the previous observation stays available. A refresh uses read-only queries with either `autoMigrate` setting and concurrent refreshes on one store share the same pass.

`postgresReadiness(client, components)` checks connectivity, initialization and any previously observed store failure. Pass `{ recheck: true }` as its third argument to refresh all selected stores. A component that supplies only `ready()` still uses that method. Ordinary operations keep their existing initialization behavior.

The task runner and idempotency store also expose `sweepFailures()`. This returns a snapshot keyed by sweeps that are currently failing. The task runner tracks `dispatch`, `recovery` and `cleanup`. The idempotency store tracks `cleanup`. Each entry contains the fixed name `PostgresSweepError` and the latest five-character SQLSTATE, or `null` when unavailable. The entry clears after that sweep completes a pass successfully, including a pass that finds no work. Skipped sweeps (including cleanup passes that did not win the advisory lock) keep their preceding state. This accessor uses the work already being performed and issues no catalog queries. An empty object indicates no observed failure streak. Each call returns fresh objects.

### Versioned migration behavior

`postgresMigrations({ store, table })` returns the versioned SQL and SHA-256
checksums. Version 1 establishes the existing baseline and additive columns;
version 2 adds constraints and replay uniqueness.

Replay version 3 adds the
sequence table's `last_used_at`, seeded from each topic's newest event; version 4
adds `vacant_until` and partial index `idx_<table>_vacant_expiry` for expiring
vacant topic generations; version 5 adds `caller_floor` and `<table>_next_seq`
for caller-numbered topics; version 6 builds the partial index `idx_<table>_in_use`
of the topics in use, so that a new topic does not read the records of dropped ones.

Tasks version 4 replaces the version 3 pending index with `idx_<table>_pending_scope`
for dispatch. Version 6 adds `idx_<table>_pending_age` for the oldest pending task.
Version 10 builds `idx_<table>_list_recent`, `idx_<table>_list_named` and
`idx_<table>_list_failed` concurrently for [task listings](extensions/tasks.md#live-observation)
and runs `ANALYZE` on the table, because the name index is on a hash without statistics.
It also installs `<table>_admit`, which runs with the rights and the `search_path`
of its caller. Your own triggers and row policies on the task and receipt tables
therefore find their tables as they do when you insert a row yourself. `enqueueOnce()`
writes the receipt and its task in one statement, so an `AFTER` trigger on either
table sees both rows. A repeat or a conflict tries the same insert first, so a
trigger or policy on the receipt table can still refuse the call. A call refused
by a limit, and a repeat while the queue is full, insert nothing and fire no
trigger, not even a statement trigger. Readiness
refuses the function if it has a `search_path` or another setting of its own.
`enqueue()` and `enqueueOnce()` call it once to take the producer locks, check
the limits and insert, so no producer holds the table lock while it waits for its
client. If the server or role defaults to another isolation level than READ
COMMITTED, the function changes nothing and the runner repeats the call in a READ
COMMITTED transaction. An erasure gives its pending capacity back at commit and
does not hold up producers for other users before that.
If you disable automatic migrations, apply the full migration before runtime
readiness. Earlier migration checksums stay valid.

Dead-letter version 3 adds
the tenant/user erasure-fence
table and its expiry index; version 5 adds the capture-key columns, their unique
receipt index and `data_bytes`. Dead-letter version 6 adds the cursor identity table (runtime SELECT) and ordering indexes for all records and for one exact topic.

Alarm-store version 3 adds
[ordered generation authority](./alarm-generations.md) and version 4 adds retained
executions.

Jobs version 3 adds `claim_token UUID`, gives each row claimed at
that moment a token no worker holds, and checks that a row has a token exactly
while it is claimed; idempotency remains at version 2.

Idempotency states are
`pending`/`committed`; task states are `pending`/`running`/`committed`/`failed`.
Jobs and tasks require nonnegative attempts. Job claim timestamps must both be
null or both present with expiry at or after claim time. Replay's unique
`(topic, seq)` index replaces its redundant nonunique index. Invalid existing
rows or duplicate identities require deliberate operator reconciliation;
migrations never delete or rewrite them to make validation succeed.

The ledger columns are `table_name`, `store`, `version`, `checksum` and
`applied_at`, with primary key `(table_name, version)`. A replay ledger entry
also covers its `_seq` companion; an alarm entry covers `_generations` and `_executions`.
Migrations are serialized per database/schema
with bounded advisory-lock polling; checking [finished tables](#schema-transitions-and-readiness)
needs no lock. Each version is recorded only after its
schema validates; checksum drift, gaps, future versions and missing tables
after an applied migration fail closed. Restore the ledger with its stores.
Validation uses schema names and catalogs, without persisting relation OIDs.

DDL uses separate autocommit statements, allowing `CREATE INDEX CONCURRENTLY`.
CHECK constraints are added `NOT VALID` before validation. Interrupted work can
be retried; an invalid concurrent index is rebuilt only when its name, owning
table and shape match the expected index. Conflicting objects are refused.
Earlier successful statements can remain after a later failure; migration is
not an all-or-nothing transaction.

Every migration uses a dedicated checkout, with a ten-second checkout deadline,
a default five-second lock deadline and a default thirty-second statement
deadline. An automatic start waits [longer for other servers](#schema-transitions-and-readiness). Override `lockTimeoutMs` and `statementTimeoutMs` with positive finite
integer millisecond values up to `2147482647`; migration bounds cannot be disabled.
Driver query deadlines allow one additional second for server errors. The
checkout is destroyed on success or failure so session locks and settings
cannot leak into runtime queries; one that only read returns to the pool. Busy tables can make a bounded migration fail;
rehearse DDL on a restored copy and schedule a suitable deployment window.
Large tables should use explicit deployment migrations with measured bounds,
then runtime `autoMigrate: false`. Automatic initialization uses the migration
defaults above even if the pool's query or statement timeout is longer.

### Existing replay and idempotency tables

Alongside the [jobs/tasks migration](../MIGRATION.md#jobs-and-tasks-tables-gain-trace-columns-tasks-gain-erasure-identity),
these additions show the historical nullable-column transition. Use `migrate()`
for the complete schema, constraints and indexes. Names below are the
defaults; substitute each configured table name, including replay's `_seq`
companion. Fresh dead-letter and alarm stores need their complete README schemas,
not just an `ALTER TABLE` fragment.

```sql
ALTER TABLE svti_replay ADD COLUMN IF NOT EXISTS user_id TEXT;
CREATE INDEX IF NOT EXISTS idx_svti_replay_user ON svti_replay (user_id);
CREATE INDEX IF NOT EXISTS idx_svti_replay_created_at ON svti_replay (created_at);
ALTER TABLE svti_replay_seq ADD COLUMN IF NOT EXISTS epoch BIGINT NOT NULL DEFAULT 0;
ALTER TABLE svti_idempotency ADD COLUMN IF NOT EXISTS user_id TEXT;
ALTER TABLE svti_idempotency ADD COLUMN IF NOT EXISTS tenant_id TEXT;
ALTER TABLE svti_idempotency ADD COLUMN IF NOT EXISTS owner_token TEXT;
CREATE INDEX IF NOT EXISTS idx_svti_idempotency_user ON svti_idempotency (tenant_id, user_id);
```

These additions preserve old values; they do not infer ownership. Historical
null identity columns need trusted application backfill or expiry before erasure
can cover those records. Do not invent owner tokens for an in-flight old writer.
Stop old idempotency producers, drain their pending ownership windows, and
reconcile retained results before the new token-aware writers take over.

### Mixed versions, downgrade and restore

Additive SQL is not proof of mixed-writer safety. The rehearsal verifies old
jobs/tasks rows and column-only readers, plus preserved replay sequence values
and idempotency results. It does not certify concurrent old/new worker binaries.
Old idempotency writers do not honor the new owner token; old replay reset/resume
code does not honor epochs, and old replay writers give a new topic epoch 1
instead of a random one. Keep one compatible writer cohort for those stores.
There is no automatic down migration. Most added columns, indexes and tables can
stay, but the 0.5 job queue cannot claim jobs while `claim_token` exists, and an
earlier 0.6 prerelease refuses a table whose ledger has versions it does not know.
Stop producers, drain active work, stop every worker and run the statements for
the way [back to 0.5](../MIGRATION.md#postgresql-back-to-05) or
[back to 0.6.0-next.66](../MIGRATION.md#postgresql-back-to-060-next66). Then
revert dependants in the order in the
[migration guide](../MIGRATION.md#rollback-and-fleet-compatibility).

Restore replay events together with their sequence/epoch table. Restoring only
one can reuse sequence numbers or claim history that is absent. Restore dead
letters with their tenant/user erasure fences, and reapply erasures newer than
the backup before retrying deliveries. Old dead-letter writers do not honor
these fences: stop them and drain in-flight deliveries before downgrade. Restore task
rows with their fence, attempt, status, input/result and idempotency mappings
from a coordinated application recovery point. A database restore cannot undo
external side effects: reconcile payment/email/job outcomes before retrying
work. New alarm and dead-letter tables have no old PostgreSQL implementation;
preserve them and define application reconciliation instead of deleting data
as a downgrade shortcut. Backup freshness, RPO and RTO require a measured host
restore drill; this package's disposable tests do not establish them.

To rehearse a rejected migration, follow the
[failed-migration tabletop](./postgres-operations.md#failed-migration-tabletop).
For backup scope, coupled restore groups and the read-only verification command,
see [Storage recovery](./recovery.md).

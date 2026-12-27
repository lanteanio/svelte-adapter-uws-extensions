# PostgreSQL operations

[Package overview](../README.md) | [PostgreSQL setup and support](./postgres-support.md) | [Storage recovery](./recovery.md)

Use the deployment's own connection limits and restore measurements when planning
capacity and rehearsing a [failed migration](#failed-migration-tabletop).

## Connection budget

By default, `createPgClient()` creates a pool. Count each pool once per worker
thread or process that creates it. If several clients use the same external
pool, count that pool only once. node-postgres opens at most `options.max`
pooled connections, 10 when unset. Store queries, retention passes, task and job
operations, automatic migration and the notification startup probe all check
out from that pool. Each active notification bridge and each `createClient()`
session the application opens holds one more connection outside it.

For W workers, each with clients whose pool limits sum to P, B active bridges
and S standalone sessions, the application needs

```text
application = W x (P + B + S)
```

connections. During a rolling deploy old and new workers overlap, so use the
surge count: W = steady workers + surge workers. The server must also hold the
deployment migration connection (one per running `migrate()`), administrative,
monitoring and backup logins, and its reserved slots:

```text
max_connections >= application + migrations + administration
                   + superuser_reserved_connections + reserved_connections
```

Streaming replication senders are limited by `max_wal_senders` instead.

Leave headroom for a replica that reconnects before the server has noticed the
old session's loss. For an idle session that takes up to two minutes on the
pools that `createPgClient()` creates, and by default about two hours on others. For a pool
you hand in and for `createClient()` sessions set `tcp_keepalives_idle`,
`tcp_keepalives_interval` and `tcp_keepalives_count` on the server or role, for
example to 60, 10 and 3. See [after a query timeout](./postgres-support.md#after-a-query-timeout). Advisory election does not reduce the budget: every follower
keeps its session to retry the lock.

Behind PgBouncer the budget splits in two. Every application connection is a
PgBouncer client connection, so `max_client_conn` must cover `application` plus
any other clients of the same PgBouncer. The server's `max_connections` then
covers PgBouncer's server pools instead of the application: for each database
and user pair its `default_pool_size` (or the database's `pool_size`) plus
`reserve_pool_size`, capped by `max_db_connections` where that is set, plus
every login that bypasses PgBouncer, such as direct migration and
administrative connections:

```text
max_client_conn >= application + other PgBouncer clients
max_connections >= sum over database/user pairs of
                     (pool_size + reserve_pool_size), or max_db_connections
                   + direct migrations + administration
                   + superuser_reserved_connections + reserved_connections
```

A session-mode pool pins one server connection to each client connection for
as long as the client stays connected, so its pool size must reach the number of
clients routed to it: every notification bridge, every `createClient()` session
and every migration that runs through it, and, when the query route is in
session mode too, every pooled connection, including the one that sends the
notification startup probe. Clients beyond the pool size wait in PgBouncer's
queue up to `query_wait_timeout`. A transaction-mode route shares its
`default_pool_size` server connections per database and user among all of its
clients. Notification bridges and migrations always need the session route; see
[notification sessions](./postgres-support.md#notification-sessions-and-shutdown).

## Backup, WAL archiving and point-in-time recovery

The [storage recovery guide](./recovery.md) defines the restore groups and the
read-only verifier; a logical dump alone gives a recovery point only at dump
time. For a recovery point between dumps, run continuous WAL archiving with a
base backup, as described in
[continuous archiving and PITR](https://www.postgresql.org/docs/16/continuous-archiving.html),
or the managed provider's equivalent. Every store table, the replay sequence
table, the alarm generation and retained-execution tables and `svti_schema_migrations` live in one
database, so a single recovery target restores them consistently; keep them in
one database and one backup set. A point-in-time restore is still a restore:
stop writers, run the verifier, and reconcile effects outside the database as the
recovery guide describes before traffic resumes. Record the archive's measured
lag as the bound on data loss, and the measured restore duration as the
recovery time.

## High availability and failover

Point the DSN at one writer endpoint that the HA tooling moves to the new
primary (a DNS name, virtual IP or provider endpoint). Every store writes, and
`pg_notify` and the migration ledger need a primary, so none of them can run
against a read replica. During a failover, queries fail with connection errors
that the store breakers count; pooled connections that broke are discarded and
replaced on later checkouts. The error is a `ConnectionError` with the code
`CONNECTION_FAILED`, also when a connection ends just as it is handed out. After
it nobody knows whether a write is stored, because PostgreSQL may have done it
and only the answer got lost. `enqueue()` of the job queue or the task runner,
or an `INSERT` of your own, can store its row twice when you repeat it. Look
first whether the row is there, or give it a unique key and ignore the conflict.
Safe to repeat are reads, `clear()`, `clearTopic()`, `migrate()`, and calls
that carry a key: [`enqueueOnce()`](durable-enqueue-receipts.md) of the task
runner, its `run()` with an `idempotencyKey` and an idempotency store, and
`add()` of the dead-letter store with a `key`.

Automatic migration retries connection failures, including temporary name
resolution while the endpoint moves. Notification bridges reconnect, confirm the new session and LISTEN again; advisory locks die
with the old primary, so one follower takes leadership. Notifications committed
during the switch are not delivered, as for any reconnect.

With asynchronous replication a failover can lose transactions the old primary
had already acknowledged. Treat such a failover like a restore to the promoted
standby's last replayed transaction: replay sequences, task and job state and
idempotency results can be behind what clients and other systems observed.
Synchronous replication (`synchronous_commit` with a synchronous standby) avoids
that loss at the cost of commit latency; choose it explicitly per deployment.

## Autovacuum and retention ownership

The stores delete expired and surplus rows in bounded background passes; see
[retention cleanup](./postgres-retention.md). Those passes only delete rows.
Reclaiming the space, keeping statistics current and preventing transaction ID
wraparound remain the server's autovacuum work, owned by the database operator.
Replay, idempotency, jobs and tasks tables receive steady inserts and deletes, so
monitor their dead tuples, last autovacuum time and table growth, and tune
per-table autovacuum thresholds where the server defaults fall behind. The
[query and maintenance evidence](./postgres-plans.md) shows how to measure this
for a workload. Do not run `VACUUM FULL` on a live store table: it takes an
exclusive lock that blocks every store operation on that table until it ends.

## Failed-migration tabletop

1. Rehearse against an isolated restored copy and the exact candidate tarball.
   Pause producers and retention workers. Save the source snapshot and schema.
2. Inject a missing-column or denied-DDL failure. Await every store's `ready()`
   gate and keep application readiness false on rejection.
3. Inventory committed DDL: automatic initialization issues separate statements,
   so a later failure can leave earlier additions in place. Do not assume an
   all-or-nothing migration or drop a data-bearing table because a drift error
   mentions a conflicting object. Correct the schema/privileges deliberately.
4. Correct the cause, retry `migrate()` and re-run the startup gates. Failed
   `ready()` calls are retryable. Validate old records and a new operation before admitting
   traffic; inspect role, index and storage errors rather than overriding them.
5. If validation fails, stop the candidate and follow the
   [downgrade boundaries](./postgres-support.md#mixed-versions-downgrade-and-restore).
   Retain the error, artifact/lockfile digests, applied statements and
   recovery decision as incident evidence. Exclude credentials and payload data.

The live `test/integration/postgres/migration-readiness.test.js` regression covers
old replay/idempotency schemas and the failed-schema/disabled-migration boundary.
The [packed rehearsal](../MIGRATION.md#executable-rehearsal) covers both automatic
and documented manual jobs/tasks upgrades. Run both on the actual PostgreSQL
version before deployment; neither substitutes for a host restore drill.

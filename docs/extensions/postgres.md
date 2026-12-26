# Postgres client

[All capabilities](../../README.md#what-is-in-the-box) | [Public imports](../public-entries.md)

Factory that wraps [pg](https://github.com/brianc/node-postgres) Pool with lifecycle management. Use `await pg.check()` for the server preflight and `await postgresReadiness(pg, stores)` before traffic. Every durable store has `ready()`, a query-free `status()`, and a read-only `recheck()` for post-boot schema changes. The task runner and idempotency store expose active maintenance failures and their SQLSTATE through `sweepFailures()`. A deployment role can apply versioned DDL with `migrate(pg, { store, table })`; runtime stores with `autoMigrate: false` validate schema and privileges when `ready()` is awaited. See [schema transitions and readiness](../postgres-support.md#schema-transitions-and-readiness). Two construction modes:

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
import PgDriver from 'pg';
import { createPgClient } from 'svelte-adapter-uws-extensions/postgres';

const connectionString = process.env.DATABASE_URL;
export const pool = new PgDriver.Pool({ connectionString });
export const pg = createPgClient({ pool, connectionString });
// pg.end() leaves pool open. await pg.end(), then pool.end() when the last user has stopped.
```

### Options

| Option | Default | Description |
|---|---|---|
| `connectionString` | - | Required unless you pass `pool`. TypeScript accepts `process.env.DATABASE_URL` directly. Without a pool, a missing or empty value throws at construction. |
| `pool` | - | An existing `pg.Pool` to wrap. When provided, `autoShutdown` defaults to `false` and `end()` never closes the pool. Pass `connectionString` alongside `pool` if you also need `createClient()`. |
| `preparedStatements` | `true` | Set to `false` to omit statement names through PgBouncer with tracking disabled or RDS Proxy. Parameter binding stays enabled. |
| `autoShutdown` | `true` (owned pool) / `false` (wrapped pool) | Call `end()` on `sveltekit:shutdown`. Only an owned pool is closed. |
| `options` | 10s checkout; 30s query/statement | Owned pool deadlines; each accepts `0` to disable. Supplied pools keep their settings. See [pool bounds, cancellation and metrics](../postgres-support.md#pool-operation-bounds) for `maxInFlight` and `metrics`. |

### API

| Method | Description |
|---|---|
| `pg.pool` | The underlying pg Pool (provided or owned). |
| `pg.preparedStatements` | Whether wrapper queries retain prepared statement names. |
| `pg.query(textOrConfig, values?, { signal }?)` | Run a query. An optional signal cancels the caller wait; SQL can still execute. |
| `pg.connect({ signal }?)` | Acquire a dedicated pooled connection with error redaction on checkout and query. Call `release()` as usual. When the connection ends before that, the next statement on it rejects; nothing else reports it, so use `createClient()` for `LISTEN`. With `preparedStatements: false`, release restores statement naming before returning the client to the pool. |
| `pg.createClient()` | New standalone pg.Client. With an owned or supplied pool, standalone connections default to `keepAlive: true` and `keepAliveInitialDelayMillis: 30000` unless overridden. Throws when only `pool` was provided - pass `connectionString` alongside `pool` to enable this path. Add an `error` listener before `connect()`: without one, Node ends the process when the connection drops. |
| `pg.end()` | Drain accepted [replay writes](../replay-topics.md#waits) before closing an owned pool and remove the `sveltekit:shutdown` listener. Allow up to five seconds for task runners to return unstarted claims. With an external pool, the same five-second grace period covers pending replay writes and the pool stays open. |

### Schema conventions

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

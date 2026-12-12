# Durable alarm store

[All capabilities](../../README.md#what-is-in-the-box) | [Public imports](../public-entries.md)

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

The realtime layer owns timers and recovery; the store runs no background loop. Reserve with `nextGeneration(topic)`, then await `set(topic, at, meta, generation)`; it returns false for stale reservations. `get(topic)` and `due(now)` include exact decimal-string generations. `delete(topic, generation)` cancels only that current generation, preventing old writes from resurrecting cancelled alarms. `clear()` removes schedules and invalidates reservations while retaining generation history and retained executions. Before a handler runs, `claim(topic, generation)` atomically moves the schedule into retained execution storage and returns `{ attempt }` (null when already claimed or replaced); `complete` and `fail` settle only that exact attempt, and failures keep the original row with `errorClass: 'handler'` but no error text. PostgreSQL caps unresolved executions at 100000 per wire-topic tenant and Redis caps them per namespace. A full scope refuses the claim with `ALARM_CAPACITY` and keeps the schedule. Redis and PostgreSQL compact retired generation watermarks into 256 durable buckets. For existing Redis alarm namespaces, stop older writers before upgrading and call `compactHistory()` to reclaim settled history. Operators page `executions({ limit, after })`, read `getExecution(topic, generation)` and retry explicitly with `requeue(topic, generation, attempt, { at })`, which keeps the generation and increments the next attempt; a `claimed` record left by a crash needs `allowAbandoned: true`. Nothing expires or replays on its own; restrict these operator calls to trusted administrators, since topics and metadata carry tenant scope. See [generation contracts, executions, storage layout, rollout and recovery](../alarm-generations.md).

Options: `keyPrefix` (Redis; stacks with the client prefix) / `table` (Postgres; default `svti_alarms`), `dueBatch` (max alarms swept per poll, default 100), `autoMigrate` (Postgres, default true), `breaker`, `metrics`. Requires a realtime build that claims through `claim` and settles with `complete`/`fail`; stop old topic-only writers before adoption.

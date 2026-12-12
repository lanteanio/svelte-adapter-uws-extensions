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

### Schedule and claim alarms

Realtime owns timers and recovery. The store runs no background loop.

| Operation | Effect |
| --- | --- |
| `nextGeneration(topic)` | Reserve a generation, then await `set(topic, at, meta, generation)`. A stale reservation returns `false`. |
| `get(topic)` and `due(now)` | Read schedules with exact decimal-string generations. |
| `delete(topic, generation)` | Cancel only that current generation. Older writes cannot revive a cancelled alarm. |
| `clear()` | Remove schedules and invalidate reservations. Keep generation history and retained executions. |
| `claim(topic, generation)` | Atomically move the schedule into retained execution storage before the handler runs. Returns `{ attempt }` or `null` if already claimed or replaced. |
| `complete` and `fail` | Settle only that attempt. Failures keep the original row with `errorClass: 'handler'` and no error text. |

PostgreSQL permits 100000 unresolved executions per wire-topic tenant and
Redis applies the limit per namespace. A full scope refuses the claim with
`ALARM_CAPACITY` and keeps the schedule.

Both backends compact retired generation watermarks into 256 durable buckets.
For existing Redis namespaces, stop older writers before upgrading and call
`compactHistory()` to reclaim settled history.

### Recover retained executions

Retained executions do not expire or replay automatically. Restrict these
operations to trusted administrators because topics and metadata carry
tenant scope.

1. Page through `executions({ limit, after })`.
2. Inspect `getExecution(topic, generation)`.
3. Retry with `requeue(topic, generation, attempt, { at })`. It keeps the
   generation and increments the next attempt. A `claimed` record left by
   a crash needs `allowAbandoned: true`.

See [generation contracts, executions, storage layout, rollout and recovery](../alarm-generations.md).

### Options

| Option | Default | Scope |
| --- | --- | --- |
| `keyPrefix` | `'alarm:'` | Redis only. Stacks with the client prefix. |
| `table` | `svti_alarms` | PostgreSQL only. |
| `autoMigrate` | `true` | PostgreSQL only. |
| `dueBatch` | `100` | Maximum alarms per poll. |
| `breaker` and `metrics` | Optional | Both backends. |

Stop old topic-only writers before adoption. Use a Realtime build that
claims through `claim` and settles with `complete` and `fail`.

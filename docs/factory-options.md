# Factory option checks

[Package overview](../README.md) | [Migration guide](../MIGRATION.md#factory-options-refuse-values-they-cannot-honor) | [Release history](../CHANGELOG.md)

Every factory checks its options when it is called, on the same terms as the adapter checks its own:

- **An unrecognized key warns and is ignored.** One `console.warn` names every unknown key and, when one is close enough, the documented key it was probably meant to be: `[extensions] unknown createPresence option(s): hearbeat (did you mean 'heartbeat'?) - not recognized by createPresence and ignored. ...`. It never throws, so an options object written for a newer version still starts an older one. A factory constructed many times with the same options (a group per room) warns once for the same set of unknown keys, not once per call.
- **A recognized key with an invalid value throws at construction.** The error names the option and what it accepts. When it describes the input, it reports its kind, such as `redis presence: keyspaceNotifications must be true or false - got a string of 5 UTF-16 code units.` Pass the boolean `false` to disable notifications. A string from the environment needs converting first.
- **Credential errors report the kind of input and omit its value.** This applies to Redis `url` and `options`, Postgres `connectionString`, `options` and `pool`, and capability cookie `secret` and `previousSecret`. Those options can contain a password, TLS key or signing key.

  For a URL object, pass `url.href`. Otherwise the error reads `redis client: url must be a string - got an instance of URL. The value is not shown because this option can carry a credential.`

  If the driver cannot parse the URL, the error reads `redis: failed to create client (ERR_INVALID_URL); the url is not shown because it can carry a credential`. Percent-encode special characters such as `#`, `/` or `?` in passwords.

- **Rate limiters report an invalid `keyBy` result by kind.** An object, function or symbol can contain user data, and the refusal can repeat on every message.

- **`undefined` and `null` both mean "not set"** and take the default. The one exception is the pub/sub `systemChannel`, where `null` turns the health events off. Breakers and metrics registries accept any falsy value as "none", as they always did.
- **Shared options follow the adapter's in-memory plugins.** Presence, cursor, groups and the rate limiter use the same validation and defaults for options they share. A rate-limit `keyBy` result also produces the same key. Cursor `viewport` and `backpressure` check nested keys. A nested `null` counts as unset and an unknown key warns with its section, for example `viewport.paddng (did you mean 'viewport.padding'?)`.

  Groups default to 1,000,000 members. A full group refuses a join before calling `onJoin`. A join can still end full after `onJoin` if a concurrent join fills the group before the atomic join or the instance reaches its local member cap.

  Presence `heartbeat: 0` is the exception. It disables heartbeats in memory. Redis presence rejects it because heartbeats renew each local entry's Redis TTL. Without renewal, present users would disappear from the shared roster after `ttlSeconds` seconds.

- **Timer intervals stay within Node's timer range.** Node stores a timer delay in a signed 32-bit integer and turns anything above 2147483647 ms into a 1 ms loop, so an option that paces a timer refuses a larger value (for a seconds option, its millisecond equivalent; for a value whose fraction paces a timer, such as a lease renewed at a third of its length, that derived delay). Presence `heartbeat` and `topicThrottle` and cursor `throttle` and `topicThrottle` are refused above it too, as the in-memory plugins refuse them.
- **Lifetimes Redis receives as an expiry are whole milliseconds** (whole seconds where Redis takes seconds). Redis refuses a fractional PX or EXPIRE argument, so a value such as `ttlMs: 1500.5` used to fail every write that set it. The rate limiters round their expiries up instead, so a fractional interval or block works there.

TypeScript declarations list each factory's accepted keys; the checks give a JavaScript caller the same answer at startup.

## A lifetime and its heartbeat

Some entries live for a limited time in Redis and are renewed by a heartbeat. If the heartbeat is not shorter than the lifetime, they expire between two beats, and people who are connected disappear for part of the time.

| Factory | Lifetime | Renewed every |
|---|---|---|
| [`createPresence`](./extensions/presence.md#options) | `ttlSeconds` (90 s) | `heartbeat` (30 s) |
| [`createConnectionRegistry`](./extensions/registry.md#options) | `ttlSeconds` (90 s) | `heartbeat` (30 s) |
| [`createTopicBroadcast`](./extensions/topic-broadcast.md) | `presenceTtlMs` (three heartbeats) | `heartbeat` (10 s) |
| [`createPublishRateAggregator`](./extensions/publish-rate.md#options) | `staleAfter` (12 s) | `publishInterval` (5 s) |
| [`createClusterClock`](./extensions/clock.md#options) with a `leader` | `leaderTtlMs` (three intervals) | `intervalMs` (30 s) |

- **Set only one of the two.** The other keeps its default if that fits. If not, a heartbeat becomes a third of the lifetime, or a lifetime becomes three heartbeats. The clock is the exception: `leaderTtlMs` does not change `intervalMs`, which also sets how often the clock measures.
- **Two values that contradict each other throw at construction**, for example `redis presence: heartbeat (30000 ms) must be shorter than ttlSeconds (20 s)`.
- **If you set both, make the lifetime three heartbeats long.** Then one lost beat does no harm.
- **To shorten a lifetime on running servers, deploy twice.** In a rolling deploy, a server with the short lifetime misses the others between their long heartbeats, and somebody connected to both can disappear for everybody. So first deploy the shorter heartbeat with the lifetime you have now, for example `{ heartbeat: 6000, ttlSeconds: 90 }`. Once every server has it, deploy `{ ttlSeconds: 20 }`. With a single deploy, these gaps end when every server has the new value.

A short lifetime means more heartbeats, and each presence heartbeat sends the list of every room to its viewers. A long heartbeat keeps the people of a crashed server on the list for longer.

## Callbacks

A callback that tells the application about an event, such as `onError`, `onTrip`, `onStateChange` or `onDegraded`, may be async. It is called at once and nobody waits for it. A failure in it does not stop the server, so handle it inside the callback. These are also logged: [group hooks](./errors.md#extensions-err-groups-event-hook), [`onCommit` of a publish through a Redis bus](./errors.md#extensions-err-publish-on-commit), [publish-rate listeners](./errors.md#extensions-err-publish-rate-listener), [methods of a custom circuit breaker](./errors.md#extensions-err-breaker-callback), [task state listeners](./errors.md#extensions-err-postgres-tasks-state-listener) and [relay handlers](./extensions/crdt.md#relay-handlers).

A callback whose result is used at once, such as `keyBy`, `select`, `identify`, `forgetUserId`, `shardKey` or `mapTopic`, must be synchronous. A promise counts as a wrong result, and its rejection is ignored. Where only true or false is asked for, a promise counts as yes: `hasTopic` and an admission rule written as a function. The `isLeader()` of a cluster clock is the exception: a promise counts as no and is [logged once](./errors.md#extensions-err-clock-leader-promise), because otherwise every instance would lead.

## Redis plugin capacity

### Redis presence grace and capacity

`createPresence` accepts `grace` in milliseconds and defaults to immediate leave.
Export `presence.hooks.close` or forward the full close context to it.

On a holdable close, the worker atomically replaces its generation field in
`presence:user:{<topic>}:<userKey>` with a `grace:<owner>` lease. Redis sets a
TTL of `grace` and keeps a colocated witness in `presence:grace:{<topic>}:<userKey>`.
The public roster and pending field TTLs follow the remaining lease. A hold
survives a worker restart and expires on Redis.

Snapshots, `list()`, `count()` and the holding worker's heartbeats still include
the member. Heartbeats leave its TTL untouched. Reconnecting with the same key
on any worker retires the held leases atomically without a leave/join pair.
A later intentional leave then broadcasts immediately across the cluster.

Pass the wire-visible roster key to `presence.releaseHeld(topic, key)`, including
any `__conn:user:` prefix. It returns true when this instance ends an existing
hold. A live participant or an absent hold returns false.

Unless the client requested leave, presence can be held after close codes 1000, 1001, 1005, 1006, 1011, 1012 and 1014. When the adapter exports `mayHoldAfterClose` from `svelte-adapter-uws/connection`, its rule also holds a 1013 tagged by the runtime for recovery. Explicit leave, unsubscribe and user erasure end presence immediately. Anonymous identities leave on close.

`maxConnections` defaults to 1,000,000 per presence instance. Each live participant connection occupies one slot. After it disconnects, each held room entry occupies one slot. A new participant displaces the oldest hold first, then the oldest live participant. The Redis tracker caps its local connection map at 10,000,000 entries even if you configure a higher eviction threshold.

Redis presence checks `maxTopics` at construction using the in-memory plugin's rule. A positive integer produces one warning and has no effect on Redis because a shared room can still have members on other workers. An invalid value such as `0` throws before any warning.

### Redis cursor capacity

`createCursor` accepts `maxConnections` for local cursor identities and `maxTopics` for local rooms containing movers. Each defaults to 1,000,000 per cursor instance. The Redis tracker caps its local identity map at 10,000,000 entries even if you configure a higher eviction threshold. On pressure, the oldest identity releases its positions and viewport reports, or the oldest mover room releases this instance's positions. Peer-owned cursors in the room survive. An evicted socket that still holds its native tap can observe the room and gets a new identity on its next move. `maxTopics` also bounds the viewport reports of each connection: a report for a new room at capacity replaces that connection's oldest report.

### Redis rate limiter eviction options

`createRateLimit` applies the in-memory plugin's validation rules at construction. `maxBuckets` and `evictionSample` require positive integers. `onEvict` requires a function. Invalid values throw before any warning for that option. Valid values produce one warning per option and have no effect on Redis. Expiry and the Redis server's memory policy control the shared bucket keyspace. Other workers can cause server eviction, so the Redis limiter cannot supply an authoritative per-instance eviction callback.

# Redis relay metrics

[Package overview](../README.md) | [Public entry points](public-entries.md)

Both buses expose these additional metrics when their existing `metrics` option
is enabled. Replace `<bus>` with `pubsub` or `sharded_pubsub`.

| Metric | Type | Labels | Unit |
|---|---|---|---|
| `<bus>_relay_attempts_total` | Counter | `outcome`: `success`, `error`, `breaker_open` | Relay envelopes |
| `<bus>_messages_local_only_total` | Counter | `reason`: `backend_error`, `breaker_open`, `envelope_oversized`, `queue_full`, `deactivated`, `expired` | Logical messages |
| `<bus>_relay_duration_seconds` | Histogram | None | Seconds per Redis flush |
| `<bus>_relay_queue_envelopes` | Gauge | `state`: `queued`, `in_flight` | Retained envelopes |
| `<bus>_relay_queue_bytes` | Gauge | `state`: `queued`, `in_flight` | Encoded UTF-8 bytes |
| `<bus>_relay_oldest_age_seconds` | Gauge | None | Oldest retained envelope age |

An envelope can carry several logical messages. One wire batch of ten messages
therefore contributes one successful attempt when Redis accepts it. If Redis
refuses that envelope, it contributes one error attempt and ten messages without
a confirmed relay. Per-command pipeline errors count only the failed envelopes;
a rejected whole pipeline leaves every envelope in that flush unconfirmed.
Breaker refusals count attempted envelopes but produce no backend duration.

`messages_local_only_total` counts messages already accepted by the local publish
path whose Redis relay was not confirmed. It does not count socket recipients or
prove that every remote recipient missed the message: a lost reply can follow a
successful Redis publish. `backend_error` includes that ambiguous case as well as
explicit backend refusals. `deactivated` records queued relays discarded when the
bus closes. An oversized ordinary publish retains its local delivery and counts
`envelope_oversized`; an oversized `publishBatched`, or one the relay queue cannot
admit, rejects before delivery and increments the separate
`*_batch_rejected_total` (`reason`: `oversized`, `serialize`, `queue_full`)
instead. Explicit `relay: false`
messages are intentional local delivery and do not increment these gap counters.

Duration starts immediately before Redis submission and ends at settlement. It
excludes the coalescing wait and reports seconds, including rejected flushes.
The histogram declares explicit seconds buckets
`[0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10]`, independently
of registry defaults. Durations above 10 seconds remain in `+Inf`. These metrics never label
payloads, topics, channel names, error messages or user identifiers. With metrics
disabled, relay duration does not read the clock.

## Bounded admission and draining

Each bus normally retains at most 8,192 relay envelopes and 8 MiB of their encoded
UTF-8 payloads, counting queued and submitted envelopes until Redis settles them.
An envelope within `maxEnvelopeBytes` but larger than 8 MiB is admitted only when
the queue is empty; it occupies the queue alone until its submission settles.
The retained byte ceiling is therefore `max(8 MiB, maxEnvelopeBytes)`.
This bounds payload retention; it is not an exact JavaScript heap budget. A new
`publish`, `batch`, coalesced or wire envelope that would exceed either limit is
withheld from Redis after its local delivery; its logical messages count as
`queue_full`, and the burst diagnostic reports the loss once per overload
episode, even without metrics. The episode ends, and the report re-arms, when
every retained envelope has settled and the queue is empty; envelopes admitted
while chunks keep it occupied do not re-arm it.

`publishBatched` reserves room for every envelope of the call (one per shard
channel on the sharded bus) before any local delivery. A call that does not fit
behind the retained work throws `RangeError` without delivering anything and
counts `*_batch_rejected_total{reason="queue_full"}`; it can be retried once the
queue drains. A sharded-bus call whose envelopes together exceed
`max(8 MiB, maxEnvelopeBytes)`, or that needs more than 8,192 envelopes, is
refused the same way on every attempt, even on an idle queue. Split such calls.
Queue pressure does not fail the backend breaker. Refused envelopes are not
retried or replayed. Reconcile from durable
application state when missed events matter.

If local delivery itself throws, the reserved relays are withdrawn, so no peer
receives a call this instance did not deliver. This includes a call whose
delivery shuts the bus down before it throws. A call that returns keeps its
relays. An error thrown by an `onCommit` callback does not withdraw them, since
delivery is already done.

One FIFO chunk runs at a time, preserving admission order for each channel.
Every subsequent chunk yields through the timer queue.

| Chunk limit | Behavior |
| --- | --- |
| 256 envelopes | The next envelope waits for the next chunk. |
| 1 MiB | Conservative UTF-8 accounting may yield smaller chunks. One larger envelope gets its own chunk if it fits the configured envelope cap. |

On both buses, pending envelopes expire after five seconds, even
while a prior submission is stalled. The sharded bus checks each envelope
again when it gets a shared Redis execution slot and before following a
redirect. Expiry drops only the remote copy, counts
`expired`, and puts the affected topic on the gap-notice queue. A submission
already handed to Redis keeps its reservation until the client settles it.

Owned Redis clients retire a timed-out connection before settling its work.
An external client needs the same property to bound driver-side retention: a
promise timeout on its own can leave commands queued in the Redis driver.
One slow shard holds the next chunk for every channel of that bus; throughput is
bounded by one chunk per Redis round trip.

Standard Cluster publishing keeps successive chunks on the same master while its
connection is ready. This preserves order on a healthy cluster link. If the
master leaves the pool, the bus selects another master from the caller's Cluster.

A first publish can start a lazy Cluster and open a connection from its pool.
The wait for discovery and connection shares the relay's five-second budget
from enqueue time and honors shorter configured connection or command timeouts.
With `enableOfflineQueue: false` on the Cluster or its node options, a publish
that finds no ready master stays local. A fresh publish can relay once the
connection is ready.

A lost reply leaves delivery uncertain, so the bus
never retries an envelope it has submitted to Redis.
There is no latest-value coalescing for ordinary ordered event streams.

`deactivate()` immediately detaches both pending and submitted work so a
new activation can start. Both buses allow up to two seconds to wait for the
submitted chunk and drain pending entries in order. The five-second expiry
still applies before each submission. They then allow up to 500 ms to send
final `__realtime.gap` notices for affected topics before closing the old
subscriber connections, so `deactivate()` can take up to 2.5 seconds when
Redis does not answer. A second call made meanwhile waits for the first.
Sharded relays still waiting for an execution slot at
their deadline are skipped. The final notices do not wait for a slot. A
`mapTopic` or metrics registry that throws stops neither. Replies from the
old activation cannot trigger a refetch request on the new one. Delivery
remains uncertain for writes already handed to the Redis client.

Queue gauges sum live buses sharing a metrics registry and bus prefix.
Oldest age includes in-flight entries. Gauges use no topic or channel labels and
are collected at scrape time using exact encoded lengths. Both buses read
the monotonic clock for expiry even with metrics disabled. Normal admission charges a safe UTF-8 upper
bound without scanning the string, then resolves exact retained lengths before
refusing on bytes.

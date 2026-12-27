# Replay publish outcomes

Redis sorted-set, Redis stream and PostgreSQL replay stores return a `ReplayPublishOutcome` from `await buffer.publish(platform, topic, event, data, options)`. Check `result.outcome` before deciding whether to retry. Invalid inputs and caller sequence refusals still reject.

```js
const result = await buffer.publish(platform, topic, event, data);
if (result.outcome === 'committed') {
  console.log('Stored sequence', result.seq, 'broadcast', result.broadcasted);
} else {
  console.warn('Replay publish', result.outcome, result.phase, result.persisted);
}
```

Check `buffer.features?.callerSeq === true` on the installed buffer before supplying a sequence. A wrapper can expose this capability when it forwards the fifth argument and the outcome unchanged. A wrapper that drops the options must omit the capability.

| Outcome | What the store established | Caller action |
| --- | --- | --- |
| `committed` | Storage returned the committed sequence. Live transport completed with the reported boolean. | Continue. A false transport result can mean there were no local recipients. |
| `storage-rejected` | The store proved rejection before commit and issued no live publish. | Apply the application's durability policy. An availability-first caller may perform a single local fallback. Respect writer capacity limits. |
| `degraded` | The configured store already attempted the unsequenced fallback after a confirmed rejection. | Record the loss of replay durability. |
| `fanout-failed` | Storage committed. The transport threw and may have delivered to some recipients. | Recover from the stored row using its sequence. |
| `retention-failed` | Storage committed. Retention maintenance failed. The result carries the known live-delivery status. | Retry maintenance and retain the sequence for recovery. |
| `indeterminate` | A storage acknowledgement, replication confirmation, or fallback delivery result could not be established. | Reconcile the application event id or persisted history before retrying. |

The result includes `phase`, `persisted` and `broadcasted`. A null value means that fact is unknown. A failed replication confirmation following an acknowledged Redis write reports `persisted: true`, the primary sequence, and `broadcasted: false`. If Redis stores the event but fails to trim or expire it, the buffer still sends it with its sequence and epoch. Do not publish that event again. If live delivery also fails during a Redis maintenance or registration failure, or a PostgreSQL retention failure, the result reports `retention-failed`, `broadcasted: null`, and includes both errors in an `AggregateError`.

Pages and returning clients [learn that an event is missing](#when-an-event-is-lost), whatever the caller does with the result.

Durability-first is the default. With `localFanoutOnStorageFailure: true`, the buffer publishes the event once on the platform with `{ seq: false }` after a confirmed storage rejection. On a [bus-wrapped platform](extensions/pubsub.md) that also reaches the other instances, as long as the Redis server of the bus answers. Replication capacity refusals never trigger this fallback.

A rejection is confirmed when the write was never sent or the server answered it with an error. Examples include a failed PostgreSQL pool checkout, a rolled-back statement, a Redis command that stayed in the client, a read-only or full server, and a Cluster slot nobody serves. On Redis, an ACL that permits `INCR` on the sequence key while refusing `ZADD` or `XADD` consumes a sequence number without storing the event. Resumers see a truncation. The operational error is available through `error` for internal diagnostics. Keep backend details out of application responses.

Redis replay can retry after a confirmed refusal such as a redirect or `NOSCRIPT`. If a socket closes before the append reply arrives, the buffer returns `indeterminate` and withholds live delivery. It prevents ioredis from resending that append, including on Cluster and application connections with `autoResendUnfulfilledCommands: true`. Other commands retain their configured retry behavior. The same rule applies to generated and supplied sequences. Check history before retrying either kind of publish.

## When an event is lost

An event that was not stored takes no number, so the numbers of a topic show no gap. The store therefore does two things for the topic, on Redis and PostgreSQL alike:

1. It gives the topic a new epoch. The stored events and the number stay, but every cursor from before is outdated, also on the other servers and on a topic without a stored event. A client that comes back with one loads the full data.
2. It then publishes the gap notice `__realtime.gap` with `{ source: 'replay', reason: 'publish-incomplete' }` on the platform the event was published with. The adapter client marks it with `sourceGap: true`, and streams of `svelte-realtime` load again. On a [bus-wrapped platform](extensions/pubsub.md) it reaches the pages of the other servers too.

| What happened | New epoch | Pages load again |
| --- | --- | --- |
| `storage-rejected`, `degraded`, or `indeterminate` with `persisted` other than `true` | yes | yes |
| `publish()` rejects, for example with `REPLAY_SERIALIZATION_FAILED` for an event larger than `maxDataBytes` | yes | yes |
| `publishBatch()` or `publishIdempotent()` rejects | yes, for each topic of the call | yes |
| `fanout-failed`, a replication that was not confirmed, or `retention-failed` when the live transport threw | no, the event is stored | yes |
| A refused number (`REPLAY_SEQ_MODE`, `REPLAY_SEQ_NOT_INCREASING`) or a call with wrong arguments | no | no |

Both happen a second after the loss, or as soon as the store accepts writes again. The store tries after 1, 3 and 7 seconds and then every 8. While it refuses, a server asks for 16 topics a second at most, so with many topics a try can come later. The tries wait while the breaker is open and do not count as failures of it. No page is told before that: its loader usually reads the same database and would fail. The server that lost the event treats older cursors of the topic as outdated at once.

A topic gets at most one notice in ten seconds from each worker of a server that lost events of it. A bus merges the notices of the other servers into one. A page can therefore load a few times in ten seconds if several workers lose events of its topic at that moment. A notice that an egress limit refuses is sent again. A publish that succeeds sends no extra command.

On a [caller-numbered topic](replay-topics.md#caller-numbered-topics) the new epoch alone would not be enough, because `read` ignores it there. Its floor also goes up to the refused number, so no cursor below that number is complete. The refused number itself can be published again.

The stores say so with `tellsLostEvents: true`. `svelte-realtime` reports a shared store without it at startup. A wrapper that is not a copy of the store has to pass it on.

What this does not cover:

- The marks are in the memory of the process, for up to 8192 topics or `maxTopics`, if that is higher. Past the limit the store reports [`EXTENSIONS-ERR-REPLAY-LOST-TOPICS-OVER-CAP`](errors.md#extensions-err-replay-lost-topics-over-cap) once. A server that ends before the store accepts writes again loses them.
- A client that returns to another server before the new epoch keeps its old rows until the notice.
- While servers of `0.6.0-next.66` or older run beside newer ones on the same Redis, `publishIdempotent` can store a repeated request a second time after a new epoch, because the older server does not know that the epoch was renewed. Update all servers, or let the retry window of the producers pass, before you rely on it.
- The event itself is gone. Pages show what their loader reads. For a value that only the buffer holds, that is the last stored one, so publish it again.

## Redis shutdown

After `await client.quit()`, a new publish returns `storage-rejected` by default, even if the peer has yet to close the socket. With `localFanoutOnStorageFailure: true`, a successful fallback returns `degraded` and sends the event once with `{ seq: false }`. An application that owns its Redis connection can reconnect it and resume storing events. During an explicit reconnect, new publishes follow the connection's offline queue settings.

Closing the shared Redis Cluster stops the [replicated writer](replay-durability.md) during startup, between retries and while individual nodes are reconnecting. Unsent publishes, including those waiting behind a pipeline, settle under the same fallback rules. Reconnecting starts with a fresh queue. A late DNS result from the closed connection cannot end the new one. If shutdown interrupts the reconnect handshake after a lost reply, the publish still settles without waiting for a command deadline.

[Redis replay](extensions/redis-replay.md) | [PostgreSQL replay](extensions/postgres-replay.md)

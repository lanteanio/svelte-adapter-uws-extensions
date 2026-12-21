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

The result includes `phase`, `persisted` and `broadcasted`. A null value means that fact is unknown. A failed replication confirmation following an acknowledged Redis write reports `persisted: true`, the primary sequence, and `broadcasted: false`. When Redis topic registration or PostgreSQL retention fails together with live transport, the result reports `retention-failed`, `broadcasted: null`, and includes both errors in an `AggregateError`.

Durability-first is the default. With `localFanoutOnStorageFailure: true`, the buffer publishes the event once on the platform with `{ seq: false }` after a confirmed storage rejection. On a [bus-wrapped platform](extensions/pubsub.md) that also reaches the other instances, as long as the Redis server of the bus answers. Replication capacity refusals never trigger this fallback.

A rejection is confirmed when the write was never sent or the server answered it with an error: a failed PostgreSQL pool checkout, a rolled-back statement, a Redis command that stayed in the client, a read-only or full server, a Cluster slot nobody serves. This holds for every client the buffer accepts, including a Redis Cluster, `autoResendUnfulfilledCommands: true` and a connection the application opened itself. When the driver sends a write more than once, every attempt has to be confirmed. A reply lost on any of them leaves the write for reconciliation. On Redis, an ACL that permits `INCR` on the sequence key while refusing `ZADD` or `XADD` consumes a sequence number without storing the event; resumers see a truncation rather than a duplicate. The operational error is available through `error` for internal diagnostics. Keep backend details out of application responses.

[Redis replay](extensions/redis-replay.md) | [PostgreSQL replay](extensions/postgres-replay.md)

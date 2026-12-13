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
| `degraded` | The configured store already attempted the unsequenced local fallback after a confirmed rejection. | Record the loss of replay durability. |
| `fanout-failed` | Storage committed. The transport threw and may have delivered to some recipients. | Recover from the stored row using its sequence. |
| `retention-failed` | Storage committed. Retention maintenance failed. The result carries the known live-delivery status. | Retry maintenance and retain the sequence for recovery. |
| `indeterminate` | A storage acknowledgement, replication confirmation, or fallback delivery result could not be established. | Reconcile the application event id or persisted history before retrying. |

The result includes `phase`, `persisted` and `broadcasted`. A null value means that fact is unknown. A failed replication confirmation following an acknowledged Redis write reports `persisted: true`, the primary sequence, and `broadcasted: false`. When PostgreSQL retention and live transport both fail, the result reports `retention-failed`, `broadcasted: null`, and includes both errors in an `AggregateError`.

Durability-first is the default. With `localFanoutOnStorageFailure: true`, the buffer can attempt local delivery with `{ seq: false, relay: false }` after a confirmed storage rejection. Examples include a failed PostgreSQL pool checkout, a rolled-back statement, an unsent Redis command and a read-only server refusing the write. Replication capacity refusals never trigger this fallback. A lost reply after submission leaves the write for reconciliation. The operational error is available through `error` for internal diagnostics. Keep backend details out of application responses.

[Redis replay](extensions/redis-replay.md) | [PostgreSQL replay](extensions/postgres-replay.md)

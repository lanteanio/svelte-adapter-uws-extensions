# Replay publish outcomes

Redis sorted-set, Redis stream and PostgreSQL replay stores expose `features.publishOutcome === true`. Await `store.publishOutcome(platform, topic, event, data, options)` to learn what happened to one logical event. The existing `publish()` continues to return its original Boolean promise. Both methods accept the same inputs and reject invalid payloads or caller sequence numbers.

| Outcome | What the store established | Caller action |
| --- | --- | --- |
| `committed` | Storage returned the committed sequence. Live transport completed with the reported boolean. | Continue. A false transport result can mean there were no local recipients. |
| `storage-rejected` | The store proved rejection before commit and issued no live publish. | Apply the application's durability policy. An availability-first caller may perform a single local fallback. |
| `degraded` | The configured store already attempted the unsequenced local fallback after a confirmed rejection. | Record the loss of replay durability. |
| `fanout-failed` | Storage committed. The transport threw and may have delivered to some recipients. | Recover from the stored row using its sequence. |
| `retention-failed` | Storage committed. Retention maintenance failed. The result carries the known live-delivery status. | Retry maintenance and retain the sequence for recovery. |
| `indeterminate` | A storage acknowledgement, replication confirmation, or fallback delivery result could not be established. | Reconcile the application event id or persisted history before retrying. |

The result includes `phase`, `persisted` and `broadcasted`. A null value means that fact is unknown. A failed replication confirmation following an acknowledged Redis write reports `persisted: true`, the primary sequence, and `broadcasted: false`. When PostgreSQL retention and live transport both fail, the result reports `retention-failed`, `broadcasted: null`, and includes both errors in an `AggregateError`.

Durability-first is the default. With `localFanoutOnStorageFailure: true`, the outcome companion performs local-only delivery after confirmed storage rejection. It leaves ambiguous writes for reconciliation. The original operational error is available through `error` for internal diagnostics. Keep backend details out of application responses.

[Redis replay](../README.md#replay-buffer-redis) | [PostgreSQL replay](../README.md#replay-buffer-postgres)

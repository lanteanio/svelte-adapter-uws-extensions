# Background work metrics

[Package overview](../README.md) | [Public entry points](public-entries.md)

The job queue, task runner and durable dead-letter stores register the same six descriptors as `svelte-realtime`'s `BACKGROUND_METRICS`, so both packages can share a registry. The only labels are the closed sets `kind` and, where present, `result`; queue names, task names, topics, tenants, user ids and payloads never become background-metric labels.

| Metric | Labels | Meaning |
|---|---|---|
| `svelte_realtime_background_total` | `kind`, `result` | Finished work, by outcome. |
| `svelte_realtime_background_duration_seconds` | `kind`, `result` | Finished `ok` and `error` work in seconds; 13 buckets from 0.001 to 3600 seconds. |
| `svelte_realtime_background_inflight` | `kind` | Work running in this process. |
| `svelte_realtime_background_queued` | `kind` | Shared work waiting to start, reported by one owner. |
| `svelte_realtime_background_oldest_age_seconds` | `kind` | Server-clock age of the oldest waiting item. |
| `svelte_realtime_background_retries_exhausted_total` | `kind` | Failed final attempts of a configured retry policy. |

The task runner owns `kind="task"`: one item is one handler attempt, including a handler that outlives its runner's `destroy()`. Handler failures count as `error`, and retry exhaustion counts only when the configured last attempt fails.

The manual job queue owns `kind="job"`: a successful local `claim()` starts one measurement keyed by its id and claim token, and a successful local `complete()` or `fail()` settles it. The observation ends at its conservative visibility window even if this process becomes idle and another process finishes the job. This observation window does not revoke an unreplaced queue token: a later valid acknowledgement can still change the row, but cannot add a second metric outcome or restart the observation.

Expiry counts `timeout` without a duration. The deadline uses a monotonic window starting immediately before claim submission, so request latency can end the observation before the server lease; successful `extend()` calls inside an active observation add to the same window, and stale extensions never prolong it. An extension after the observation ended does not recreate it. This clock is only a metric observation, never queue authority.

An acknowledgement refused as stale releases an otherwise live local observation without inventing a processing outcome. If concurrent local acknowledgements resolve out of order, a zero-row result waits for the other pending results before releasing the observation, so a successful local mutation can still report its actual outcome. The same observation deadline bounds this wait; an expired, cleared or destroyed observation cannot be revived by a late result.

`clear()` and `destroy()` also release local claim measurements. Jobs that reach their producer-configured attempt limit leave the claimable depth.

Durable dead-letter stores own only the `dlq` depth and age; realtime owns DLQ replay counts, durations and running work.

Add `inflight` and `queued` across processes, and take the largest `oldest_age_seconds`. Shared depth and age are sampled once a second by one owner per physical store. Detected ownership loss clears that owner's values immediately, and destruction clears them before voluntarily releasing ownership; a failed or stalled sampler clears its values, and late replies cannot restore them. Separate stores sharing one registry sum their depths and local running work, and keep the largest age.

PostgreSQL task runners also report `tasks_pending_input_bytes`, the UTF-8 input bytes retained by pending tasks. Independent tables sharing a registry add their contributions. Releasing a sampling lease removes the contribution for that table. Capacity refusals increment the shared task counter with `result="rejected"`.

PostgreSQL samplers borrow a pooled connection for each sample and elect one reporter per table with a five-second database lease. The lease works through transaction pooling. Sampling statements have a 1.5-second deadline. PostgreSQL reports the first failure of each streak and retries after a delay that grows from two to 30 seconds. Redis DLQ sampling uses the private `dlq:metrics-owner:{dlq}` five-second lease and the sorted index in one slot and reads only the live count and first score. Permit that lease under the same `dlq:*` ACL pattern as the store. A dead-letter store first updates shared depth and age after it acquires a sample. Call each store's `destroy()` to release sampling resources. Without `metrics`, these factories create no background sampler, run-tracking map, indexed deadline heap or background instruments. Metrics-enabled PostgreSQL factories refuse an owned client that has already ended before registering instruments or starting timers.

Manual claim observations use one timer per queue and an indexed deadline heap with one removable entry per active observation. Settlements, clears and extensions update that entry; no stale heap nodes accumulate, and expiry work does not rescan every unrelated active claim. Handle keys canonicalize decimal ids and UUID case.

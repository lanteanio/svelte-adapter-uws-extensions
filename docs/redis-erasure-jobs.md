# Durable Redis erasure jobs

[Package overview](../README.md) | [Public entry points](public-entries.md) | [Recovery](recovery.md)

For in-memory state across processes, pass the client's `.redis` handle to [Realtime's worker receipt store](extensions/erasure.md#confirm-erasure-on-every-worker). The shared job store below tracks resumable shared steps.

`createForgetJobStore` from `svelte-adapter-uws-extensions/redis/forget-jobs` supplies the job store accepted by `configureForget({ jobs })`. It records the request before erasure starts and keeps shared steps available to another process after a restart.

```js
import { createForgetJobStore } from 'svelte-adapter-uws-extensions/redis/forget-jobs';

const jobs = createForgetJobStore(redisClient, { max: 10000 });
configureForget({ jobs });
```

The store implements `begin`, `renew`, `claim`, `complete`, `fail`, `abandon`, `get`, `list` and `due`. Every operation is atomic and uses Redis `TIME` for leases and retry times. A run keeps an expired lease until another run claims it. Cancellation immediately removes the user id, audit hash and cascade, and its run fence remains available after abandonment. A `claim` or `due` sweeps all expired cancellations in batches of 100 references independently of the selected job or result limit. Lists read the creation index for the requested status, in blocks bounded by the remaining result limit and 100.

`max` defaults to 10000. New jobs first make room by removing completed or abandoned records, then exhausted jobs. Pending and failed jobs are retained; when they fill the store, `begin` rejects before erasure can start. Exhausted work removed for capacity emits `forget.job-evicted` with its opaque job reference.

Completed and abandoned records retain only operational metadata for 30 days. Reads exclude expired records immediately. Bounded physical cleanup runs on operations and once per minute while the store is open; after a process stops, physical metadata cleanup resumes when a process opens the store again. `destroy()` stops this process's maintenance without deleting durable jobs. Client shutdown and `sveltekit:shutdown` stop it as well. `clear()` removes the durable records. Pass a shared circuit breaker as `breaker` to skip the idle cleanup pass while the circuit is open. Each skipped pass is reported as `forget.job-maintenance-failed`. The breaker does not guard the job operations.

All collection keys share the `{jobs}` Redis Cluster slot and are explicitly declared to each script. Job references and other identity strings are JSON encoded, preserving arbitrary JavaScript strings without using them as Redis key suffixes. The store supports Redis 6.2 and later and does not require hash field expiry.

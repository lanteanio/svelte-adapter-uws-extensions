# Share cache regeneration across workers

[Redis idempotency](idempotency-keys.md) | [Package overview](../README.md)

Use the [regeneration recipe](examples/redis-regeneration.mjs) with an
application-owned Redis idempotency store. A worker that acquires the pending
slot computes the result and commits it to the same Redis key. Other workers
read the committed result as they retry the acquisition. This uses one key
and works unchanged on standalone Redis, Valkey and their clusters.

Copy the example module into your app and reuse one coalescer per process:

```js
import { createIdempotencyStore } from 'svelte-adapter-uws-extensions/redis/idempotency';
import { coalesceRegeneration } from './redis-regeneration.mjs';

const renders = createIdempotencyStore(redis, {
  keyPrefix: 'render-sharing:v1:',
  acquireTtl: 5,
  ttlSeconds: 3
});
const regenerate = coalesceRegeneration(renders, { waitMs: 2000, settleMs: 1000 });

const key = JSON.stringify([tenantId, pageId, locale, revision]);
const html = await regenerate(key, () => renderPage(tenantId, pageId, locale));
```

Give each coalescer a store prefix dedicated to this result format. Derive
keys from trusted, authorized inputs. Include the tenant, any identity or
variant that affects the result, and the version that must change on
invalidation. Use compact keys and JSON-compatible results. The current
callers keep their result when Redis refuses to retain it, including an
oversized or unserializable result.

- Set `acquireTtl` above normal regeneration time in seconds. A crashed
  worker leaves a slot only until that lease expires. A late commit or abort
  can affect only its own slot. It cannot replace or delete a successor's.
- Set `ttlSeconds` to how long the finished result may be shared. The lease lifetime
  and result lifetime run independently. A failed computation releases its
  slot and reaches the callers waiting on that process.
- Set `waitMs` to the request budget for waiting on another worker. Polling
  waits are jittered, and acquisition stops at the deadline even if Redis
  has not replied. A late acquisition releases its lease. On timeout or Redis
  failure, one computation per process and key can continue locally without
  writing a shared result.
- Set `settleMs` to the maximum time to wait for commit or release after
  computing. When Redis has yet to reply at that deadline, the current callers
  get their computed value or original error. Redis may already have stored a
  result even if the commit reply has not arrived.
- Set `localTtlMs` above the expected local wait and computation time. It
  limits how long another request can join a pending computation in the
  process. An existing computation keeps running. Apply your application's
  own deadline or cancellation signal inside the render or rebuild callback.

Use this pattern for work that is safe to repeat, such as rendering a page or
reconstructing a snapshot. A lease expiry or an unavailable Redis server can
allow separate workers to compute in parallel. The recipe has no per-request
subscription to open or recover. Waiters always read the stored result.

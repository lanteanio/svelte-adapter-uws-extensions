# Webhook delivery controls

[All capabilities](../../README.md#what-is-in-the-box) | [Public imports](../public-entries.md)

Import `createWebhookAdmission`, `createRetryBudget` and `createWebhookBreaker` from `svelte-adapter-uws-extensions/redis/webhook-controls` to share allowances and endpoint ejection across replicas.
Each accepts the adapter control's options and a Redis client. Pass a string for each named key. Falsy keys select the default bucket. Other non-string keys throw a TypeError.
Starting with svelte-realtime 0.6.0-next.93, `configureWebhooks` forwards
all three controls. Admission limits first attempts by pinned destination
address. The retry budget and breaker use the webhook registration ID.

<!-- doc-code: ambient names="redisClient" -->
```js
import { configureWebhooks } from 'svelte-realtime/server';
import { createWebhookAdmission, createRetryBudget, createWebhookBreaker } from 'svelte-adapter-uws-extensions/redis/webhook-controls';

configureWebhooks({
	admission: createWebhookAdmission(redisClient),
	budget: createRetryBudget(redisClient),
	breaker: createWebhookBreaker(redisClient)
});
```

For direct adapter calls, pass the controls in the fifth argument to
`deliverWebhook(config, topic, event, data, { admission, budget, breaker, key })`,
using the registration ID as `key`. Earlier svelte-realtime releases that support
budget and breaker require direct adapter calls for admission.

Authorize registrations and validate destination URLs first. Delivery admits and retries when Redis cannot answer.
The breaker's synchronous `guard()` returns a release function that makes an unused half-open probe available immediately, with its shared failure count intact. The adapter's `deliverWebhook` calls it when a delivery ends without a verdict. See the [control interfaces](../../src/redis/webhook-controls.d.ts).

Each gate or budget uses one Redis Cluster slot to enforce its fleet-wide `maxKeys` atomically. For independent limits on separate slots, use distinct client key prefixes with different hash tags. Redis looks up refilled buckets by score on each miss and can reuse a slot during the in-process control's scan backoff. A no-argument `take()` reserves the unnamed slot until `reset()` clears the control. `reset('')` refills that slot. Redis keeps the shared keys while the unnamed reservation exists. Named-only controls expire after full refill.

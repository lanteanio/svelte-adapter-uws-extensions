# Topic broadcast-with-reply

[All capabilities](../../README.md#what-is-in-the-box) | [Public imports](../public-entries.md)

`createTopicBroadcast` makes `svelte-realtime`'s `live.push({ topic })` / `live.notify({ topic })` work across a cluster. The adapter's `platform.requestTopic` fans a request out to every LOCAL subscriber of a topic and aggregates the replies; behind a load balancer a topic's subscribers span instances, so a single-instance fan-out reaches only the subscribers on the calling worker. This coordinator fans the request out to every instance, has each serve its own subscribers, and aggregates all replies back at the origin. Wire it onto the platform like the other Redis plugins and the realtime layer detects it automatically:

<!-- doc-code: ambient names="platform,redis" -->
```js
// hooks.server.js (or wherever you wire the Redis bus)
import { createTopicBroadcast } from 'svelte-adapter-uws-extensions/redis/topic-broadcast';

platform.topicBroadcast = createTopicBroadcast(redis);   // bus.wrap forwards it; realtime picks it up
```

How it stays correct AND fast (no multi-second floor on a primitive that usually resolves in milliseconds):

- **Fan-in over one shared channel.** Unlike the smooth relay (one owner answers) a topic broadcast is scatter-gather - the request rides a single channel every instance subscribes to (`{prefix}topic-broadcast:events`), each instance answers with its own local aggregate (an empty array when it has no subscribers), and the origin collects them all. Correlation-id envelopes, echo-suppressed by instance id, replies targeted at the origin.
- **Correct early-completion via instance presence.** Each coordinator records itself in a heartbeated Redis sorted set (single-slot via a `{...}` hash tag). The origin **always publishes** the request - presence decides only WHEN to stop waiting, never WHETHER to ask - and finishes as soon as every live instance has answered, falling back to the `timeoutMs` budget only when a recorded instance goes quiet. A peer whose presence write has not yet landed still receives the broadcast and is collected, so a just-joined instance is not dropped.
- **Partial-success throughout.** A subscriber or instance that does not answer in time simply does not contribute; it never fails the whole call.

> **Trust model:** like the other relays the channel carries the per-subscriber replies in cleartext between trusted instances, hardened with a pre-parse size cap and namespaced under your key prefix but not made private. Run it on a Redis you control.

Options: `keyPrefix` (stacks with the client prefix; for two coordinators on one client), `requestTimeoutMs` (default whole-fan-out budget, default 5000ms), `heartbeat` (presence refresh, default 10000ms), `presenceTtlMs` (live window, default `heartbeat * 3`), `maxEnvelopeBytes` (relay size cap, default 1 MB), `breaker`, `metrics`, `onError`. The coordinator uses `requestTopic`. The realtime layer detects `platform.topicBroadcast` and routes through it automatically (`svelte-realtime >= 0.6.0-next.42`).

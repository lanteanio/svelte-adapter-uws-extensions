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
- **Instance discovery.** Each coordinator refreshes an expiring sorted set using the owning Redis server's clock. The origin publishes while it reads that set and collects one reply per instance. It finishes once the local handler and all known peers have answered. Only a known peer list showing no peers starts a 50 ms grace period for new instances. If the publish took the only breaker probe, the origin retries discovery after Redis acknowledges the publish. When presence reads fail, the coordinator reuses the peer list known within `presenceTtlMs` (when it covers `timeoutMs`), or waits out one full `timeoutMs` after a successful publish to discover answering peers for the next `presenceTtlMs` window.
- **Reply deadline.** `timeoutMs` covers the presence read, local dispatch and remote replies together. At the deadline the coordinator allows one event-loop turn to collect peer replies already buffered in the socket. The origin returns the replies in hand when it finishes, with local replies first, and ignores replies after completion. Both `timeoutMs` and the default `requestTimeoutMs` must fit in a timer of at most 2147483647 ms.
- **Slow startup.** The origin normally waits for its reply subscription before publishing. If the deadline expires first, it still sends the request once to reach remote subscribers, including for `live.notify`. The caller gets the partial result without waiting for those remote replies.
- **Subscriber timeouts.** Pass the handler's `timeoutMs` through to `requestTopic`. The local handler gets the full remaining time. Socket timers start in sequence and the handler returns all results together. A local handler can also await work before starting the timers. If the handler reads its timeout, the coordinator allows up to one extra timeout interval for the last socket timer to settle. Otherwise the extra wait is limited to the time spent dispatching synchronously. Peer collection stays closed during this interval. The total timer budget is at most twice `timeoutMs`, plus a final event-loop turn. A blocked event loop can delay any timer. For remote handlers the coordinator reserves 20% of the remaining budget, capped at 50 ms, for the return trip through Redis.

> **Trust model:** like the other relays the channel carries the per-subscriber replies in cleartext between trusted instances, hardened with a pre-parse size cap and namespaced under your key prefix but not made private. Run it on a Redis you control.

Options: `keyPrefix` (stacks with the client prefix; for two coordinators on one client), `requestTimeoutMs` (default reply budget, default 5000ms), `heartbeat` (presence refresh, default 10000ms), `presenceTtlMs` (live window, default `heartbeat * 3`), `maxEnvelopeBytes` (relay size cap, default 1 MB), `breaker`, `metrics`, `onError`. The coordinator uses `requestTopic`. The realtime layer detects `platform.topicBroadcast` and routes through it automatically.

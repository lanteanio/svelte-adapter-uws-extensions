# Topic broadcast-with-reply

[All capabilities](../../README.md#what-is-in-the-box) | [Public imports](../public-entries.md)

`createTopicBroadcast` lets `svelte-realtime` use `live.push({ topic })` and `live.notify({ topic })` across a cluster. Each worker calls `platform.requestTopic` for its local subscribers. The coordinator combines their replies at the origin. Attach it to the platform before Realtime captures it. `bus.wrap` forwards the coordinator.

## Before admitting traffic

Set up one coordinator per worker, including workers that only receive requests. Await `ready()` during startup before accepting viewers or advertising the worker as ready to a load balancer. A first push can otherwise arrive before Redis accepts the subscription, or finish before a slow reply from a worker missing from discovery.

<!-- doc-code: ambient names="platform,redis" -->
```js
import { createTopicBroadcast } from 'svelte-adapter-uws-extensions/redis/topic-broadcast';

const topics = createTopicBroadcast(redis);
platform.topicBroadcast = topics;
try {
    await topics.ready();
} catch (error) {
    await topics.destroy();
    throw error;
}
```

`ready()` starts the subscriber and heartbeat even if Realtime has yet to install its local handler. It waits for Redis to accept the subscription, writes presence, then confirms the channel on the current subscriber socket with another `SUBSCRIBE`. Repeating this command does not duplicate deliveries. It rejects while Redis is away, so call it after `await bus.activate(platform)`, which [waits](../redis-outages.md#starting-while-redis-is-away). If the write and confirmation take at least two thirds of `presenceTtlMs`, the coordinator renews presence and checks again within the original deadline.

Realtime registers the handler through `onRequest` when it captures or opens the platform. If you wire the coordinator yourself, also call `topics.onRequest((...args) => platform.requestTopic(...args))` before admitting traffic. This call stays synchronous and can come before or after `ready()`. Until the handler is installed the worker contributes an empty reply. A failed initial subscription reaches `onError` even when no caller is waiting.

With a handler registered, the worker opens a lost subscription again by itself, also when it started while Redis was away and never sends a broadcast. After each failed attempt it waits longer, from one second up to five. `destroy()` or `onRequest(null)` ends the attempts. Without a handler the next broadcast or `ready()` call opens it.

Each worker uses an extra Redis subscriber connection. On Redis Cluster the duplicate client manages a cluster connection pool and a dedicated subscriber socket on one node. The command client refreshes presence every `heartbeat` (10 seconds by default). Concurrent readiness calls share one check. A later call checks both presence and the subscriber again, so use it at startup or recovery. Ordinary heartbeats do not repeat `SUBSCRIBE`.

The whole check shares one monotonic deadline of `requestTimeoutMs` (5000 ms by default). A late acknowledgement cannot make it succeed, even if the event loop delayed the timer. The check also rejects on subscription or presence failure, a breaker refusal, or loss of the command connection during confirmation. Keep traffic off the worker and retry `ready()` after recovery, or shut it down as above.

If confirmation stalls, the coordinator closes the unresponsive socket to start recovery. While disconnected it stops refreshing presence and tries to remove its registration. A check during recovery waits for the restored subscription and a fresh presence write. Redis Pub/Sub cannot replay messages sent during a gap.

Each subscription has a generation number. Redis checks it before changing presence so a delayed cleanup cannot remove a newer registration. The number is part of the worker's score in the presence set, a fraction of a millisecond, so workers of different package versions can share the set during a rolling deploy.

A restricted Redis user needs these permissions, with the client's `keyPrefix` and the coordinator's own in front of the key and the channel. They have not changed since 0.6.0-next.66.

| Permission | Used for |
| --- | --- |
| Key `{topic-broadcast}:instances`, read and write | Presence set |
| Channel `topic-broadcast:events` | Requests and replies |
| `EVAL`, `EVALSHA`, `TIME`, `ZADD`, `ZREM`, `ZRANGEBYSCORE`, `ZREMRANGEBYSCORE`, `PTTL`, `PEXPIRE` | Presence |
| `PUBLISH`, `SUBSCRIBE` | Requests and replies |
| `INFO`, and `CLUSTER` on Redis Cluster | Connecting |

On shutdown, stop admitting traffic and await `topics.destroy()` before quitting the Redis client. It closes the subscriber, stops the heartbeat and attempts to remove presence within `requestTimeoutMs`. The TTL removes stale presence if Redis is unavailable. Pending and subsequent `ready()` calls reject with code `TOPIC_BROADCAST_DESTROYED`.

## How broadcasts complete

- **Fan-in over one shared channel.** Unlike the smooth relay (one owner answers) a topic broadcast is scatter-gather - the request rides a single channel every instance subscribes to (`{prefix}topic-broadcast:events`), each instance answers with its own local aggregate (an empty array when it has no subscribers), and the origin collects them all. Correlation-id envelopes, echo-suppressed by instance id, replies targeted at the origin.
- **Order.** Requests from one instance reach each other instance in the order they were sent, also on a Redis Cluster, where they all go through the master that owns the channel's hash slot. While that master fails or the slot changes owner the order can break, until the client knows the new owner.
- **Instance discovery.** Each coordinator refreshes an expiring sorted set using the owning Redis server's clock. The origin publishes while it reads that set and collects one reply per instance. It finishes once the local handler and all known peers have answered. Only a known peer list showing no peers starts a 50 ms grace period for new instances. If the publish took the only breaker probe, the origin retries discovery after Redis acknowledges the publish. When presence reads fail, the coordinator reuses the peer list known within `presenceTtlMs` (when it covers `timeoutMs`), or waits out one full `timeoutMs` after a successful publish to discover answering peers for the next `presenceTtlMs` window.
- **Reply deadline.** `timeoutMs` covers the presence read, local dispatch and remote replies together. At the deadline the coordinator allows one event-loop turn to collect peer replies already buffered in the socket. The origin returns the replies in hand when it finishes, with local replies first, and ignores replies after completion. Both `timeoutMs` and the default `requestTimeoutMs` must fit in a timer of at most 2147483647 ms.
- **Slow startup.** The origin normally waits for its reply subscription before publishing. If the deadline expires first, it still sends the request once to reach remote subscribers, including for `live.notify`. The caller gets the partial result without waiting for those remote replies. If another probe closes the shared circuit breaker while a request is waiting, the coordinator checks admission again before publishing.
- **Subscriber timeouts.** Pass the handler's `timeoutMs` through to `requestTopic`. The local handler gets the full remaining time. Socket timers start in sequence and the handler returns all results together. A local handler can also await work before starting the timers. If the handler reads its timeout, the coordinator allows up to one extra timeout interval for the last socket timer to settle. Otherwise the extra wait is limited to the time spent dispatching synchronously. Peer collection stays closed during this interval. The total timer budget is at most twice `timeoutMs`, plus a final event-loop turn. A blocked event loop can delay any timer. For remote handlers the coordinator reserves 20% of the remaining budget, capped at 50 ms, for the return trip through Redis.

> **Trust model:** like the other relays the channel carries the per-subscriber replies in cleartext between trusted instances, hardened with a pre-parse size cap and namespaced under your key prefix but not made private. Run it on a Redis you control.

Options: `keyPrefix` (stacks with the client prefix; for two coordinators on one client), `requestTimeoutMs` (default reply budget, default 5000ms), `heartbeat` (presence refresh, default 10000ms), `presenceTtlMs` (live window, default `heartbeat * 3`; has to be [longer than `heartbeat`](../factory-options.md#a-lifetime-and-its-heartbeat), which becomes a third of it if you set only a window of 10 s or less), `maxEnvelopeBytes` (relay size cap, default 1 MB), `breaker`, `metrics`, `onError`. The coordinator uses `requestTopic`. The realtime layer detects `platform.topicBroadcast` and routes through it automatically.

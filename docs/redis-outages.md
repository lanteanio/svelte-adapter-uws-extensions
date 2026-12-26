# Redis outage policy

[Package overview](../README.md) | [Public entry points](public-entries.md)

For replacing credentials and subscriber connections with a tested rollback path,
see [Database credential rotation](./credential-rotation.md).

`createRedisClient()` bounds command waits by default while allowing calls made
immediately after construction to wait for initial connection setup.

| Setting | Default | Effect |
|---|---|---|
| `maxRetriesPerRequest` | `1` | Reject pending work after one reconnect retry. |
| `commandTimeout` | `5000` ms | Reject a command whose reply has not arrived. |
| `connectTimeout` | `5000` ms | Bound a TCP connection attempt. |
| `socketTimeout` | `5000` ms | Close a socket that stops returning expected data. |
| `autoResendUnfulfilledCommands` | `false` | Reject sent commands on connection loss instead of replaying uncertain writes. |
| Offline command admission | At most `4096` per connection | Reject excess admission with `ConnectionError`. |
| Main connection after first ready | No offline buffering | New commands fail promptly while disconnected. |

The queue cap also applies during initial setup and to subscriber duplicates.
A rejected command that is still in the offline queue is removed; if it belongs
to a pipeline, every still-unsent member is rejected together. Startup writes
whose deadlines expire are not sent after recovery. When a sent command times
out, the client fails all work pending on that connection and resets it
before reconnecting. This preserves reply ordering and prevents rejected writes
or blocking WAIT commands from being resent. A timeout cannot prove that Redis
did not execute a command already sent;
use idempotency or fencing for effects whose repetition would be unsafe. See
[Rejected writes that arrive late](#rejected-writes-that-arrive-late).

A lost connection rejects unanswered sent commands with `ConnectionError` before
reconnect, a socket deadline with `TimeoutError`. A drop during the startup handshake
rejects only the sent commands that are not part of the handshake: ioredis
writes commands valid while Redis loads, such as `PUBLISH` or `SUBSCRIBE`, and
application commands named like handshake commands (`INFO`, `SELECT`, `CLIENT`,
`AUTH`) before ready, so they may have run. Other commands issued during
startup were never sent and stay in the offline queue until the next
connection is ready.

The handshake commands ioredis issues itself (`AUTH`,
`SELECT`, `CLIENT SETNAME`, `CLIENT SETINFO LIB-NAME` and the `INFO` ready
check) are retried by ioredis. Its `CLIENT SETINFO LIB-VER` is sent only once
ioredis has read its package version, possibly after application commands,
so it is rejected with them; ioredis ignores that outcome. This rejection
applies even with `autoResendUnfulfilledCommands: true`, because ioredis does
not resend commands from a connection that never reached ready.

The reset rule
also applies when `commandTimeout`
exceeds `socketTimeout`: the socket deadline wins without resending a write.
Prefer `commandTimeout <= socketTimeout` so normal deadline failures carry the
command's `TimeoutError`. Explicit `autoResendUnfulfilledCommands: true` restores
ioredis replay behavior and can repeat writes whose reply was lost.

Connection failures, exhausted retries and queue capacity refusals reject with
`ConnectionError` (`CONNECTION_FAILED`). Command and socket deadlines reject with
`TimeoutError` (`OPERATION_TIMEOUT`), `service: 'redis'` and the deadline as `ms`.
Driver failures are available as a redacted `cause`. Redis command replies such as
`WRONGTYPE` keep their ioredis error. This gives a configured breaker and
`localFloorOnStorageFailure` rate limiter a failure to handle. The floor remains
an explicit application choice; its allowance is per process. Store durable work
in the task or outbox store instead of using an offline connection queue as a
reliable delivery mechanism.

In a WebSocket hook, a rejection nobody catches closes the connection. When
`await limiter.consume(ws)` or another Redis call throws in `open` or `message`,
the adapter closes that client with 1011 and the message is lost. Catch the error
and decide what the client should see. For a rate limiter, setting
[`localFloorOnStorageFailure`](extensions/ratelimit.md#setup) is enough.

### Rejected writes that arrive late

After a command or socket deadline the client drops what was not delivered yet,
so a write it gave up cannot overtake a later one on a direct TCP or TLS
connection. `quit()` and `disconnect()` still deliver what was written before
them. A rejected write can take effect in these cases:

- Redis executed it before the deadline and only the reply was lost. Of a
  pipeline without `MULTI`, any number of the first commands can have run.
- It had already reached the Redis machine, but Redis was not reading.
- A proxy in between, such as a load balancer or a TLS tunnel, delivers it late.
  So does the operating system after the server process was killed.
- The connection uses a Unix socket, a `Connector` of your own or a socket passed
  in `tls`. These close the ordinary way. So do the nodes of a Cluster you built,
  apart from the connection that `durability: 'replicated'` opens.

Give writes that must not go back a version or a fencing token, and let a Lua
script refuse an older one.

A clean-up that misses its deadline does not arrive later either. Locks,
idempotency slots and group members repeat theirs, everything else stays until
its TTL ends. Presence keeps listing a user who left while Redis did not answer,
and other instances get no leave event. The connection registry keeps the row of
a closed connection, and `request()` to that user fails with
`REGISTRY_REMOTE_ERROR`. Both end after `ttlSeconds`, 90 seconds by default.

`client.duplicate()` is intended for subscriber connections. It keeps bounded
offline buffering across reconnects, with the same finite deadlines. The bundled
subscriber owner restores membership after reconnect. Raw `client.redis.duplicate()`
inherits the underlying connection's current options; use the wrapper's duplicate
method for this subscriber policy.

On standalone Redis, the first reconnect of a package subscriber uses the
client's normal `retryStrategy`. If the connection drops again during
`SUBSCRIBE`, `PSUBSCRIBE` or `SSUBSCRIBE` restoration, the subscriber reports
[`redis.subscriber.interrupted`](errors.md#extensions-err-redis-subscriber-interrupted)
once per outage. The minimum delay starts at 100 ms and doubles up to 2 s.
The strategy can still wait longer or stop. A successful login alone does
not reset the delay. Once Redis acknowledges all held channels or the owner
releases them, the next disconnect uses the normal timing again. This
also applies when the owner releases the channels after a partial refusal
and subscribes to a different channel before the refusal retry.

Existing `options` and duplicate overrides select a workload-specific policy:

```js
const commandClient = createRedisClient({
  options: { commandTimeout: 2000, socketTimeout: 2000 }
});

// Dedicated blocking consumer: explicitly accept waiting across reconnects.
const blocking = commandClient.duplicate({
  enableOfflineQueue: true,
  maxRetriesPerRequest: null,
  commandTimeout: undefined,
  socketTimeout: undefined
});
```

Explicit `options.enableOfflineQueue: true` also keeps bounded buffering on the
main connection after its first ready event. Explicit `false` disables buffering
from construction, so callers must wait for `ready` before sending normal commands.
The infinite retry and disabled deadline settings above are opt-ins for dedicated
blocking workloads; do not share that connection with request-path rate limits,
locks, or writes that need a bounded response. Replay `replicationTimeoutMs`
sets the Redis WAIT timeout, while command and socket deadlines still apply.
Setting it to `0` disables only the Redis-side WAIT timeout, not client deadlines.
Choose explicit connection deadlines longer than the required replication wait.
Externally constructed Redis or Cluster clients retain their own policies.

Independent multi-slot work shares a limit of eight in-flight pipelines or routed
commands per client, with at most four assigned to one known Cluster owner.
Pipelines contain at most 256 commands. Ready work for other owners can use free
slots while one owner stalls; each failed batch returns error tuples alongside
successful results. Cluster work groups known keys by their current owner allocation and retries only explicit MOVED/ASK
refusals; transport failures do not replay ambiguous writes. Missing topology
uses bounded individual routing.

Presence and registry TTL heartbeats, cursor cleanup sweeps, and periodic
cursor snapshot writes run at most one refresh per Cluster owner at a time (one
in total on a standalone server). Owners that answer keep refreshing on every
tick while another owner stalls. A tick that finds an owner still busy leaves
it only the newest work, which runs once that owner's refresh settles, with
current membership or the latest pending cursor values; waiting heartbeat and
snapshot work is skipped while the circuit breaker is not healthy (cleanup
sweeps do not consult the breaker). A cursor topic is written again only after
its previous snapshot write answered or failed, so a write still on its way to
a node the slot has left never lands after a newer one.

Heartbeats and snapshot writes report one success or failure to the circuit
breaker per tick, from the owners that tick reached, and one per waiting
refresh that runs, when it settles. Each presence and registry heartbeat tick
and each snapshot flush takes breaker admission, so a half-open breaker is
probed by that work itself; a tick that reaches no owner reports neither and
returns the probe it was admitted with.

Externally constructed Cluster clients retain their caller-selected deadlines;
configure finite command and socket deadlines on their node connections.
Capacity stays charged until the underlying operation settles. Presence
heartbeat latency includes Redis completion; while a refresh from an earlier
tick is still outstanding, it reports the age of the oldest one, so a stalled
owner shows as a growing value. Keep the heartbeat-to-TTL margin large enough
for the complete refresh at your deployment's cardinality.

For backup scope, coupled restore groups and the read-only verification command,
see [Storage recovery](./recovery.md).

## Starting while Redis is away

With `docker compose up` or after a power cut the server is often there before
Redis. It starts all the same. These calls wait for Redis while `init` runs:

- `activate()` of the [pub/sub bus](extensions/pubsub.md), the
  [sharded bus](extensions/sharded-pubsub.md) and the
  [publish-rate aggregator](extensions/publish-rate.md)
- `load()` of a [function library](extensions/functions.md), until the client has
  connected for the first time

The server answers requests in the meantime. Its readiness check says `503`
until `init` is done, so a load balancer sends nobody yet. Everything else that
needs Redis fails for each request after a bounded wait, as in any outage, and
works again on its own.

The log says once that the start waits
([`redis.start.waiting`](errors.md#extensions-err-redis-start-waiting)), with the
address and the reason, and once that Redis answers (`redis.start.continued`).
**A wrong address waits too**, because nobody can tell it from a Redis that comes
later. Look for that line when a new server does not get ready.

The wait ends with an error, and with it the start, when Redis refuses the
password or the command, when you call `deactivate()` or `quit()`, and when the
`retryStrategy` you configured gives up. Once `init` is done, `activate()` rejects
at once while Redis is away, so that no request hangs on it.

`SIGTERM` and `SIGINT` end the wait too: the call then resolves although Redis is
still away, and the server shuts down as always. With worker threads the workers
end after `SHUTDOWN_TIMEOUT`.

The `ready()` of a store is a check: it rejects while its server is away. In
`init`, call it after `await bus.activate(platform)`. To let the server start
without the check, do not await it:

<!-- doc-code: ambient names="topics" -->
```js
topics.ready().catch((error) => console.error('topics are not ready yet', error));
```

The [PostgreSQL notification bridge](extensions/notify.md#starting-while-postgresql-is-away)
waits in the same way.

## Authentication during startup

Connections created by `createRedisClient()` and its `duplicate()` wait for the configured
Redis credentials to be accepted before sending subsequent setup or application commands.
If authentication fails, waiting calls reject with `ConnectionError` and the socket closes.
Each reconnect authenticates again. A password-only connection also fails if Redis reports
that its default user has no password. The diagnostic `EXTENSIONS-ERR-REDIS-AUTH-PASSWORDLESS-DEFAULT`
identifies that configuration. Configure matching ACL credentials or remove the password
from an intentionally passwordless development configuration.

Application-built clients and the node connections derived from an application-built Redis
Cluster rely on their driver and Redis ACL configuration, including node duplicates the
extensions open for subscriptions or replicated writes. Disable the Redis `default` user
or restrict its permissions. An open default user can execute commands already sent by a
driver while its AUTH reply is pending.

## Refetch after lost pub/sub delivery

The pub/sub bus queues nothing during an outage, so a recovery does not replay
what was lost. On a bus with a `breaker`, a `recovered` event on
`systemChannel` carries `recovery: { refetch: true }` when messages may have
been lost, and the client reloads the affected state (svelte-realtime puts it
on its `degradation` store).

- An instance asks its own clients when its subscriber missed messages: the
  Redis connection dropped and the channel had to be restored, clients had
  subscribed before the first activation succeeded, activation failed before
  it succeeded, or another instance reported dropped relays. The event goes
  out once the breaker is healthy and the channel is back, without a
  `degraded` before it when the breaker never opened. It reaches every client
  on `systemChannel` at that moment, also one that connected later.
- An instance whose relays were dropped (refused by the open breaker, failed
  in Redis, or shed by a full relay queue) cannot reach the other instances'
  clients itself. It relays one `recovered` envelope on `systemChannel` when
  its breaker recovers, or, when the breaker never opened, after the next
  relay that succeeds. The envelope carries the request and a timestamp,
  nothing about the sender's outage. An instance with a breaker answers it with
  a `recovered` event of its own once its own breaker is healthy. An instance
  without a breaker delivers the first peer refetch request as received,
  then drops additional peer refetch requests for ten seconds. Per-topic
  gap notices still report later losses. A `recovered` envelope an
  application relays without `recovery.refetch` is delivered as received.

In an asymmetric partition, where one instance loses Redis and the others keep
it, the clients on both sides are therefore asked to refetch.

On the bus's breaker-managed health topic, a `recovered` event that asks for
a refetch waits one second. Every report that arrives meanwhile merges into
it and extends the wait by another second.
After an outage every instance saw, each instance relays a request; a client
gets one refetch event, not one per instance. The wait never exceeds ten
seconds, and two refetch events are at least ten seconds apart: an instance
that keeps dropping relays, for example while its relay queue sheds under
overload, makes the clients of the other instances reload at most once every
ten seconds.

When the breaker's own `recovered` event asks for a refetch, that
event waits one second but not for the spacing; one that does not goes out at
once, and a refetch event follows if requests arrive. A breaker that opens
again during the wait drops the event, and its next recovery carries the
request.

Every bus with a breaker on one platform and topic shares one announcer, so
the pub/sub bus and the sharded bus, or two pub/sub buses, never publish
competing events. It listens to all of their breakers: one `degraded` when the
first leaves healthy, one `recovered` when the last is healthy again, and none
while any is open. Their refetch reports merge into the same events, and a
shared metrics registry counts each event once.

A bus activated with another
bus's wrapped platform joins the announcer of the platform underneath. The
degradation policy of the most recently activated bus that has one shapes
every event, so a policy edited before a development reload applies to the bus
the reload created; once that bus is deactivated the policy of the one before
applies again. When the bus whose breaker kept the clients degraded is
deactivated and the remaining breakers are healthy, the announcer publishes
`recovered`.

A breaker leaves `probing` only when a guarded operation reports an outcome,
so a bus that carries no traffic, or one a development reload left behind,
would otherwise keep its breaker, and with it every other bus's `recovered`,
open. While a bus's breaker is probing, the announcer has that bus publish an
empty batch envelope on its own channel (the pub/sub channel, or the sharded
bus's `__realtime` shard channel) through the breaker; every peer parses it
and delivers nothing. A publish is what the breaker guards, so a connection
that answers but may not publish, such as one whose channel grant was revoked,
keeps the breaker open.

A reply closes the breaker, a failure reopens it, and
the breaker's `resetTimeout` spaces the next probe. When another caller holds
the probe slot, the probe is tried again after one second, doubling up to 30
seconds.

A bus whose connection ended for
good (`quit()`) is detached from the announcer instead, and attaches again when
its connection is ready again, on its next successful relay, or when it is
activated again. A new probing window probes at once, whatever an earlier
window's retry had backed off to. A peer's probe envelope opens no consumer
trace operation, since it delivers nothing.

Every `recovered` event goes through the degradation policy: its `recovery`
fields and `recoveryJitterMs` apply, and an event outside a breaker transition
passes the policy `{ from: 'healthy', to: 'healthy' }`. A policy whose
`recovery` envelope sets `refetch` keeps its value; otherwise `refetch: true`
is added to it. `pubsub_recovered_total` counts every `recovered` event,
refetch-only ones included. The bookkeeping is two flags per bus, set on the
failure paths; a successful relay flush checks one of them.

The sharded bus does the same when it is given a `breaker`, on the fixed topic
`__realtime` (the pub/sub bus's default `systemChannel`): it announces its
breaker with the shared announcer, takes no degradation policy of its own, and
follows the shard channel of `__realtime` (`channelPrefix` plus
`shardKey('__realtime')`), where the instances exchange their requests. The
Redis user needs that channel; a refused subscription is reported once as
`EXTENSIONS-ERR-SHARDED-HEALTH-CHANNEL` and retried. The sharded bus does not
subscribe connections to `__realtime`: put them there from your `open` hook
with `platform.subscribe(ws, '__realtime')`, or with the pub/sub bus's
`hooks.open` when you run both. The PostgreSQL notification bridge publishes no
`degraded` or `recovered` events.

## What a Redis error carries

ioredis attaches the command a failed reply answers to its error, as
`error.command = { name, args }`, and gives the error of a refused `AUTH` to
every command queued behind it. The arguments are keys, payloads, session
tokens, Lua scripts and, for `AUTH`, the password. `console.error` and
structured loggers print an error's own properties and its `cause`, so an
error logged as it arrived would put them in the log.

A connection made by `createRedisClient()` or its `duplicate()` removes the
arguments as the driver produces the error: `error.command` keeps `{ name }`,
and the message of an `unknown command` reply, or of ioredis's
`Command queue state error`, loses the arguments or the reply it repeats. When
the reply stream cannot be parsed, ioredis fails the queued commands with a
`ParserError` whose `buffer` holds the raw bytes it was reading, which can be
any reply's data; `buffer` reads `<redacted>` instead. That holds for every
module on that client, for `client.redis` used directly, for `'error'`
listeners and for the `reconnectOnError` option. The error is still the
driver's own: same class, `name`, `message`, `code` and `stack`.

A client the application built itself, a Redis Cluster or a standalone
connection, gets the same treatment from the moment it is handed to any store:
the connection, or for a Cluster every node connection it holds and every one
it opens later, its subscriber connections and the duplicates it makes to read
the slot map, and every duplicate a store opens from it. The package sees the
client only from then on, so an error produced before that, such as one from
the Cluster's first slot-map read, is as ioredis built it; hand the client to
the stores before it connects (`lazyConnect: true`) to have every error cut.

The package also applies the cut to the errors it hands over itself, whichever
client it was given: every `onError` callback (leader, cluster clock,
clock-skew sampler, CRDT, topic-broadcast and smooth coordinators), the `cause`
of a `ReplayStorageError`, of `CRDT_RELAY_PENDING`, of `REGISTRY_LOOKUP_FAILED`,
of an aggregate generation store error and of a registry, session or
forget-store erasure failure (the
forget store's `failures` too), and the rejections of the session store,
`lock.withLock()`, the rate limiters' `consume()` and `peek()`,
`registry.request()` and the replicated writes of replay buffers and the
aggregate generation store. When something had to be removed the caller
receives a copy of the same class, and the original error otherwise.

## Gap notices after lost pub/sub delivery

Redis Cluster can acknowledge a standard `PUBLISH` while a link between two
cluster nodes is down. Subscribers on the far node can miss messages even
when their own Redis connection stays open. Neither application sees a
connection failure in that case, so the bus emits no gap notice for it. If
clients must recover every change, persist it in a replay store and validate
their offsets. Clients that only need current state can refresh a snapshot
from the authoritative source.
[Redis Pub/Sub delivery semantics](https://redis.io/docs/latest/develop/pubsub/#delivery-semantics)

A link that is up but too slow loses messages in the same way, once Redis
limits its memory. See [Memory of the cluster links](#memory-of-the-cluster-links).

Both buses raise the adapter's reserved `__realtime.gap` event (section
4.1 of its PROTOCOL.md) when they detect a possible loss through the paths
described below. The notice is an ordinary envelope on the topic itself,
`{ topic, event: '__realtime.gap', data: { source, reason }, j }`, without a
`seq`. A svelte-realtime stream on that topic drops its resume offsets and
loads its state again on its own, at a random moment inside the `j` window. Other
stores deliver it like any event of the topic: code that reads every event checks
`event.sourceGap` and skips it or loads the data again. `source` is
`redis-pubsub` or `redis-sharded-pubsub`. A bus needs neither a `breaker` nor a
`systemChannel` for it, and the `recovered` events above are unchanged.

- **This instance missed frames** (`reason: 'reconnected'`): its subscriber
  connection dropped and restored its channels, clients had subscribed before
  the first activation succeeded, or activation failed before it succeeded. One
  second after delivery is back, the instance publishes the notice to its own
  subscribers only (`relay: false`, `seq: false`), 256 topics per timer turn.

  The pub/sub bus carries every topic on one channel,
  so it notifies every application topic a local connection holds; the
  platform does not list its topics, so the bus reads them from the
  connections through `platform.sendTo` with a filter that matches none, and
  on a platform without `sendTo` it raises no notice.

  The server accepts connections while an `init` that awaits other setup has
  not activated the pub/sub bus yet. When the activation succeeds, the bus
  notifies exactly the topics held at that moment. If nobody had subscribed
  there is no notice, and a topic subscribed afterwards gets none. Activating
  the bus first in `init` keeps that window short.

  This applies to a pub/sub bus activated while no other one runs on the
  worker, to every one activated before `init` has finished, and to one that
  you deactivate and activate again. A new bus added while another one runs
  notifies nobody, because it cannot tell its own topics from those of the
  others. Activate a
  [bus per tenant](operations/multi-tenant.md#full-multi-tenant-example) before
  the tenant's clients can subscribe.

  On an active [sharded bus](extensions/sharded-pubsub.md), new follows
  and both subscribe hooks keep their counts during an outage or an open
  circuit. Local delivery continues. The bus retries missing channels when
  the subscriber is ready, when the breaker recovers and on a timer that
  doubles from 1 to 30 seconds. A confirmed refusal such as `NOPERM` during
  admission still rejects the call. A refusal during repair is reported
  once per failure streak and retried while the channel is wanted.

  Once delivery resumes, the sharded bus notifies local viewers on the
  repaired channels. A standalone reconnect covers all followed topics.
  The bus counts viewers with `platform.subscribers(topic)`. Without that
  method it raises no reconnect notices.

  For both buses the `j` window is 1 ms times the larger of the topic's local
  subscriber count and the worker's open connection count
  (`platform.connections`), capped at 2 seconds. This spreads reloads even
  when a round covers many small topics. Losses during the first
  second merge into the same round, and two rounds are at least ten seconds
  apart, so a subscriber that keeps reconnecting, or any number of instances
  reporting one topic, makes each client reload it at most once in ten
  seconds.

  A notice the platform refuses (`publish`
  returns `false`, as under an egress ceiling) is offered again after 1, 2, 4
  and 8 seconds. If a new loss starts the next round first, that round also
  offers each still-refused topic with attempts remaining. Only a new loss on
  the same topic starts a fresh five-attempt budget for it.
- **This instance's relay did not reach Redis** (`reason: 'relay-dropped'`):
  the relay queue or the envelope bound refused the envelope, the breaker was
  open, or the publish failed. Its own subscribers were served, so it
  publishes nothing locally.

  It remembers the topics and, one second after
  the first loss, relays one notice per topic to the other instances and
  workers. Each of them then owes that topic a notice and publishes it in its
  own next round, as above: to its own subscribers of the topic only, once
  per round however many instances named it, with the `j` window described
  above, and it relays nothing in turn. An instance on an earlier release
  delivers the relayed notice as it arrives, with a 2 second window.

  A notice Redis does not take waits twice as long before the next
  attempt, up to 30 seconds, until it goes out. On a bus with a breaker that
  never opened, a notice that goes out is also the successful relay the
  `recovered` request above waits for.

  The set is bounded so that a
  long outage cannot grow it: it holds 8192 topics between two attempts, as
  many as the relay queue holds envelopes, and a drop on a further topic is
  counted in the relay drop metrics only. A receiving instance holds as many
  named topics for one round. Additional peer-named topics in that round are ignored.

  Pending outbound notices
  are flushed best-effort on `deactivate()`. A `publishBatched` call the queue
  refuses throws before local delivery and loses nothing, so it raises none.

A [replay store that lost an event](replay-publish-outcomes.md#when-an-event-is-lost)
publishes a notice of its own with the source `replay` once Redis or PostgreSQL
accepts writes again. Both buses merge it into the rounds of the receiving
instance like the notice of a peer's bus.

A `__`-prefixed topic never gets a notice: its consumer is a plugin that
re-establishes its own state. The notice is ephemeral, as the adapter defines
it: a client that was disconnected while it went out loads fresh state when
it reconnects, or validates its resume offsets against the replay store. A
`__realtime.gap` event with any other `source`, such as one an application or a
database bridge publishes through the wrapped platform, is relayed and
delivered like any other event. So is one with a sequence number, which is
application data even if it names the bus as its source. Pass the number as
`seq`: an event published without that option reaches the other instances
unnumbered, and clients there read it as a notice. Whoever can publish on the
bus channel can send either kind; a notice makes clients reload and grants
nothing.

## Memory of the cluster links

Redis Cluster forwards every `PUBLISH` to all other nodes. What a link between
two nodes cannot send yet stays in the memory of the sending node, and the
reply to `PUBLISH` does not wait for it. By default Redis sets no limit
(`cluster-link-sendbuf-limit 0`), so publishing more than the links can carry
fills the memory of the nodes and no publisher sees an error.

Set a limit on every node, for example:

```text
cluster-link-sendbuf-limit 256mb
```

The limit counts per link. A message that waits for several nodes is stored
once, so equally slow links need the memory of one. The value must be larger
than your largest message. The comment in `redis.conf` recommends at least
`1gb`, which fits any message Redis accepts. Messages of these buses are much
smaller, so a lower value works. Redis checks the limit ten times a second, and a
buffer can pass it for that time. `maxmemory` does not replace the limit: the
buffers count towards it, so Redis evicts keys or refuses writes to make room,
and still accepts `PUBLISH`. The setting needs Redis 7.0 or later, or Valkey.

When a buffer passes the limit, Redis frees that link and connects it again.
Messages in the buffer are gone for the subscribers on the other node. Their own
connection stays open, so the bus raises no gap notice. Use a replay store for
changes that every client must receive.

Watch these on every node:

- `mem_cluster_links` in `INFO memory`: bytes held for the links. A value that
  keeps growing means the links are too slow for the publish rate.
- `total_cluster_links_buffer_limit_exceeded` in `CLUSTER INFO`: links freed by
  the limit. Every increase means lost messages.

With six Redis 7.4 nodes, links limited to 100 Mbit/s and 200 Mbit/s of 100 KB
messages for 20 seconds, the publishing node behaved as follows:

| `cluster-link-sendbuf-limit` | Highest `mem_cluster_links` | Messages that reached a subscriber on another node |
|---|---|---|
| `0` (default) | 465 MB, still growing when publishing stopped | 4,950 of 4,950, most of them late |
| `64mb` | 64 MB | 857 of 4,950 |
| `32mb` | 31 MB | 678 of 4,940 |

At 10 Mbit/s the same links held nothing and every message arrived. A limit
protects the memory; it does not add bandwidth. The
[sharded bus](extensions/sharded-pubsub.md) forwards a message only to the
replicas of its shard and removes most of this traffic.

# Error reference

[Package overview](../README.md) | [Public entry points](public-entries.md)

For thrown errors such as lock or task timeouts, look up the [operational error codes](./public-error-codes.md) by message or class.

Search this page with the exact stable ID, event, or beginning of the line you saw.
Three kinds of failure are indexed here, each with its cause, what it means for traffic,
whether anything recovers on its own, and what to do next:

- Thrown errors. The Error message starts with the indexed prefix and ends with the
  stable ID tag and a link to the relevant extension guide.
- Diagnostic events. Each is one canonical line
  `[lantean/diagnostic source=svelte-adapter-uws-extensions component=<component> event=<event> severity=<severity>] <message> {json}`,
  the same grammar the adapter prints, so `parseDiagnostic()` from `svelte-adapter-uws/observability`
  parses it and a sink installed through either package receives the record. The indexed prefix is
  that line up to and including the invariant part of the message.
- Plain console lines, printed through the registry so each carries its stable ID tag
  and the printed text cannot drift from the indexed prefix.

The adapter ships its own reference for its runtime at
[svelte-adapter-uws docs/errors.md](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/docs/errors.md).

| Stable ID | Code or event | Searchable message prefix |
|---|---|---|
| [EXTENSIONS-ERR-REGISTRY-REQUEST-TARGET](#extensions-err-registry-request-target) | `registry.request.invalid-target` | `registry.request: target must be a non-empty userId string` |
| [EXTENSIONS-ERR-REGISTRY-REQUEST-EVENT](#extensions-err-registry-request-event) | `registry.request.invalid-event` | `registry.request: event must be a non-empty string` |
| [EXTENSIONS-ERR-REGISTRY-REQUEST-OFFLINE](#extensions-err-registry-request-offline) | `REGISTRY_TARGET_OFFLINE` | `registry.request: target user is offline` |
| [EXTENSIONS-ERR-REGISTRY-REQUEST-LOOKUP](#extensions-err-registry-request-lookup) | `REGISTRY_LOOKUP_FAILED` | `registry.request: cannot tell whether the target user is offline, the lookup failed` |
| [EXTENSIONS-ERR-REGISTRY-REQUEST-PENDING](#extensions-err-registry-request-pending) | `REGISTRY_PENDING_LIMIT` | `registry.request: pending requests exceeded ` |
| [EXTENSIONS-ERR-REGISTRY-REQUEST-TIMEOUT](#extensions-err-registry-request-timeout) | `REGISTRY_REQUEST_TIMEOUT` | `registry.request: timed out after ` |
| [EXTENSIONS-ERR-REGISTRY-SESSION-TARGET](#extensions-err-registry-session-target) | `registry.request-session.invalid-target` | `registry.requestSession: target must be a non-empty sessionId string` |
| [EXTENSIONS-ERR-REGISTRY-SESSION-EVENT](#extensions-err-registry-session-event) | `registry.request-session.invalid-event` | `registry.requestSession: event must be a non-empty string` |
| [EXTENSIONS-ERR-REGISTRY-SESSION-OFFLINE](#extensions-err-registry-session-offline) | `REGISTRY_TARGET_OFFLINE` | `registry.requestSession: target session is offline` |
| [EXTENSIONS-ERR-REGISTRY-SESSION-LOOKUP](#extensions-err-registry-session-lookup) | `REGISTRY_LOOKUP_FAILED` | `registry.requestSession: cannot tell whether the target session is offline, the lookup failed` |
| [EXTENSIONS-ERR-REGISTRY-SESSION-PENDING](#extensions-err-registry-session-pending) | `REGISTRY_PENDING_LIMIT` | `registry.requestSession: pending requests exceeded ` |
| [EXTENSIONS-ERR-REGISTRY-SESSION-TIMEOUT](#extensions-err-registry-session-timeout) | `REGISTRY_REQUEST_TIMEOUT` | `registry.requestSession: timed out after ` |
| [EXTENSIONS-ERR-REGISTRY-SEND-TARGET](#extensions-err-registry-send-target) | `registry.send.invalid-target` | `registry.send: target must be a non-empty userId string` |
| [EXTENSIONS-ERR-REGISTRY-SEND-COALESCED-TARGET](#extensions-err-registry-send-coalesced-target) | `registry.send-coalesced.invalid-target` | `registry.sendCoalesced: target must be a non-empty userId string` |
| [EXTENSIONS-ERR-CIRCUIT-OPEN](#extensions-err-circuit-open) | `CIRCUIT_BROKEN` | `circuit breaker is open - backend unavailable` |
| [EXTENSIONS-ERR-CAPABILITY-COOKIE-METRICS](#extensions-err-capability-cookie-metrics) | `capability-cookie.metrics-instrument.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.capability-cookie event=capability-cookie.metrics-instrument.failed severity=error] The capability-cookie metrics instrument threw; further instrument failures are not reported.` |
| [EXTENSIONS-ERR-POSTGRES-POOL-IDLE-CLIENT](#extensions-err-postgres-pool-idle-client) | `postgres.pool.idle-client.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.postgres event=postgres.pool.idle-client.failed severity=error] An idle Postgres pool client reported an error.` |
| [EXTENSIONS-ERR-POSTGRES-POOL-METRICS](#extensions-err-postgres-pool-metrics) | `postgres.pool.metrics.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.postgres event=postgres.pool.metrics.failed severity=error] A metric of the Postgres client threw; further failures of this metric are not reported.` |
| [EXTENSIONS-ERR-POSTGRES-TRANSACTION-CLIENT](#extensions-err-postgres-transaction-client) | `postgres.transaction.client.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.postgres event=postgres.transaction.client.failed severity=error] A Postgres connection checked out for a transaction reported an error.` |
| [EXTENSIONS-ERR-POSTGRES-MIGRATIONS-TRANSACTION-POOLER](#extensions-err-postgres-migrations-transaction-pooler) | `postgres.migrations.transaction-pooler` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.postgres.migrations event=postgres.migrations.transaction-pooler severity=warn] Postgres migrations are running over a connection that appears to use transaction pooling; session advisory locks and session timeouts are unsafe through a transaction pooler.` |
| [EXTENSIONS-ERR-POSTGRES-NOTIFY-PAYLOAD-NEAR-LIMIT](#extensions-err-postgres-notify-payload-near-limit) | `postgres.notify.payload-near-limit` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.postgres.notify event=postgres.notify.payload-near-limit severity=warn] A Postgres NOTIFY payload is approaching the 8000-byte transport limit.` |
| [EXTENSIONS-ERR-POSTGRES-NOTIFY-PARSE](#extensions-err-postgres-notify-parse) | `postgres.notify.parse.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.postgres.notify event=postgres.notify.parse.failed severity=warn] The application-owned Postgres NOTIFY parser, or the publish of its result, threw.` |
| [EXTENSIONS-ERR-POSTGRES-TASKS-OUTCOME](#extensions-err-postgres-tasks-outcome) | `postgres.tasks.outcome.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.postgres.tasks event=postgres.tasks.outcome.failed severity=error] Postgres could not confirm a task outcome.` |
| [EXTENSIONS-ERR-POSTGRES-TASKS-RESULT-CACHE](#extensions-err-postgres-tasks-result-cache) | `postgres.tasks.result-cache.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.postgres.tasks event=postgres.tasks.result-cache.failed severity=warn] The task committed but result caching did not finish.` |
| [EXTENSIONS-ERR-POSTGRES-TASKS-STATE-LISTENER](#extensions-err-postgres-tasks-state-listener) | `postgres.tasks.state-listener.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.postgres.tasks event=postgres.tasks.state-listener.failed severity=warn] The task state-change listener failed; task execution continues.` |
| [EXTENSIONS-ERR-FORGET-JOB-EVICTED](#extensions-err-forget-job-evicted) | `forget.job-evicted` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.forget-jobs event=forget.job-evicted severity=error] The erasure job store dropped an exhausted job to record a new erasure.` |
| [EXTENSIONS-ERR-FORGET-JOB-MAINTENANCE](#extensions-err-forget-job-maintenance) | `forget.job-maintenance-failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.forget-jobs event=forget.job-maintenance-failed severity=error] Erasure job metadata maintenance failed.` |
| [EXTENSIONS-ERR-CLOCK-SKEW-SAMPLE](#extensions-err-clock-skew-sample) | `redis.clock-skew.sample.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.clock-skew event=redis.clock-skew.sample.failed severity=error] A Redis clock-skew sample failed; the last good gauge value remains active.` |
| [EXTENSIONS-ERR-CLOCK-SAMPLE](#extensions-err-clock-sample) | `redis.clock.sample.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.clock event=redis.clock.sample.failed severity=error] A Redis cluster-clock sample failed; the last good state remains active.` |
| [EXTENSIONS-ERR-CLOCK-NTP-SAMPLE](#extensions-err-clock-ntp-sample) | `redis.clock.ntp-sample.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.clock event=redis.clock.ntp-sample.failed severity=warn] The auxiliary NTP clock sample failed and was excluded from this round.` |
| [EXTENSIONS-ERR-CLOCK-LEADER-OFFSET](#extensions-err-clock-leader-offset) | `redis.clock.leader-offset-read.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.clock event=redis.clock.leader-offset-read.failed severity=warn] The cluster-clock leader offset could not be published or read; the prior state remains active.` |
| [EXTENSIONS-ERR-CLOCK-LEADER-PROMISE](#extensions-err-clock-leader-promise) | `redis.clock.leader-promise.refused` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.clock event=redis.clock.leader-promise.refused severity=error] The isLeader() of the cluster-clock leader option returned a Promise, which counts as no.` |
| [EXTENSIONS-ERR-BREAKER-CALLBACK](#extensions-err-breaker-callback) | `breaker.callback.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.breaker event=breaker.callback.failed severity=error] A method of a custom circuit breaker returned a Promise that rejected.` |
| [EXTENSIONS-ERR-CURSOR-INPUT-DROPPED](#extensions-err-cursor-input-dropped) | `redis.cursor.input-dropped` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.cursor event=redis.cursor.input-dropped severity=warn] Cursor input or background work was dropped; inspect the reason and stage counters.` |
| [EXTENSIONS-ERR-REDIS-REPLAY-INPUT-DROPPED](#extensions-err-redis-replay-input-dropped) | `redis.replay.input-dropped` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.replay event=redis.replay.input-dropped severity=warn] Replay input or background work was dropped; inspect the reason and stage counters.` |
| [EXTENSIONS-ERR-REDIS-REPLAY-STREAM-INPUT-DROPPED](#extensions-err-redis-replay-stream-input-dropped) | `redis.replay-stream.input-dropped` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.replay-stream event=redis.replay-stream.input-dropped severity=warn] Stream replay input or background work was dropped; inspect the reason and stage counters.` |
| [EXTENSIONS-ERR-CURSOR-SUBSCRIBER](#extensions-err-cursor-subscriber) | `redis.cursor.subscriber.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.cursor event=redis.cursor.subscriber.failed severity=error] The Redis cursor subscriber connection reported an error.` |
| [EXTENSIONS-ERR-CURSOR-CLEANUP](#extensions-err-cursor-cleanup) | `redis.cursor.cleanup.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.cursor event=redis.cursor.cleanup.failed severity=warn] Cursor stale-entry cleanup failed; the next sweep retries.` |
| [EXTENSIONS-ERR-CURSOR-FLUSH](#extensions-err-cursor-flush) | `redis.cursor.flush.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.cursor event=redis.cursor.flush.failed severity=warn] A cursor tick could not publish one or more topics; the other topics were flushed.` |
| [EXTENSIONS-ERR-GROUPS-JOIN-HOOK](#extensions-err-groups-join-hook) | `redis.groups.join-hook.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.groups event=redis.groups.join-hook.failed severity=error] A Redis group onJoin hook returned a Promise that later rejected.` |
| [EXTENSIONS-ERR-GROUPS-EVENT-HOOK](#extensions-err-groups-event-hook) | `redis.groups.event-hook.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.groups event=redis.groups.event-hook.failed severity=error] A Redis group onLeave, onFull or onClose hook returned a Promise that rejected.` |
| [EXTENSIONS-ERR-GROUPS-META-INITIALIZE](#extensions-err-groups-meta-initialize) | `redis.groups.meta-initialize.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.groups event=redis.groups.meta-initialize.failed severity=warn] The initial Redis group metadata write failed.` |
| [EXTENSIONS-ERR-GROUPS-HEARTBEAT](#extensions-err-groups-heartbeat) | `redis.groups.heartbeat.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.groups event=redis.groups.heartbeat.failed severity=warn] A Redis group heartbeat pipeline failed.` |
| [EXTENSIONS-ERR-GROUPS-SUBSCRIBER](#extensions-err-groups-subscriber) | `redis.groups.subscriber.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.groups event=redis.groups.subscriber.failed severity=error] The Redis group subscriber connection reported an error.` |
| [EXTENSIONS-ERR-LEADER-TICK](#extensions-err-leader-tick) | `redis.leader.tick.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.leader event=redis.leader.tick.failed severity=error] A Redis leader election tick failed; leadership is fail-closed.` |
| [EXTENSIONS-ERR-LEADER-READ-CURRENT](#extensions-err-leader-read-current) | `redis.leader.read-current.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.leader event=redis.leader.read-current.failed severity=warn] The current Redis leader could not be read.` |
| [EXTENSIONS-ERR-LEADER-RELEASE](#extensions-err-leader-release) | `redis.leader.release.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.leader event=redis.leader.release.failed severity=warn] The Redis leader lease could not be released; it expires by TTL.` |
| [EXTENSIONS-ERR-LEADER-CLAIM](#extensions-err-leader-claim) | `redis.leader.claim.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.leader event=redis.leader.claim.failed severity=warn] The leader could not note in Redis that it starts a cron job.` |
| [EXTENSIONS-ERR-PRESENCE-HEARTBEAT-PUBLISH](#extensions-err-presence-heartbeat-publish) | `redis.presence.heartbeat.publish-failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.presence event=redis.presence.heartbeat.publish-failed severity=warn] A presence heartbeat could not be published for one or more topics; the TTL refresh and the other topics went ahead.` |
| [EXTENSIONS-ERR-PRESENCE-KEYSPACE-SUBSCRIBER](#extensions-err-presence-keyspace-subscriber) | `redis.presence.keyspace-subscriber.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.presence event=redis.presence.keyspace-subscriber.failed severity=error] A presence keyspace-notification subscriber connection reported an error.` |
| [EXTENSIONS-ERR-PRESENCE-KEYSPACE-SUBSCRIBE](#extensions-err-presence-keyspace-subscribe) | `redis.presence.keyspace-subscribe.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.presence event=redis.presence.keyspace-subscribe.failed severity=warn] The presence keyspace cleanup could not subscribe to key-deletion events.` |
| [EXTENSIONS-ERR-PRESENCE-KEYSPACE-EVENTS-OFF](#extensions-err-presence-keyspace-events-off) | `redis.presence.keyspace-events.off` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.presence event=redis.presence.keyspace-events.off severity=warn] A Redis server's keyspace notification setting cannot deliver the key deletions the presence cleanup listens for.` |
| [EXTENSIONS-ERR-PRESENCE-KEYSPACE-RECONCILE](#extensions-err-presence-keyspace-reconcile) | `redis.presence.keyspace-reconcile.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.presence event=redis.presence.keyspace-reconcile.failed severity=error] Presence keyspace subscriber reconciliation failed; it is retried with a backoff.` |
| [EXTENSIONS-ERR-PRESENCE-SUBSCRIBER](#extensions-err-presence-subscriber) | `redis.presence.subscriber.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.presence event=redis.presence.subscriber.failed severity=error] The Redis presence subscriber connection reported an error.` |
| [EXTENSIONS-ERR-PUBLISH-ON-COMMIT](#extensions-err-publish-on-commit) | `redis.publish.on-commit.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.publish event=redis.publish.on-commit.failed severity=error] An onCommit callback of a publish through a Redis bus returned a Promise that rejected.` |
| [EXTENSIONS-ERR-PUBLISH-RATE-SUBSCRIBER](#extensions-err-publish-rate-subscriber) | `redis.publish-rate.subscriber.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.publish-rate event=redis.publish-rate.subscriber.failed severity=error] The cluster publish-rate subscriber connection reported an error.` |
| [EXTENSIONS-ERR-PUBLISH-RATE-LISTENER](#extensions-err-publish-rate-listener) | `redis.publish-rate.listener.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.publish-rate event=redis.publish-rate.listener.failed severity=error] A publish-rate threshold listener threw; aggregation continues.` |
| [EXTENSIONS-ERR-RATELIMIT-PROXY-COLLAPSE](#extensions-err-ratelimit-proxy-collapse) | `redis.ratelimit.proxy-collapse-risk` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.ratelimit event=redis.ratelimit.proxy-collapse-risk severity=warn] A private or loopback rate-limit key was denied while no trusted address header is configured.` |
| [EXTENSIONS-ERR-REGISTRY-SUBSCRIBER](#extensions-err-registry-subscriber) | `redis.registry.subscriber.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.registry event=redis.registry.subscriber.failed severity=error] The connection-registry subscriber connection reported an error.` |
| [EXTENSIONS-ERR-SHARDED-SUBSCRIBER](#extensions-err-sharded-subscriber) | `redis.sharded-pubsub.subscriber.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.sharded-pubsub event=redis.sharded-pubsub.subscriber.failed severity=error] A sharded pub/sub subscriber connection reported an error.` |
| [EXTENSIONS-ERR-SHARDED-SUBSCRIBER-ENDED](#extensions-err-sharded-subscriber-ended) | `redis.sharded-pubsub.subscriber.ended` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.sharded-pubsub event=redis.sharded-pubsub.subscriber.ended severity=error] A sharded pub/sub subscriber connection ended for good.` |
| [EXTENSIONS-ERR-SHARDED-CHANNEL-RECONCILE](#extensions-err-sharded-channel-reconcile) | `redis.sharded-pubsub.channel-reconcile.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.sharded-pubsub event=redis.sharded-pubsub.channel-reconcile.failed severity=error] A sharded pub/sub channel could not be re-subscribed on its new owner.` |
| [EXTENSIONS-ERR-SHARDED-HEALTH-CHANNEL](#extensions-err-sharded-health-channel) | `redis.sharded-pubsub.health-channel.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.sharded-pubsub event=redis.sharded-pubsub.health-channel.failed severity=error] A sharded pub/sub bus with a breaker could not subscribe the shard channel of its health topic.` |
| [EXTENSIONS-ERR-SHARDED-RECONCILE](#extensions-err-sharded-reconcile) | `redis.sharded-pubsub.reconcile.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.sharded-pubsub event=redis.sharded-pubsub.reconcile.failed severity=error] Sharded pub/sub reconciliation could not refresh slot ownership.` |
| [EXTENSIONS-ERR-PUBSUB-ENVELOPE-OVERSIZED](#extensions-err-pubsub-envelope-oversized) | `redis.pubsub.envelope.oversized` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.pubsub event=redis.pubsub.envelope.oversized severity=warn] A publish envelope exceeds maxEnvelopeBytes and was not relayed.` |
| [EXTENSIONS-ERR-TOPIC-BROADCAST-ENVELOPE-OVERSIZED](#extensions-err-topic-broadcast-envelope-oversized) | `redis.topic-broadcast.envelope.oversized` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.topic-broadcast event=redis.topic-broadcast.envelope.oversized severity=warn] A topic broadcast reply exceeds maxEnvelopeBytes and was not relayed.` |
| [EXTENSIONS-ERR-PUBSUB-TRACE-OMITTED](#extensions-err-pubsub-trace-omitted) | `redis.pubsub.trace-context.omitted` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.pubsub event=redis.pubsub.trace-context.omitted severity=warn] Trace context was omitted from a relay envelope that would otherwise exceed maxEnvelopeBytes.` |
| [EXTENSIONS-ERR-SHARDED-TRACE-OMITTED](#extensions-err-sharded-trace-omitted) | `redis.sharded-pubsub.trace-context.omitted` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.sharded-pubsub event=redis.sharded-pubsub.trace-context.omitted severity=warn] Trace context was omitted from a shard relay envelope that would otherwise exceed maxEnvelopeBytes.` |
| [EXTENSIONS-ERR-REDIS-REPLAY-STORAGE-FALLBACK](#extensions-err-redis-replay-storage-fallback) | `redis.replay.storage-fallback` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.replay event=redis.replay.storage-fallback severity=warn] Replay storage failed. Attempting live delivery without a replay sequence.` |
| [EXTENSIONS-ERR-REDIS-REPLAY-STREAM-STORAGE-FALLBACK](#extensions-err-redis-replay-stream-storage-fallback) | `redis.replay-stream.storage-fallback` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.replay-stream event=redis.replay-stream.storage-fallback severity=warn] Stream replay storage failed. Attempting live delivery without a replay sequence.` |
| [EXTENSIONS-ERR-POSTGRES-REPLAY-STORAGE-FALLBACK](#extensions-err-postgres-replay-storage-fallback) | `postgres.replay.storage-fallback` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.postgres.replay event=postgres.replay.storage-fallback severity=warn] Replay storage failed. Attempting live delivery without a replay sequence.` |
| [EXTENSIONS-ERR-REDIS-REPLAY-RETENTION-UNBOUNDED](#extensions-err-redis-replay-retention-unbounded) | `redis.replay.retention-unbounded` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.replay event=redis.replay.retention-unbounded severity=warn] A Redis replay buffer was created with no ttlSeconds and no forgetUserId, so its stored payloads never expire and live.forget cannot erase them.` |
| [EXTENSIONS-ERR-REDIS-REPLAY-STREAM-RETENTION-UNBOUNDED](#extensions-err-redis-replay-stream-retention-unbounded) | `redis.replay-stream.retention-unbounded` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.replay-stream event=redis.replay-stream.retention-unbounded severity=warn] A Redis stream replay buffer was created with no ttlSeconds and no forgetUserId, so its stored payloads never expire and live.forget cannot erase them.` |
| [EXTENSIONS-ERR-POSTGRES-REPLAY-RETENTION-UNBOUNDED](#extensions-err-postgres-replay-retention-unbounded) | `postgres.replay.retention-unbounded` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.postgres.replay event=postgres.replay.retention-unbounded severity=warn] A Postgres replay buffer was created with no ttlSeconds and no forgetUserId, so its stored payloads never expire and live.forget cannot erase them.` |
| [EXTENSIONS-ERR-REDIS-REPLAY-TOPICS-OVER-CAP](#extensions-err-redis-replay-topics-over-cap) | `redis.replay.topics-over-cap` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.replay event=redis.replay.topics-over-cap severity=warn] The Redis replay store holds more topics than maxTopics, so the least recently used ones are being evicted with their history.` |
| [EXTENSIONS-ERR-REDIS-REPLAY-DROPPED-TOPICS-IN-USE](#extensions-err-redis-replay-dropped-topics-in-use) | `redis.replay.dropped-topics-in-use` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.replay event=redis.replay.dropped-topics-in-use severity=warn] Topics that the Redis replay store dropped past maxTopics keep getting events.` |
| [EXTENSIONS-ERR-POSTGRES-REPLAY-TOPICS-OVER-CAP](#extensions-err-postgres-replay-topics-over-cap) | `postgres.replay.topics-over-cap` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.postgres.replay event=postgres.replay.topics-over-cap severity=warn] The Postgres replay table holds more topics than maxTopics, so the least recently used ones are being evicted with their history.` |
| [EXTENSIONS-ERR-POSTGRES-REPLAY-DROPPED-TOPICS-IN-USE](#extensions-err-postgres-replay-dropped-topics-in-use) | `postgres.replay.dropped-topics-in-use` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.postgres.replay event=postgres.replay.dropped-topics-in-use severity=warn] Topics that the Postgres replay store dropped past maxTopics keep getting events.` |
| [EXTENSIONS-ERR-REPLAY-LOST-TOPICS-OVER-CAP](#extensions-err-replay-lost-topics-over-cap) | `replay.lost-topics-over-cap` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.replay event=replay.lost-topics-over-cap severity=error] A replay store lost events on more topics than it can remember, so the pages of the others are not told to load again.` |
| [EXTENSIONS-ERR-REDIS-DEAD-LETTER-RETENTION-UNBOUNDED](#extensions-err-redis-dead-letter-retention-unbounded) | `redis.dead-letter.retention-unbounded` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.dead-letter event=redis.dead-letter.retention-unbounded severity=warn] A Redis dead-letter store was created with no ttlMs and no forgetUserId, so its stored payloads never expire and live.forget cannot erase them.` |
| [EXTENSIONS-ERR-POSTGRES-DEAD-LETTER-RETENTION-UNBOUNDED](#extensions-err-postgres-dead-letter-retention-unbounded) | `postgres.dead-letter.retention-unbounded` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.postgres.dead-letter event=postgres.dead-letter.retention-unbounded severity=warn] A Postgres dead-letter store was created with no ttlMs and no forgetUserId, so its stored payloads never expire and live.forget cannot erase them.` |
| [EXTENSIONS-ERR-RATELIMIT-STORE-FLOOR](#extensions-err-ratelimit-store-floor) | `redis.ratelimit.store-unreachable` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.ratelimit event=redis.ratelimit.store-unreachable severity=warn] The rate-limit store is unreachable; verdicts are decided on the in-process floor.` |
| [EXTENSIONS-ERR-COMPOSITE-RATELIMIT-STORE-FLOOR](#extensions-err-composite-ratelimit-store-floor) | `redis.composite-ratelimit.store-unreachable` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.composite-ratelimit event=redis.composite-ratelimit.store-unreachable severity=warn] The composite rate-limit store is unreachable; verdicts are decided on the in-process floor.` |
| [EXTENSIONS-ERR-PRESENCE-ENVELOPE-OVERSIZED](#extensions-err-presence-envelope-oversized) | `redis.presence.envelope-oversized` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.presence event=redis.presence.envelope-oversized severity=warn] A presence event envelope exceeds maxEnvelopeBytes and was not relayed to other instances.` |
| [EXTENSIONS-ERR-PUBLISH-RATE-REMOTE-CAP](#extensions-err-publish-rate-remote-cap) | `redis.publish-rate.remote-instances-capped` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.publish-rate event=redis.publish-rate.remote-instances-capped severity=warn] The publish-rate aggregator reached its sibling-instance bound; stale entries are evicted and envelopes past the bound are dropped.` |
| [EXTENSIONS-ERR-REGISTRY-INDEX-BUCKET](#extensions-err-registry-index-bucket) | `redis.registry.index-bucket.large` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.registry event=redis.registry.index-bucket.large severity=warn] A registry secondary-index bucket is very large and keeps growing.` |
| [EXTENSIONS-ERR-REGISTRY-USER-INDEX](#extensions-err-registry-user-index) | `redis.registry.user-index.large` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.registry event=redis.registry.user-index.large severity=warn] The cluster-wide registry user index is very large and keeps growing.` |
| [EXTENSIONS-ERR-REGISTRY-ID-INVALID](#extensions-err-registry-id-invalid) | `redis.registry.id.invalid` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.registry event=redis.registry.id.invalid severity=warn] A connection registry option returned a value that cannot be an id, so nothing was registered for it. Return a string.` |
| [EXTENSIONS-ERR-SESSION-UPGRADE-ANSWER](#extensions-err-session-upgrade-answer) | `redis.session.upgrade-answer.empty` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.session event=redis.session.upgrade-answer.empty severity=error] The upgrade hook given to withHooks() returned a value that names no user, so the connection was refused with 401.` |
| [EXTENSIONS-ERR-RELAY-EXPIRED](#extensions-err-relay-expired) | `redis.relay.expired` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.relay event=redis.relay.expired severity=warn] Queued Redis relays expired before submission.` |
| [EXTENSIONS-ERR-PUBSUB-RELAY-BURST](#extensions-err-pubsub-relay-burst) | `redis.pubsub.relay-batch.burst` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.pubsub event=redis.pubsub.relay-batch.burst severity=warn] The Redis relay queue refused a new envelope at its retained entry or byte bound.` |
| [EXTENSIONS-ERR-PUBSUB-SYSTEM-CHANNEL-REFUSED](#extensions-err-pubsub-system-channel-refused) | `redis.pubsub.system-channel.refused` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.pubsub event=redis.pubsub.system-channel.refused severity=warn] A connection was not subscribed to the bus's systemChannel, so it gets no degraded or recovered events.` |
| [EXTENSIONS-ERR-SHARDED-RELAY-BURST](#extensions-err-sharded-relay-burst) | `redis.sharded-pubsub.relay-batch.channel-burst` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.sharded-pubsub event=redis.sharded-pubsub.relay-batch.channel-burst severity=warn] The sharded Redis relay queue refused a new envelope at its retained entry or byte bound.` |
| [EXTENSIONS-ERR-PUBSUB-RELAY-CODEC-FAILED](#extensions-err-pubsub-relay-codec-failed) | `redis.pubsub.relay.codec.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.pubsub event=redis.pubsub.relay.codec.failed severity=error] A relayed wire codec failed to encode on this instance; its subscribers received that frame as JSON.` |
| [EXTENSIONS-ERR-SHARDED-RELAY-CODEC-FAILED](#extensions-err-sharded-relay-codec-failed) | `redis.sharded-pubsub.relay.codec.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.sharded-pubsub event=redis.sharded-pubsub.relay.codec.failed severity=error] A relayed wire codec failed to encode on this instance; its subscribers received that frame as JSON.` |
| [EXTENSIONS-ERR-REDIS-DUPLICATES](#extensions-err-redis-duplicates) | `redis.client.duplicates.excessive` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.client event=redis.client.duplicates.excessive severity=warn] One Redis client has spawned more duplicate connections than a process should need.` |
| [EXTENSIONS-ERR-SMOOTH-OWNER-FALLBACK](#extensions-err-smooth-owner-fallback) | `redis.smooth.relay-owner.unresolved` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.smooth event=redis.smooth.relay-owner.unresolved severity=warn] The smooth relay channel owner could not be resolved; publishes are pinned to a fallback master.` |
| [EXTENSIONS-ERR-SMOOTH-EPOCH-MISSING](#extensions-err-smooth-epoch-missing) | `redis.smooth.epoch.missing` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.smooth event=redis.smooth.epoch.missing severity=error] A smooth cluster call arrived without an ownership epoch; the caller predates the SmoothCluster ownershipVersion 1 contract.` |
| [EXTENSIONS-ERR-SMOOTH-LEASE-FAILED](#extensions-err-smooth-lease-failed) | `redis.smooth.lease.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.smooth event=redis.smooth.lease.failed severity=error] A smooth ownership lease call failed at Redis.` |
| [EXTENSIONS-ERR-SMOOTH-RELAY-BACKLOG](#extensions-err-smooth-relay-backlog) | `redis.smooth.relay.backlog` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.smooth event=redis.smooth.relay.backlog severity=warn] Smooth owner frames exceeded a topic or shared backlog limit. The relay dropped queued frames.` |
| [EXTENSIONS-ERR-SMOOTH-ROOM-UNLISTED](#extensions-err-smooth-room-unlisted) | `redis.smooth.room.unlisted` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.smooth event=redis.smooth.room.unlisted severity=warn] A smooth sync request targeted a topic outside roomTopics; visitors on this server cannot receive that world, so roomTopics must name every topic they can join.` |
| [EXTENSIONS-ERR-SMOOTH-COMMANDS-DROPPED](#extensions-err-smooth-commands-dropped) | `redis.smooth.commands.dropped` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.smooth event=redis.smooth.commands.dropped severity=warn] A player sent smooth commands faster than this server forwards them to the room owner. The excess was dropped.` |
| [EXTENSIONS-ERR-SMOOTH-SHOTS-DROPPED](#extensions-err-smooth-shots-dropped) | `redis.smooth.shots.dropped` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.smooth event=redis.smooth.shots.dropped severity=warn] A player sent shots faster than this server forwards them to the room owner. The excess was dropped.` |
| [EXTENSIONS-ERR-RESUME-TOPICS-TRUNCATED](#extensions-err-resume-topics-truncated) | `replay.resume.topics-truncated` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.replay event=replay.resume.topics-truncated severity=warn] A resume request presented more topics than the per-request bound; the remainder were not resumed.` |
| [EXTENSIONS-ERR-RESUME-REPLAY-FAILED](#extensions-err-resume-replay-failed) | `replay.resume.replay-failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.replay event=replay.resume.replay-failed severity=error] A resume gap-fill failed for one or more topics; those topics were told to rehydrate.` |
| [EXTENSIONS-ERR-HEALTH-POLICY](#extensions-err-health-policy) | `health.policy.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.health event=health.policy.failed severity=warn] The health notice omitted a field or the policy details.` |
| [EXTENSIONS-ERR-PROMETHEUS-COLLECTOR](#extensions-err-prometheus-collector) | `prometheus.collector.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.prometheus event=prometheus.collector.failed severity=warn] A gauge collector failed and the scrape omitted that gauge.` |
| [EXTENSIONS-ERR-PROMETHEUS-SERIES-CAP](#extensions-err-prometheus-series-cap) | `prometheus.series.cap-reached` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.prometheus event=prometheus.series.cap-reached severity=warn] A metric reached its maxSeries cap; new label sets for it are dropped.` |
| [EXTENSIONS-ERR-POSTGRES-TASKS-SWEEP](#extensions-err-postgres-tasks-sweep) | `postgres.tasks.sweep.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.postgres.tasks event=postgres.tasks.sweep.failed severity=error] A background task sweep failed.` |
| [EXTENSIONS-ERR-POSTGRES-BACKGROUND-QUEUE-SAMPLE](#extensions-err-postgres-background-queue-sample) | `postgres.background.queue.sample.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.postgres.background-queue event=postgres.background.queue.sample.failed severity=warn] PostgreSQL background queue sampling failed.` |
| [EXTENSIONS-ERR-REDIS-CLIENT](#extensions-err-redis-client) | `redis.client.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.client event=redis.client.failed severity=error] The Redis client reported an error.` |
| [EXTENSIONS-ERR-REDIS-START-WAITING](#extensions-err-redis-start-waiting) | `redis.start.waiting` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.client event=redis.start.waiting severity=error] Redis does not answer, so the start waits for it.` |
| [EXTENSIONS-ERR-REDIS-RESUBSCRIBE](#extensions-err-redis-resubscribe) | `redis.subscriber.resubscribe.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.subscriber event=redis.subscriber.resubscribe.failed severity=error] Redis refused a subscription restored after a reconnect.` |
| [EXTENSIONS-ERR-REDIS-SUBSCRIBER-INTERRUPTED](#extensions-err-redis-subscriber-interrupted) | `redis.subscriber.interrupted` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.subscriber event=redis.subscriber.interrupted severity=error] A Redis subscriber disconnected before it could restore its channels.` |
| [EXTENSIONS-ERR-REDIS-SUBSCRIBER-SILENT](#extensions-err-redis-subscriber-silent) | `redis.subscriber.silent` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.subscriber event=redis.subscriber.silent severity=error] A Redis subscriber connection stopped answering and was closed.` |
| [EXTENSIONS-ERR-REDIS-SUBSCRIBER-UNREACHABLE](#extensions-err-redis-subscriber-unreachable) | `redis.subscriber.unreachable` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.subscriber event=redis.subscriber.unreachable severity=error] No node of the Redis Cluster accepted a subscriber connection.` |
| [EXTENSIONS-ERR-PUBSUB-SUBSCRIBER](#extensions-err-pubsub-subscriber) | `redis.pubsub.subscriber.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.pubsub event=redis.pubsub.subscriber.failed severity=error] The pub/sub bus subscriber connection reported an error.` |
| [EXTENSIONS-ERR-PUBSUB-ACTIVATION](#extensions-err-pubsub-activation) | `redis.pubsub.activation.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.pubsub event=redis.pubsub.activation.failed severity=error] The pub/sub bus could not activate on this platform.` |
| [EXTENSIONS-ERR-PUBSUB-SUBSCRIBE](#extensions-err-pubsub-subscribe) | `redis.pubsub.subscribe.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.pubsub event=redis.pubsub.subscribe.failed severity=error] The pub/sub bus could not subscribe to its channel.` |
| [EXTENSIONS-ERR-PUBSUB-SUBSCRIBER-ENDED](#extensions-err-pubsub-subscriber-ended) | `redis.pubsub.subscriber.ended` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.pubsub event=redis.pubsub.subscriber.ended severity=error] The pub/sub bus subscriber connection ended for good.` |
| [EXTENSIONS-ERR-CRDT-SUBSCRIBER](#extensions-err-crdt-subscriber) | `redis.crdt.subscriber.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.crdt event=redis.crdt.subscriber.failed severity=error] The CRDT relay subscriber connection reported an error.` |
| [EXTENSIONS-ERR-CRDT-HANDLER](#extensions-err-crdt-handler) | `redis.crdt.handler.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.crdt event=redis.crdt.handler.failed severity=error] A CRDT relay message handler threw; the relay listener stays active.` |
| [EXTENSIONS-ERR-CRDT-VERSION](#extensions-err-crdt-version) | `redis.crdt.version.mismatch` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.crdt event=redis.crdt.version.mismatch severity=warn] The CRDT relay dropped a frame from an incompatible peer.` |
| [EXTENSIONS-ERR-REVOCATION-HISTORY-LOST](#extensions-err-revocation-history-lost) | `redis.revocation.history.lost` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.revocation event=redis.revocation.history.lost severity=warn] Redis lost revocation history, so this server ends its identified connections and starts anew.` |
| [EXTENSIONS-ERR-REVOCATION-TRACKED-FULL](#extensions-err-revocation-tracked-full) | `redis.revocation.tracked.full` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.revocation event=redis.revocation.tracked.full severity=warn] This server already tracks as many identities as maxTracked allows and refuses further ones.` |
| [EXTENSIONS-ERR-AGGREGATE-GENERATION-CONNECTION](#extensions-err-aggregate-generation-connection) | `redis.aggregate-generations.connection.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.aggregate-generations event=redis.aggregate-generations.connection.failed severity=error] The aggregate generation store connection reported an error.` |
| [EXTENSIONS-ERR-SMOOTH-SUBSCRIBER](#extensions-err-smooth-subscriber) | `redis.smooth.subscriber.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.smooth event=redis.smooth.subscriber.failed severity=error] The smooth relay subscriber connection reported an error.` |
| [EXTENSIONS-ERR-SMOOTH-HANDLER](#extensions-err-smooth-handler) | `redis.smooth.handler.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.smooth event=redis.smooth.handler.failed severity=error] A smooth relay message handler threw; the relay listener stays active.` |
| [EXTENSIONS-ERR-TOPIC-BROADCAST-SUBSCRIBER](#extensions-err-topic-broadcast-subscriber) | `redis.topic-broadcast.subscriber.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.topic-broadcast event=redis.topic-broadcast.subscriber.failed severity=error] The topic-broadcast subscriber connection reported an error.` |
| [EXTENSIONS-ERR-CRDT-SUBSCRIBE](#extensions-err-crdt-subscribe) | `redis.crdt.subscribe.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.crdt event=redis.crdt.subscribe.failed severity=error] The CRDT relay could not subscribe to its channel.` |
| [EXTENSIONS-ERR-SMOOTH-SUBSCRIBE](#extensions-err-smooth-subscribe) | `redis.smooth.subscribe.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.smooth event=redis.smooth.subscribe.failed severity=error] The smooth relay could not subscribe to its channel.` |
| [EXTENSIONS-ERR-TOPIC-BROADCAST-SUBSCRIBE](#extensions-err-topic-broadcast-subscribe) | `redis.topic-broadcast.subscribe.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.topic-broadcast event=redis.topic-broadcast.subscribe.failed severity=error] The topic broadcast could not subscribe to its channel.` |
| [EXTENSIONS-ERR-CURSOR-SUBSCRIBE](#extensions-err-cursor-subscribe) | `redis.cursor.subscribe.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.cursor event=redis.cursor.subscribe.failed severity=error] The cursor relay could not subscribe to its channel.` |
| [EXTENSIONS-ERR-REDIS-AUTH-PASSWORDLESS-DEFAULT](#extensions-err-redis-auth-passwordless-default) | `redis.auth.passwordless-default` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.client event=redis.auth.passwordless-default severity=error] Redis refused password-only authentication because the default user has no password.` |
| [EXTENSIONS-ERR-POSTGRES-NOTIFY-CONNECTION](#extensions-err-postgres-notify-connection) | `postgres.notify.connection.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.postgres.notify event=postgres.notify.connection.failed severity=error] The Postgres LISTEN connection of a NOTIFY bridge reported an error and was closed.` |
| [EXTENSIONS-ERR-POSTGRES-NOTIFY-START-WAITING](#extensions-err-postgres-notify-start-waiting) | `postgres.notify.start.waiting` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.postgres.notify event=postgres.notify.start.waiting severity=error] PostgreSQL does not answer, so the start of a NOTIFY bridge waits for it.` |
| [EXTENSIONS-ERR-POSTGRES-NOTIFY-GAP-TOPICS](#extensions-err-postgres-notify-gap-topics) | `postgres.notify.gap-topics.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.postgres.notify event=postgres.notify.gap-topics.failed severity=error] The Postgres NOTIFY bridge could not load its recovery topics.` |
| [EXTENSIONS-ERR-POSTGRES-TASKS-WORKER-FILE](#extensions-err-postgres-tasks-worker-file) | `postgres.tasks.worker-file.missing` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.postgres.tasks event=postgres.tasks.worker-file.missing severity=warn] A task worker file does not exist; every run of the task fails until it does.` |
| [EXTENSIONS-ERR-FORGET-USER-ID-INVALID](#extensions-err-forget-user-id-invalid) | `erasure.forget-user-id.invalid` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.erasure event=erasure.forget-user-id.invalid severity=warn] A forgetUserId extractor returned a value that is not a string, finite number, bigint, null or undefined; the record was not attributed to a user.` |
| [EXTENSIONS-ERR-SINK-FAILED](#extensions-err-sink-failed) | `operational.sink.failed` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.observability event=operational.sink.failed severity=error] The configured operational event sink failed; console fallback was restored for this event.` |
| [EXTENSIONS-ERR-INVARIANT](#extensions-err-invariant) | `invariant.violated` | `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.assertion event=invariant.violated severity=` |
| [EXTENSIONS-ERR-DIAGNOSTIC-RECORD-SHAPE](#extensions-err-diagnostic-record-shape) | `observability.diagnostic.record-shape` | `[extensions] operational event dropped, invalid record shape` |
| [EXTENSIONS-ERR-DIAGNOSTIC-RENDER-COLLAPSE](#extensions-err-diagnostic-render-collapse) | `observability.diagnostic.render-collapse` | `[extensions] diagnostic render failed: ` |
| [EXTENSIONS-ERR-DIAGNOSTIC-CONSOLE-WRITE](#extensions-err-diagnostic-console-write) | `observability.diagnostic.console-write` | `[extensions] diagnostic rendered but the console refused it: ` |
| [EXTENSIONS-ERR-DIAGNOSTIC-SINK-NOTICE](#extensions-err-diagnostic-sink-notice) | `observability.diagnostic.sink-notice` | `[extensions] operational sink failed and its failure notice could not be built: ` |

<a id="extensions-err-registry-request-target"></a>
## `EXTENSIONS-ERR-REGISTRY-REQUEST-TARGET`

- **Code/event:** `registry.request.invalid-target`
- **Message prefix:** `registry.request: target must be a non-empty userId string`
- **Cause:** request() received an empty or non-string user identifier.
- **Consequence:** The request is rejected before registry or network work begins.
- **Automatic recovery:** None; invalid input is not retried.
- **Next action:** Pass the canonical non-empty user ID recorded by the registry identify callback.
- **Operator shortlink:** `https://svti.me/registry-index`
- **Packaged reference:** `docs/errors.md#extensions-err-registry-request-target`
- **Runtime sources:** [src/redis/registry.js](../src/redis/registry.js)

<a id="extensions-err-registry-request-event"></a>
## `EXTENSIONS-ERR-REGISTRY-REQUEST-EVENT`

- **Code/event:** `registry.request.invalid-event`
- **Message prefix:** `registry.request: event must be a non-empty string`
- **Cause:** request() received an empty or non-string event name.
- **Consequence:** The request is rejected before registry or network work begins.
- **Automatic recovery:** None; invalid input is not retried.
- **Next action:** Pass the non-empty client onRequest event name.
- **Operator shortlink:** `https://svti.me/registry-index`
- **Packaged reference:** `docs/errors.md#extensions-err-registry-request-event`
- **Runtime sources:** [src/redis/registry.js](../src/redis/registry.js)

<a id="extensions-err-registry-request-offline"></a>
## `EXTENSIONS-ERR-REGISTRY-REQUEST-OFFLINE`

- **Code/event:** `REGISTRY_TARGET_OFFLINE`
- **Message prefix:** `registry.request: target user is offline`
- **Cause:** No live registry owner exists for the requested user, or its local socket has closed.
- **Consequence:** The request is not delivered and the caller promise rejects.
- **Automatic recovery:** A new connection open registers an owner; a surviving local connection can restore an absent registration on its next heartbeat.
- **Next action:** Treat the user as offline and retry after a registry lookup confirms a live owner.
- **Operator shortlink:** `https://svti.me/registry-index`
- **Packaged reference:** `docs/errors.md#extensions-err-registry-request-offline`
- **Runtime sources:** [src/redis/registry.js](../src/redis/registry.js)

<a id="extensions-err-registry-request-lookup"></a>
## `EXTENSIONS-ERR-REGISTRY-REQUEST-LOOKUP`

- **Code/event:** `REGISTRY_LOOKUP_FAILED`
- **Message prefix:** `registry.request: cannot tell whether the target user is offline, the lookup failed`
- **Cause:** Redis did not answer the read of the registration, or the circuit breaker refused it, and this instance holds no socket of the user. The cause property carries the Redis error or the CircuitBrokenError.
- **Consequence:** The request is not delivered and the caller promise rejects. The user may be connected to another instance.
- **Automatic recovery:** None for this call; later calls work again once Redis answers and the breaker admits them.
- **Next action:** Do not treat the user as offline. Ask again after a few seconds and check Redis and the breaker.
- **Operator shortlink:** `https://svti.me/registry-index`
- **Packaged reference:** `docs/errors.md#extensions-err-registry-request-lookup`
- **Runtime sources:** [src/redis/registry.js](../src/redis/registry.js)

<a id="extensions-err-registry-request-pending"></a>
## `EXTENSIONS-ERR-REGISTRY-REQUEST-PENDING`

- **Code/event:** `REGISTRY_PENDING_LIMIT`
- **Message prefix:** `registry.request: pending requests exceeded `
- **Cause:** This instance reached its bounded number of cluster requests awaiting replies.
- **Consequence:** The new request is rejected so pending memory remains bounded.
- **Automatic recovery:** Capacity returns as existing pending requests settle.
- **Next action:** Apply caller backpressure and investigate slow or missing recipients before retrying.
- **Operator shortlink:** `https://svti.me/registry-index`
- **Packaged reference:** `docs/errors.md#extensions-err-registry-request-pending`
- **Runtime sources:** [src/redis/registry.js](../src/redis/registry.js)

<a id="extensions-err-registry-request-timeout"></a>
## `EXTENSIONS-ERR-REGISTRY-REQUEST-TIMEOUT`

- **Code/event:** `REGISTRY_REQUEST_TIMEOUT`
- **Message prefix:** `registry.request: timed out after `
- **Cause:** The remote owner did not return a reply inside the configured timeout.
- **Consequence:** The caller promise rejects while the remote operation outcome remains unknown.
- **Automatic recovery:** None; automatic replay could duplicate the operation.
- **Next action:** Reconcile state or retry only through an idempotent operation.
- **Operator shortlink:** `https://svti.me/registry-index`
- **Packaged reference:** `docs/errors.md#extensions-err-registry-request-timeout`
- **Runtime sources:** [src/redis/registry.js](../src/redis/registry.js)

<a id="extensions-err-registry-session-target"></a>
## `EXTENSIONS-ERR-REGISTRY-SESSION-TARGET`

- **Code/event:** `registry.request-session.invalid-target`
- **Message prefix:** `registry.requestSession: target must be a non-empty sessionId string`
- **Cause:** requestSession() received an empty or non-string application session identifier.
- **Consequence:** The request is rejected before registry or network work begins.
- **Automatic recovery:** None; invalid input is not retried.
- **Next action:** Pass the canonical non-empty session ID recorded by sessionIdentify.
- **Operator shortlink:** `https://svti.me/registry-index`
- **Packaged reference:** `docs/errors.md#extensions-err-registry-session-target`
- **Runtime sources:** [src/redis/registry.js](../src/redis/registry.js)

<a id="extensions-err-registry-session-event"></a>
## `EXTENSIONS-ERR-REGISTRY-SESSION-EVENT`

- **Code/event:** `registry.request-session.invalid-event`
- **Message prefix:** `registry.requestSession: event must be a non-empty string`
- **Cause:** requestSession() received an empty or non-string event name.
- **Consequence:** The request is rejected before registry or network work begins.
- **Automatic recovery:** None; invalid input is not retried.
- **Next action:** Pass the non-empty client onRequest event name.
- **Operator shortlink:** `https://svti.me/registry-index`
- **Packaged reference:** `docs/errors.md#extensions-err-registry-session-event`
- **Runtime sources:** [src/redis/registry.js](../src/redis/registry.js)

<a id="extensions-err-registry-session-offline"></a>
## `EXTENSIONS-ERR-REGISTRY-SESSION-OFFLINE`

- **Code/event:** `REGISTRY_TARGET_OFFLINE`
- **Message prefix:** `registry.requestSession: target session is offline`
- **Cause:** No live registry owner exists for the requested application session, or its socket has closed.
- **Consequence:** The request is not delivered and the caller promise rejects.
- **Automatic recovery:** None; the registry waits for a future connection open event.
- **Next action:** Treat the session as offline and retry only after a new registry open event.
- **Operator shortlink:** `https://svti.me/registry-index`
- **Packaged reference:** `docs/errors.md#extensions-err-registry-session-offline`
- **Runtime sources:** [src/redis/registry.js](../src/redis/registry.js)

<a id="extensions-err-registry-session-lookup"></a>
## `EXTENSIONS-ERR-REGISTRY-SESSION-LOOKUP`

- **Code/event:** `REGISTRY_LOOKUP_FAILED`
- **Message prefix:** `registry.requestSession: cannot tell whether the target session is offline, the lookup failed`
- **Cause:** Redis did not answer the read of the session registration, or the circuit breaker refused it, and this instance holds no socket of the session. The cause property carries the Redis error or the CircuitBrokenError.
- **Consequence:** The request is not delivered and the caller promise rejects. The session may be connected to another instance.
- **Automatic recovery:** None for this call; later calls work again once Redis answers and the breaker admits them.
- **Next action:** Do not treat the session as offline. Ask again after a few seconds and check Redis and the breaker.
- **Operator shortlink:** `https://svti.me/registry-index`
- **Packaged reference:** `docs/errors.md#extensions-err-registry-session-lookup`
- **Runtime sources:** [src/redis/registry.js](../src/redis/registry.js)

<a id="extensions-err-registry-session-pending"></a>
## `EXTENSIONS-ERR-REGISTRY-SESSION-PENDING`

- **Code/event:** `REGISTRY_PENDING_LIMIT`
- **Message prefix:** `registry.requestSession: pending requests exceeded `
- **Cause:** This instance reached its bounded number of session-routed requests awaiting replies.
- **Consequence:** The new request is rejected so pending memory remains bounded.
- **Automatic recovery:** Capacity returns as existing pending requests settle.
- **Next action:** Apply caller backpressure and investigate slow or missing recipients before retrying.
- **Operator shortlink:** `https://svti.me/registry-index`
- **Packaged reference:** `docs/errors.md#extensions-err-registry-session-pending`
- **Runtime sources:** [src/redis/registry.js](../src/redis/registry.js)

<a id="extensions-err-registry-session-timeout"></a>
## `EXTENSIONS-ERR-REGISTRY-SESSION-TIMEOUT`

- **Code/event:** `REGISTRY_REQUEST_TIMEOUT`
- **Message prefix:** `registry.requestSession: timed out after `
- **Cause:** The remote session owner did not return a reply inside the configured timeout.
- **Consequence:** The caller promise rejects while the remote operation outcome remains unknown.
- **Automatic recovery:** None; automatic replay could duplicate the operation.
- **Next action:** Reconcile state or retry only through an idempotent operation.
- **Operator shortlink:** `https://svti.me/registry-index`
- **Packaged reference:** `docs/errors.md#extensions-err-registry-session-timeout`
- **Runtime sources:** [src/redis/registry.js](../src/redis/registry.js)

<a id="extensions-err-registry-send-target"></a>
## `EXTENSIONS-ERR-REGISTRY-SEND-TARGET`

- **Code/event:** `registry.send.invalid-target`
- **Message prefix:** `registry.send: target must be a non-empty userId string`
- **Cause:** send() received an empty or non-string user identifier.
- **Consequence:** Nothing is delivered locally or across the cluster; the call throws synchronously.
- **Automatic recovery:** None; invalid input is not retried.
- **Next action:** Pass the canonical non-empty user ID recorded by the registry identify callback.
- **Operator shortlink:** `https://svti.me/registry-index`
- **Packaged reference:** `docs/errors.md#extensions-err-registry-send-target`
- **Runtime sources:** [src/redis/registry.js](../src/redis/registry.js)

<a id="extensions-err-registry-send-coalesced-target"></a>
## `EXTENSIONS-ERR-REGISTRY-SEND-COALESCED-TARGET`

- **Code/event:** `registry.send-coalesced.invalid-target`
- **Message prefix:** `registry.sendCoalesced: target must be a non-empty userId string`
- **Cause:** sendCoalesced() received an empty or non-string user identifier.
- **Consequence:** Nothing is coalesced locally or across the cluster; the call throws synchronously.
- **Automatic recovery:** None; invalid input is not retried.
- **Next action:** Pass the canonical non-empty user ID recorded by the registry identify callback.
- **Operator shortlink:** `https://svti.me/registry-index`
- **Packaged reference:** `docs/errors.md#extensions-err-registry-send-coalesced-target`
- **Runtime sources:** [src/redis/registry.js](../src/redis/registry.js)

<a id="extensions-err-circuit-open"></a>
## `EXTENSIONS-ERR-CIRCUIT-OPEN`

- **Code/event:** `CIRCUIT_BROKEN`
- **Message prefix:** `circuit breaker is open - backend unavailable`
- **Cause:** The optional breaker crossed its failure threshold and is protecting an unhealthy backend.
- **Consequence:** Awaited operations fail fast and fire-and-forget operations are skipped.
- **Automatic recovery:** After resetTimeout, bounded probes test the backend and the first success closes the circuit.
- **Next action:** Restore the backend and inspect breaker state transitions before increasing thresholds.
- **Operator shortlink:** `https://svti.me/ext-resilience`
- **Packaged reference:** `docs/errors.md#extensions-err-circuit-open`
- **Runtime sources:** [src/shared/breaker.js](../src/shared/breaker.js)

<a id="extensions-err-capability-cookie-metrics"></a>
## `EXTENSIONS-ERR-CAPABILITY-COOKIE-METRICS`

- **Code/event:** `capability-cookie.metrics-instrument.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.capability-cookie event=capability-cookie.metrics-instrument.failed severity=error] The capability-cookie metrics instrument threw; further instrument failures are not reported.`
- **Cause:** The application-supplied metrics counter for capability-cookie misses threw when incremented.
- **Consequence:** Cookie validation continues unchanged. Every miss still calls the instrument, so the counter resumes if the fault clears, but later failures are silent on this instance.
- **Automatic recovery:** None needed for validation; the instrument is called again on every miss.
- **Next action:** Fix the capability_cookie_misses_total counter of the registry passed as the metrics option; the error attribute carries what its inc() threw.
- **Runtime help:** `docs/errors.md#extensions-err-capability-cookie-metrics`
- **Runtime sources:** [src/capability-cookie.js](../src/capability-cookie.js)

<a id="extensions-err-postgres-pool-idle-client"></a>
## `EXTENSIONS-ERR-POSTGRES-POOL-IDLE-CLIENT`

- **Code/event:** `postgres.pool.idle-client.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.postgres event=postgres.pool.idle-client.failed severity=error] An idle Postgres pool client reported an error.`
- **Cause:** A pooled connection failed while idle: the server closed it, the network dropped, authentication expired, or TLS renegotiation failed.
- **Consequence:** That connection is discarded by the pool. In-flight queries on other connections are unaffected; the next checkout opens a fresh connection.
- **Automatic recovery:** pg.Pool reconnects on demand and logs one info diagnostic once a connection works again, stating how long it was away; nothing is retried by this package.
- **Next action:** Read the error attribute (connection strings are redacted) and check Postgres logs, network stability, and idle timeouts between the instance and the database.
- **Runtime help:** `docs/errors.md#extensions-err-postgres-pool-idle-client`
- **Runtime sources:** [src/postgres/index.js](../src/postgres/index.js)

<a id="extensions-err-postgres-pool-metrics"></a>
## `EXTENSIONS-ERR-POSTGRES-POOL-METRICS`

- **Code/event:** `postgres.pool.metrics.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.postgres event=postgres.pool.metrics.failed severity=error] A metric of the Postgres client threw; further failures of this metric are not reported.`
- **Cause:** A counter, gauge or histogram of the registry passed as the metrics option threw while it recorded a database operation. A common reason is a change to the label object it receives, which is frozen.
- **Consequence:** The database operation settles as usual, only the sample is missing. The metric is called again for every operation. Later failures of the same metric are silent on this client.
- **Automatic recovery:** None needed for queries. Samples resume as soon as the metric stops throwing.
- **Next action:** Fix the metric named in the metric attribute; the error attribute carries what it threw. Copy a label object before you change it.
- **Runtime help:** `docs/errors.md#extensions-err-postgres-pool-metrics`
- **Runtime sources:** [src/postgres/_pool-operations.js](../src/postgres/_pool-operations.js)

<a id="extensions-err-postgres-transaction-client"></a>
## `EXTENSIONS-ERR-POSTGRES-TRANSACTION-CLIENT`

- **Code/event:** `postgres.transaction.client.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.postgres event=postgres.transaction.client.failed severity=error] A Postgres connection checked out for a transaction reported an error.`
- **Cause:** The server ended the connection, or the network dropped it, while a transaction held it: a failover or restart, idle_in_transaction_session_timeout, or pg_terminate_backend.
- **Consequence:** The statement in flight, or the next one, fails and the operation that ran the transaction rejects. The server rolls the transaction back unless the drop hit COMMIT, whose outcome is then unknown. The connection is discarded rather than returned to the pool. Reported once per connection.
- **Automatic recovery:** pg.Pool opens a fresh connection on the next checkout. The failed operation is not retried by this package.
- **Next action:** The error attribute often says only that the connection terminated; the reason is in the Postgres log. Retry the failed operation if it is safe to, and after a drop during COMMIT check first whether it took effect.
- **Runtime help:** `docs/errors.md#extensions-err-postgres-transaction-client`
- **Runtime sources:** [src/shared/pg-tx.js](../src/shared/pg-tx.js)

<a id="extensions-err-postgres-migrations-transaction-pooler"></a>
## `EXTENSIONS-ERR-POSTGRES-MIGRATIONS-TRANSACTION-POOLER`

- **Code/event:** `postgres.migrations.transaction-pooler`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.postgres.migrations event=postgres.migrations.transaction-pooler severity=warn] Postgres migrations are running over a connection that appears to use transaction pooling; session advisory locks and session timeouts are unsafe through a transaction pooler.`
- **Cause:** migrate() or autoMigrate was called with a client whose connection settings indicate a transaction-pooling proxy (such as port 6432 or 6543, pgbouncer=true, a Supabase or Neon pooler host, or preparedStatements: false). The indicator attribute names the signal detected without exposing credentials or hostnames.
- **Consequence:** A transaction-pooling proxy can return the backend connection between statements, stranding the session advisory lock on one backend while DDL runs unlocked on another and causing later migrate() calls to fail with lock timeout 55P03.
- **Automatic recovery:** None; this is a deployment topology issue. migrate() attempts an explicit pg_advisory_unlock before discarding the connection, but a transaction pooler can route that unlock to a different backend.
- **Next action:** Run migrate() once during deployment through a direct or session-pooled PostgreSQL connection, and set autoMigrate: false on runtime stores that connect through a transaction pooler.
- **Runtime help:** `docs/errors.md#extensions-err-postgres-migrations-transaction-pooler`
- **Runtime sources:** [src/postgres/migrations.js](../src/postgres/migrations.js)

<a id="extensions-err-postgres-notify-payload-near-limit"></a>
## `EXTENSIONS-ERR-POSTGRES-NOTIFY-PAYLOAD-NEAR-LIMIT`

- **Code/event:** `postgres.notify.payload-near-limit`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.postgres.notify event=postgres.notify.payload-near-limit severity=warn] A Postgres NOTIFY payload is approaching the 8000-byte transport limit.`
- **Cause:** A notification longer than 7500 bytes arrived on the bridged channel; Postgres rejects payloads above roughly 8000 bytes at pg_notify time.
- **Consequence:** This notification is still processed. A slightly larger one makes pg_notify raise "payload string too long", which aborts the transaction that sent it: with a notify trigger, the application's own INSERT or UPDATE fails, and nothing reaches the bridge.
- **Automatic recovery:** None; the limit is a server constant.
- **Next action:** Shrink the notified row (send an id and let clients fetch) or split the event; see the shortlink.
- **Operator shortlink:** `https://svti.me/pg-notify-limit`
- **Runtime help:** `docs/errors.md#extensions-err-postgres-notify-payload-near-limit`
- **Runtime sources:** [src/postgres/notify.js](../src/postgres/notify.js)

<a id="extensions-err-postgres-notify-parse"></a>
## `EXTENSIONS-ERR-POSTGRES-NOTIFY-PARSE`

- **Code/event:** `postgres.notify.parse.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.postgres.notify event=postgres.notify.parse.failed severity=warn] The application-owned Postgres NOTIFY parser, or the publish of its result, threw.`
- **Cause:** The custom parse() passed to createNotifyBridge threw for this payload, or publishing the result it returned threw. For a parse() failure the error attribute carries only the name and code, since the message can quote the payload; a publish failure carries its message.
- **Consequence:** The notification is dropped and counted in notify_parse_errors_total; delivery of later notifications continues.
- **Automatic recovery:** None for the dropped notification.
- **Next action:** Make parse() return null for payloads it cannot handle instead of throwing, and fix the producer that emits the unexpected shape.
- **Runtime help:** `docs/errors.md#extensions-err-postgres-notify-parse`
- **Runtime sources:** [src/postgres/notify.js](../src/postgres/notify.js)

<a id="extensions-err-postgres-tasks-outcome"></a>
## `EXTENSIONS-ERR-POSTGRES-TASKS-OUTCOME`

- **Code/event:** `postgres.tasks.outcome.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.postgres.tasks event=postgres.tasks.outcome.failed severity=error] Postgres could not confirm a task outcome.`
- **Cause:** The outcome write threw or left the same fence running. The report includes the SQLSTATE when available and sets suppressed for a skipped update.
- **Consequence:** The handler may already have completed its work. A row still running after fence expiry can run again.
- **Automatic recovery:** Recovery can reclaim the row. A successful outcome write for this task name enables the next report.
- **Next action:** Check the SQLSTATE, update triggers, row policies and durable task status before repeating any external effect.
- **Runtime help:** `docs/errors.md#extensions-err-postgres-tasks-outcome`
- **Runtime sources:** [src/postgres/tasks.js](../src/postgres/tasks.js)

<a id="extensions-err-postgres-tasks-result-cache"></a>
## `EXTENSIONS-ERR-POSTGRES-TASKS-RESULT-CACHE`

- **Code/event:** `postgres.tasks.result-cache.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.postgres.tasks event=postgres.tasks.result-cache.failed severity=warn] The task committed but result caching did not finish.`
- **Cause:** The cache rejected the result, the write outcome is unknown or the runner could not release the receipt.
- **Consequence:** The caller receives the committed result. An unconfirmed publication blocks cache misses. Failed cleanup on a shared pool can leave the result available after cache invalidation.
- **Automatic recovery:** A confirmed rejection allows recovery from the receipt. An unresolved publication blocks retries on a miss until rowTtl expires or the task is erased.
- **Next action:** Check the cache size limit, lease duration and database permissions for receipt cleanup. Keep external effects idempotent.
- **Runtime help:** `docs/errors.md#extensions-err-postgres-tasks-result-cache`
- **Runtime sources:** [src/postgres/tasks.js](../src/postgres/tasks.js)

<a id="extensions-err-postgres-tasks-state-listener"></a>
## `EXTENSIONS-ERR-POSTGRES-TASKS-STATE-LISTENER`

- **Code/event:** `postgres.tasks.state-listener.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.postgres.tasks event=postgres.tasks.state-listener.failed severity=warn] The task state-change listener failed; task execution continues.`
- **Cause:** The onStateChange callback threw synchronously or returned a promise that rejected.
- **Consequence:** The state transition itself was already committed; only the observer missed it. Later transitions still invoke the listener.
- **Automatic recovery:** None; the listener is invoked again on the next transition.
- **Next action:** Fix the listener; it must not throw, and it should catch its own asynchronous failures.
- **Runtime help:** `docs/errors.md#extensions-err-postgres-tasks-state-listener`
- **Runtime sources:** [src/postgres/tasks.js](../src/postgres/tasks.js)

<a id="extensions-err-forget-job-evicted"></a>
## `EXTENSIONS-ERR-FORGET-JOB-EVICTED`

- **Code/event:** `forget.job-evicted`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.forget-jobs event=forget.job-evicted severity=error] The erasure job store dropped an exhausted job to record a new erasure.`
- **Cause:** The durable job collection reached its capacity and exhausted work was eligible for eviction after terminal records.
- **Consequence:** That exhausted job can no longer be resumed from this collection. The new intent remains durable.
- **Automatic recovery:** None for the removed job; pending and failed work is retained.
- **Next action:** Reconcile the opaque job reference with the erasure request log, finish any remaining erasure work and increase capacity or resolve exhausted jobs before they accumulate.
- **Runtime help:** `docs/errors.md#extensions-err-forget-job-evicted`
- **Runtime sources:** [src/redis/forget-jobs.js](../src/redis/forget-jobs.js), [src/postgres/forget-jobs.js](../src/postgres/forget-jobs.js)

<a id="extensions-err-forget-job-maintenance"></a>
## `EXTENSIONS-ERR-FORGET-JOB-MAINTENANCE`

- **Code/event:** `forget.job-maintenance-failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.forget-jobs event=forget.job-maintenance-failed severity=error] Erasure job metadata maintenance failed.`
- **Cause:** The backend operation that prunes expired terminal job metadata failed.
- **Consequence:** Expired terminal metadata can remain physically stored. Reads still apply logical retention and active erasure work remains available.
- **Automatic recovery:** The next operation or periodic maintenance pass retries bounded pruning while the store is open.
- **Next action:** Check backend connectivity, grants, script permissions and lock contention. Restore access and confirm maintenance succeeds before relying on the physical collection bound.
- **Runtime help:** `docs/errors.md#extensions-err-forget-job-maintenance`
- **Runtime sources:** [src/redis/forget-jobs.js](../src/redis/forget-jobs.js), [src/postgres/forget-jobs.js](../src/postgres/forget-jobs.js)

<a id="extensions-err-clock-skew-sample"></a>
## `EXTENSIONS-ERR-CLOCK-SKEW-SAMPLE`

- **Code/event:** `redis.clock-skew.sample.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.clock-skew event=redis.clock-skew.sample.failed severity=error] A Redis clock-skew sample failed; the last good gauge value remains active.`
- **Cause:** The TIME round trip to Redis threw, typically because the connection is down or the breaker is open.
- **Consequence:** The skew gauge keeps its previous value instead of reporting zero, and no trip callback fires from this round.
- **Automatic recovery:** The next scheduled sample retries; the Redis client owns reconnection.
- **Next action:** Check Redis connectivity; if samples keep failing, the skew alert is blind and the clock should not be trusted for fencing decisions.
- **Runtime help:** `docs/errors.md#extensions-err-clock-skew-sample`
- **Runtime sources:** [src/redis/clock-skew.js](../src/redis/clock-skew.js)

<a id="extensions-err-clock-sample"></a>
## `EXTENSIONS-ERR-CLOCK-SAMPLE`

- **Code/event:** `redis.clock.sample.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.clock event=redis.clock.sample.failed severity=error] A Redis cluster-clock sample failed; the last good state remains active.`
- **Cause:** The TIME round trip to Redis threw, typically because the connection is down or the breaker is open.
- **Consequence:** The clock keeps its previous offset and skew instead of fabricating zero; disagreement checks skip this round.
- **Automatic recovery:** The next scheduled sample retries; the Redis client owns reconnection.
- **Next action:** Check Redis connectivity; repeated failures mean the cluster clock is running on a stale offset.
- **Runtime help:** `docs/errors.md#extensions-err-clock-sample`
- **Runtime sources:** [src/redis/clock.js](../src/redis/clock.js)

<a id="extensions-err-clock-ntp-sample"></a>
## `EXTENSIONS-ERR-CLOCK-NTP-SAMPLE`

- **Code/event:** `redis.clock.ntp-sample.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.clock event=redis.clock.ntp-sample.failed severity=warn] The auxiliary NTP clock sample failed and was excluded from this round.`
- **Cause:** The configured ntp() source threw or rejected.
- **Consequence:** This round votes with the local and Redis sources only; a stale NTP offset never keeps voting.
- **Automatic recovery:** The next scheduled sample calls ntp() again.
- **Next action:** Check the NTP source the ntp option calls; the cluster clock stays healthy without it, but the third vote is missing.
- **Runtime help:** `docs/errors.md#extensions-err-clock-ntp-sample`
- **Runtime sources:** [src/redis/clock.js](../src/redis/clock.js)

<a id="extensions-err-clock-leader-offset"></a>
## `EXTENSIONS-ERR-CLOCK-LEADER-OFFSET`

- **Code/event:** `redis.clock.leader-offset-read.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.clock event=redis.clock.leader-offset-read.failed severity=warn] The cluster-clock leader offset could not be published or read; the prior state remains active.`
- **Cause:** On the leader, writing its offset key to Redis threw. On a follower, reading the key threw or its value did not parse.
- **Consequence:** A failing leader leaves followers on the last offset it published until the key expires. A failing follower keeps using the last offset it read for at most leaderTtlMs after that read, then stamps from its own consistent() clock until a read succeeds.
- **Automatic recovery:** The next scheduled sample publishes or reads the key again.
- **Next action:** Check Redis connectivity and confirm the leader instance is alive and publishing.
- **Runtime help:** `docs/errors.md#extensions-err-clock-leader-offset`
- **Runtime sources:** [src/redis/clock.js](../src/redis/clock.js)

<a id="extensions-err-clock-leader-promise"></a>
## `EXTENSIONS-ERR-CLOCK-LEADER-PROMISE`

- **Code/event:** `redis.clock.leader-promise.refused`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.clock event=redis.clock.leader-promise.refused severity=error] The isLeader() of the cluster-clock leader option returned a Promise, which counts as no.`
- **Cause:** isLeader() is asynchronous. The clock needs the answer at once, for every stamp().
- **Consequence:** This instance never publishes the leader offset. While no instance does, stamp() uses consistent() everywhere. Reported once per clock.
- **Automatic recovery:** None.
- **Next action:** Pass a leader whose isLeader() returns true or false at once, such as the one of createLeader().
- **Runtime help:** `docs/errors.md#extensions-err-clock-leader-promise`
- **Runtime sources:** [src/redis/clock.js](../src/redis/clock.js)

<a id="extensions-err-breaker-callback"></a>
## `EXTENSIONS-ERR-BREAKER-CALLBACK`

- **Code/event:** `breaker.callback.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.breaker event=breaker.callback.failed severity=error] A method of a custom circuit breaker returned a Promise that rejected.`
- **Cause:** An async success(), failure() or guard() of the breaker passed to a store or to withBreaker() failed. Nobody waits for these methods.
- **Consequence:** What the method did not finish stays undone. The operation itself keeps its result. Reported once until a promise of this breaker resolves again.
- **Automatic recovery:** None for this call; the next operation calls the breaker as usual.
- **Next action:** Read the error and handle the failure inside the breaker method.
- **Runtime help:** `docs/errors.md#extensions-err-breaker-callback`
- **Runtime sources:** [src/shared/breaker-containment.js](../src/shared/breaker-containment.js)

<a id="extensions-err-cursor-input-dropped"></a>
## `EXTENSIONS-ERR-CURSOR-INPUT-DROPPED`

- **Code/event:** `redis.cursor.input-dropped`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.cursor event=redis.cursor.input-dropped severity=warn] Cursor input or background work was dropped; inspect the reason and stage counters.`
- **Cause:** Invalid stored or relayed input, a refused operation, or failed background delivery. The finite reason and stage attributes identify the path without carrying payloads, identities, or backend error text.
- **Consequence:** The caller may see an incomplete result or peers may miss an update. Each instance reports once per reason/stage pair; cursor_input_dropped_total counts every observation or failed operation, including repeated reads of the same bad data.
- **Automatic recovery:** Later valid input and successful operations proceed normally. Corrupt stored data is skipped and is not repaired by this diagnostic.
- **Next action:** Inspect cursor_input_dropped_total by reason and stage. Check writer compatibility for corruption and backend connectivity for failed operations. Use the existing operational event sink to collect these records.
- **Runtime help:** `docs/errors.md#extensions-err-cursor-input-dropped`
- **Runtime sources:** [src/redis/cursor.js](../src/redis/cursor.js), [src/shared/input-drops.js](../src/shared/input-drops.js)

<a id="extensions-err-redis-replay-input-dropped"></a>
## `EXTENSIONS-ERR-REDIS-REPLAY-INPUT-DROPPED`

- **Code/event:** `redis.replay.input-dropped`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.replay event=redis.replay.input-dropped severity=warn] Replay input or background work was dropped; inspect the reason and stage counters.`
- **Cause:** Invalid stored or relayed input, a refused operation, or failed background delivery. The finite reason and stage attributes identify the path without carrying payloads, identities, or backend error text.
- **Consequence:** The caller may see an incomplete result or peers may miss an update. Each instance reports once per reason/stage pair; replay_input_dropped_total counts every observation or failed operation, including repeated reads of the same bad data.
- **Automatic recovery:** Later valid input and successful operations proceed normally. Corrupt stored data is skipped and is not repaired by this diagnostic.
- **Next action:** Inspect replay_input_dropped_total by reason and stage. Check writer compatibility for corruption and backend connectivity for failed operations. Use the existing operational event sink to collect these records.
- **Runtime help:** `docs/errors.md#extensions-err-redis-replay-input-dropped`
- **Runtime sources:** [src/redis/replay.js](../src/redis/replay.js), [src/redis/replay-migrate.js](../src/redis/replay-migrate.js), [src/shared/input-drops.js](../src/shared/input-drops.js)

<a id="extensions-err-redis-replay-stream-input-dropped"></a>
## `EXTENSIONS-ERR-REDIS-REPLAY-STREAM-INPUT-DROPPED`

- **Code/event:** `redis.replay-stream.input-dropped`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.replay-stream event=redis.replay-stream.input-dropped severity=warn] Stream replay input or background work was dropped; inspect the reason and stage counters.`
- **Cause:** Invalid stored or relayed input, a refused operation, or failed background delivery. The finite reason and stage attributes identify the path without carrying payloads, identities, or backend error text.
- **Consequence:** The caller may see an incomplete result or peers may miss an update. Each instance reports once per reason/stage pair; replay_input_dropped_total counts every observation or failed operation, including repeated reads of the same bad data.
- **Automatic recovery:** Later valid input and successful operations proceed normally. Corrupt stored data is skipped and is not repaired by this diagnostic.
- **Next action:** Inspect replay_input_dropped_total by reason and stage. Check writer compatibility for corruption and backend connectivity for failed operations. Use the existing operational event sink to collect these records.
- **Runtime help:** `docs/errors.md#extensions-err-redis-replay-stream-input-dropped`
- **Runtime sources:** [src/redis/replay-stream.js](../src/redis/replay-stream.js), [src/shared/input-drops.js](../src/shared/input-drops.js)

<a id="extensions-err-cursor-subscriber"></a>
## `EXTENSIONS-ERR-CURSOR-SUBSCRIBER`

- **Code/event:** `redis.cursor.subscriber.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.cursor event=redis.cursor.subscriber.failed severity=error] The Redis cursor subscriber connection reported an error.`
- **Cause:** The dedicated pub/sub connection that receives remote cursor updates emitted an error.
- **Consequence:** Remote cursor positions may be delayed or missed on this instance while the subscriber is unhealthy.
- **Automatic recovery:** The Redis client owns reconnection; this handler records the failure.
- **Next action:** Inspect the Redis error and verify cursor propagation after reconnection.
- **Runtime help:** `docs/errors.md#extensions-err-cursor-subscriber`
- **Runtime sources:** [src/redis/cursor/redis-io.js](../src/redis/cursor/redis-io.js)

<a id="extensions-err-cursor-cleanup"></a>
## `EXTENSIONS-ERR-CURSOR-CLEANUP`

- **Code/event:** `redis.cursor.cleanup.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.cursor event=redis.cursor.cleanup.failed severity=warn] Cursor stale-entry cleanup failed; the next sweep retries.`
- **Cause:** The cleanup Lua script threw for at least one active topic in a sweep. The failed attribute counts those topics out of the topics attribute, and the error attribute is the first failure.
- **Consequence:** Stale cursor entries on the failed topics linger until a later sweep succeeds; live updates are unaffected. Reported once per failure streak, and once more if the streak narrows from every topic failing to only some; a sweep with no failure re-arms it.
- **Automatic recovery:** The periodic sweep runs the script again on every active topic.
- **Next action:** Check Redis health; failed equal to topics usually means Redis is unreachable. Topics are not logged, since they can carry user ids; if only some topics keep failing, scan the cursor hashes for one with a corrupt entry.
- **Runtime help:** `docs/errors.md#extensions-err-cursor-cleanup`
- **Runtime sources:** [src/redis/cursor/redis-io.js](../src/redis/cursor/redis-io.js)

<a id="extensions-err-cursor-flush"></a>
## `EXTENSIONS-ERR-CURSOR-FLUSH`

- **Code/event:** `redis.cursor.flush.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.cursor event=redis.cursor.flush.failed severity=warn] A cursor tick could not publish one or more topics; the other topics were flushed.`
- **Cause:** Publishing a topic's coalesced cursor frame threw during a tick. The failed attribute counts those topics out of the flushed attribute, and the error attribute is the first failure.
- **Consequence:** Viewers on the failed topics miss those positions; the next move on such a topic is tried again on a later tick. Reported once per failure streak; a streak ends after ten seconds with no failed flush.
- **Automatic recovery:** Every later tick publishes again.
- **Next action:** Read the error. A platform that refuses the publish itself fails every topic; a failure on only some topics points at their cursor data. Topics are not logged, since they can carry user ids.
- **Runtime help:** `docs/errors.md#extensions-err-cursor-flush`
- **Runtime sources:** [src/redis/cursor/scheduler.js](../src/redis/cursor/scheduler.js)

<a id="extensions-err-groups-join-hook"></a>
## `EXTENSIONS-ERR-GROUPS-JOIN-HOOK`

- **Code/event:** `redis.groups.join-hook.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.groups event=redis.groups.join-hook.failed severity=error] A Redis group onJoin hook returned a Promise that later rejected.`
- **Cause:** onJoin is a synchronous admission hook. Returning a Promise refuses the join immediately; this event reports a later rejection from that Promise.
- **Consequence:** The join was refused before subscriber creation, roster writes or event publication.
- **Automatic recovery:** A later join calls the hook again; no membership from the refused call is retained.
- **Next action:** Return false, a valid role or undefined synchronously. Perform asynchronous authorization before calling join().
- **Runtime help:** `docs/errors.md#extensions-err-groups-join-hook`
- **Runtime sources:** [src/redis/groups.js](../src/redis/groups.js)

<a id="extensions-err-groups-event-hook"></a>
## `EXTENSIONS-ERR-GROUPS-EVENT-HOOK`

- **Code/event:** `redis.groups.event-hook.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.groups event=redis.groups.event-hook.failed severity=error] A Redis group onLeave, onFull or onClose hook returned a Promise that rejected.`
- **Cause:** An async hook failed. The hook attribute names it. The group calls these hooks without waiting for them.
- **Consequence:** What the hook did not finish stays undone. Membership and events of the group are unaffected.
- **Automatic recovery:** None for this call; the next leave, refusal or close calls the hook again.
- **Next action:** Read the error and handle the failure inside the hook.
- **Runtime help:** `docs/errors.md#extensions-err-groups-event-hook`
- **Runtime sources:** [src/redis/groups.js](../src/redis/groups.js)

<a id="extensions-err-groups-meta-initialize"></a>
## `EXTENSIONS-ERR-GROUPS-META-INITIALIZE`

- **Code/event:** `redis.groups.meta-initialize.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.groups event=redis.groups.meta-initialize.failed severity=warn] The initial Redis group metadata write failed.`
- **Cause:** Writing the group meta hash at construction threw.
- **Consequence:** getMeta() on this instance returns the initial in-memory metadata until a later write succeeds; other instances do not see it yet.
- **Automatic recovery:** The next getMeta() or setMeta() call retries the write.
- **Next action:** Check Redis connectivity; metadata converges once a write succeeds.
- **Runtime help:** `docs/errors.md#extensions-err-groups-meta-initialize`
- **Runtime sources:** [src/redis/groups.js](../src/redis/groups.js)

<a id="extensions-err-groups-heartbeat"></a>
## `EXTENSIONS-ERR-GROUPS-HEARTBEAT`

- **Code/event:** `redis.groups.heartbeat.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.groups event=redis.groups.heartbeat.failed severity=warn] A Redis group heartbeat pipeline failed.`
- **Cause:** The periodic pipeline that refreshes member timestamps and key expiry was rejected, or Redis refused one of its commands (READONLY after a failover, OOM, NOPERM).
- **Consequence:** If heartbeats keep failing past the member TTL, other instances treat this instance's members as gone and the group keys may expire. Reported once per failure streak per group; a successful heartbeat re-arms it.
- **Automatic recovery:** The next heartbeat tick retries; a single failure inside the TTL window has no visible effect.
- **Next action:** Check Redis connectivity; sustained failures on one instance mean its members are being evicted cluster-wide.
- **Runtime help:** `docs/errors.md#extensions-err-groups-heartbeat`
- **Runtime sources:** [src/redis/groups.js](../src/redis/groups.js)

<a id="extensions-err-groups-subscriber"></a>
## `EXTENSIONS-ERR-GROUPS-SUBSCRIBER`

- **Code/event:** `redis.groups.subscriber.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.groups event=redis.groups.subscriber.failed severity=error] The Redis group subscriber connection reported an error.`
- **Cause:** The dedicated pub/sub connection that receives cross-instance group events emitted an error.
- **Consequence:** Cross-instance group events may be delayed or missed on this instance while the subscriber is unhealthy.
- **Automatic recovery:** The Redis client owns reconnection; this handler records the failure.
- **Next action:** Inspect the Redis error and connection health, then verify group event delivery.
- **Runtime help:** `docs/errors.md#extensions-err-groups-subscriber`
- **Runtime sources:** [src/redis/groups.js](../src/redis/groups.js)

<a id="extensions-err-leader-tick"></a>
## `EXTENSIONS-ERR-LEADER-TICK`

- **Code/event:** `redis.leader.tick.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.leader event=redis.leader.tick.failed severity=error] A Redis leader election tick failed; leadership is fail-closed.`
- **Cause:** Redis failed to acquire or renew the leader lease. Election continues even with an open circuit breaker.
- **Consequence:** A current leader steps down on the failed renewal being reported rather than assuming it still holds the lease; a candidate does not acquire. If the failure is local to this instance, another instance acquires the lease once it expires; if every instance fails, leader-gated work pauses until a tick succeeds.
- **Automatic recovery:** The next tick retries; the Redis client owns reconnection.
- **Next action:** Check Redis connectivity. The operation attribute says whether the failing step was acquire or renew.
- **Runtime help:** `docs/errors.md#extensions-err-leader-tick`
- **Runtime sources:** [src/redis/leader.js](../src/redis/leader.js)

<a id="extensions-err-leader-read-current"></a>
## `EXTENSIONS-ERR-LEADER-READ-CURRENT`

- **Code/event:** `redis.leader.read-current.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.leader event=redis.leader.read-current.failed severity=warn] The current Redis leader could not be read.`
- **Cause:** currentLeader() could not read the lease key.
- **Consequence:** The caller receives null for this call; election itself is unaffected.
- **Automatic recovery:** None; the caller decides whether to retry.
- **Next action:** Check Redis connectivity if this repeats.
- **Runtime help:** `docs/errors.md#extensions-err-leader-read-current`
- **Runtime sources:** [src/redis/leader.js](../src/redis/leader.js)

<a id="extensions-err-leader-release"></a>
## `EXTENSIONS-ERR-LEADER-RELEASE`

- **Code/event:** `redis.leader.release.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.leader event=redis.leader.release.failed severity=warn] The Redis leader lease could not be released; it expires by TTL.`
- **Cause:** The compare-and-delete release on stop() threw.
- **Consequence:** No other instance can become leader until the lease TTL elapses; the stopping instance already treats itself as a non-leader.
- **Automatic recovery:** The lease expires on its own; no other instance can accidentally release someone else's lease.
- **Next action:** Nothing unless the failover delay is unacceptable; then check Redis connectivity during shutdown.
- **Runtime help:** `docs/errors.md#extensions-err-leader-release`
- **Runtime sources:** [src/redis/leader.js](../src/redis/leader.js)

<a id="extensions-err-leader-claim"></a>
## `EXTENSIONS-ERR-LEADER-CLAIM`

- **Code/event:** `redis.leader.claim.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.leader event=redis.leader.claim.failed severity=warn] The leader could not note in Redis that it starts a cron job.`
- **Cause:** Redis refused the claim of a svelte-realtime cron job or did not answer it within 500 ms. A Redis user with restricted keys may lack leader:cron:* and leader:handover, which begin with the key of the lease.
- **Consequence:** The job ran all the same. If another server takes over within the same minute, it can run the job once more. With late=true the job came due while no server led, and it was left out. Reported once per failure streak; a claim that succeeds re-arms it.
- **Automatic recovery:** The next job claims again.
- **Next action:** Check Redis connectivity and the key patterns of the Redis user.
- **Runtime help:** `docs/errors.md#extensions-err-leader-claim`
- **Runtime sources:** [src/redis/leader.js](../src/redis/leader.js)

<a id="extensions-err-presence-heartbeat-publish"></a>
## `EXTENSIONS-ERR-PRESENCE-HEARTBEAT-PUBLISH`

- **Code/event:** `redis.presence.heartbeat.publish-failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.presence event=redis.presence.heartbeat.publish-failed severity=warn] A presence heartbeat could not be published for one or more topics; the TTL refresh and the other topics went ahead.`
- **Cause:** Publishing a topic's heartbeat roster threw. The failed attribute counts those topics out of the topics attribute, and the error attribute is the first failure.
- **Consequence:** Clients on the failed topics get no heartbeat, so a client maxAge sweep can drop users who are still present; the Redis TTL refresh is unaffected. Reported once per failure streak; a heartbeat with no failure re-arms it.
- **Automatic recovery:** Every heartbeat publishes again.
- **Next action:** Read the error. A platform that refuses the publish itself fails every topic; a failure on only some topics points at their roster data. Topics are not logged, since they can carry user ids.
- **Runtime help:** `docs/errors.md#extensions-err-presence-heartbeat-publish`
- **Runtime sources:** [src/redis/presence.js](../src/redis/presence.js)

<a id="extensions-err-presence-keyspace-subscriber"></a>
## `EXTENSIONS-ERR-PRESENCE-KEYSPACE-SUBSCRIBER`

- **Code/event:** `redis.presence.keyspace-subscriber.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.presence event=redis.presence.keyspace-subscriber.failed severity=error] A presence keyspace-notification subscriber connection reported an error.`
- **Cause:** A per-master connection subscribed to key-deletion events, which the presence cleanup of expired topics listens on, emitted an error after its subscription stood. An error before that is reported as EXTENSIONS-ERR-PRESENCE-KEYSPACE-SUBSCRIBE instead.
- **Consequence:** Presence expiry deletions from that master may be missed until reconciliation repairs the subscriber set.
- **Automatic recovery:** A sweep of the masters runs at once. These connections do not reconnect: one that ended is replaced by a new connection to its master. One that stops answering is closed and reported as EXTENSIONS-ERR-REDIS-SUBSCRIBER-SILENT, then replaced the same way.
- **Next action:** Inspect the Redis error and confirm reconciliation restores expired presence state.
- **Runtime help:** `docs/errors.md#extensions-err-presence-keyspace-subscriber`
- **Runtime sources:** [src/redis/presence/subscriber.js](../src/redis/presence/subscriber.js)

<a id="extensions-err-presence-keyspace-subscribe"></a>
## `EXTENSIONS-ERR-PRESENCE-KEYSPACE-SUBSCRIBE`

- **Code/event:** `redis.presence.keyspace-subscribe.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.presence event=redis.presence.keyspace-subscribe.failed severity=warn] The presence keyspace cleanup could not subscribe to key-deletion events.`
- **Cause:** psubscribe to __keyevent@*__:del failed: an ACL denied the user PSUBSCRIBE or that channel pattern (NOPERM), the connection failed or dropped during the call, in which case the error is the one the connection raised (a refused login, for example), or on a cluster the master did not answer within 10 seconds and the connection was closed. Redis accepts the subscription even when keyspace notifications are disabled, so a disabled notify-keyspace-events setting never produces this event; the subscription then succeeds and receives nothing, and EXTENSIONS-ERR-PRESENCE-KEYSPACE-EVENTS-OFF reports the setting where the server lets it be read.
- **Consequence:** This instance is not told when a topic's presence hash is deleted because the last instance presenting it stopped heartbeating, so its sync-only observers keep showing the last roster until new presence traffic or a reload.
- **Automatic recovery:** On a cluster the master is subscribed again with a backoff from 1 to 30 seconds, sooner when the topology changes, and each kind of failure is reported once per streak per master. On standalone Redis the subscription is attempted again only when the presence subscriber connection is set up again.
- **Next action:** For NOPERM, grant the Redis user +psubscribe and the pattern &__keyevent@*__:del; otherwise check connectivity to the server (on a cluster, the master attribute names it). On a cluster the next retry subscribes again; on standalone Redis restart the instance. For the cleanup to receive anything once subscribed, notify-keyspace-events must include E and g (for example Eg) on every master; see the shortlink.
- **Operator shortlink:** `https://svti.me/redis-keyspace`
- **Runtime help:** `docs/errors.md#extensions-err-presence-keyspace-subscribe`
- **Runtime sources:** [src/redis/presence/subscriber.js](../src/redis/presence/subscriber.js)

<a id="extensions-err-presence-keyspace-events-off"></a>
## `EXTENSIONS-ERR-PRESENCE-KEYSPACE-EVENTS-OFF`

- **Code/event:** `redis.presence.keyspace-events.off`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.presence event=redis.presence.keyspace-events.off severity=warn] A Redis server's keyspace notification setting cannot deliver the key deletions the presence cleanup listens for.`
- **Cause:** notify-keyspace-events on that server lacks E (keyevent notifications) or g (generic commands, also included in A); the flags attribute carries its value. Redis accepts the subscription regardless, so nothing else reports this.
- **Consequence:** The keyspace cleanup never fires for topics whose presence hash lives on that server: when the last instance presenting a topic dies, its sync-only observers keep showing the last roster until new presence traffic or a reload.
- **Automatic recovery:** None; this is server configuration. The setting is read when the subscription is set up, so a corrected server is checked again the next time it is.
- **Next action:** Run CONFIG SET notify-keyspace-events Eg on every master (or add E and g to the flags it already has), and set it in redis.conf so a restart keeps it; see the shortlink.
- **Operator shortlink:** `https://svti.me/redis-keyspace`
- **Runtime help:** `docs/errors.md#extensions-err-presence-keyspace-events-off`
- **Runtime sources:** [src/redis/presence/subscriber.js](../src/redis/presence/subscriber.js)

<a id="extensions-err-presence-keyspace-reconcile"></a>
## `EXTENSIONS-ERR-PRESENCE-KEYSPACE-RECONCILE`

- **Code/event:** `redis.presence.keyspace-reconcile.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.presence event=redis.presence.keyspace-reconcile.failed severity=error] Presence keyspace subscriber reconciliation failed; it is retried with a backoff.`
- **Cause:** Re-reading the cluster master set or re-subscribing a master threw, or a master's CLUSTER MYID failed or was not answered within 10 seconds.
- **Consequence:** Masters added by a failover may not have a keyspace subscriber yet, so expiry cleanup from them lags.
- **Automatic recovery:** Reconciliation reruns after a backoff from 1 to 30 seconds, and at once on the next topology event or subscriber error; while sweeps keep failing, a node joining (+node) starts at most one sweep between two retries. A master ioredis dropped from its node list is swept again once a refreshed slot map lists it: when a sweep missed a master that did not answer, or one the last slot map listed that ioredis no longer does, its retry reads the slot map first. A failed sweep is reported once per failure streak, a master that does not answer once until it answers or the slot map drops it.
- **Next action:** Check cluster health; if it persists, inspect connectivity to individual masters, and that the Redis user may run CLUSTER MYID (+cluster|myid).
- **Runtime help:** `docs/errors.md#extensions-err-presence-keyspace-reconcile`
- **Runtime sources:** [src/redis/presence/subscriber.js](../src/redis/presence/subscriber.js)

<a id="extensions-err-presence-subscriber"></a>
## `EXTENSIONS-ERR-PRESENCE-SUBSCRIBER`

- **Code/event:** `redis.presence.subscriber.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.presence event=redis.presence.subscriber.failed severity=error] The Redis presence subscriber connection reported an error.`
- **Cause:** The dedicated pub/sub connection that receives cross-instance presence events emitted an error.
- **Consequence:** Cross-instance presence diffs may be delayed or missed on this instance while the subscriber is unhealthy.
- **Automatic recovery:** The Redis client owns reconnection; this handler records the failure.
- **Next action:** Inspect Redis connectivity and verify presence diffs resume.
- **Runtime help:** `docs/errors.md#extensions-err-presence-subscriber`
- **Runtime sources:** [src/redis/presence/subscriber.js](../src/redis/presence/subscriber.js)

<a id="extensions-err-publish-on-commit"></a>
## `EXTENSIONS-ERR-PUBLISH-ON-COMMIT`

- **Code/event:** `redis.publish.on-commit.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.publish event=redis.publish.on-commit.failed severity=error] An onCommit callback of a publish through a Redis bus returned a Promise that rejected.`
- **Cause:** An async onCommit failed. Nobody waits for it.
- **Consequence:** What the callback did not finish stays undone. The publish itself was committed and relayed as usual.
- **Automatic recovery:** None for this call; the next publish calls its callback as usual.
- **Next action:** Read the error and handle the failure inside onCommit.
- **Runtime help:** `docs/errors.md#extensions-err-publish-on-commit`
- **Runtime sources:** [src/redis/_publish-receipts.js](../src/redis/_publish-receipts.js)

<a id="extensions-err-publish-rate-subscriber"></a>
## `EXTENSIONS-ERR-PUBLISH-RATE-SUBSCRIBER`

- **Code/event:** `redis.publish-rate.subscriber.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.publish-rate event=redis.publish-rate.subscriber.failed severity=error] The cluster publish-rate subscriber connection reported an error.`
- **Cause:** The dedicated pub/sub connection that receives remote rate samples emitted an error.
- **Consequence:** Cluster-wide rate views go stale and admission decisions lose remote samples until the subscriber recovers.
- **Automatic recovery:** The Redis client owns reconnection; stale remote samples age out.
- **Next action:** Inspect Redis connectivity and verify remote rate samples resume.
- **Runtime help:** `docs/errors.md#extensions-err-publish-rate-subscriber`
- **Runtime sources:** [src/redis/publish-rate.js](../src/redis/publish-rate.js)

<a id="extensions-err-publish-rate-listener"></a>
## `EXTENSIONS-ERR-PUBLISH-RATE-LISTENER`

- **Code/event:** `redis.publish-rate.listener.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.publish-rate event=redis.publish-rate.listener.failed severity=error] A publish-rate threshold listener threw; aggregation continues.`
- **Cause:** An onPublishRate callback threw, or returned a promise that rejected, while being told about crossings.
- **Consequence:** That listener missed this set of crossings; other listeners and the aggregation loop are unaffected.
- **Automatic recovery:** None; the listener is invoked again on the next crossing.
- **Next action:** Handle the failure inside the listener.
- **Runtime help:** `docs/errors.md#extensions-err-publish-rate-listener`
- **Runtime sources:** [src/redis/publish-rate.js](../src/redis/publish-rate.js)

<a id="extensions-err-ratelimit-proxy-collapse"></a>
## `EXTENSIONS-ERR-RATELIMIT-PROXY-COLLAPSE`

- **Code/event:** `redis.ratelimit.proxy-collapse-risk`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.ratelimit event=redis.ratelimit.proxy-collapse-risk severity=warn] A private or loopback rate-limit key was denied while no trusted address header is configured.`
- **Cause:** keyBy is ip (the default), no ADDRESS_HEADER is set, and a denied bucket key was a private or loopback address, which is what every client looks like behind an unconfigured reverse proxy.
- **Consequence:** All clients share one bucket: one busy client rate-limits everyone. Reported once per limiter; the address itself is never printed.
- **Automatic recovery:** None; this is configuration.
- **Next action:** Configure ADDRESS_HEADER and XFF_DEPTH on the adapter so the real client address is resolved, or pass an explicit keyBy resolver.
- **Runtime help:** `docs/errors.md#extensions-err-ratelimit-proxy-collapse`
- **Runtime sources:** [src/redis/ratelimit.js](../src/redis/ratelimit.js)

<a id="extensions-err-registry-subscriber"></a>
## `EXTENSIONS-ERR-REGISTRY-SUBSCRIBER`

- **Code/event:** `redis.registry.subscriber.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.registry event=redis.registry.subscriber.failed severity=error] The connection-registry subscriber connection reported an error.`
- **Cause:** The dedicated pub/sub connection that receives cross-instance requests and replies emitted an error.
- **Consequence:** Cross-instance requests and replies may be delayed or lost while the subscriber is unhealthy; pending requests still time out normally.
- **Automatic recovery:** The Redis client owns reconnection; pending requests remain bounded by timeout.
- **Next action:** Inspect Redis connectivity and verify cross-instance request/reply delivery.
- **Runtime help:** `docs/errors.md#extensions-err-registry-subscriber`
- **Runtime sources:** [src/redis/registry.js](../src/redis/registry.js)

<a id="extensions-err-sharded-subscriber"></a>
## `EXTENSIONS-ERR-SHARDED-SUBSCRIBER`

- **Code/event:** `redis.sharded-pubsub.subscriber.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.sharded-pubsub event=redis.sharded-pubsub.subscriber.failed severity=error] A sharded pub/sub subscriber connection reported an error.`
- **Cause:** A shard-channel subscriber emitted an error, commonly the server-initiated unsubscribe during a slot migration.
- **Consequence:** Delivery on the affected shard channels is interrupted until ownership is refreshed and the subscriptions are restored.
- **Automatic recovery:** The bus marks the slot map stale, refreshes ownership, re-subscribes wanted channels, and logs one info diagnostic once they are back with how long the subscriber was away and whether clients were asked to reload.
- **Next action:** Inspect the Redis error and verify the topology refresh and shard delivery complete.
- **Runtime help:** `docs/errors.md#extensions-err-sharded-subscriber`
- **Runtime sources:** [src/redis/sharded-pubsub.js](../src/redis/sharded-pubsub.js)

<a id="extensions-err-sharded-subscriber-ended"></a>
## `EXTENSIONS-ERR-SHARDED-SUBSCRIBER-ENDED`

- **Code/event:** `redis.sharded-pubsub.subscriber.ended`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.sharded-pubsub event=redis.sharded-pubsub.subscriber.ended severity=error] A sharded pub/sub subscriber connection ended for good.`
- **Cause:** A connection that holds shard channels ended and will not reconnect. On a standalone server it is the bus's subscriber, whose retryStrategy gave up after a disconnect (CLIENT KILL, a server restart, a network failure) or which was closed. On a Redis Cluster it is the connection to one master, which never reconnects: the master dropped it, restarted, failed over or was removed, or the bus closed the connection because nothing arrived on it for 10 s after a PING or 5 s after a subscription was sent; the master attribute is that master's node id. On a cluster it is reported only for a connection that held channels.
- **Consequence:** Messages on the channels it held do not reach this instance until they are subscribed again; local publishes are unaffected. Reported once per failure streak.
- **Automatic recovery:** On a standalone server the bus opens a fresh subscriber after 1 s, then with the delay doubling up to 30 s while one ends or channels are refused, and subscribes every channel it holds there in batches of up to 512, splitting a batch Redis refuses so the channels it accepts are held. Accepted channels keep delivering while refused channels are retried on the same connection; channels released meanwhile are not retried. On a Redis Cluster the reconciliation reads the slot map, opens a connection to each channel's owner and subscribes it there, retrying as EXTENSIONS-ERR-SHARDED-RECONCILE and EXTENSIONS-ERR-SHARDED-CHANNEL-RECONCILE describe. On a bus with a breaker, the clients on __realtime get a `recovered` event with `recovery: { refetch: true }` once the channels are held again. A restore that completes logs one info diagnostic stating how long the subscriber was away and that clients were asked to reload, and re-arms this report.
- **Next action:** Check Redis connectivity and, on a cluster, the health of the master the master attribute names. On a standalone server, give the client a retryStrategy that keeps reconnecting if the subscriber should not need replacing.
- **Runtime help:** `docs/errors.md#extensions-err-sharded-subscriber-ended`
- **Runtime sources:** [src/redis/sharded-pubsub.js](../src/redis/sharded-pubsub.js)

<a id="extensions-err-sharded-channel-reconcile"></a>
## `EXTENSIONS-ERR-SHARDED-CHANNEL-RECONCILE`

- **Code/event:** `redis.sharded-pubsub.channel-reconcile.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.sharded-pubsub event=redis.sharded-pubsub.channel-reconcile.failed severity=error] A sharded pub/sub channel could not be re-subscribed on its new owner.`
- **Cause:** SSUBSCRIBE on the channel's new slot owner threw or timed out after a reshard, the slot had no owner in the cluster's slot map, or the bus has no connection to its owner: ioredis does not list it as a master yet, which the bus has the slot map read again for, or a master did not give its id (CLUSTER MYID failed or took longer than 5 seconds), which the error then mentions. The channel is not logged, since it is built from a topic; the slot attribute identifies the first failed one and the failed attribute counts them.
- **Consequence:** Messages on those channels are missed on this instance until a retry re-subscribes them; the other moved channels were handled. Reported once per failure streak; a reconciliation that completes re-arms it.
- **Automatic recovery:** Yes: the reconciliation is retried after 1 s, then with the delay doubling up to 30 s, until every moved channel is subscribed on its owner. A subscriber error retries at once.
- **Next action:** Check the health of the node that owns the slot attribute (CLUSTER SHARDS or CLUSTER SLOTS), and for NOPERM the Redis user's channel permissions. Delivery resumes on its own once the node accepts the subscription.
- **Runtime help:** `docs/errors.md#extensions-err-sharded-channel-reconcile`
- **Runtime sources:** [src/redis/sharded-pubsub.js](../src/redis/sharded-pubsub.js)

<a id="extensions-err-sharded-health-channel"></a>
## `EXTENSIONS-ERR-SHARDED-HEALTH-CHANNEL`

- **Code/event:** `redis.sharded-pubsub.health-channel.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.sharded-pubsub event=redis.sharded-pubsub.health-channel.failed severity=error] A sharded pub/sub bus with a breaker could not subscribe the shard channel of its health topic.`
- **Cause:** SSUBSCRIBE on the shard channel of __realtime (channelPrefix plus shardKey('__realtime')) was refused or timed out, or on a cluster its slot had no reachable owner. The channel is not logged; the slot attribute identifies it.
- **Consequence:** Refetch requests from other instances do not reach this one, so its clients are not asked to reload after another instance dropped relays. Its own degraded and recovered events and its own requests to the other instances are unaffected. Reported once per failure streak.
- **Automatic recovery:** Yes: the subscription is retried after 1 s, then with the delay doubling up to 30 s, while the bus is active.
- **Next action:** Allow the Redis user that channel (for example `&uws:sharded:__realtime` with the default prefix and shard key), and on a cluster check the health of the node that owns the slot attribute.
- **Runtime help:** `docs/errors.md#extensions-err-sharded-health-channel`
- **Runtime sources:** [src/redis/sharded-pubsub.js](../src/redis/sharded-pubsub.js)

<a id="extensions-err-sharded-reconcile"></a>
## `EXTENSIONS-ERR-SHARDED-RECONCILE`

- **Code/event:** `redis.sharded-pubsub.reconcile.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.sharded-pubsub event=redis.sharded-pubsub.reconcile.failed severity=error] Sharded pub/sub reconciliation could not refresh slot ownership.`
- **Cause:** Reading CLUSTER SLOTS threw or took longer than 5 seconds, or no master gave its id (CLUSTER MYID failed or took longer than 5 seconds on every one), while reconciling after a subscriber error, after a master's subscriber connection ended (one closed for not answering included), or on a retry.
- **Consequence:** Channels that moved during the reshard stay unsubscribed on this instance until a reconciliation succeeds. Reported once per failure streak; a reconciliation that completes re-arms it.
- **Automatic recovery:** Yes: the reconciliation is retried after 1 s, then with the delay doubling up to 30 s, until it completes. A subscriber error retries at once.
- **Next action:** Check cluster health and run CLUSTER SLOTS from the instance, and check that the Redis user may run CLUSTER MYID (+cluster|myid); delivery resumes on its own once the slot map and the masters' ids can be read.
- **Runtime help:** `docs/errors.md#extensions-err-sharded-reconcile`
- **Runtime sources:** [src/redis/sharded-pubsub.js](../src/redis/sharded-pubsub.js)

<a id="extensions-err-pubsub-envelope-oversized"></a>
## `EXTENSIONS-ERR-PUBSUB-ENVELOPE-OVERSIZED`

- **Code/event:** `redis.pubsub.envelope.oversized`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.pubsub event=redis.pubsub.envelope.oversized severity=warn] A publish envelope exceeds maxEnvelopeBytes and was not relayed.`
- **Cause:** The serialized ordinary publish envelope exceeds the byte limit enforced by peers. Oversized publishBatched calls reject before delivery instead.
- **Consequence:** Local delivery is retained, but remote instances and sibling workers miss this envelope. Reported once per oversized streak.
- **Automatic recovery:** The next envelope within the limit is relayed normally and re-arms the report.
- **Next action:** Reduce publish payload sizes, or raise maxEnvelopeBytes consistently on every instance.
- **Runtime help:** `docs/errors.md#extensions-err-pubsub-envelope-oversized`
- **Runtime sources:** [src/redis/pubsub.js](../src/redis/pubsub.js), [src/redis/sharded-pubsub.js](../src/redis/sharded-pubsub.js)

<a id="extensions-err-topic-broadcast-envelope-oversized"></a>
## `EXTENSIONS-ERR-TOPIC-BROADCAST-ENVELOPE-OVERSIZED`

- **Code/event:** `redis.topic-broadcast.envelope.oversized`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.topic-broadcast event=redis.topic-broadcast.envelope.oversized severity=warn] A topic broadcast reply exceeds maxEnvelopeBytes and was not relayed.`
- **Cause:** The serialized reply envelope exceeds the byte limit enforced by peers.
- **Consequence:** The requesting instance cannot collect these replies and may wait until its timeout. Reported once per oversized streak.
- **Automatic recovery:** The next envelope within the limit is relayed normally and re-arms the report.
- **Next action:** Reduce subscriber reply sizes, or raise maxEnvelopeBytes consistently on every instance.
- **Runtime help:** `docs/errors.md#extensions-err-topic-broadcast-envelope-oversized`
- **Runtime sources:** [src/redis/topic-broadcast.js](../src/redis/topic-broadcast.js)

<a id="extensions-err-pubsub-trace-omitted"></a>
## `EXTENSIONS-ERR-PUBSUB-TRACE-OMITTED`

- **Code/event:** `redis.pubsub.trace-context.omitted`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.pubsub event=redis.pubsub.trace-context.omitted severity=warn] Trace context was omitted from a relay envelope that would otherwise exceed maxEnvelopeBytes.`
- **Cause:** The application payload alone fits under maxEnvelopeBytes, but adding the traceparent and tracestate fields would push the envelope over it, and receiving instances drop oversized envelopes before parsing.
- **Consequence:** The message is relayed and delivered without tracing fields; the consumer operation on other instances starts a new trace instead of continuing this one. Reported once per bus.
- **Automatic recovery:** None; each affected envelope is relayed untraced.
- **Next action:** Raise maxEnvelopeBytes on every instance of the bus, or shrink payloads that sit within a few hundred bytes of the cap.
- **Runtime help:** `docs/errors.md#extensions-err-pubsub-trace-omitted`
- **Runtime sources:** [src/redis/pubsub.js](../src/redis/pubsub.js)

<a id="extensions-err-sharded-trace-omitted"></a>
## `EXTENSIONS-ERR-SHARDED-TRACE-OMITTED`

- **Code/event:** `redis.sharded-pubsub.trace-context.omitted`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.sharded-pubsub event=redis.sharded-pubsub.trace-context.omitted severity=warn] Trace context was omitted from a shard relay envelope that would otherwise exceed maxEnvelopeBytes.`
- **Cause:** The application payload alone fits under maxEnvelopeBytes, but adding the traceparent and tracestate fields would push the envelope over it, and receiving instances drop oversized envelopes before parsing.
- **Consequence:** The message is relayed and delivered without tracing fields; the consumer operation on other instances starts a new trace instead of continuing this one. Reported once per bus.
- **Automatic recovery:** None; each affected envelope is relayed untraced.
- **Next action:** Raise maxEnvelopeBytes on every instance of the bus, or shrink payloads that sit within a few hundred bytes of the cap.
- **Runtime help:** `docs/errors.md#extensions-err-sharded-trace-omitted`
- **Runtime sources:** [src/redis/sharded-pubsub.js](../src/redis/sharded-pubsub.js)

<a id="extensions-err-redis-replay-storage-fallback"></a>
## `EXTENSIONS-ERR-REDIS-REPLAY-STORAGE-FALLBACK`

- **Code/event:** `redis.replay.storage-fallback`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.replay event=redis.replay.storage-fallback severity=warn] Replay storage failed. Attempting live delivery without a replay sequence.`
- **Cause:** Redis replay confirmed a refusal before append and the buffer was created with localFanoutOnStorageFailure.
- **Consequence:** Live delivery may reach current subscribers. Reconnecting clients cannot rely on replaying this message. Only the first fallback is reported. replay_storage_fallbacks_total counts every attempt.
- **Automatic recovery:** Yes for later publishes: each one tries the store first and is stored again once Redis answers. Messages that fell back are not backfilled.
- **Next action:** Check Redis connectivity and the breaker, then read replay_storage_fallbacks_total for how many publishes went unstored. The requestId attribute correlates the first one with its request.
- **Runtime help:** `docs/errors.md#extensions-err-redis-replay-storage-fallback`
- **Runtime sources:** [src/redis/replay.js](../src/redis/replay.js)

<a id="extensions-err-redis-replay-stream-storage-fallback"></a>
## `EXTENSIONS-ERR-REDIS-REPLAY-STREAM-STORAGE-FALLBACK`

- **Code/event:** `redis.replay-stream.storage-fallback`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.replay-stream event=redis.replay-stream.storage-fallback severity=warn] Stream replay storage failed. Attempting live delivery without a replay sequence.`
- **Cause:** Redis replay confirmed a refusal before append and the buffer was created with localFanoutOnStorageFailure.
- **Consequence:** Live delivery may reach current subscribers. Reconnecting clients cannot rely on replaying this message. Only the first fallback is reported. replay_storage_fallbacks_total counts every attempt.
- **Automatic recovery:** Yes for later publishes: each one tries the store first and is stored again once Redis answers. Messages that fell back are not backfilled.
- **Next action:** Check Redis connectivity and the breaker, then read replay_storage_fallbacks_total for how many publishes went unstored. The requestId attribute correlates the first one with its request.
- **Runtime help:** `docs/errors.md#extensions-err-redis-replay-stream-storage-fallback`
- **Runtime sources:** [src/redis/replay-stream.js](../src/redis/replay-stream.js)

<a id="extensions-err-postgres-replay-storage-fallback"></a>
## `EXTENSIONS-ERR-POSTGRES-REPLAY-STORAGE-FALLBACK`

- **Code/event:** `postgres.replay.storage-fallback`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.postgres.replay event=postgres.replay.storage-fallback severity=warn] Replay storage failed. Attempting live delivery without a replay sequence.`
- **Cause:** Postgres replay confirmed a refusal before commit and the buffer was created with localFanoutOnStorageFailure.
- **Consequence:** Live delivery may reach current subscribers. Reconnecting clients cannot rely on replaying this message. Only the first fallback is reported. replay_storage_fallbacks_total counts every attempt.
- **Automatic recovery:** Yes for later publishes: each one tries the store first and is stored again once Postgres answers. Messages that fell back are not backfilled.
- **Next action:** Check Postgres connectivity and the breaker, then read replay_storage_fallbacks_total for how many publishes went unstored. The requestId attribute correlates the first one with its request.
- **Runtime help:** `docs/errors.md#extensions-err-postgres-replay-storage-fallback`
- **Runtime sources:** [src/postgres/replay.js](../src/postgres/replay.js)

<a id="extensions-err-redis-replay-retention-unbounded"></a>
## `EXTENSIONS-ERR-REDIS-REPLAY-RETENTION-UNBOUNDED`

- **Code/event:** `redis.replay.retention-unbounded`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.replay event=redis.replay.retention-unbounded severity=warn] A Redis replay buffer was created with no ttlSeconds and no forgetUserId, so its stored payloads never expire and live.forget cannot erase them.`
- **Cause:** The Redis replay buffer options leave ttlSeconds at 0 (no expiry) and set no forgetUserId extractor. Both are opt-in because the store cannot know how long the application must keep its payloads or whose payload a record is.
- **Consequence:** Records stay in Redis until the size bound evicts them, and purgeUser removes none of them, so a user erasure leaves the payloads of that user in place. Reported once per process for this store kind.
- **Automatic recovery:** None; this is configuration.
- **Next action:** Set ttlSeconds to the longest time a record must be kept, set forgetUserId to map a record to the user it belongs to, or both.
- **Runtime help:** `docs/errors.md#extensions-err-redis-replay-retention-unbounded`
- **Runtime sources:** [src/redis/replay.js](../src/redis/replay.js)

<a id="extensions-err-redis-replay-stream-retention-unbounded"></a>
## `EXTENSIONS-ERR-REDIS-REPLAY-STREAM-RETENTION-UNBOUNDED`

- **Code/event:** `redis.replay-stream.retention-unbounded`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.replay-stream event=redis.replay-stream.retention-unbounded severity=warn] A Redis stream replay buffer was created with no ttlSeconds and no forgetUserId, so its stored payloads never expire and live.forget cannot erase them.`
- **Cause:** The Redis stream replay buffer options leave ttlSeconds at 0 (no expiry) and set no forgetUserId extractor. Both are opt-in because the store cannot know how long the application must keep its payloads or whose payload a record is.
- **Consequence:** Records stay in Redis until the size bound evicts them, and purgeUser removes none of them, so a user erasure leaves the payloads of that user in place. Reported once per process for this store kind.
- **Automatic recovery:** None; this is configuration.
- **Next action:** Set ttlSeconds to the longest time a record must be kept, set forgetUserId to map a record to the user it belongs to, or both.
- **Runtime help:** `docs/errors.md#extensions-err-redis-replay-stream-retention-unbounded`
- **Runtime sources:** [src/redis/replay-stream.js](../src/redis/replay-stream.js)

<a id="extensions-err-postgres-replay-retention-unbounded"></a>
## `EXTENSIONS-ERR-POSTGRES-REPLAY-RETENTION-UNBOUNDED`

- **Code/event:** `postgres.replay.retention-unbounded`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.postgres.replay event=postgres.replay.retention-unbounded severity=warn] A Postgres replay buffer was created with no ttlSeconds and no forgetUserId, so its stored payloads never expire and live.forget cannot erase them.`
- **Cause:** The Postgres replay buffer options leave ttlSeconds at 0 (no expiry) and set no forgetUserId extractor. Both are opt-in because the store cannot know how long the application must keep its payloads or whose payload a record is.
- **Consequence:** Records stay in Postgres until the size bound evicts them, and purgeUser removes none of them, so a user erasure leaves the payloads of that user in place. Reported once per process for this store kind.
- **Automatic recovery:** None; this is configuration.
- **Next action:** Set ttlSeconds to the longest time a record must be kept, set forgetUserId to map a record to the user it belongs to, or both.
- **Runtime help:** `docs/errors.md#extensions-err-postgres-replay-retention-unbounded`
- **Runtime sources:** [src/postgres/replay.js](../src/postgres/replay.js)

<a id="extensions-err-redis-replay-topics-over-cap"></a>
## `EXTENSIONS-ERR-REDIS-REPLAY-TOPICS-OVER-CAP`

- **Code/event:** `redis.replay.topics-over-cap`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.replay event=redis.replay.topics-over-cap severity=warn] The Redis replay store holds more topics than maxTopics, so the least recently used ones are being evicted with their history.`
- **Cause:** The one-time scan of the replay keys found more existing topics than the maxTopics option allows. The topics attribute is the number found and maxTopics the configured cap; the cap covers every instance sharing the key prefix.
- **Consequence:** Each topic created from now on evicts the least recently used topic past the cap: its events are deleted, and a client that missed one loads the full data. Reported once per process.
- **Automatic recovery:** None; this is configuration.
- **Next action:** Set maxTopics to at least the number of topics the deployment keeps replay history for, on every instance. replay_topic_evictions_total shows the eviction rate.
- **Runtime help:** `docs/errors.md#extensions-err-redis-replay-topics-over-cap`
- **Runtime sources:** [src/redis/replay.js](../src/redis/replay.js), [src/redis/replay-stream.js](../src/redis/replay-stream.js)

<a id="extensions-err-redis-replay-dropped-topics-in-use"></a>
## `EXTENSIONS-ERR-REDIS-REPLAY-DROPPED-TOPICS-IN-USE`

- **Code/event:** `redis.replay.dropped-topics-in-use`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.replay event=redis.replay.dropped-topics-in-use severity=warn] Topics that the Redis replay store dropped past maxTopics keep getting events.`
- **Cause:** More topics are in use than maxTopics allows. The store drops the one idle longest whenever another gets an event, and the dropped ones get events again: as many as maxTopics, but at least 10 and at most 100, within an hour in this process. The maxTopics attribute is the configured cap, which covers every instance sharing the store.
- **Consequence:** A dropped topic has lost its events, so a client that missed one loads the full data instead of a replay. Live delivery goes on under the same numbers. Reported once per process.
- **Automatic recovery:** None; this is configuration.
- **Next action:** Set maxTopics above the number of topics in use at the same time, on every instance. replay_topic_evictions_total shows how often topics are dropped.
- **Runtime help:** `docs/errors.md#extensions-err-redis-replay-dropped-topics-in-use`
- **Runtime sources:** [src/redis/_replay-topics.js](../src/redis/_replay-topics.js)

<a id="extensions-err-postgres-replay-topics-over-cap"></a>
## `EXTENSIONS-ERR-POSTGRES-REPLAY-TOPICS-OVER-CAP`

- **Code/event:** `postgres.replay.topics-over-cap`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.postgres.replay event=postgres.replay.topics-over-cap severity=warn] The Postgres replay table holds more topics than maxTopics, so the least recently used ones are being evicted with their history.`
- **Cause:** The first topic count after the store became ready found more sequence rows than the maxTopics option allows. The topics attribute is the number found and maxTopics the configured cap; the cap covers every instance sharing the table.
- **Consequence:** The bounded cleanup and each topic creation evict the least recently used topics past the cap: their events are deleted, and a client that missed one loads the full data. Reported once per process.
- **Automatic recovery:** None; this is configuration.
- **Next action:** Set maxTopics to at least the number of topics the deployment keeps replay history for, on every instance. replay_topic_evictions_total shows the eviction rate.
- **Runtime help:** `docs/errors.md#extensions-err-postgres-replay-topics-over-cap`
- **Runtime sources:** [src/postgres/replay.js](../src/postgres/replay.js)

<a id="extensions-err-postgres-replay-dropped-topics-in-use"></a>
## `EXTENSIONS-ERR-POSTGRES-REPLAY-DROPPED-TOPICS-IN-USE`

- **Code/event:** `postgres.replay.dropped-topics-in-use`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.postgres.replay event=postgres.replay.dropped-topics-in-use severity=warn] Topics that the Postgres replay store dropped past maxTopics keep getting events.`
- **Cause:** More topics are in use than maxTopics allows. The store drops the one idle longest whenever another gets an event, and the dropped ones get events again: as many as maxTopics, but at least 10 and at most 100, within an hour in this process. The maxTopics attribute is the configured cap, which covers every instance sharing the store.
- **Consequence:** A dropped topic has lost its events, so a client that missed one loads the full data instead of a replay. Live delivery goes on under the same numbers. Reported once per process.
- **Automatic recovery:** None; this is configuration.
- **Next action:** Set maxTopics above the number of topics in use at the same time, on every instance. replay_topic_evictions_total shows how often topics are dropped.
- **Runtime help:** `docs/errors.md#extensions-err-postgres-replay-dropped-topics-in-use`
- **Runtime sources:** [src/postgres/replay.js](../src/postgres/replay.js)

<a id="extensions-err-replay-lost-topics-over-cap"></a>
## `EXTENSIONS-ERR-REPLAY-LOST-TOPICS-OVER-CAP`

- **Code/event:** `replay.lost-topics-over-cap`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.replay event=replay.lost-topics-over-cap severity=error] A replay store lost events on more topics than it can remember, so the pages of the others are not told to load again.`
- **Cause:** Redis or PostgreSQL refused events of more topics than the store remembers at a time: 8192, or maxTopics if that is higher. The topics attribute is the limit.
- **Consequence:** Pages of the topics past the limit, and clients that return to them, can keep old rows until the next change. Reported once per process.
- **Automatic recovery:** The remembered topics get a new epoch and a gap notice once the store accepts writes again. The others do not.
- **Next action:** Find out why the store refuses writes. Once it accepts them again, publish `__realtime.gap` on the topics that matter, or restart the server so that pages connect again. Set maxTopics to the number of topics in use.
- **Runtime help:** `docs/errors.md#extensions-err-replay-lost-topics-over-cap`
- **Runtime sources:** [src/shared/replay-loss.js](../src/shared/replay-loss.js)

<a id="extensions-err-redis-dead-letter-retention-unbounded"></a>
## `EXTENSIONS-ERR-REDIS-DEAD-LETTER-RETENTION-UNBOUNDED`

- **Code/event:** `redis.dead-letter.retention-unbounded`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.dead-letter event=redis.dead-letter.retention-unbounded severity=warn] A Redis dead-letter store was created with no ttlMs and no forgetUserId, so its stored payloads never expire and live.forget cannot erase them.`
- **Cause:** The Redis dead-letter store options leave ttlMs at 0 (no expiry) and set no forgetUserId extractor. Both are opt-in because the store cannot know how long the application must keep its payloads or whose payload a record is.
- **Consequence:** Records stay in Redis until the size bound evicts them, and purgeUser removes none of them, so a user erasure leaves the payloads of that user in place. Reported once per process for this store kind.
- **Automatic recovery:** None; this is configuration.
- **Next action:** Set ttlMs to the longest time a record must be kept, set forgetUserId to map a record to the user it belongs to, or both.
- **Runtime help:** `docs/errors.md#extensions-err-redis-dead-letter-retention-unbounded`
- **Runtime sources:** [src/redis/dead-letter.js](../src/redis/dead-letter.js)

<a id="extensions-err-postgres-dead-letter-retention-unbounded"></a>
## `EXTENSIONS-ERR-POSTGRES-DEAD-LETTER-RETENTION-UNBOUNDED`

- **Code/event:** `postgres.dead-letter.retention-unbounded`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.postgres.dead-letter event=postgres.dead-letter.retention-unbounded severity=warn] A Postgres dead-letter store was created with no ttlMs and no forgetUserId, so its stored payloads never expire and live.forget cannot erase them.`
- **Cause:** The Postgres dead-letter store options leave ttlMs at 0 (no expiry) and set no forgetUserId extractor. Both are opt-in because the store cannot know how long the application must keep its payloads or whose payload a record is.
- **Consequence:** Records stay in Postgres until the size bound evicts them, and purgeUser removes none of them, so a user erasure leaves the payloads of that user in place. Reported once per process for this store kind.
- **Automatic recovery:** None; this is configuration.
- **Next action:** Set ttlMs to the longest time a record must be kept, set forgetUserId to map a record to the user it belongs to, or both.
- **Runtime help:** `docs/errors.md#extensions-err-postgres-dead-letter-retention-unbounded`
- **Runtime sources:** [src/postgres/dead-letter.js](../src/postgres/dead-letter.js)

<a id="extensions-err-ratelimit-store-floor"></a>
## `EXTENSIONS-ERR-RATELIMIT-STORE-FLOOR`

- **Code/event:** `redis.ratelimit.store-unreachable`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.ratelimit event=redis.ratelimit.store-unreachable severity=warn] The rate-limit store is unreachable; verdicts are decided on the in-process floor.`
- **Cause:** A rate-limit decision could not reach Redis, and the limiter was created with an in-process floor, so this instance decided on its own.
- **Consequence:** Limits hold per instance while degraded: with N instances a client can be allowed up to N times the floor budget. Reported once per limiter; ratelimit_storage_fallbacks_total counts every local verdict.
- **Automatic recovery:** Yes: every decision tries Redis first, so cluster-wide limiting resumes as soon as the store answers.
- **Next action:** Check Redis connectivity and the breaker. If per-instance limits are not acceptable for this route, create the limiter without a floor so an unreachable store fails the call instead.
- **Runtime help:** `docs/errors.md#extensions-err-ratelimit-store-floor`
- **Runtime sources:** [src/redis/ratelimit.js](../src/redis/ratelimit.js)

<a id="extensions-err-composite-ratelimit-store-floor"></a>
## `EXTENSIONS-ERR-COMPOSITE-RATELIMIT-STORE-FLOOR`

- **Code/event:** `redis.composite-ratelimit.store-unreachable`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.composite-ratelimit event=redis.composite-ratelimit.store-unreachable severity=warn] The composite rate-limit store is unreachable; verdicts are decided on the in-process floor.`
- **Cause:** A composite rate-limit decision could not reach Redis, and the limiter was created with an in-process floor, so this instance decided on its own.
- **Consequence:** Limits hold per instance while degraded: with N instances a client can be allowed up to N times each floor budget. Reported once per limiter; ratelimit_composite_storage_fallbacks_total counts every local verdict.
- **Automatic recovery:** Yes: every decision tries Redis first, so cluster-wide limiting resumes as soon as the store answers.
- **Next action:** Check Redis connectivity and the breaker. If per-instance limits are not acceptable for this route, create the limiter without a floor so an unreachable store fails the call instead.
- **Runtime help:** `docs/errors.md#extensions-err-composite-ratelimit-store-floor`
- **Runtime sources:** [src/redis/composite-ratelimit.js](../src/redis/composite-ratelimit.js)

<a id="extensions-err-presence-envelope-oversized"></a>
## `EXTENSIONS-ERR-PRESENCE-ENVELOPE-OVERSIZED`

- **Code/event:** `redis.presence.envelope-oversized`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.presence event=redis.presence.envelope-oversized severity=warn] A presence event envelope exceeds maxEnvelopeBytes and was not relayed to other instances.`
- **Cause:** A presence event (join, leave, or update) serialized larger than maxEnvelopeBytes, the bound every peer enforces before it parses an envelope. The event and size are in the attributes.
- **Consequence:** The event applied on this instance only. Other instances never received it, so their rosters are missing this change: a partial roster rather than an error anywhere else.
- **Automatic recovery:** None for this event. A later event for the same entry that fits under the bound is relayed normally.
- **Next action:** Shrink the presence data - select fewer or smaller fields - or raise maxEnvelopeBytes on every instance together.
- **Runtime help:** `docs/errors.md#extensions-err-presence-envelope-oversized`
- **Runtime sources:** [src/redis/presence.js](../src/redis/presence.js)

<a id="extensions-err-publish-rate-remote-cap"></a>
## `EXTENSIONS-ERR-PUBLISH-RATE-REMOTE-CAP`

- **Code/event:** `redis.publish-rate.remote-instances-capped`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.publish-rate event=redis.publish-rate.remote-instances-capped severity=warn] The publish-rate aggregator reached its sibling-instance bound; stale entries are evicted and envelopes past the bound are dropped.`
- **Cause:** The aggregator is tracking as many sibling instances as its bound allows (the maxRemoteInstances attribute).
- **Consequence:** Cluster-wide publish rates can under-count while the bound holds, because evicted and dropped instances are missing from the sum. Reported once per aggregator.
- **Automatic recovery:** Partial: an evicted instance is counted again once it publishes, if a slot is free.
- **Next action:** A cluster this large usually means a deployment misconfiguration or instances that exit without deactivating. Read cluster_publish_rate_remote_evicted_total and cluster_publish_rate_remote_dropped_total.
- **Operator shortlink:** `https://svti.me/publish-rate-aggregator`
- **Runtime help:** `docs/errors.md#extensions-err-publish-rate-remote-cap`
- **Runtime sources:** [src/redis/publish-rate.js](../src/redis/publish-rate.js)

<a id="extensions-err-registry-index-bucket"></a>
## `EXTENSIONS-ERR-REGISTRY-INDEX-BUCKET`

- **Code/event:** `redis.registry.index-bucket.large`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.registry event=redis.registry.index-bucket.large severity=warn] A registry secondary-index bucket is very large and keeps growing.`
- **Cause:** One value of an indexed attribute (named in the attributes) is shared by more userIds than the per-bucket threshold.
- **Consequence:** Nothing is dropped - evicting from the index would make sendTo miss recipients - so the bucket and its memory keep growing. Reported once per attribute.
- **Automatic recovery:** None; the bucket shrinks as those users disconnect.
- **Next action:** Index only the attributes sendTo filters on. A broad attribute that almost every user shares, such as a default role, makes one huge bucket without narrowing any sendTo.
- **Operator shortlink:** `https://svti.me/registry-index`
- **Runtime help:** `docs/errors.md#extensions-err-registry-index-bucket`
- **Runtime sources:** [src/redis/registry.js](../src/redis/registry.js)

<a id="extensions-err-registry-user-index"></a>
## `EXTENSIONS-ERR-REGISTRY-USER-INDEX`

- **Code/event:** `redis.registry.user-index.large`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.registry event=redis.registry.user-index.large severity=warn] The cluster-wide registry user index is very large and keeps growing.`
- **Cause:** The user index, kept on every instance, reached its size threshold.
- **Consequence:** Nothing is evicted - eviction would mis-route sendTo - so memory keeps growing: roughly 32 bytes of map state per entry on every instance. Reported once.
- **Automatic recovery:** None; the index shrinks as users disconnect.
- **Next action:** Stop registering identities that are unique per connection (anonymous or random ids), or split the cluster.
- **Operator shortlink:** `https://svti.me/registry-index`
- **Runtime help:** `docs/errors.md#extensions-err-registry-user-index`
- **Runtime sources:** [src/redis/registry.js](../src/redis/registry.js)

<a id="extensions-err-registry-id-invalid"></a>
## `EXTENSIONS-ERR-REGISTRY-ID-INVALID`

- **Code/event:** `redis.registry.id.invalid`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.registry event=redis.registry.id.invalid severity=warn] A connection registry option returned a value that cannot be an id, so nothing was registered for it. Return a string.`
- **Cause:** identify or sessionIdentify (the option attribute) returned an object, an array, a function, a symbol, true, NaN or an infinite number. The returned attribute names the kind of value, never the value.
- **Consequence:** That user or app session is offline for lookup, request, requestSession, send, sendCoalesced and sendTo. Reported once per option and registry.
- **Automatic recovery:** None; a connection that returns a usable id is registered.
- **Next action:** Return the text of the id, for example String(user._id) for a MongoDB ObjectId. A finite number or bigint is registered as its text; null, undefined, an empty string and false mean that the connection has no id.
- **Runtime help:** `docs/errors.md#extensions-err-registry-id-invalid`
- **Runtime sources:** [src/redis/registry.js](../src/redis/registry.js)

<a id="extensions-err-session-upgrade-answer"></a>
## `EXTENSIONS-ERR-SESSION-UPGRADE-ANSWER`

- **Code/event:** `redis.session.upgrade-answer.empty`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.session event=redis.session.upgrade-answer.empty severity=error] The upgrade hook given to withHooks() returned a value that names no user, so the connection was refused with 401.`
- **Cause:** The hook answered null, undefined, 0, NaN or an empty string, bare or as the user data of upgradeResponse(). Those are the answers of a lookup that found nobody. The message names the type of the answer.
- **Consequence:** The client cannot open its WebSocket, and no session is loaded for it. Reported at most once a minute for each withHooks() call.
- **Automatic recovery:** None. The client retries by reconnecting, which runs the hook again.
- **Next action:** Return an object to accept, {} for a visitor without user data, and false to refuse.
- **Runtime help:** `docs/errors.md#extensions-err-session-upgrade-answer`
- **Runtime sources:** [src/redis/session.js](../src/redis/session.js)

<a id="extensions-err-relay-expired"></a>
## `EXTENSIONS-ERR-RELAY-EXPIRED`

- **Code/event:** `redis.relay.expired`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.relay event=redis.relay.expired severity=warn] Queued Redis relays expired before submission.`
- **Cause:** An earlier Redis request held the queue beyond the pending time limit.
- **Consequence:** Other instances can miss messages. Without metrics each bus reports at most once per minute.
- **Automatic recovery:** Fresh messages proceed when the pending request settles. The bus schedules gap notices for affected topics.
- **Next action:** Inspect Redis latency and restore missed events from durable state.
- **Runtime help:** `docs/errors.md#extensions-err-relay-expired`
- **Runtime sources:** [src/redis/_relay-queue.js](../src/redis/_relay-queue.js)

<a id="extensions-err-pubsub-relay-burst"></a>
## `EXTENSIONS-ERR-PUBSUB-RELAY-BURST`

- **Code/event:** `redis.pubsub.relay-batch.burst`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.pubsub event=redis.pubsub.relay-batch.burst severity=warn] The Redis relay queue refused a new envelope at its retained entry or byte bound.`
- **Cause:** A publish, batch, coalesced or wire relay arrived while the queue already retained 8,192 envelopes, or while the envelopes it retains (queued, or submitted and not yet settled by Redis) left too few of its 8 MiB for this one. Sustained publishing faster than Redis accepts chunks causes it, and so does a single large envelope behind earlier queued work. publishBatched calls never reach this report: a call that does not fit is refused whole with RangeError before local delivery.
- **Consequence:** The new relay is dropped while its completed local delivery remains intact; remote peers can miss it. Reported once per overload episode and at most once a minute per bus; the suppressedEpisodes attribute counts the episodes since the previous report that were not reported, and every refused relay is counted in the queue_full drop metric.
- **Automatic recovery:** Admission resumes as bounded chunks settle and retained capacity is released; the report re-arms once every retained envelope has settled and the queue is empty, and a minute has passed since the previous report.
- **Next action:** Reduce publish pressure or envelope sizes, inspect Redis latency and the relay queue metrics, and reconcile missed events from durable application state.
- **Operator shortlink:** `https://svti.me/pubsub-burst`
- **Runtime help:** `docs/errors.md#extensions-err-pubsub-relay-burst`
- **Runtime sources:** [src/redis/pubsub.js](../src/redis/pubsub.js)

<a id="extensions-err-pubsub-system-channel-refused"></a>
## `EXTENSIONS-ERR-PUBSUB-SYSTEM-CHANNEL-REFUSED`

- **Code/event:** `redis.pubsub.system-channel.refused`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.pubsub event=redis.pubsub.system-channel.refused severity=warn] A connection was not subscribed to the bus's systemChannel, so it gets no degraded or recovered events.`
- **Cause:** The bus's open hook uses the adapter's tracked server-side subscription helper, which refused the connection because it closed or reached the per-connection subscription cap. The reason attribute is INTERNAL_ERROR for either refusal. Application subscribe hooks do not authorize this bus-owned channel. Reported only for a bus with a breaker, the only kind that publishes degraded and recovered events.
- **Consequence:** Connections refused this way get every other message, but not the degraded and recovered events this bus publishes on the systemChannel. Reported once per bus.
- **Automatic recovery:** None; a connection is subscribed once, when it opens.
- **Next action:** Run the bus's open hook before code that subscribes the connection to enough other topics to reach the adapter cap. If the connection closed, no recovery is needed. If health events are not required, create the bus with systemChannel: false.
- **Runtime help:** `docs/errors.md#extensions-err-pubsub-system-channel-refused`
- **Runtime sources:** [src/redis/pubsub.js](../src/redis/pubsub.js)

<a id="extensions-err-sharded-relay-burst"></a>
## `EXTENSIONS-ERR-SHARDED-RELAY-BURST`

- **Code/event:** `redis.sharded-pubsub.relay-batch.channel-burst`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.sharded-pubsub event=redis.sharded-pubsub.relay-batch.channel-burst severity=warn] The sharded Redis relay queue refused a new envelope at its retained entry or byte bound.`
- **Cause:** A publish, batch, coalesced or wire relay arrived while the queue already retained 8,192 envelopes, or while the envelopes it retains (queued, or submitted and not yet settled by Redis) left too few of its 8 MiB for this one. Sustained publishing faster than Redis accepts chunks causes it, and so does a single large envelope behind earlier queued work. publishBatched calls never reach this report: a call that does not fit is refused whole with RangeError before local delivery.
- **Consequence:** The new relay is dropped while its completed local delivery remains intact; remote peers can miss it. Reported once per overload episode and at most once a minute per bus; the suppressedEpisodes attribute counts the episodes since the previous report that were not reported, and every refused relay is counted in the queue_full drop metric.
- **Automatic recovery:** Admission resumes as bounded chunks settle and retained capacity is released; the report re-arms once every retained envelope has settled and the queue is empty, and a minute has passed since the previous report.
- **Next action:** Reduce publish pressure or envelope sizes, inspect Redis latency and the relay queue metrics, and reconcile missed events from durable application state.
- **Operator shortlink:** `https://svti.me/sharded-bus-burst`
- **Runtime help:** `docs/errors.md#extensions-err-sharded-relay-burst`
- **Runtime sources:** [src/redis/sharded-pubsub.js](../src/redis/sharded-pubsub.js)

<a id="extensions-err-pubsub-relay-codec-failed"></a>
## `EXTENSIONS-ERR-PUBSUB-RELAY-CODEC-FAILED`

- **Code/event:** `redis.pubsub.relay.codec.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.pubsub event=redis.pubsub.relay.codec.failed severity=error] A relayed wire codec failed to encode on this instance; its subscribers received that frame as JSON.`
- **Cause:** A shared publishWire relayed by another instance named a codec registered on this one, and re-encoding it here for this instance's binary-capable subscribers threw or returned something other than a Uint8Array, null or undefined. The publishing instance may never have called the codec for that value, because it had no capable subscriber of its own.
- **Consequence:** The frame still reaches every subscriber on this instance: all of them receive its JSON envelope, and the next frame is encoded again. Nothing is thrown into the subscriber, so the bus keeps receiving. Reported once per codec and failure kind per minute; a later event with a repeated count above zero summarizes the rest of that minute: repeated counts the relayed frames whose encode failed and were not reported on their own, and its connections attribute is null. Each bus tracks up to 1,024 active codec and failure-kind pairs. Further pairs receive JSON with failure reports dropped until a window opens.
- **Automatic recovery:** Yes, from the next frame the codec encodes.
- **Next action:** Read the failure attribute (encode-threw or invalid-payload) and the capability attribute, which names the codec; connections counts the local subscribers of the frame's topic that advertise the capability, or is null when the platform cannot list them. Make the codec total over every value the application publishes with it, or decline a value it cannot encode by returning null. The codec's error message is not reported because it can echo the payload; reproduce with the same value in a test.
- **Runtime help:** `docs/errors.md#extensions-err-pubsub-relay-codec-failed`
- **Runtime sources:** [src/redis/pubsub.js](../src/redis/pubsub.js)

<a id="extensions-err-sharded-relay-codec-failed"></a>
## `EXTENSIONS-ERR-SHARDED-RELAY-CODEC-FAILED`

- **Code/event:** `redis.sharded-pubsub.relay.codec.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.sharded-pubsub event=redis.sharded-pubsub.relay.codec.failed severity=error] A relayed wire codec failed to encode on this instance; its subscribers received that frame as JSON.`
- **Cause:** A shared publishWire relayed by another instance named a codec registered on this one, and re-encoding it here for this instance's binary-capable subscribers threw or returned something other than a Uint8Array, null or undefined. The publishing instance may never have called the codec for that value, because it had no capable subscriber of its own.
- **Consequence:** The frame still reaches every subscriber on this instance: all of them receive its JSON envelope, and the next frame is encoded again. Nothing is thrown into the subscriber, so the bus keeps receiving. Reported once per codec and failure kind per minute; a later event with a repeated count above zero summarizes the rest of that minute: repeated counts the relayed frames whose encode failed and were not reported on their own, and its connections attribute is null. Each bus tracks up to 1,024 active codec and failure-kind pairs. Further pairs receive JSON with failure reports dropped until a window opens.
- **Automatic recovery:** Yes, from the next frame the codec encodes.
- **Next action:** Read the failure attribute (encode-threw or invalid-payload) and the capability attribute, which names the codec; connections counts the local subscribers of the frame's topic that advertise the capability, or is null when the platform cannot list them. Make the codec total over every value the application publishes with it, or decline a value it cannot encode by returning null. The codec's error message is not reported because it can echo the payload; reproduce with the same value in a test.
- **Runtime help:** `docs/errors.md#extensions-err-sharded-relay-codec-failed`
- **Runtime sources:** [src/redis/sharded-pubsub.js](../src/redis/sharded-pubsub.js)

<a id="extensions-err-redis-duplicates"></a>
## `EXTENSIONS-ERR-REDIS-DUPLICATES`

- **Code/event:** `redis.client.duplicates.excessive`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.client event=redis.client.duplicates.excessive severity=warn] One Redis client has spawned more duplicate connections than a process should need.`
- **Cause:** Modules that each take their own subscriber connection were constructed many times, usually per request or per connection instead of once at startup.
- **Consequence:** Every duplicate is a real socket to Redis, so a leak ends at the server connection limit. Reported once per client.
- **Automatic recovery:** Duplicates are released as they end; the leak itself continues until the code changes.
- **Next action:** Find the module constructed repeatedly without a matching deactivate or destroy, and construct it once at startup.
- **Operator shortlink:** `https://svti.me/redis-duplicates`
- **Runtime help:** `docs/errors.md#extensions-err-redis-duplicates`
- **Runtime sources:** [src/redis/index.js](../src/redis/index.js)

<a id="extensions-err-smooth-owner-fallback"></a>
## `EXTENSIONS-ERR-SMOOTH-OWNER-FALLBACK`

- **Code/event:** `redis.smooth.relay-owner.unresolved`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.smooth event=redis.smooth.relay-owner.unresolved severity=warn] The smooth relay channel owner could not be resolved; publishes are pinned to a fallback master.`
- **Cause:** The cluster did not report which master owns the relay channel, typically while the topology is changing.
- **Consequence:** Publishes go through the first master so broadcast order is kept; delivery continues. Reported once per relay.
- **Automatic recovery:** Delivery continues through the fallback master without intervention.
- **Next action:** None if the cluster was resharding. On a stable cluster, check that every master is reachable from this instance.
- **Runtime help:** `docs/errors.md#extensions-err-smooth-owner-fallback`
- **Runtime sources:** [src/redis/smooth-cluster.js](../src/redis/smooth-cluster.js)

<a id="extensions-err-smooth-epoch-missing"></a>
## `EXTENSIONS-ERR-SMOOTH-EPOCH-MISSING`

- **Code/event:** `redis.smooth.epoch.missing`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.smooth event=redis.smooth.epoch.missing severity=error] A smooth cluster call arrived without an ownership epoch; the caller predates the SmoothCluster ownershipVersion 1 contract.`
- **Cause:** svelte-realtime older than 0.6.0-next.92 drives the coordinator with boolean leases and epoch-less relays. The method attribute names the first such call.
- **Consequence:** Each such call is refused: renewals answer null, releases answer false, and broadcasts, acks, sync replies and snapshot writes are not sent, so clustered live.smooth topics do not work. Reported once per coordinator.
- **Automatic recovery:** None.
- **Next action:** Use a supported svelte-realtime version with ownershipVersion 1 on every instance.
- **Runtime help:** `docs/errors.md#extensions-err-smooth-epoch-missing`
- **Runtime sources:** [src/redis/smooth-cluster.js](../src/redis/smooth-cluster.js)

<a id="extensions-err-smooth-lease-failed"></a>
## `EXTENSIONS-ERR-SMOOTH-LEASE-FAILED`

- **Code/event:** `redis.smooth.lease.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.smooth event=redis.smooth.lease.failed severity=error] A smooth ownership lease call failed at Redis.`
- **Cause:** Redis rejected the acquire or renew script: the server is unreachable or out of memory, or the Redis user lacks EVALSHA/EVAL, TIME (called inside the acquire script) or the smooth:* key pattern. The method attribute names the call.
- **Consequence:** svelte-realtime treats the failure as not owning: no instance starts ticking the topic, and an owner whose renewal failed stops. Reported once per failure streak.
- **Automatic recovery:** The next acquire or renew that succeeds re-arms this report.
- **Next action:** Check Redis connectivity, and that the Redis user may run scripts that call TIME and use keys matching smooth:*.
- **Runtime help:** `docs/errors.md#extensions-err-smooth-lease-failed`
- **Runtime sources:** [src/redis/smooth-cluster.js](../src/redis/smooth-cluster.js)

<a id="extensions-err-smooth-relay-backlog"></a>
## `EXTENSIONS-ERR-SMOOTH-RELAY-BACKLOG`

- **Code/event:** `redis.smooth.relay.backlog`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.smooth event=redis.smooth.relay.backlog severity=warn] Smooth owner frames exceeded a topic or shared backlog limit. The relay dropped queued frames.`
- **Cause:** Owners queued frames faster than Redis accepted them. Each topic can queue 64 waiting calls of up to 1024 frames each. All topics together can queue 32 MiB per relay.
- **Consequence:** The relay drops the oldest waiting calls in affected queues. The shared limit can cause drops on other topics. The next update restores entity state, but one-shot events are lost. Reported once until a topic queue drains.
- **Automatic recovery:** Relaying continues with the newest frames once the call in flight settles.
- **Next action:** Check Redis latency and connectivity from this instance.
- **Runtime help:** `docs/errors.md#extensions-err-smooth-relay-backlog`
- **Runtime sources:** [src/redis/smooth-cluster.js](../src/redis/smooth-cluster.js)

<a id="extensions-err-smooth-room-unlisted"></a>
## `EXTENSIONS-ERR-SMOOTH-ROOM-UNLISTED`

- **Code/event:** `redis.smooth.room.unlisted`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.smooth event=redis.smooth.room.unlisted severity=warn] A smooth sync request targeted a topic outside roomTopics; visitors on this server cannot receive that world, so roomTopics must name every topic they can join.`
- **Cause:** createSmoothCluster was configured with roomTopics, and requestSync was called for a smooth topic whose base topic is not in that list. The topic name is omitted because topics can carry user, board or tenant identifiers.
- **Consequence:** This server neither owns nor subscribes to the unlisted topic, so visitors connected here receive no broadcasts for it and their join times out to an empty world. Reported once per streak (60 s quiet window); the requests attribute counts unlisted sync requests since coordinator creation.
- **Automatic recovery:** None while roomTopics omits the topic.
- **Next action:** Add every exact logical wire topic visitors of this server can join to roomTopics (the base topic covers its cells), or leave roomTopics unset on servers whose visitors join topics created at run time (per board, match or tenant).
- **Runtime help:** `docs/errors.md#extensions-err-smooth-room-unlisted`
- **Runtime sources:** [src/redis/smooth-cluster.js](../src/redis/smooth-cluster.js)

<a id="extensions-err-smooth-commands-dropped"></a>
## `EXTENSIONS-ERR-SMOOTH-COMMANDS-DROPPED`

- **Code/event:** `redis.smooth.commands.dropped`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.smooth event=redis.smooth.commands.dropped severity=warn] A player sent smooth commands faster than this server forwards them to the room owner. The excess was dropped.`
- **Cause:** One player sent more than 256 command batches for one room within 400 ms. The default client sends 60 a second, and after a stall of the connection or of this server they arrive all at once, so a stall of more than four seconds can cause this. So can a modified client, or one with a very high or unlimited cmdRate.
- **Consequence:** Only the excess commands of that player in that room are lost. Other players and rooms are unaffected. Reported once per streak (60 s quiet window); the batches attribute counts dropped batches since coordinator creation.
- **Automatic recovery:** The next 400 ms window accepts commands again.
- **Next action:** Check this server for a blocked event loop and the player for an unstable connection. Lower cmdRate if your own client sends this fast. If one player keeps exceeding the limit, throttle that player in the WebSocket message hook.
- **Runtime help:** `docs/errors.md#extensions-err-smooth-commands-dropped`
- **Runtime sources:** [src/redis/smooth-cluster.js](../src/redis/smooth-cluster.js)

<a id="extensions-err-smooth-shots-dropped"></a>
## `EXTENSIONS-ERR-SMOOTH-SHOTS-DROPPED`

- **Code/event:** `redis.smooth.shots.dropped`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.smooth event=redis.smooth.shots.dropped severity=warn] A player sent shots faster than this server forwards them to the room owner. The excess was dropped.`
- **Cause:** One player sent more than 256 shots for one room within 400 ms. After a stall of the connection or of this server all held back shots arrive at once, so rapid fire during a long stall can cause this. So can a client that calls shoot() in a loop, or a modified one.
- **Consequence:** Only the excess shots of that player in that room are lost, and they hit nothing. Commands, other players and other rooms are unaffected. Reported once per streak (60 s quiet window); the shots attribute counts dropped shots since coordinator creation.
- **Automatic recovery:** The next 400 ms window accepts shots again.
- **Next action:** Check that the app calls shoot() once per shot, then check this server for a blocked event loop and the player for an unstable connection. If one player keeps exceeding the limit, throttle that player in the WebSocket message hook.
- **Runtime help:** `docs/errors.md#extensions-err-smooth-shots-dropped`
- **Runtime sources:** [src/redis/smooth-cluster.js](../src/redis/smooth-cluster.js)

<a id="extensions-err-resume-topics-truncated"></a>
## `EXTENSIONS-ERR-RESUME-TOPICS-TRUNCATED`

- **Code/event:** `replay.resume.topics-truncated`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.replay event=replay.resume.topics-truncated severity=warn] A resume request presented more topics than the per-request bound; the remainder were not resumed.`
- **Cause:** A client asked to resume more topics in one request than the accepted attribute allows.
- **Consequence:** The first topics up to the bound were resumed; the rest were neither inspected nor resumed, so they start without replay. Reported at most once per interval (intervalMs attribute) per store.
- **Automatic recovery:** None for that request.
- **Next action:** Give the client fewer topics per connection, or spread its subscriptions across connections.
- **Runtime help:** `docs/errors.md#extensions-err-resume-topics-truncated`
- **Runtime sources:** [src/shared/replay-helpers.js](../src/shared/replay-helpers.js)

<a id="extensions-err-resume-replay-failed"></a>
## `EXTENSIONS-ERR-RESUME-REPLAY-FAILED`

- **Code/event:** `replay.resume.replay-failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.replay event=replay.resume.replay-failed severity=error] A resume gap-fill failed for one or more topics; those topics were told to rehydrate.`
- **Cause:** The replay store read for a resumed topic failed: the store is unreachable or slow, the circuit breaker is open, or the Redis or Postgres user lacks a permission the read needs. The error attribute names one such failure by name and code; its message is withheld because it can echo a topic key.
- **Consequence:** Each failed topic gets an end frame with truncated: true on its __replay: channel, so the client re-reads that topic instead of gap-filling it, and the adapter falls back to its conservative floor for that topic; the other topics of the request resume normally. Reported at most once per interval (intervalMs attribute) per store; the failed attribute counts every failed topic since the previous report.
- **Automatic recovery:** Yes: the next resume reads the store again, and a configured breaker re-probes on its own.
- **Next action:** Check connectivity to the replay store and the breaker state; the error code names the failure class.
- **Runtime help:** `docs/errors.md#extensions-err-resume-replay-failed`
- **Runtime sources:** [src/shared/replay-helpers.js](../src/shared/replay-helpers.js)

<a id="extensions-err-health-policy"></a>
## `EXTENSIONS-ERR-HEALTH-POLICY`

- **Code/event:** `health.policy.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.health event=health.policy.failed severity=warn] The health notice omitted a field or the policy details.`
- **Cause:** The named policy callback threw or returned a retired or invalid field.
- **Consequence:** Clients still receive the transition. Only bannerCopy is removed from an otherwise valid result. Other failures omit all policy details. The first failure in a streak reports the field without values or exception text.
- **Automatic recovery:** The next transition retries the callback. A successful call resets reporting for that callback.
- **Next action:** Check the named field in the mitigation or recovery callback. Replace bannerCopy with messageKey and messageParams.
- **Runtime help:** `docs/errors.md#extensions-err-health-policy`
- **Runtime sources:** [src/shared/delivery-hints.js](../src/shared/delivery-hints.js)

<a id="extensions-err-prometheus-collector"></a>
## `EXTENSIONS-ERR-PROMETHEUS-COLLECTOR`

- **Code/event:** `prometheus.collector.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.prometheus event=prometheus.collector.failed severity=warn] A gauge collector failed and the scrape omitted that gauge.`
- **Cause:** The collector threw synchronously or returned a promise without setting a sample.
- **Consequence:** Other metrics remain available. The first failure in a streak reports the metric name without any samples or exception text.
- **Automatic recovery:** Each scrape retries collection. A successful collection restores the gauge and resets reporting.
- **Next action:** Check the named gauge. Fetch remote values outside the collector and publish a synchronous snapshot.
- **Runtime help:** `docs/errors.md#extensions-err-prometheus-collector`
- **Runtime sources:** [src/prometheus/index.js](../src/prometheus/index.js)

<a id="extensions-err-prometheus-series-cap"></a>
## `EXTENSIONS-ERR-PROMETHEUS-SERIES-CAP`

- **Code/event:** `prometheus.series.cap-reached`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.prometheus event=prometheus.series.cap-reached severity=warn] A metric reached its maxSeries cap; new label sets for it are dropped.`
- **Cause:** The metric named in the attributes has as many distinct label sets as its maxSeries allows.
- **Consequence:** Existing series keep updating; observations for any new label set are dropped. prometheus_series_dropped_total counts the drops. Reported once per metric.
- **Automatic recovery:** None while the cap holds.
- **Next action:** Raise maxSeries if the cardinality is legitimate; otherwise map labels to fewer classes (a custom mapTopic or mapKey can produce unbounded values, while the default collapses identifiers to all).
- **Runtime help:** `docs/errors.md#extensions-err-prometheus-series-cap`
- **Runtime sources:** [src/prometheus/index.js](../src/prometheus/index.js)

<a id="extensions-err-postgres-tasks-sweep"></a>
## `EXTENSIONS-ERR-POSTGRES-TASKS-SWEEP`

- **Code/event:** `postgres.tasks.sweep.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.postgres.tasks event=postgres.tasks.sweep.failed severity=error] A background task sweep failed.`
- **Cause:** The dispatch, recovery, or cleanup sweep (named in the sweep attribute) threw: Postgres unreachable, or a schema mismatch such as a table managed with autoMigrate: false that lacks a column this release reads.
- **Consequence:** That sweep did nothing: pending tasks are not dispatched, stuck ones are not reclaimed, or terminal rows are not deleted. Reported once per failure streak per sweep.
- **Automatic recovery:** Yes: every interval retries, and the first success resumes normal work and re-arms this report.
- **Next action:** Read the error attribute. A missing-column error means the table needs the ALTER TABLE statements from the migration guide; otherwise check Postgres connectivity and the breaker.
- **Runtime help:** `docs/errors.md#extensions-err-postgres-tasks-sweep`
- **Runtime sources:** [src/postgres/tasks.js](../src/postgres/tasks.js)

<a id="extensions-err-postgres-background-queue-sample"></a>
## `EXTENSIONS-ERR-POSTGRES-BACKGROUND-QUEUE-SAMPLE`

- **Code/event:** `postgres.background.queue.sample.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.postgres.background-queue event=postgres.background.queue.sample.failed severity=warn] PostgreSQL background queue sampling failed.`
- **Cause:** The sampling connection could not acquire or retain its session, or the queue depth query failed or exceeded its deadline.
- **Consequence:** Queue depth and age cannot be refreshed. The failed sampling connection is retired. Work dispatch continues independently.
- **Automatic recovery:** Yes: sampling retries with backoff up to 30 seconds. The failure is reported once per streak.
- **Next action:** Check the error code and PostgreSQL server logs for connectivity, schema or slow query problems.
- **Runtime help:** `docs/errors.md#extensions-err-postgres-background-queue-sample`
- **Runtime sources:** [src/shared/background-queue.js](../src/shared/background-queue.js)

<a id="extensions-err-redis-client"></a>
## `EXTENSIONS-ERR-REDIS-CLIENT`

- **Code/event:** `redis.client.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.client event=redis.client.failed severity=error] The Redis client reported an error.`
- **Cause:** The main ioredis connection emitted an error: the server is unreachable, refused the connection, or dropped it.
- **Consequence:** Commands on this client fail or queue until the connection is restored; modules report their own failures on top of this one.
- **Automatic recovery:** The Redis client owns reconnection; once ready again, one info diagnostic records how long it was away.
- **Next action:** Check Redis reachability and credentials; the error attribute carries the redacted cause.
- **Runtime help:** `docs/errors.md#extensions-err-redis-client`
- **Runtime sources:** [src/shared/redis-connection.js](../src/shared/redis-connection.js)

<a id="extensions-err-redis-start-waiting"></a>
## `EXTENSIONS-ERR-REDIS-START-WAITING`

- **Code/event:** `redis.start.waiting`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.client event=redis.start.waiting severity=error] Redis does not answer, so the start waits for it.`
- **Cause:** The application awaits activate() of a bus or the publish-rate aggregator in init, or load() of a function library, and nothing answers at the address of the Redis client: Redis is not up yet, or the address is wrong.
- **Consequence:** The awaited call stays pending, and with it the rest of init. The server already answers requests that do not need Redis; its readiness check says 503. Reported once until Redis answers.
- **Automatic recovery:** The start tries again when the client connects, and at the latest after 1, 2, 4 and up to 30 seconds. One info diagnostic says when it goes on. A refusal, such as a wrong password, ends the wait and rejects the call.
- **Next action:** Start Redis, or correct the address. The address and error attributes say where the client tried to connect and why that failed.
- **Runtime help:** `docs/errors.md#extensions-err-redis-start-waiting`
- **Runtime sources:** [src/shared/redis-start.js](../src/shared/redis-start.js)

<a id="extensions-err-redis-resubscribe"></a>
## `EXTENSIONS-ERR-REDIS-RESUBSCRIBE`

- **Code/event:** `redis.subscriber.resubscribe.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.subscriber event=redis.subscriber.resubscribe.failed severity=error] Redis refused a subscription restored after a reconnect.`
- **Cause:** A subscriber connection reconnected, or on a Redis Cluster its subscriptions moved to a new node connection after the previous one ended, and Redis refused the SUBSCRIBE, PSUBSCRIBE or SSUBSCRIBE that restores one of its channels, for example NOPERM after the Redis user lost access to the channel, which is itself what makes Redis close a subscribed connection.
- **Consequence:** Messages on the refused channels do not reach this instance, while the module that owns the connection still treats them as subscribed. The owner attribute names that module, kind the subscription type of the first refused channel and refused how many channels were refused; channel names are not logged. Reported once per failure streak per subscriber.
- **Automatic recovery:** Refused channels are retried with a backoff from 1 to 30 seconds while the connection stays up, and again after every reconnect or move to a new cluster node connection, until Redis accepts them or the module releases them. Channels Redis accepts are restored at once.
- **Next action:** Grant the Redis user the channels this package subscribes to, or restore the server configuration that changed; the next retry restores the subscription.
- **Runtime help:** `docs/errors.md#extensions-err-redis-resubscribe`
- **Runtime sources:** [src/shared/redis-subscriber.js](../src/shared/redis-subscriber.js)

<a id="extensions-err-redis-subscriber-interrupted"></a>
## `EXTENSIONS-ERR-REDIS-SUBSCRIBER-INTERRUPTED`

- **Code/event:** `redis.subscriber.interrupted`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.subscriber event=redis.subscriber.interrupted severity=error] A Redis subscriber disconnected before it could restore its channels.`
- **Cause:** A standalone subscriber reconnected and lost the connection again before Redis acknowledged all its subscriptions.
- **Consequence:** This instance can miss messages until its subscriptions return. The owner attribute names the module. Each subscriber reports the interruption once per outage.
- **Automatic recovery:** The minimum reconnect delay doubles from 100 ms to 2 seconds until the channels are restored or released. The configured retryStrategy can wait longer or stop.
- **Next action:** Check the Redis server and any proxy between it and this instance for connections closed after login.
- **Runtime help:** `docs/errors.md#extensions-err-redis-subscriber-interrupted`
- **Runtime sources:** [src/shared/redis-subscriber.js](../src/shared/redis-subscriber.js)

<a id="extensions-err-redis-subscriber-silent"></a>
## `EXTENSIONS-ERR-REDIS-SUBSCRIBER-SILENT`

- **Code/event:** `redis.subscriber.silent`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.subscriber event=redis.subscriber.silent severity=error] A Redis subscriber connection stopped answering and was closed.`
- **Cause:** Nothing came in over the connection within timeoutMs milliseconds of a PING, or a new connection stayed in its handshake for timeoutMs (a whole PING round). Subscriber connections are asked every 30 seconds because one that only receives notices no failure on its own: a host that died or was cut off without closing the socket, or a NAT or load balancer that dropped the idle flow, leaves it open and silent until TCP keepalive gives up, about two hours at the operating system default. A server blocked for longer than timeoutMs by one command reads the same way.
- **Consequence:** Messages published on the connection's channels while it was silent, or before its channels are restored, may not have reached this instance. The owner attribute names the module that owns it, and master the node id of the master a per-master connection belongs to. Reported once per streak per subscriber, or per master for the per-master connections, until a PING there is answered again.
- **Automatic recovery:** The connection is closed at once. A standalone subscriber reconnects and restores its channels; on a Redis Cluster a module subscriber moves its channels to another node, and the per-master connections of the sharded bus and of the presence keyspace cleanup are opened again on their master once the cluster lists it.
- **Next action:** Check the network path to the Redis node and its health. If it repeats while the server is healthy, look for commands that block it for seconds (SLOWLOG) and for a proxy that drops idle connections.
- **Runtime help:** `docs/errors.md#extensions-err-redis-subscriber-silent`
- **Runtime sources:** [src/shared/redis-subscriber.js](../src/shared/redis-subscriber.js)

<a id="extensions-err-redis-subscriber-unreachable"></a>
## `EXTENSIONS-ERR-REDIS-SUBSCRIBER-UNREACHABLE`

- **Code/event:** `redis.subscriber.unreachable`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.subscriber event=redis.subscriber.unreachable severity=error] No node of the Redis Cluster accepted a subscriber connection.`
- **Cause:** A connection to every node the subscriber's Cluster knows ended before a command on it succeeded: the nodes are down or unreachable from this host, refuse the login or the connection (maxclients), or every one of them moved to a new address, as a rolling restart without stable addresses does. The nodes attribute is how many nodes it knows, and the error attribute the last error such a connection raised, when one did.
- **Consequence:** Messages on the subscriber's channels do not reach this instance until a node accepts it. The owner attribute names the module that owns it. Reported once per failure streak per subscriber.
- **Automatic recovery:** The subscriber reads the cluster slot map again and keeps trying with a delay of up to 2 seconds. When no node it knows answers that read either, its Cluster reconnects through the startup nodes, which looks their addresses up again. The attempts of that reconnect, and of one a slot map read of the subscriber set off (a node with no slots answers with an empty map, on which ioredis drops every node), are spaced as the node connections are redialled, growing to 2 seconds, or longer when clusterRetryStrategy asks, and do not stop until the Cluster is ready again, even when the strategy would give up. ioredis raises an error for an attempt whose slot map read reaches no node, which the owning module reports as its subscriber error. A connection that works ends the streak and re-arms this report.
- **Next action:** Check that the cluster nodes are up, reachable from this host and accept the configured credentials. When node addresses change on restart, give the Cluster startup nodes that resolve to the current ones, such as a DNS name.
- **Runtime help:** `docs/errors.md#extensions-err-redis-subscriber-unreachable`
- **Runtime sources:** [src/shared/redis-subscriber.js](../src/shared/redis-subscriber.js)

<a id="extensions-err-pubsub-subscriber"></a>
## `EXTENSIONS-ERR-PUBSUB-SUBSCRIBER`

- **Code/event:** `redis.pubsub.subscriber.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.pubsub event=redis.pubsub.subscriber.failed severity=error] The pub/sub bus subscriber connection reported an error.`
- **Cause:** The dedicated connection that receives relayed publishes from other instances emitted an error.
- **Consequence:** Publishes from other instances are not delivered locally while the subscriber is down; local publishes are unaffected.
- **Automatic recovery:** The Redis client owns reconnection; once the subscriber restores its channel, one info diagnostic records how long it was away and that clients were asked to reload.
- **Next action:** Inspect Redis connectivity and verify cross-instance delivery resumes.
- **Runtime help:** `docs/errors.md#extensions-err-pubsub-subscriber`
- **Runtime sources:** [src/redis/pubsub.js](../src/redis/pubsub.js)

<a id="extensions-err-pubsub-activation"></a>
## `EXTENSIONS-ERR-PUBSUB-ACTIVATION`

- **Code/event:** `redis.pubsub.activation.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.pubsub event=redis.pubsub.activation.failed severity=error] The pub/sub bus could not activate on this platform.`
- **Cause:** The supplied worker platform does not implement its declared contract.
- **Consequence:** The open hook leaves the connection open. This platform cannot receive bus traffic until activation succeeds.
- **Automatic recovery:** The next open hook retries activation. The bus reports a contract mismatch once until a successful activation or deactivation.
- **Next action:** Check the worker platform against platformContract and supply the missing member or correct the contract.
- **Runtime help:** `docs/errors.md#extensions-err-pubsub-activation`
- **Runtime sources:** [src/redis/pubsub.js](../src/redis/pubsub.js)

<a id="extensions-err-pubsub-subscribe"></a>
## `EXTENSIONS-ERR-PUBSUB-SUBSCRIBE`

- **Code/event:** `redis.pubsub.subscribe.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.pubsub event=redis.pubsub.subscribe.failed severity=error] The pub/sub bus could not subscribe to its channel.`
- **Cause:** SUBSCRIBE on the bus's dedicated connection was rejected: the Redis user may not subscribe to the channel (NOPERM), or the connection failed while subscribing. On a bus with a breaker, an open breaker refuses the activation before it reaches Redis.
- **Consequence:** Publishes from other instances do not reach this instance until an activation succeeds; local publishes and the WebSocket connections are unaffected. Reported once per failure streak.
- **Automatic recovery:** The connection is closed. The bus activates again on the next open hook, on a retry that backs off from one to thirty seconds until deactivate(), and as soon as its breaker admits a probe or recovers; an activation that succeeds logs one info diagnostic with how long the subscriber was away and that clients were asked to reload, and re-arms this report.
- **Next action:** Check Redis connectivity and that the Redis user may SUBSCRIBE to the bus channel.
- **Runtime help:** `docs/errors.md#extensions-err-pubsub-subscribe`
- **Runtime sources:** [src/redis/pubsub.js](../src/redis/pubsub.js)

<a id="extensions-err-pubsub-subscriber-ended"></a>
## `EXTENSIONS-ERR-PUBSUB-SUBSCRIBER-ENDED`

- **Code/event:** `redis.pubsub.subscriber.ended`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.pubsub event=redis.pubsub.subscriber.ended severity=error] The pub/sub bus subscriber connection ended for good.`
- **Cause:** The dedicated connection that receives relayed publishes from other instances ended and will not reconnect: the retryStrategy of the Redis client gave up after a disconnect (CLIENT KILL, a server restart, a network failure), or the connection was closed. On a Redis Cluster, the Cluster subscriber ended because clusterRetryStrategy gave up.
- **Consequence:** Publishes from other instances do not reach this instance until a new subscriber holds the channel; local publishes are unaffected, and the bus reports itself inactive meanwhile. Reported once per failure streak; a failed activation in the same streak is not reported again as EXTENSIONS-ERR-PUBSUB-SUBSCRIBE.
- **Automatic recovery:** The bus activates again with a fresh subscriber connection after 1 s, then with the delay doubling up to 30 s while activations fail, and at once when its breaker admits a probe or recovers. On a bus with a breaker, the clients on systemChannel get a `recovered` event with `recovery: { refetch: true }` once the channel is held again. An activation that succeeds logs one info diagnostic stating how long the subscriber was away and that clients were asked to reload, and re-arms this report.
- **Next action:** Check Redis connectivity, and give the client a retryStrategy that keeps reconnecting if the subscriber should not need replacing.
- **Runtime help:** `docs/errors.md#extensions-err-pubsub-subscriber-ended`
- **Runtime sources:** [src/redis/pubsub.js](../src/redis/pubsub.js)

<a id="extensions-err-crdt-subscriber"></a>
## `EXTENSIONS-ERR-CRDT-SUBSCRIBER`

- **Code/event:** `redis.crdt.subscriber.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.crdt event=redis.crdt.subscriber.failed severity=error] The CRDT relay subscriber connection reported an error.`
- **Cause:** The dedicated connection that receives CRDT updates from other instances emitted an error.
- **Consequence:** Updates from other instances are not applied locally while the subscriber is down, and they are not replayed when it reconnects: the relay keeps no backlog, and a replica syncs from its peers only when its document is loaded on this instance.
- **Automatic recovery:** The Redis client owns reconnection; this handler records the failure. Updates missed during the outage are not recovered automatically.
- **Next action:** Restore Redis connectivity. Documents that received remote updates during the outage stay diverged on this instance until they are loaded again, which syncs them from live peers: after every local editor of the document has left, or after a restart.
- **Runtime help:** `docs/errors.md#extensions-err-crdt-subscriber`
- **Runtime sources:** [src/redis/crdt.js](../src/redis/crdt.js)

<a id="extensions-err-crdt-handler"></a>
## `EXTENSIONS-ERR-CRDT-HANDLER`

- **Code/event:** `redis.crdt.handler.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.crdt event=redis.crdt.handler.failed severity=error] A CRDT relay message handler threw; the relay listener stays active.`
- **Cause:** A handler registered through onMessage() threw synchronously or returned a rejected promise while processing a relayed CRDT envelope.
- **Consequence:** That relayed frame was not applied, while subsequent frames continue to arrive. Each coordinator counts handler throws and reports the first one, and again after a minute without any; an onError option, when set, still sees every failure.
- **Automatic recovery:** The subscriber stays subscribed and delivers later relayed frames normally.
- **Next action:** Inspect the handler and redacted error attributes and fix the throwing handler or downstream publish failure.
- **Runtime help:** `docs/errors.md#extensions-err-crdt-handler`
- **Runtime sources:** [src/redis/crdt.js](../src/redis/crdt.js)

<a id="extensions-err-crdt-version"></a>
## `EXTENSIONS-ERR-CRDT-VERSION`

- **Code/event:** `redis.crdt.version.mismatch`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.crdt event=redis.crdt.version.mismatch severity=warn] The CRDT relay dropped a frame from an incompatible peer.`
- **Cause:** Workers sharing the Redis relay use different CRDT envelope versions.
- **Consequence:** Edits may diverge. Each coordinator counts the dropped frames and reports the first one, and again after a minute without any.
- **Automatic recovery:** Compatible frames still pass. Redis does not replay dropped frames.
- **Next action:** Stop all workers, deploy the same version on every instance and check that replicas agree before accepting new edits.
- **Runtime help:** `docs/errors.md#extensions-err-crdt-version`
- **Runtime sources:** [src/redis/crdt.js](../src/redis/crdt.js)

<a id="extensions-err-revocation-history-lost"></a>
## `EXTENSIONS-ERR-REVOCATION-HISTORY-LOST`

- **Code/event:** `redis.revocation.history.lost`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.revocation event=redis.revocation.history.lost severity=warn] Redis lost revocation history, so this server ends its identified connections and starts anew.`
- **Cause:** Redis no longer has the last revocation this server read or wrote, or its registration. Redis restarted without its latest writes, failed over to a replica that was behind, or keys of the namespace were removed. The attribute reason says what was missing: registration_missing also means that another server noticed first.
- **Consequence:** Every connection with an identity on every server closes with 1013 and its holds are released. Only your upgrade hook now keeps out somebody whose revocation is gone. Reported once until the server has caught up.
- **Automatic recovery:** The server registers again and reads the revocations Redis still has. The clients reconnect by themselves and pass the upgrade hook.
- **Next action:** Check the persistence and replication of Redis. If a server keeps refusing connections afterwards, an entry of the stream cannot be read: delete the four keys of the namespace, and all servers start anew.
- **Runtime help:** `docs/errors.md#extensions-err-revocation-history-lost`
- **Runtime sources:** [src/redis/revocation.js](../src/redis/revocation.js)

<a id="extensions-err-revocation-tracked-full"></a>
## `EXTENSIONS-ERR-REVOCATION-TRACKED-FULL`

- **Code/event:** `redis.revocation.tracked.full`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.revocation event=redis.revocation.tracked.full severity=warn] This server already tracks as many identities as maxTracked allows and refuses further ones.`
- **Cause:** More different identities are connected to this server, or held after a disconnect, than the maxTracked option of its revocation registry allows. Every value that key() returns counts, also one your app gives to guests.
- **Consequence:** Further identities close with 1013 until a tracked one has left. Tracked identities and connections without an identity are not affected. Reported for the first refusal, and again after a minute without any.
- **Automatic recovery:** The clients retry by themselves and get in when there is room.
- **Next action:** Raise maxTracked above the number of identities one server holds, or return null from key() for visitors you never revoke.
- **Runtime help:** `docs/errors.md#extensions-err-revocation-tracked-full`
- **Runtime sources:** [src/redis/revocation.js](../src/redis/revocation.js)

<a id="extensions-err-aggregate-generation-connection"></a>
## `EXTENSIONS-ERR-AGGREGATE-GENERATION-CONNECTION`

- **Code/event:** `redis.aggregate-generations.connection.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.aggregate-generations event=redis.aggregate-generations.connection.failed severity=error] The aggregate generation store connection reported an error.`
- **Cause:** The connection that durability: 'replicated' gives the store emitted an error.
- **Consequence:** Store operations fail while it is down; svelte-realtime keeps a reset aggregate closed and reports FORGET_INCOMPLETE until a retry succeeds. Reported once until the connection is ready again.
- **Automatic recovery:** The Redis client owns reconnection; this handler records the failure. A connection that ended is replaced on the next operation.
- **Next action:** Inspect Redis connectivity, then retry the erasures that reported FORGET_INCOMPLETE with their tokens.
- **Runtime help:** `docs/errors.md#extensions-err-aggregate-generation-connection`
- **Runtime sources:** [src/redis/aggregate-generations.js](../src/redis/aggregate-generations.js)

<a id="extensions-err-smooth-subscriber"></a>
## `EXTENSIONS-ERR-SMOOTH-SUBSCRIBER`

- **Code/event:** `redis.smooth.subscriber.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.smooth event=redis.smooth.subscriber.failed severity=error] The smooth relay subscriber connection reported an error.`
- **Cause:** The dedicated connection that receives smooth relay commands, broadcasts and sync replies from other instances emitted an error.
- **Consequence:** Relay traffic from other instances is not received while the subscriber is down. Reported once per streak (60 s quiet window).
- **Automatic recovery:** The Redis client owns reconnection; this handler records the failure.
- **Next action:** Inspect Redis connectivity and verify relay traffic resumes.
- **Runtime help:** `docs/errors.md#extensions-err-smooth-subscriber`
- **Runtime sources:** [src/redis/smooth-cluster.js](../src/redis/smooth-cluster.js)

<a id="extensions-err-smooth-handler"></a>
## `EXTENSIONS-ERR-SMOOTH-HANDLER`

- **Code/event:** `redis.smooth.handler.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.smooth event=redis.smooth.handler.failed severity=error] A smooth relay message handler threw; the relay listener stays active.`
- **Cause:** A handler registered through onMessage() threw synchronously or returned a rejected promise while processing a relayed smooth frame.
- **Consequence:** That relayed frame was dropped, while subsequent frames continue to arrive. Each coordinator counts handler throws and reports the first one, and again after a minute without any; an onError option, when set, still sees every failure.
- **Automatic recovery:** The subscriber stays subscribed and delivers later relayed frames normally.
- **Next action:** Inspect the handler and redacted error attributes and fix the throwing handler or downstream delivery failure.
- **Runtime help:** `docs/errors.md#extensions-err-smooth-handler`
- **Runtime sources:** [src/redis/smooth-cluster.js](../src/redis/smooth-cluster.js)

<a id="extensions-err-topic-broadcast-subscriber"></a>
## `EXTENSIONS-ERR-TOPIC-BROADCAST-SUBSCRIBER`

- **Code/event:** `redis.topic-broadcast.subscriber.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.topic-broadcast event=redis.topic-broadcast.subscriber.failed severity=error] The topic-broadcast subscriber connection reported an error.`
- **Cause:** The dedicated connection that receives broadcasts from other instances emitted an error.
- **Consequence:** Broadcasts from other instances are not delivered locally while the subscriber is down.
- **Automatic recovery:** The Redis client owns reconnection; this handler records the failure.
- **Next action:** Inspect Redis connectivity and verify cross-instance broadcasts resume.
- **Runtime help:** `docs/errors.md#extensions-err-topic-broadcast-subscriber`
- **Runtime sources:** [src/redis/topic-broadcast.js](../src/redis/topic-broadcast.js)

<a id="extensions-err-crdt-subscribe"></a>
## `EXTENSIONS-ERR-CRDT-SUBSCRIBE`

- **Code/event:** `redis.crdt.subscribe.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.crdt event=redis.crdt.subscribe.failed severity=error] The CRDT relay could not subscribe to its channel.`
- **Cause:** SUBSCRIBE on the dedicated connection was rejected: the Redis user may not subscribe to the channel (NOPERM), or the connection failed while subscribing.
- **Consequence:** Updates and sync requests from other instances do not reach this instance until a subscribe succeeds. Reported once per failure streak; an onError option, when set, still sees every failure.
- **Automatic recovery:** The connection is closed and the next relay subscribes on a fresh one; a subscribe that succeeds re-arms this report.
- **Next action:** Check Redis connectivity and that the Redis user may SUBSCRIBE to the channel.
- **Runtime help:** `docs/errors.md#extensions-err-crdt-subscribe`
- **Runtime sources:** [src/redis/crdt.js](../src/redis/crdt.js)

<a id="extensions-err-smooth-subscribe"></a>
## `EXTENSIONS-ERR-SMOOTH-SUBSCRIBE`

- **Code/event:** `redis.smooth.subscribe.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.smooth event=redis.smooth.subscribe.failed severity=error] The smooth relay could not subscribe to its channel.`
- **Cause:** SUBSCRIBE on the dedicated connection was rejected: the Redis user may not subscribe to the channel (NOPERM), or the connection failed while subscribing.
- **Consequence:** Relay commands, broadcasts and sync replies from other instances do not reach this instance until a subscribe succeeds. Reported once per failure streak; an onError option, when set, still sees every failure.
- **Automatic recovery:** The connection is closed. While handlers are registered, a fresh one subscribes after a pause that grows from one to five seconds; otherwise the next relay does it. A subscribe that succeeds re-arms this report.
- **Next action:** Check Redis connectivity and that the Redis user may SUBSCRIBE to the channel.
- **Runtime help:** `docs/errors.md#extensions-err-smooth-subscribe`
- **Runtime sources:** [src/redis/smooth-cluster.js](../src/redis/smooth-cluster.js)

<a id="extensions-err-topic-broadcast-subscribe"></a>
## `EXTENSIONS-ERR-TOPIC-BROADCAST-SUBSCRIBE`

- **Code/event:** `redis.topic-broadcast.subscribe.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.topic-broadcast event=redis.topic-broadcast.subscribe.failed severity=error] The topic broadcast could not subscribe to its channel.`
- **Cause:** SUBSCRIBE on the dedicated connection was rejected: the Redis user may not subscribe to the channel (NOPERM), or the connection failed while subscribing.
- **Consequence:** Broadcasts and requests from other instances do not reach this instance until a subscribe succeeds. Reported once per failure streak; an onError option, when set, still sees every failure.
- **Automatic recovery:** The connection is closed. While a request handler is registered, a fresh one subscribes after a pause that grows from one to five seconds; otherwise the next broadcast does it. A subscribe that succeeds re-arms this report.
- **Next action:** Check Redis connectivity and that the Redis user may SUBSCRIBE to the channel.
- **Runtime help:** `docs/errors.md#extensions-err-topic-broadcast-subscribe`
- **Runtime sources:** [src/redis/topic-broadcast.js](../src/redis/topic-broadcast.js)

<a id="extensions-err-cursor-subscribe"></a>
## `EXTENSIONS-ERR-CURSOR-SUBSCRIBE`

- **Code/event:** `redis.cursor.subscribe.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.cursor event=redis.cursor.subscribe.failed severity=error] The cursor relay could not subscribe to its channel.`
- **Cause:** SUBSCRIBE on the dedicated connection was rejected: the Redis user may not subscribe to the channel (NOPERM), or the connection failed while subscribing.
- **Consequence:** Cursor positions from other instances do not reach this instance until a subscribe succeeds. Reported once per failure streak.
- **Automatic recovery:** The connection is closed and a fresh one subscribes on the next cursor update, attach or `__cursor:` subscribe, and on a retry that backs off from one to thirty seconds while a connection on this instance uses the cursor; a subscribe that succeeds re-arms this report.
- **Next action:** Check Redis connectivity and that the Redis user may SUBSCRIBE to the channel.
- **Runtime help:** `docs/errors.md#extensions-err-cursor-subscribe`
- **Runtime sources:** [src/redis/cursor/redis-io.js](../src/redis/cursor/redis-io.js)

<a id="extensions-err-redis-auth-passwordless-default"></a>
## `EXTENSIONS-ERR-REDIS-AUTH-PASSWORDLESS-DEFAULT`

- **Code/event:** `redis.auth.passwordless-default`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.redis.client event=redis.auth.passwordless-default severity=error] Redis refused password-only authentication because the default user has no password.`
- **Cause:** The client supplied a password without an ACL username, but the server reported that its default user has no password.
- **Consequence:** The socket closes and waiting commands reject with ConnectionError before being sent.
- **Automatic recovery:** Each new socket authenticates before sending further commands. The diagnostic is emitted once per connection failure streak.
- **Next action:** Configure matching Redis ACL credentials. For an intentionally passwordless development server, remove the password from the client configuration.
- **Runtime help:** `docs/errors.md#extensions-err-redis-auth-passwordless-default`
- **Runtime sources:** [src/shared/redis-connection.js](../src/shared/redis-connection.js)

<a id="extensions-err-postgres-notify-connection"></a>
## `EXTENSIONS-ERR-POSTGRES-NOTIFY-CONNECTION`

- **Code/event:** `postgres.notify.connection.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.postgres.notify event=postgres.notify.connection.failed severity=error] The Postgres LISTEN connection of a NOTIFY bridge reported an error and was closed.`
- **Cause:** The dedicated LISTEN connection emitted an error: the server went away, restarted, or dropped the connection.
- **Consequence:** Notifications on the channel attribute are missed until the bridge listens again; Postgres does not queue them for a closed listener.
- **Automatic recovery:** With autoReconnect the bridge reconnects after reconnectInterval; in advisory mode the next poll re-establishes the listener. Once listening again, one info diagnostic records how long the connection was away.
- **Next action:** Check Postgres availability. Notifications sent while the listener was down are lost, so a consumer that needs them must resynchronise from the table.
- **Runtime help:** `docs/errors.md#extensions-err-postgres-notify-connection`
- **Runtime sources:** [src/postgres/notify.js](../src/postgres/notify.js)

<a id="extensions-err-postgres-notify-start-waiting"></a>
## `EXTENSIONS-ERR-POSTGRES-NOTIFY-START-WAITING`

- **Code/event:** `postgres.notify.start.waiting`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.postgres.notify event=postgres.notify.start.waiting severity=error] PostgreSQL does not answer, so the start of a NOTIFY bridge waits for it.`
- **Cause:** The application awaits activate() in init, and nothing answers at the database address: PostgreSQL is still starting, or the address is wrong.
- **Consequence:** The call stays pending, and with it the rest of init. The server already answers requests that do not need the database; its readiness check says 503. Reported once for each start.
- **Automatic recovery:** The bridge tries again after reconnectInterval. One info diagnostic says when it listens. A refusal, such as a wrong password or a missing database, ends the wait and rejects the call.
- **Next action:** Start PostgreSQL, or correct the address. The error attribute says why the connection failed.
- **Runtime help:** `docs/errors.md#extensions-err-postgres-notify-start-waiting`
- **Runtime sources:** [src/postgres/notify.js](../src/postgres/notify.js)

<a id="extensions-err-postgres-notify-gap-topics"></a>
## `EXTENSIONS-ERR-POSTGRES-NOTIFY-GAP-TOPICS`

- **Code/event:** `postgres.notify.gap-topics.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.postgres.notify event=postgres.notify.gap-topics.failed severity=error] The Postgres NOTIFY bridge could not load its recovery topics.`
- **Cause:** The gapTopics provider failed or did not return an array on five consecutive attempts.
- **Consequence:** Views on the affected topics have not received a delivery-gap notice for this recovery round.
- **Automatic recovery:** The bridge retries with a backoff capped at thirty seconds while it is listening. It publishes the notices once the provider returns a topic list.
- **Next action:** Check the gapTopics provider and its dependencies. Use a static catalog if the channel affects a fixed set of topics.
- **Runtime help:** `docs/errors.md#extensions-err-postgres-notify-gap-topics`
- **Runtime sources:** [src/postgres/_notify-gaps.js](../src/postgres/_notify-gaps.js)

<a id="extensions-err-postgres-tasks-worker-file"></a>
## `EXTENSIONS-ERR-POSTGRES-TASKS-WORKER-FILE`

- **Code/event:** `postgres.tasks.worker-file.missing`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.postgres.tasks event=postgres.tasks.worker-file.missing severity=warn] A task worker file does not exist; every run of the task fails until it does.`
- **Cause:** register() got a worker path without a file behind it. A server build does not include a file named by new URL(..., import.meta.url), and a path from the working directory depends on where the server was started. The attributes name the task and the path.
- **Consequence:** Runs of the task fail with ERR_MODULE_NOT_FOUND. Reported once per register() call; registration itself succeeds.
- **Automatic recovery:** The file is loaded when a run needs a new thread, so a file added after registration is used.
- **Next action:** Deploy the worker file and start the server from the project directory, as shown for worker threads on the tasks page. During a build you can ignore this if a later step creates the file.
- **Runtime help:** `docs/errors.md#extensions-err-postgres-tasks-worker-file`
- **Runtime sources:** [src/postgres/_tasks-worker-pool.js](../src/postgres/_tasks-worker-pool.js)

<a id="extensions-err-forget-user-id-invalid"></a>
## `EXTENSIONS-ERR-FORGET-USER-ID-INVALID`

- **Code/event:** `erasure.forget-user-id.invalid`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.erasure event=erasure.forget-user-id.invalid severity=warn] A forgetUserId extractor returned a value that is not a string, finite number, bigint, null or undefined; the record was not attributed to a user.`
- **Cause:** The configured forgetUserId extractor returned an unsupported value such as an object, array, boolean, NaN or Infinity. The store attribute names the store; the returned value is omitted.
- **Consequence:** The record is treated as unattributed (in the Redis session store, the write is rejected instead), so live.forget cannot erase it. Reported once per store instance.
- **Automatic recovery:** None for already-stored records; fixing the extractor attributes future writes and scans.
- **Next action:** Return a non-empty string, finite number or bigint for user-owned records, or null, undefined or an empty string for unattributed records.
- **Runtime help:** `docs/errors.md#extensions-err-forget-user-id-invalid`
- **Runtime sources:** [src/shared/forget-identity.js](../src/shared/forget-identity.js)

<a id="extensions-err-sink-failed"></a>
## `EXTENSIONS-ERR-SINK-FAILED`

- **Code/event:** `operational.sink.failed`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.observability event=operational.sink.failed severity=error] The configured operational event sink failed; console fallback was restored for this event.`
- **Cause:** The sink installed through setOperationalEventSink threw or returned a rejected promise for one record.
- **Consequence:** That record was written to console instead; the sink stays installed and receives the next record.
- **Automatic recovery:** Per record: console fallback. The sink is not removed.
- **Next action:** Fix the sink named by the originalSource and originalEvent attributes; a sink should never throw.
- **Runtime help:** `docs/errors.md#extensions-err-sink-failed`
- **Runtime sources:** [src/shared/diagnostic.js](../src/shared/diagnostic.js)

<a id="extensions-err-invariant"></a>
## `EXTENSIONS-ERR-INVARIANT`

- **Code/event:** `invariant.violated`
- **Message prefix:** `[lantean/diagnostic source=svelte-adapter-uws-extensions component=runtime.assertion event=invariant.violated severity=`
- **Cause:** A framework-internal assertion failed. For assert and fatal the message is the assertion category; for devAssert it is the text the call site passed. The severity is chosen by the call site, so both vary.
- **Consequence:** Depends on the tier. A soft violation is counted and logged; at the fatal tier the worker is scheduled to exit with status 78 and the supervisor replaces it. A development-only assertion is logged and never counted.
- **Automatic recovery:** None for the condition itself. A fatal-tier violation exits the worker, which is replacement rather than recovery.
- **Next action:** Read the severity first, because it selects the tier, then the category and context attributes. These are library-internal invariants, so a violation is an extensions defect rather than an application misconfiguration; report it with both attributes.
- **Runtime help:** `docs/errors.md#extensions-err-invariant`
- **Runtime sources:** [src/shared/assert.js](../src/shared/assert.js)

<a id="extensions-err-diagnostic-record-shape"></a>
## `EXTENSIONS-ERR-DIAGNOSTIC-RECORD-SHAPE`

- **Code/event:** `observability.diagnostic.record-shape`
- **Message prefix:** `[extensions] operational event dropped, invalid record shape`
- **Cause:** Something emitted an operational diagnostic the runtime could not build a record from: a malformed event name, an unknown severity or data class, or a bad timestamp. An unserializable attribute is a quieter failure handled by the renderer, which prints the envelope with the attributes stripped.
- **Consequence:** That diagnostic is dropped: it reaches neither the configured sink nor the log. Everything else keeps emitting normally.
- **Automatic recovery:** None for the dropped record. Telemetry never throws, so the emitting path continued as if it had been reported.
- **Next action:** Read the event name printed with this line and fix the emitter; if it is application code calling the diagnostic surface, check the record against the documented shape.
- **Runtime help:** `docs/errors.md#extensions-err-diagnostic-record-shape`
- **Runtime sources:** [src/shared/diagnostic.js](../src/shared/diagnostic.js)

<a id="extensions-err-diagnostic-render-collapse"></a>
## `EXTENSIONS-ERR-DIAGNOSTIC-RENDER-COLLAPSE`

- **Code/event:** `observability.diagnostic.render-collapse`
- **Message prefix:** `[extensions] diagnostic render failed: `
- **Cause:** Formatting the record failed twice: once with its attributes and once with them stripped, which means the process JSON serializer itself is failing.
- **Consequence:** The event is lost; only this line and the event name reach the console.
- **Automatic recovery:** None.
- **Next action:** Treat the process as unhealthy; a serializer that cannot render an envelope of strings is a runtime fault, not an application one.
- **Runtime help:** `docs/errors.md#extensions-err-diagnostic-render-collapse`
- **Runtime sources:** [src/shared/diagnostic.js](../src/shared/diagnostic.js)

<a id="extensions-err-diagnostic-console-write"></a>
## `EXTENSIONS-ERR-DIAGNOSTIC-CONSOLE-WRITE`

- **Code/event:** `observability.diagnostic.console-write`
- **Message prefix:** `[extensions] diagnostic rendered but the console refused it: `
- **Cause:** The record rendered, but the console method chosen for its severity threw: a host replaced the console or the write end of its transport is gone.
- **Consequence:** The rendered line was not written; this notice goes through console.error because that is a different method in every case but one.
- **Automatic recovery:** None.
- **Next action:** Check what replaced or wrapped the console in this process.
- **Runtime help:** `docs/errors.md#extensions-err-diagnostic-console-write`
- **Runtime sources:** [src/shared/diagnostic.js](../src/shared/diagnostic.js)

<a id="extensions-err-diagnostic-sink-notice"></a>
## `EXTENSIONS-ERR-DIAGNOSTIC-SINK-NOTICE`

- **Code/event:** `observability.diagnostic.sink-notice`
- **Message prefix:** `[extensions] operational sink failed and its failure notice could not be built: `
- **Cause:** A sink failed, the original record was printed to console, and then building the sink-failure notice itself threw, usually because the injected clock is broken.
- **Consequence:** The original event was already written; only the notice about the sink is missing.
- **Automatic recovery:** None.
- **Next action:** Fix the sink, then check the runtime clock injection if this line keeps appearing.
- **Runtime help:** `docs/errors.md#extensions-err-diagnostic-sink-notice`
- **Runtime sources:** [src/shared/diagnostic.js](../src/shared/diagnostic.js)

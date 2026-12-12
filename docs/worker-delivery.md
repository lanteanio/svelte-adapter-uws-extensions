# Worker and process delivery

[Package overview](../README.md)

Both buses expose the adapter's `platform.processId` on the wrapped platform and drop incoming envelopes that carry this process's id. Every event the bus relays, coalesced ones included and whatever its `seq` option, also goes to sibling workers through Redis, so a sibling receives it even when local admission on this worker refuses or defers it, and single and coalesced publishes arrive in the order they were sent.

On an adapter that runs several worker threads, each worker loads its own copy of the bus and of every module in this package, with its own Redis subscriber, so each worker is an instance like any other. A frame published through the bus reaches the other workers of the process the way it reaches other instances, through Redis, and the bus turns the adapter's in-process relay off for it (`relay: false`) so they receive it once.

What Redis does not carry misses the other workers as it misses the other instances: anything published while Redis is unreachable, an envelope over `maxEnvelopeBytes`, and on the sharded bus a topic the receiving worker does not follow.

The one exception is a frame the bus never carries by rule, because its receivers refuse the envelope (a `__` topic the bus does not admit, see `allowSystemTopics`): the bus leaves the adapter's relay on for it, so the other workers of this process still get it, unless it has an authoritative seq, which the adapter refuses to relay.

On a single worker, the platform gets the options unchanged. Both buses return the local publish result unless the Redis relay accepted a multi-worker publish or a gap notice. In those cases the bus returns true even without local subscribers. Queue admission does not confirm delivery.

A multi-worker adapter refuses any publish that would draw its per-worker sequence counter, and publishes through the bus follow the same rule: pass `{ seq: false }` for volatile events, or the seq an ordered source allocated, as the [replay buffer](extensions/redis-replay.md) does. Through the bus, `relay: false` keeps a publish on this worker, so it is not the way to reach the other workers. The bus carries `seq: false` and `seq: null` as an unsequenced choice, and an authoritative number or bigint as a safe integer, so the frame is stamped the same everywhere. A counter-stamped frame arrives with no choice attached: a single worker stamps its own counter on it, a multi-worker one delivers it unsequenced. Scoped helpers take the options as their last argument, as on the adapter's platform.

For ordinary `publish` and `batch` calls, Redis buses retain local delivery when a serialized publish envelope exceeds `maxEnvelopeBytes`, skip the Redis relay, and report `redis.pubsub.envelope.oversized` once per consecutive oversized streak. `publishBatched` instead preflights every relay envelope and rejects the entire call before delivery if any exceed the limit (per shard channel for the sharded bus). A valid envelope resumes relay and re-arms the report. Keep payloads within the configured cap or raise it consistently on every instance; skipped envelopes do not reach remote instances or sibling workers. Topic broadcasts reject oversized requests before serving local subscribers; oversized replies are skipped with `redis.topic-broadcast.envelope.oversized` and may leave the requester waiting for its timeout.

The modules publish their own frames with a declared choice and need nothing from you. Presence, cursor and groups frames carry no seq (a client rebuilds them from the snapshot and the heartbeat). Presence diffs, cursor frames and group events reach the other workers the way they reach other instances, through each module's own Redis relay, so they too miss the other workers while Redis is unreachable; a presence heartbeat lists only its own worker's users, is not relayed through Redis, and goes to the other workers through the adapter's relay.

A cursor that only watches opens its Redis relay when it attaches, and retries it while a connection there uses the cursor. The bus's `degraded` / `recovered` frames go to the subscribers of the worker whose breaker changed. A notify bridge delivers notifications unsequenced.

Replay frames carry the buffer's seq, so on a multi-worker adapter pass the bus-wrapped platform to `replay.publish`: the bus is what fans those frames out to the other workers. On the bare platform the adapter refuses the live frame after the buffer has stored the event, so the publish rejects and clients receive the event when they next resume.

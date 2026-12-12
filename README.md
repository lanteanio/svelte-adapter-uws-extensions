<p align="center">
  <img src="https://svelte-realtime.dev/svelte_orange_logo_only.png" alt="Svelte" width="72">
</p>

# svelte-adapter-uws-extensions

Run a SvelteKit WebSocket app on many instances with Redis and PostgreSQL.

[Docs](https://svelte-realtime.dev/docs/ecosystem/extensions) |
[Tutorial](https://svelte-realtime.dev/tutorial) |
[Live demo](https://svelte-realtime-demo.lantean.io/)

## Why share state?

When two clients connect to different servers, an in-memory publish on one
server cannot reach the other. Add a Redis bus to relay those messages, or
store replay history in PostgreSQL so reconnecting clients can catch up.
Use only the extensions you need. A shared [session](docs/extensions/session.md)
has asynchronous methods, and a distributed [lock](docs/extensions/lock.md)
gives you a lease that can expire while work is still running.

## Quick start

Choose one active adapter and its matching Vite plugin. This example uses
`svelte-adapter-uws` on Node.js. For a Node.js host without the native addon,
install `svelte-adapter-ws` instead, use its package name in both adapter
imports below and skip the uWS preflight. For Bun, use
`svelte-adapter-bunserve`. See the [adapter reference](https://svelte-realtime.dev/docs/ecosystem/adapter)
for configuration, platform APIs and plugin contracts.

With one supported adapter installed, extensions select it automatically.
If several are installed, set `SVELTE_REALTIME_ADAPTER` to the active package
name (for example `svelte-adapter-ws`) for the build and every server process.
Use that same name in TypeScript's `compilerOptions.customConditions` for
provider-specific declarations. For a multi-adapter install, copy the
[build check](docs/examples/adapter-selection.mjs) beside `vite.config.js`,
import `verifyAdapter` as its default export and add `verifyAdapter()` to
`plugins`. It rejects missing, duplicate or mismatched providers before
building. The server validates the platform contract when the bus starts.

The `/safe-url` entry uses the selected provider's URL checks. For DNS
pinning and redirect validation choose a provider that exports
`createPinnedLookup` and `validateRedirectHop`. The ws adapter at
`0.0.2-next.0` lacks these helpers.

The examples use SvelteKit 3 with `"#lib/*": "./src/lib/*"` in the
`imports` map in `package.json`. Keep the `.js` extension on JavaScript imports.

**SvelteKit 2 only.** Replace `#lib/` with `$lib/` in application imports.
On SvelteKit 2.62 and later in the 2.x series, use the Vite setup below.
On SvelteKit 2.61 and earlier, put the adapter under `kit.adapter` in
`svelte.config.js` and keep `uws()` after the no-argument `sveltekit()`
in Vite. See the
[adapter setup](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/README.md#quick-start-websocket).

This local example lets anyone on the demo subscribe and send a fixed greeting.

```sh
npm install svelte-adapter-uws@next svelte-adapter-uws-extensions@next
npm exec -- svelte-adapter-uws-preflight
docker run --rm -d --name chat-redis -p 127.0.0.1:26379:6379 redis:7-alpine
```

```js
// vite.config.js
import adapter from 'svelte-adapter-uws';
import { sveltekit } from '@sveltejs/kit/vite';
import uws from 'svelte-adapter-uws/vite';
export default { plugins: [sveltekit({ adapter: adapter({ websocket: true }) }), uws()] };
```

<!-- doc-code: no-run reason="external-service: Redis connection for the two local servers" -->
```js
// src/lib/server/redis.js
import { createRedisClient } from 'svelte-adapter-uws-extensions/redis';
export const redis = createRedisClient({ url: 'redis://127.0.0.1:26379' });
```
```js
// src/lib/server/bus.js
import { createPubSubBus } from 'svelte-adapter-uws-extensions/redis/pubsub';
import { redis } from './redis.js';
export const bus = createPubSubBus(redis);
```
```js
// src/hooks.ws.js
import { bus } from '#lib/server/bus.js';
export async function open(ws, ctx) {
  await bus.hooks.open(ws, ctx);
  ws.subscribe('chat');
  ws.send('ready');
}
export function message(ws, { platform }) {
  bus.wrap(platform).publish('chat', 'message', 'hello');
}
```

Run `npm run build` once. Start each instance in its own Bash shell.

```sh
HOST=127.0.0.1 PORT=24341 ORIGIN=http://127.0.0.1:24341 node build
HOST=127.0.0.1 PORT=24342 ORIGIN=http://127.0.0.1:24342 node build
```

Open each HTTP address in a separate tab and run these two lines in both consoles.

<!-- doc-code: no-run reason="requires-browser: console in each application tab" -->
```js
const chat = new WebSocket('ws://' + location.host + '/ws');
chat.onmessage = event => console.log(event.data);
```

Wait for both tabs to print `ready`. Run `chat.send('hi')` in the first.
The second prints `{"topic":"chat","event":"message","data":"hello"}`.
Stop both servers with Ctrl+C, then run `docker stop chat-redis`.

For a smaller example without Docker, try the [mock cursor](docs/getting-started.md).

## What is in the box?

Append the import below to `svelte-adapter-uws-extensions/`. Redis entries
also support Valkey at the versions listed below. For exact declarations,
see [public entry points](docs/public-entries.md).

| Capability | Import | Backend | Page |
| --- | --- | --- | --- |
| **Messaging** | | | |
| Relay publishes | `redis/pubsub` | Redis | [Bus](docs/extensions/pubsub.md) |
| Route by shard | `redis/sharded-pubsub` | Redis Cluster | [Sharded bus](docs/extensions/sharded-pubsub.md) |
| Replay events | `redis/replay` | Redis | [Sorted sets and streams](docs/extensions/redis-replay.md) |
| Replay events | `postgres/replay` | PostgreSQL | [Stored history](docs/extensions/postgres-replay.md) |
| Forward database changes | `postgres/notify` | PostgreSQL | [LISTEN/NOTIFY](docs/extensions/notify.md) |
| Validate custom transports | `bus-validate` | None | [Envelopes](docs/extensions/bus-validate.md) |
| **Presence and collaboration** | | | |
| Track connected users | `redis/presence` | Redis | [Presence](docs/extensions/presence.md) |
| Share positions | `redis/cursor` | Redis | [Cursors](docs/extensions/cursor.md) |
| Manage memberships | `redis/groups` | Redis | [Broadcast groups](docs/extensions/groups.md) |
| Coordinate shared documents | `redis/crdt` | Redis | [CRDT](docs/extensions/crdt.md) |
| Coordinate moving entities | `redis/smooth` | Redis | [Smooth](docs/extensions/smooth.md) |
| Collect subscriber replies | `redis/topic-broadcast` | Redis | [Topic broadcast](docs/extensions/topic-broadcast.md) |
| **Coordination** | | | |
| Acquire leases | `redis/lock` | Redis | [Locks](docs/extensions/lock.md) |
| Choose an active worker | `redis/leader` | Redis | [Leader election](docs/extensions/leader.md) |
| Measure clock drift | `redis/clock-skew` | Redis | [Sampling](docs/extensions/clock-skew.md) |
| Share a clock | `redis/clock` | Redis | [Cluster clock](docs/extensions/clock.md) |
| Store sessions | `redis/session` | Redis | [Sessions](docs/extensions/session.md) |
| Revoke an identity across workers | `redis/revocation` | Redis | [Identity revocation](docs/redis-revocation.md) |
| Find user connections | `redis/registry` | Redis | [Registry](docs/extensions/registry.md) |
| Reuse completed results | `redis/idempotency`, `postgres/idempotency` | Either | [Idempotency](docs/extensions/idempotency.md) |
| **Background work** | | | |
| Run recoverable tasks | `postgres/tasks` | PostgreSQL | [Task runner](docs/extensions/tasks.md) |
| Claim queued jobs | `postgres/jobs` | PostgreSQL | [Job queue](docs/extensions/jobs.md) |
| Persist alarms | `redis/alarm-store`, `postgres/alarm-store` | Either | [Alarms](docs/extensions/alarm-store.md) |
| Keep failed deliveries | `redis/dead-letter`, `postgres/dead-letter` | Either | [Dead letters](docs/extensions/dead-letter.md) |
| Erase user data | `forget-store` | Either | [Erasure](docs/extensions/erasure.md) |
| Confirm erasure on every worker | `postgres/forget-jobs` or the Redis client with Realtime's `createRedisForgetClusterStore` | Either | [Worker receipts](docs/extensions/erasure.md#confirm-erasure-on-every-worker) |
| Budget webhook retries | `redis/webhook-controls` | Redis | [Delivery controls](docs/extensions/webhook-controls.md) |
| **Protection and operations** | | | |
| Limit requests | `redis/ratelimit` | Redis | [Rate limits](docs/extensions/ratelimit.md) and [shared HTTP and WebSocket buckets](docs/extensions/ratelimit.md#share-a-bucket-with-http) |
| Limit upgrades | `redis/upgrade-bucket` | Redis | [Upgrade admission](docs/extensions/upgrade-admission.md) |
| Issue upgrade tokens | `capability-cookie` | None | [Capability cookie](docs/extensions/upgrade-admission.md#capability-cookie) |
| Admit messages | `admission` | None | [Admission control](docs/extensions/admission.md) |
| Measure publish pressure | `redis/publish-rate` | Redis | [Publish rate](docs/extensions/publish-rate.md) |
| Isolate outages | `breaker` | None | [Circuit breaker](docs/extensions/breaker.md) |
| Scrape metrics | `prometheus` | None | [Metrics](docs/reference/metrics.md) |
| Check outbound URLs | `safe-url` | None | [SSRF protection](docs/extensions/safe-url.md) |
| Redact diagnostics | `sensitive` | None | [Sensitive data](docs/extensions/sensitive.md) |
| Check configuration | `assert` | None | [Production assertions](docs/extensions/assert.md) |
| Load function libraries | `redis/functions` | Redis | [Functions](docs/extensions/functions.md) |

## Compatibility and requirements

For the uWS adapter, use matching release series.

| Series | svelte-adapter-uws | svelte-adapter-uws-extensions | svelte-realtime (optional) |
| --- | --- | --- | --- |
| 0.6 prerelease | `@next` | `@next` | `@next` |
| 0.5 | `@0.5` | `@0.5` | `@0.5` |

- Use SvelteKit 2 or 3 with Node.js 22 or later. Check your SvelteKit and Vite versions for any
  higher minimum. With uWS, wait for `preflight OK` before connecting a backend.
- For Yarn with uWS, follow the adapter's [native dependency instructions](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/docs/native-security.md#package-managers).
- [Redis](docs/extensions/redis.md) requires Redis 6.2+ or Valkey 7.2+.
  Sharded pub/sub and functions require Redis 7+ or Valkey 7.2+.
  Presence requires Redis 7.4+ or Valkey 9.0+.
- For [PostgreSQL](docs/extensions/postgres.md), use PostgreSQL 16+ and
  install the optional driver with `npm install pg`.

For a mixed installation compare `platform.introspect().versions` with
the peer dependencies in [package.json](package.json).

## Authorize every call

The example uses a public room. Before you expose a private topic, check
the caller's identity and membership on the server for both subscriptions
and publishes. A room name supplied by a client cannot establish membership.

Derive tenant and user keys from authenticated server state. Apply the same
checks to reads, replay, queued jobs and operations that erase data.
See [authorization examples](docs/operations/authorization.md) and
[tenant isolation](https://svelte-realtime.dev/docs/multi-tenant).

## Production checklist

- Choose a [failure policy](docs/operations/failure-handling.md) for each dependency.
- Separate tenant [keys, channels and topics](docs/operations/multi-tenant.md).
- Check [capacity limits](docs/reference/capacity.md) and [monitoring](https://svelte-realtime.dev/docs/ecosystem/extensions/metrics).
- Review [production hardening](docs/operations/hardening.md) and [credential rotation](docs/credential-rotation.md).
- Exercise [graceful shutdown](docs/operations/shutdown.md) and [recovery](docs/recovery.md).

For ecosystem guidance, see the [extension reference](https://svelte-realtime.dev/docs/ecosystem/extensions/sub-exports)
and [resilience testing](https://svelte-realtime.dev/docs/ecosystem/extensions/resilience-testing).
The [package guides](docs/README.md) cover the options shipped with this version.

## Upgrading from 0.5

If you use all three packages, upgrade them together so npm can resolve their peers.

```sh
npm install svelte-adapter-uws@next svelte-adapter-uws-extensions@next svelte-realtime@next
```

Use [`ttlSeconds` for expiries in seconds](MIGRATION.md#expiry-options-in-seconds)
on presence, cursor, registry, replay and idempotency stores. Keep `ttl` in
milliseconds on `createDistributedSession`.

Apply source edits and verify the adapter first, then extensions, then realtime.
Follow the [migration guide](MIGRATION.md#05x-to-06x) before changing stored data
and check [release notes](CHANGELOG.md) for deployment steps.

## Testing and contributing

Use [test doubles and simulations](docs/extensions/testing.md) in your own tests.
See [Contributing](https://github.com/lanteanio/svelte-adapter-uws-extensions/blob/dev/CONTRIBUTING.md) to run this package's suites and
[the development dashboard](docs/extensions/dashboard.md) to inspect a running app.

## License

[MIT](LICENSE)

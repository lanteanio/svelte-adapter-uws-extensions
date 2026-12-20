<p align="center">
  <a href="https://svelte-realtime.dev">
    <img src="https://svelte-realtime.dev/svelte_orange.png" alt="svelte-realtime" width="240" />
  </a>
</p>

<h1 align="center">svelte-adapter-uws-extensions</h1>

<p align="center">Run a SvelteKit WebSocket app on many instances with Redis and PostgreSQL.</p>

<p align="center">
  <a href="https://svelte-realtime.dev/docs/ecosystem/extensions">Docs</a> |
  <a href="https://svelte-realtime.dev/tutorial">Tutorial</a> |
  <a href="https://svelte-realtime-demo.lantean.io/">Live demo</a>
</p>

When clients connect to different servers, an in-memory publish on one cannot
reach the other. This package relays messages and shared state through Redis
and stores replay history, tasks and jobs in PostgreSQL.

[Replacing adapter-node?](docs/setup.md#replace-adapter-node) HTTP alone
needs no extensions. Start here when WebSocket clients on different servers
need to share messages.

## Quick start

```sh
npm install svelte-adapter-uws@next svelte-adapter-uws-extensions@next
npm exec -- svelte-adapter-uws-preflight
docker run --rm -d --name chat-redis -p 127.0.0.1:26379:6379 redis:7-alpine
```

In a SvelteKit 3 app, wait for `preflight OK`. This public chat lets anyone
send a greeting. See [setup](docs/setup.md) for SvelteKit 2 or other adapters.

```js
// vite.config.js
import adapter from 'svelte-adapter-uws';
import { sveltekit } from '@sveltejs/kit/vite';
import uws from 'svelte-adapter-uws/vite';
export default { plugins: [sveltekit({ adapter: adapter({ websocket: true }) }), uws()] };
```

<!-- doc-code: no-run reason="external-service: connects to the local Redis container" -->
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

## What it looks like

Open each HTTP address in a separate tab and run this in both consoles.

```js
const chat = new WebSocket('ws://' + location.host + '/ws');
chat.onmessage = event => console.log(event.data);
```

Each tab prints a welcome message, then `ready`. Once both are ready,
run `chat.send('hi')` in the first.
The second prints `{"topic":"chat","event":"message","data":"hello"}`.
Stop both servers with Ctrl+C and run `docker stop chat-redis`.

## Why share state?

Single-instance plugins in the adapter keep rosters, rate limits, locks and
replay buffers in one process. Once you run multiple workers or servers, move
those stores onto Redis or PostgreSQL so every instance shares the same state
and durable data survives restarts. See [how adapter plugins map to shared
stores](docs/public-entries.md#from-adapter-plugins-to-shared-state).

<a id="what-is-in-the-box"></a>
## What you get

- [Relay messages](docs/extensions/pubsub.md) across workers or [route by shard](docs/extensions/sharded-pubsub.md).
- Replay missed events from [Redis](docs/extensions/redis-replay.md) or [PostgreSQL](docs/extensions/postgres-replay.md).
- [Forward database changes](docs/extensions/notify.md) to subscribers.
- [Track presence](docs/extensions/presence.md), [share cursors](docs/extensions/cursor.md) and [manage groups](docs/extensions/groups.md).
- Coordinate [shared documents](docs/extensions/crdt.md) and [moving entities](docs/extensions/smooth.md).
- [Collect replies](docs/extensions/topic-broadcast.md) from subscribers on every instance.
- [Store sessions](docs/extensions/session.md), [find connections](docs/extensions/registry.md) and [revoke access](docs/redis-revocation.md).
- [Acquire locks](docs/extensions/lock.md), [elect a leader](docs/extensions/leader.md), [share a clock](docs/extensions/clock.md) and [sample clock skew](docs/extensions/clock-skew.md).
- [Reuse completed results](docs/extensions/idempotency.md) and [erase user data](docs/extensions/erasure.md).
- Run [tasks](docs/extensions/tasks.md), [jobs](docs/extensions/jobs.md) and [alarms](docs/extensions/alarm-store.md) after restarts.
- [Keep failed deliveries](docs/extensions/dead-letter.md) and [limit webhook retries](docs/extensions/webhook-controls.md).
- [Limit requests](docs/extensions/ratelimit.md), [upgrades and capability cookies](docs/extensions/upgrade-admission.md), [publish admission](docs/extensions/admission.md) and [publish rate](docs/extensions/publish-rate.md).
- [Isolate outages](docs/extensions/breaker.md), [collect metrics](docs/reference/metrics.md) and [check runtime invariants](docs/extensions/assert.md).
- [Validate bus envelopes](docs/extensions/bus-validate.md), [strip sensitive fields](docs/extensions/sensitive.md) and [load Redis functions](docs/extensions/functions.md).

See [all imports](docs/public-entries.md), [combined hooks](docs/extensions/combined-hooks.md)
and [production setup](docs/setup.md#before-production).

<a id="compatibility-and-requirements"></a>
## Requirements

- SvelteKit 2 or 3 and Node.js 22+ for the Node adapters. Check your [adapter and platform](docs/setup.md).
- [Redis](docs/extensions/redis.md) 6.2+ or Valkey 7.2+. Sharded pub/sub and functions require Redis 7+ or Valkey 7.2+. Presence requires Redis 7.4+ or Valkey 9.0+.
- [PostgreSQL](docs/extensions/postgres.md) 16+ for PostgreSQL stores. Install the driver with `npm install pg`.

## Upgrading

Keep [matching package versions](docs/setup.md#matching-versions).
Follow the [migration guide](MIGRATION.md#05x-to-06x) and [release notes](CHANGELOG.md)
before restarting workers or changing stored data.

## Contributing and security

[Run the tests](https://github.com/lanteanio/svelte-adapter-uws-extensions/blob/dev/CONTRIBUTING.md)
or [try the mock cursor](docs/getting-started.md) without Docker.
[Report a security issue privately](https://github.com/lanteanio/svelte-adapter-uws-extensions/blob/dev/SECURITY.md).

## Related packages

Choose a [WebSocket adapter](https://svelte-realtime.dev/docs/ecosystem/adapter)
and optionally use [svelte-realtime](https://svelte-realtime.dev) for application APIs.

This independent project is not affiliated with the Svelte team.

## License

[MIT](LICENSE)

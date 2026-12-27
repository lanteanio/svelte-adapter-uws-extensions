# One hooks file for the bus, presence and registry

[Package overview](../../README.md) | [Redis client setup](redis.md)

Use Redis 7.4 or newer, or Valkey 9.0 or newer. Presence needs per-field
expiry. On earlier versions the subscription to `chat` is refused.

Use one Redis client for all three extensions. In this public chat example
each new connection gets a temporary ID. Use a verified account ID instead
when you want to find the same person after they reconnect.

```js
// src/hooks.ws.js
import { randomUUID } from 'node:crypto';
import { createPubSubBus } from 'svelte-adapter-uws-extensions/redis/pubsub';
import { createPresence } from 'svelte-adapter-uws-extensions/redis/presence';
import { createConnectionRegistry } from 'svelte-adapter-uws-extensions/redis/registry';
import { redis } from '#lib/server/redis.js';

const bus = createPubSubBus(redis);
const presence = createPresence(redis, {
  key: 'id',
  select: user => ({ id: user.id })
});
const registry = createConnectionRegistry(redis, {
  identify: ws => ws.getUserData().id
});

export function upgrade() {
  return { id: randomUUID() };
}

export async function open(ws, ctx) {
  await bus.hooks.open(ws, ctx);
  await registry.hooks.open(ws, ctx);
}

export function subscribe(ws, topic, ctx) {
  if (topic !== 'chat') return false;
  return presence.hooks.subscribe(ws, topic, ctx);
}

export const unsubscribe = presence.hooks.unsubscribe;

export function message(ws, ctx) {
  if (presence.hooks.message(ws, ctx)) return;
  bus.wrap(ctx.platform).publish('chat', 'greeting', { id: ws.getUserData().id });
}

export async function close(ws, ctx) {
  try {
    await presence.hooks.close(ws, ctx);
  } finally {
    await registry.hooks.close(ws, ctx);
  }
}
```

Subscribe a client to `chat` and send a message. The [bus](pubsub.md) delivers
the greeting on every instance. [Presence](presence.md) tracks room membership
and the [registry](registry.md) tracks the open connection. Both close hooks
receive the original close context, even if presence cleanup fails.

The `subscribe` hook names the topics clients may join. Exporting the presence
hook unchanged would let nobody in, because
[an app with an `upgrade` hook](../operations/authorization.md#client-subscriptions-behind-an-upgrade-hook)
has to allow its topics itself.

Give each frame to every plugin with a `message` hook before the application
handles it. The presence client sends frames of its own, for example to request
the roster after it connects, and its hook returns `true` for them.

For private rooms, [check membership](../operations/authorization.md) before
every publish and before allowing either room or roster subscriptions.

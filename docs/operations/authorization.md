# Authorize every extension call

[All capabilities](../../README.md#what-is-in-the-box) | [Public imports](../public-entries.md)

<a id="authorization-model"></a>

Authorize the caller before invoking an extension. These primitives do not define your application's user, role, or tenant policy. Replay additionally calls `platform.checkSubscribe(ws, topic, { requireGrant: true })` and fails closed, but that check still depends on the policy your application installs. An identity-shaped key does not prove the caller owns the resource.

Your message handler is the gate. Identity is established at connect time by the adapter's [`upgrade()` hook](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/docs/authentication.md) and stashed on the socket via `ws.getUserData()`. Your `message()` handler reads that identity, decides whether the action is allowed, and **only then** invokes the extension:

```js
// src/hooks.ws.js
import { idempotency } from './lib/server/idempotency.js';
import { canPlaceOrders, isValidOrderInput, persistOrder } from './lib/server/orders.js';

export async function message(ws, { data, platform }) {
  const { action, input } = JSON.parse(Buffer.from(data).toString());
  const { userId, role } = ws.getUserData() ?? {};

  // 1. Read the identity established by upgrade().
  if (!userId) return;

  // 2. Authorization: this handler decides. The extension does not.
  if (action !== 'place-order' || !canPlaceOrders(userId, role)) return;
  if (!isValidOrderInput(input)) return; // Application schema and size limits.

  // 3. Only now is the extension invoked. A structured tuple keeps the
  //    trusted userId separate from the validated order ID, even when
  //    either contains a delimiter.
  const key = JSON.stringify(['order', userId, input.clientOrderId]);
  const slot = await idempotency.acquire(key, undefined, { user: userId });
  let order;
  if (slot.acquired) {
    try {
      order = await persistOrder(userId, input);
    } catch (error) {
      await slot.abort();
      throw error;
    }
    try {
      await slot.commit(order);
    } catch {
      console.warn('Order placed but caching the reply could not be confirmed');
    }
  } else if (slot.pending) {
    return platform.send(ws, 'orders', 'pending', { clientOrderId: input.clientOrderId });
  } else {
    order = slot.result;
  }
  platform.send(ws, 'orders', 'placed', order);
}
```

Use the [idempotency store](../extensions/idempotency.md) setup below. Your application's `orders.js` supplies the policy, validation and storage functions. Have `persistOrder` enforce uniqueness on the user and client order ID in the database, too. If saving the cached reply fails after the order is placed, send the order and leave the lease intact. Call `abort()` only when the work failed.

Higher-level frameworks built on this adapter (e.g. [`svelte-realtime`](https://github.com/lanteanio/svelte-realtime)) wrap this pattern: `ctx.user` is the same identity object the adapter's `upgrade()` hook returned, and the framework's `_guard` / `live.public()` / `// realtime-allow-public` machinery is the authorization layer at the RPC seam. The framework supplies that policy; any additional replay check uses the platform's configured policy.

Apply these checks at the handler boundary:

| Risk | Action before calling the extension |
| --- | --- |
| A caller guesses another user's lock or idempotency key | Check resource ownership, then derive the key from trusted identity and resource IDs. Never accept a complete backend key from the wire. |
| Tenants share a Redis or Postgres backend | Derive topics and keys from an authorized tenant. Use a per-tenant Redis client prefix where appropriate; see [shared-Redis tenancy notes](multi-tenant.md#operational-notes-for-shared-redis-tenancy). |
| A subscriber receives another tenant's live or replayed messages | Authorize topic subscriptions and publishes. Supply the platform subscribe policy that replay checks before reading history. |
| A queued task or webhook receives a caller-supplied URL or payload | Validate the payload, authorize its target, and enforce the application's outbound destination policy before enqueueing or dispatching. |
| A caller invokes an operator or control-plane operation | Restrict route access and require explicit operator authorization before clears, erasure, task controls, or administrative broadcasts. |

Apply the same steps to every extension. Authenticate the caller, check
permission, then derive keys and topics from the trusted identity. An
extension that accepts a user ID as a key cannot tell whether the caller
is entitled to use that ID.

## Client subscriptions behind an upgrade hook

Once `src/hooks.ws.js` exports `upgrade`, the adapter refuses every topic a
client asks for until your app allows it. The client receives
`subscribe-denied` with the reason `FORBIDDEN`. The `subscribe` and
`subscribeBatch` hooks of presence, cursors, groups and the sharded bus do not
allow a topic. They keep their own records, so exporting them unchanged lets
no client in. Only a group admits clients to its own `__group:<name>` channel.

| Who picks the topics | What to do |
| --- | --- |
| The client | Export your own `subscribe` hook. It decides about every topic, so refuse each one it does not know. Then return the result of the plugin hook. |
| The server | Call `platform.subscribe(ws, topic)`, for example in `open` for a topic the page always listens to. This also runs the exported plugin hook, so it can stay unchanged. |
| Nobody, every topic is public | Set `websocket.authorizeWireSubscribe: false` on the adapter and `uws({ authorizeWireSubscribe: false })` in `vite.config.js`. Every client can then also see the presence list and cursor positions of a room without joining it. |

```js
// src/hooks.ws.js
import { presence } from '#lib/server/presence.js';
import { findUser, mayJoin } from '#lib/server/users.js';

export async function upgrade({ cookies }) {
  const user = await findUser(cookies.session_id);
  return user ? { id: user.id, name: user.name } : false;
}

export async function subscribe(ws, topic, ctx) {
  if (!(await mayJoin(ws.getUserData().id, topic))) return 'FORBIDDEN';
  return presence.hooks.subscribe(ws, topic, ctx);
}

export const { message, unsubscribe, close } = presence.hooks;
```

A grant from the server ends when the page drops its last listener for the
topic. A request that arrives before the grant is refused, and the client does
not repeat it. With a Redis hook the grant takes a round trip or more. Call
`setTopicManaged(topic)` from `svelte-adapter-uws/client` before the page
listens, so that it waits for the server instead of asking. For topics that
come and go with a page, your own `subscribe` hook is simpler.

If you also export `subscribeBatch`, the adapter runs that hook for every
subscription and `subscribe` never decides. Check the topics there, as shown
for the [sharded bus](../extensions/sharded-pubsub.md#usage).

Adapters up to 0.6.0-next.99 let every client in instead, unless you set
`authorizeWireSubscribe`. A `subscribe` hook of your own decides on all
versions. See the adapter's [subscription rules](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/docs/hooks.md#wire-subscribe-authorization).

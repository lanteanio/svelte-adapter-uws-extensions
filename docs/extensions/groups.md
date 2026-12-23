# Broadcast groups

[All capabilities](../../README.md#what-is-in-the-box) | [Public imports](../public-entries.md)

Redis-backed counterpart to the core `createGroup` plugin. Await membership changes; use `localMembers()` for sockets owned by this instance instead of the core group's `members()`. Shared membership makes groups work across multiple server instances. Local WebSocket tracking is maintained per-instance, and cross-instance events are relayed via Redis pub/sub.

> **Authorization:** the synchronous `onJoin` hook decides admission before subscriber creation, roster writes or event publication; the plugin itself does not authorize. Return `false` to refuse, a valid role to admit with that role, or `undefined` to admit with the requested role. Throwing rejects. Returning a Promise also rejects with the synchronous-hook error, so perform asynchronous authorization before calling `join()`. See [Authorize every extension call](../operations/authorization.md).

### Setup

```js
// src/lib/server/lobby.js
import { redis } from './redis.js';
import { createGroup } from 'svelte-adapter-uws-extensions/redis/groups';

export const lobby = createGroup(redis, 'lobby', {
  maxMembers: 50,
  meta: { game: 'chess' }
});
```

Note: the API signature is `createGroup(client, name, options)` instead of `createGroup(name, options)` - the Redis client is the first argument.

### Usage

```js
// src/hooks.ws.js
import { lobby } from '#lib/server/lobby.js';

export function subscribe(ws, topic, ctx) {
  // This hook decides about every topic, so refuse the ones it does not know.
  if (topic !== '__group:lobby') return 'FORBIDDEN';
  return lobby.hooks.subscribe(ws, topic, ctx);
}

export const { unsubscribe, close } = lobby.hooks;
```

A page joins with the adapter's group client. The first reader of `group('lobby')` subscribes to `__group:lobby`, and the hook above joins the group. When the last reader goes away, the page leaves it. A component that mounts again gets the member list again.

```svelte
<script>
  import { group } from 'svelte-adapter-uws/plugins/groups/client';

  const lobby = group('lobby');
  const members = lobby.members;
</script>

<p>{$members.length} members</p>
```

A page is refused with `FORBIDDEN` when the group is full or closed, or when `onJoin` refuses.

To choose the role in the hook, call `lobby.join(ws, ctx.platform, role)` there and return `false` when it resolves to `false`. Pass `ctx.platform` as it is: it tells the group that the join belongs to the page. The list for a component that mounts again comes from `lobby.hooks.subscribe`.

The group client subscribes by itself in `svelte-adapter-uws` releases after `0.6.0-next.98`. With an older one, join from your own code.

### Joining from your own code

Your server can join a connection itself, in `open` or in the hook for an ordinary topic:

```js
// src/hooks.ws.js
import { lobby } from '#lib/server/lobby.js';

export async function subscribe(ws, topic, ctx) {
  if (topic === '__group:lobby') return lobby.hooks.subscribe(ws, topic, ctx);
  if (topic !== 'lobby') return 'FORBIDDEN';
  if (!ctx.authorizationOnly && !(await lobby.join(ws, ctx.platform))) return 'LOBBY_UNAVAILABLE';
}

export async function unsubscribe(ws, topic, ctx) {
  if (topic === 'lobby') await lobby.leave(ws, ctx.platform);
  else await lobby.hooks.unsubscribe(ws, topic, ctx);
}

export const { close } = lobby.hooks;
```

`join` returns `false` when the group is full or closed, or when `onJoin`
refuses. Return a reason then: the adapter reads `undefined` as allowed and
would acknowledge the subscription. An `authorizationOnly` call only asks
whether the socket may see the room, so it must not take a seat. Leaving in
`unsubscribe` frees the seat while the socket stays connected; a second
`leave` on close does nothing.

A connection your code joined stays in the group until your code calls `leave()` or the connection closes. Components can mount and unmount `group('lobby')` freely. This also holds when the page was in the group first: your join takes the membership over.

Joining a member again without a role, or with the role it has, changes nothing for the others. With another role `onJoin` decides. The member then changes role without giving up its seat, and everybody sees a `leave` and a `join`. If `onJoin` refuses, or Redis cannot be reached, the member keeps the old role. When `join` rejects because of Redis, a membership of the page has still become yours, so call `leave()` if you do not want it. As with the group client, this needs a `svelte-adapter-uws` release after `0.6.0-next.98`; with an older one, a repeated `join` changes nothing.

See [who may subscribe](../operations/authorization.md#client-subscriptions-behind-an-upgrade-hook).

### Ready-made hooks

An app without topics of its own can export the hooks as they are:

```js
// src/hooks.ws.js
import { lobby } from '#lib/server/lobby.js';
export const { subscribe, unsubscribe, close } = lobby.hooks;
```

### How often a page can join

Every join sends the whole member list to the client, and the join and the leave go to every member and instance. A client that leaves the group and subscribes to it again within 250 ms therefore joins when that time is over, and nobody hears of the join when it leaves before that. Such a subscribe is refused with `RATE_LIMITED`, which the bundled client answers by asking again. When your server code ends the join with `lobby.leave()`, the subscribe is refused for good and the client stays out. A first subscribe is never held back, a refused one starts no wait, and a member that subscribes again gets the list again, at most once in 250 ms. A direct `join()` is not paced, so prefer `onJoin` and the ready-made hooks to a join in a hook of your own.

### Options

| Option | Default | Description |
|---|---|---|
| `maxMembers` | `1_000_000` | Maximum members allowed (enforced atomically); `Infinity` disables the cap |
| `meta` | `{}` | Initial group metadata |
| `memberTtl` | `120` | Member entry TTL in seconds. |
| `closedRetentionMs` | Permanent | Keep the closure for at least this long after closing. Across handles the longest requested deadline wins, including permanent closure. Use a unique name per room lifetime. Retire admission before closing and drain live handles on every worker before the deadline. |
| `onJoin` | - | Synchronous admission decision, called before the join |
| `onLeave` | - | Called after a member leaves, not for a visitor whom `onJoin` let in but who never became one |
| `onFull`, `onClose` | - | `onFull` receives the requested role on capacity refusal. `onClose` runs when the group closes. |

`onLeave`, `onFull` and `onClose` may be async. The group does not wait for them, and a rejection is logged as [`redis.groups.event-hook.failed`](../errors.md#extensions-err-groups-event-hook). A synchronous throw rejects the `join()`, `leave()` or `close()` call that ran the hook.

### API

| Method | Description |
|---|---|
| `join(ws, platform, role?)` | Add a member, or [change its role](#joining-from-your-own-code). Returns false if refused, full, closed or cancelled by `leave()` or `destroy()`. The join event is `{ role, count }`, where `count` is the cluster-wide live roster size returned by the atomic join script |
| `leave(ws, platform)` | Remove a member. The leave event is `{ role, count }`; after a successful atomic removal, `count` is the cluster-wide roster size. See [leaving and destroying](#leaving-and-destroying) |
| `publish(platform, event, data, role?)` | Broadcast to all or filter by role |
| `send(platform, ws, event, data)` | Send to a single member |
| `localMembers()` | Members on this instance |
| `count()` | Total members across all instances |
| `has(ws)` | Check membership on this instance |
| `maxMembers` | The resolved member cap (read-only), including the default |
| `getMeta()` / `setMeta(meta)` | Read/write group metadata |
| `close(platform)` | Dissolve the group |
| `destroy()` | Stop the Redis subscriber and the heartbeat, and cancel joins in progress |

### Member lists

A joining client receives the `members` list once, then a `join` or `leave` event for every change. When members join or leave on several servers at the same moment, a client can count one of them twice. The server notices and sends that client the complete list again, within about 200 ms after the last change, or within 5 seconds while members keep coming and going. If Redis cannot be read then, it tries again until Redis answers, and with an open [circuit breaker](breaker.md) once another call has closed it. Treat every `members` frame as the new complete list, as the adapter's group client does.

A list read while a join is still running already names that member. If the join is then cancelled or fails, there is no event, and the servers send the clients who got such a list a new one.

The list is sent again only to the clients concerned, and it costs one roster read for all of them. If they are more than half of the clients of a server, all its clients get the list in one message, which the server encodes once. A join that nothing overlaps adds no Redis call, and `publish()` never does. A cancelled join adds one message to the other servers.

After an outage of Redis the lists become right again without a reload. A `leave` that could not be sent follows with the next heartbeat, at most 5 seconds after Redis is back. Other events that were lost, on a server that could not send them or on one that was cut off, are found about 6 seconds later: each server then compares the lists of its clients with the roster and sends new ones only if some differ. The members of a server that crashed leave the lists the same way, once `memberTtl` has passed. After an outage longer than `memberTtl`, a server that returns seconds before the others shows their members as gone until they are back as well. A server that was cut off also learns that the group was closed meanwhile.

While its [circuit breaker](breaker.md) is open a server sends no heartbeat, so its part waits until another call has closed the breaker. All of this needs servers newer than `0.6.0-next.66`.

### Leaving and destroying

`leave()` ends the local membership at once, even while the join is still running or Redis cannot be reached. If Redis did not confirm the removal, the leave event reports the remaining local count, and the heartbeat retries the removal.

A cancelled join gives its slot back. If its join event had already gone out, a leave event and `onLeave` follow.

A `join()` that rejects because Redis did not answer in time can still have taken a slot, because Redis runs the join once it answers again. The next heartbeat (at most 5 seconds later) frees that slot. With a [circuit breaker](breaker.md) the heartbeat pauses until another call to Redis succeeds. The slot stays taken until then, so the first join afterwards can still be refused as full.

A second `leave()` for the same socket waits for the first. A `join()` waits for it for at most one heartbeat interval, so if Redis is slower than that, `onLeave` for the old membership can run after `onJoin` for the new one.

`destroy()` does not remove established members. They hold their slots until `memberTtl` passes, so call `leave()` for each of them first.

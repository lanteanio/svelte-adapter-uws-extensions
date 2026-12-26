# Cursor

[All capabilities](../../README.md#what-is-in-the-box) | [Public imports](../public-entries.md)

Redis-backed counterpart to the core `createCursor` plugin. Await `attach(ws, topic, platform)` before sending updates so subscription admission and the shared snapshot complete. Cursor positions are shared across instances via Redis. Each worker renews its stationary members every 30 seconds. Clients with roster expiry release a member after three missed renewals. Legacy workers and projections that cannot fit a single renewal frame (16 KiB or the configured Redis envelope limit, whichever is smaller) retain the join/remove lifecycle. Each instance throttles locally (same leading/trailing edge logic as the core), then relays broadcasts through Redis pub/sub so subscribers on other instances see cursor updates. Hash entries have a TTL so stale cursors from crashed instances get cleaned up automatically. A mover idle for that TTL announces its identity again before its next position update.

Out of the box the broadcast path is a 60Hz world-state tick: each topic delivers at most `maxMovers` (default 64) movers per `topicThrottle` window, each at its latest position. The cap counts local and peer movers together on each receiving instance, so adding instances does not raise what a subscriber receives per tick. Movers over the cap go out on later ticks in arrival order; a newer position for a waiting mover replaces the old one without losing its place, and `stats().moversDeferred` counts the mover-ticks held back. Set `maxMovers: Infinity` to send every mover each tick, or raise `topicThrottle` to 33 (30Hz) for a slower cadence. Each instance applies the cap to its own subscribers; it is separate from Redis relay limits and tenant budgets.

After the relay reconnects, each instance restores its local mover snapshots and reads each watched topic once to send a catalog and positions without resetting the client clock. This includes connections with an existing server-granted cursor subscription that request a snapshot. A live peer missing from the hash stays provisional for two snapshot intervals (100 ms with immediate snapshot writes); a confirming read removes it only if the hash still lacks it and no newer relay event arrived. Redis read failures retry without removing the peer. Failed local snapshot writes retry without waiting for more movement.

A first move is relayed at once and stored within `snapshotIntervalMs`. When the row is stored, the mover's instance names the mover and its position to the other instances again, in frames of up to 64 movers. An instance that began to listen in between, or was reconnecting, shows the mover then. The others pass nothing on to their viewers. This costs one extra `PUBLISH` per room and snapshot interval with new movers, and none for later moves or for `attach`. With immediate writes (`snapshotIntervalMs: 0`) it costs one per new mover. After a relay reconnect the movers are named again only if Redis lost their rows.

A snapshot of an empty room carries an empty catalog and no positions. A client that lost its connection while the last mover left drops its old cursors when it reconnects.

> **Authorization:** cursors broadcast whatever the caller publishes to whoever is subscribed. Gate topic-subscribe and topic-publish in your handler. See [Authorize every extension call](../operations/authorization.md).

With no `select`, a cursor's identity is only its own `id` (a string or finite number), in both the catalog/join frame and the Redis cursor snapshot. An explicit `select` defines the identity your UI needs and is used as-is, as described in [Presence](presence.md).

For `purgeUser(tenantId, userId)`, select the user ID itself or an object
with it in `id` or `userId`. A number counts as its text. A truncated display name containing an
unpaired surrogate does not prevent erasure. Redis checks the selected
snapshot and its activation before removing it, so a newer activation on
the same connection survives an older removal. This check also applies
to formatted JSON in both object and five-element array snapshots.

### Setup

```js
// src/lib/server/cursors.js
import { redis } from './redis.js';
import { createCursor } from 'svelte-adapter-uws-extensions/redis/cursor';

export const cursors = createCursor(redis, {
  select: (userData) => ({ id: userData.id, name: userData.name, color: userData.color }),
  ttlSeconds: 30
});
```

### Usage

Cursor publishes go to the internal `__cursor:{topic}` channel. Clients receive those frames only if the extension has subscribed them server-side - the adapter's wire-level `__`-prefix gate intentionally denies client-sent `__cursor:` subscribe frames. Call `cursors.attach(ws, topic, platform)` from your "join room" RPC (mirroring `presence.join`), or let the page watch as described under [viewers who do not join](#viewers-who-do-not-join).

`attach` validates the name first and throws a `TypeError` for one `update()` would reject (empty, longer than `maxTopicLength`, `__`-prefixed, or carrying a double quote, backslash or control character).

`attach` runs the same `platform.checkSubscribe(ws, topic)` a wire subscribe would, and throws `SubscribeDeniedError` (`err.code === 'SUBSCRIBE_DENIED'`, `err.reason` carrying the platform's denial reason) without subscribing or emitting anything, also with `FORBIDDEN` when the socket held the room as authorization began and no longer holds it when it resolves. Only a `subscribe` hook of your own can deny here. Without one `attach` admits every valid name, also [behind an `upgrade` hook](../operations/authorization.md#client-subscriptions-behind-an-upgrade-hook), so check in `joinBoard` that the user may open the board. With public topics that check does not protect the board, because every client can ask for its cursors directly.

The check runs your `subscribe` hook. A hook that calls `attach` for the topic it is deciding therefore runs twice; the call in the second run returns at once and the first one attaches. Both runs have to give the same answer, so count against a one-time limit before you call `attach`. When the connection leaves the topic or is taken out of it while the hook runs, the subscribe is refused and its `attach` does nothing. An `attach` from other code stands for itself: take a player out of a room with `platform.unsubscribe`, attach the connection again, and it watches the room's cursors.

#### Viewers who do not join

A page that only uses `cursor(topic)` from the client store asks for the room
itself, on every open. `cursors.hooks.message` then subscribes the socket to
the cursors and sends the snapshot, so the page sees every later join, move
and departure from all instances, as with the in-memory plugin. The viewer
appears to nobody until it sends a move of its own. The subscription allows
that too: whoever may watch a room may also move a cursor in it. Where some
users may only watch, drop their `cursor` frames in the `message` hook. The
check has to answer at once, for example from the user data set in `upgrade`:

```js
// src/hooks.ws.js
import { cursors } from '#lib/server/cursors.js';
import { mayMoveOn } from '#lib/server/boards.js';

export function message(ws, { msg, platform }) {
  // `msg` is missing on frames the adapter did not parse. Passing those on
  // would let a reader through who only changes the order of the fields.
  if (!msg || (msg.type === 'cursor' && !mayMoveOn(ws.getUserData(), msg.topic))) return;
  return cursors.hooks.message(ws, { msg, platform });
}

export const { close } = cursors.hooks;
```

If your app sends messages of its own that arrive without `msg`, such as binary
ones, handle them before this check.

Who may watch follows your room access. With public topics everybody may.
Behind an `upgrade` hook, or with a `subscribe` hook of your own, the socket
has to hold the room, for example through `platform.subscribe(ws, topic)`, or to be
in it through `attach`. A page can mount its store before or after that call. A
socket with neither receives nothing, also when it loses the room while its
request is being answered. `attach` does not need the room: run `joinBoard`
again after a reconnect and when a board is opened again.

The subscription ends when the socket gives up or loses the room, on `detach`,
and on disconnect. A user who had moved in the room takes their cursor along: it
leaves the screens of everybody else, on every instance, and stays in the other
rooms of that connection.

A page can also be left while the connection stays open. One second after its
last `cursor(topic)` store is gone, the client of the adapter gives the
subscription back, unless a store is mounted again within that second. A page
that only calls `move()` has no such store; call `detach` for it. The client in
0.6.0-next.99 and earlier sends nothing here. With those, also subscribe the page
to the room with `on(topic)`, whose release ends both, or call `detach`.

`detach` is for users who leave, not for users who may no longer watch. The
client can ask again, and gets the cursors back while its socket holds the room
or the topics are public. To take access away, call
`platform.unsubscribe(ws, topic)` for the room and let your `subscribe` hook,
if you have one, refuse it from then on. With public topics nobody can be kept
from asking except in your `message` hook, by dropping their `cursor-snapshot`
frames as well, followed by `detach`.

#### Joining and moving

The live `__cursor:` subscription that `attach` or a viewer's request installs is also what gates the high-frequency `cursor` / `cursor-viewport` frames, so a socket without one, or whose subscription `detach` or `platform.unsubscribe` of the room withdrew, cannot write into a room, and the roster reads and catch-up bound to that subscription stop. That gate lives in `cursors.hooks.message`, so route inbound frames through it rather than calling `cursors.update()` yourself - see the handler below.

```js
// src/lib/server/rpc.js (or wherever you handle joinBoard / leaveBoard)
import { cursors } from '#lib/server/cursors.js';
import { mayOpenBoard } from '#lib/server/boards.js';

export async function joinBoard(ws, { topic, platform }) {
  if (!(await mayOpenBoard(ws.getUserData().id, topic))) return { error: 'FORBIDDEN' };
  try {
    await cursors.attach(ws, topic, platform); // asks your subscribe hook, subscribes ws, sends snapshot
  } catch (err) {
    if (err.code === 'SUBSCRIBE_DENIED') return { error: err.reason };
    throw err;
  }
}

export function leaveBoard(ws, { topic, platform }) {
  cursors.detach(ws, topic, platform); // stops delivery and moves, and takes the user's cursor off the board
}
```

Call `leaveBoard` when the user leaves a board, stays connected and does not
unsubscribe from it. To hide a cursor and keep the user in the room, call
`remove(ws, platform, topic)`: the next move shows it again. Check the topic
before calling `remove`: without one it clears every room of the connection.
`remove` also resolves only once Redis has answered, which `detach` does not
wait for.

The departure is announced and the cursor no longer renewed even if Redis
refuses the deletion. The refusal is reported once per
tracker as `redis.cursor.input-dropped` at stage `remove`. The row stays
behind until it expires after `ttlSeconds`. Until then `list()` returns the
cursor on every instance, and an instance that missed the departure can show
it to a new viewer. Calling `remove` again deletes the row, and so does
closing the connection. A new move in the room replaces it.

```js
// src/hooks.ws.js
import { cursors } from '#lib/server/cursors.js';

export const { message, close } = cursors.hooks;
```

The message hook takes the adapter's context as it is and reads the frame the
adapter already parsed. It returns `true` for `cursor`, `cursor-snapshot` and
`cursor-viewport` frames, also for one it refuses, and `undefined` for
everything else, so other hooks can follow it. A handler that parsed the
frame itself can pass the object as `msg` or `data`.

#### Together with presence

```js
// src/hooks.ws.js
import { cursors } from '#lib/server/cursors.js';
import { presence } from '#lib/server/presence.js';

export const { subscribe, unsubscribe } = presence.hooks;

export function message(ws, ctx) {
  if (cursors.hooks.message(ws, ctx)) return;
  return presence.hooks.message(ws, ctx);
}

export async function close(ws, ctx) {
  await Promise.all([cursors.hooks.close(ws, ctx), presence.hooks.close(ws, ctx)]);
}
```

Behind an `upgrade` hook, wrap `subscribe` as shown for [presence](presence.md#usage)
so that clients may join a room.

### Options

| Option | Default | Description |
|---|---|---|
| `throttle` | `16` | Minimum ms between broadcasts per user per topic. 60Hz default matches the world-state tick so an individual cursor stays smooth at the per-peer wire rate. |
| `maxDataBytes` | `8192` | Maximum cursor data JSON size in UTF-8 bytes. Invalid JSON values, data deeper than 64 levels, and oversized updates are silently dropped. Must be a positive integer. |
| `maxTopicLength` | `256` | Positive maximum topic length in UTF-16 code units. `update()` drops longer names and `attach()` throws a `TypeError`. For `maxConnections` and `maxTopics`, see [Redis cursor capacity](../factory-options.md#redis-cursor-capacity). |
| `topicThrottle` | `16` | World-state tick rate in ms. Each topic emits at most one bulk frame per window, carrying the latest position of up to `maxMovers` movers. Raise to 33 (30Hz) for high-density rooms; 0 disables the tick. |
| `maxMovers` | `64` | Maximum movers, local and peer combined, delivered per topic per tick on this instance. Movers over the cap go out on later ticks in arrival order, at their latest position. `null` uses the default; `Infinity` removes the cap. No effect with `topicThrottle: 0`. |
| `minMove` | `0` (off) | Drop a move at ingest when the cursor has not moved at least this far (Chebyshev distance) from the position the subscriber last saw, so sub-pixel wobble is never fanned out or relayed across instances. When movement stops, the final resting position goes out once, so a still cursor is never stranded at a stale point: `throttle` ms after a real move, and after a longer trembling when it has been quiet for 100 ms, or twice `throttle` if that is more. Measured against the last broadcast position, so a slow drift still delivers every `minMove` units. |
| `position` | reads `data.x` / `data.y` | Extract the `{ x, y }` coordinate from cursor `data` for `minMove` and `viewport`. A frame with no extractable finite coordinate is always delivered. |
| `viewport` | off | `true`, or `{ enabled, padding, cell }`. Per-subscriber viewport culling: a subscriber that reports a viewport rect receives only the cursors inside it (plus `padding` overscan, default `256`, widened when zoomed out); `cell` (default `256`) sizes the spatial index. Off by default, and a viewport-enabled topic stays on the shared fan-out until a subscriber actually reports a rect (so enabling it globally is free on rooms with no reporters). Each instance culls its own subscribers over the combined local + peer cursor set, so a cursor that originated on another instance is culled exactly like a local one; no viewport rect ever crosses Redis. |
| `backpressure` | off | `true`, or `{ enabled, maxBufferedBytes }`. Skip a subscriber whose socket write buffer exceeds `maxBufferedBytes` (default `1048576` = 1 MiB) for the current tick; cursors are latest-value so a skipped subscriber catches up on the next tick. Bounds a slow or stalled consumer's send queue. Off by default. |
| `binary` | `true` | Send cursor frames as compact binary `0x03` frames to clients that negotiated `cursor.protocol:2`, and JSON to everyone else. Data that is not a numeric `{ x, y }` position falls back to JSON per frame. `false` forces JSON for every client, for example to keep the browser's WebSocket inspector readable. Same codec as the in-memory cursor plugin. |
| `dictionary` | `true` | Send `cursor.protocol:3` clients the short-id form: each cursor key is announced once, then referenced by a 1-2 byte per-connection id. Each capable subscriber's frame is encoded separately; on a single worker with hundreds of subscribers per topic, `false` keeps the one shared full-string encode. Ignored when `binary` is `false`. |
| `select` | the `id` field only | Extract user data to broadcast and persist alongside position. The default copies only an own `id` that is a string or finite number. An explicit `select` is used as-is, so make it an allowlist. |
| `snapshotIntervalMs` | `100` | How often positions are written to the Redis hash that new viewers read. An instance that missed a user's first move shows that user after at most about one interval of the mover's instance. `0` writes on every flush. |
| `ttlSeconds` | `30` | Per-entry TTL in seconds (auto-refreshed on each broadcast). Stale entries from crashed instances are filtered out individually, even if other instances are still active on the same topic. |
| `snapshotRateLimit` | `{ cooldownMs: 250, burst: 240, refillPerSec: 40 }` | Pace the snapshot requests of the client store per socket. `false` turns it off. See [Snapshot requests](#snapshot-requests). |
| `maxEnvelopeBytes` | `1048576` (1 MB) | Reject inbound cursor envelopes larger than this before `JSON.parse` runs. The inner topic is always validated against the `__` denylist (the module constructs its own `__cursor:` wrapper prefix), so no `allowSystemTopics` knob is needed here. Must be a positive integer; an invalid value throws at construction. |

### API

| Method | Description |
|---|---|
| `attach(ws, topic, platform)` | Opt the connection into receiving cursor updates for `topic` (subscribes to `__cursor:{topic}` server-side and sends a snapshot). A client that asks for a snapshot itself is subscribed the same way if it [may watch the room](#viewers-who-do-not-join). |
| `detach(ws, topic, platform)` | Stop delivery to the connection and moves from it for `topic`, until its client asks for the room again, and take its cursor off that room. To [take access away](#viewers-who-do-not-join), call `platform.unsubscribe(ws, topic)` for the room, which does the same. Not needed on disconnect. |
| `update(ws, topic, data, platform)` | Broadcast cursor position (throttled per user per topic). Throws `TypeError`, before retaining state, for a topic containing double quotes, backslashes or control characters; `snapshot()` ignores such a topic before authorization or reads. |
| `viewport(ws, topic, rect)` | Record a subscriber's viewport rect `{ x, y, w, h, zoom }` so viewport culling delivers only the cursors inside it. Auto-handled when you route a `{ type: 'cursor-viewport', topic, rect }` frame through `cursor.hooks.message`, or call it directly. |
| `viewportFor(ws, topic)` | The subscriber's last reported viewport rect for a topic, or `null`. |
| `remove(ws, platform, topic?)` | Take the connection's cursor off one topic, or off all topics if omitted, which is meant for the `close` hook. With a topic the connection stays in the room, and its next move shows the cursor again. |
| `snapshot(ws, topic, platform)` | Subscribe a viewer that [may watch the room](#viewers-who-do-not-join) and send it the current state. Sends nothing when the room refuses it. |
| `list(topic)` | Get current positions across all instances |
| `clear()` | Reset all local and Redis state |
| `destroy()` | Stop the Redis subscriber and clear timers |

### Arrivals and recovery

A join reaches other viewers at once unless many visitors arrive together.
After the first four of a tick, up to 64 more (`maxMovers` if that is higher)
go out with the next position tick, in frames that hold at most 16 KiB of
member data (or a single larger member), and nobody's
position is sent before their join. With a slow `topicThrottle` a large group
therefore takes several ticks: 300 arrivals at 1000 ms need about four
seconds. Arrivals from other instances are grouped the same way. A client without batch support gets the group as single frames.
With `topicThrottle: 0`, or a member too large for a renewal frame, every
join is sent on its own.

When the relay reconnects, a local viewer gets the room as one catalog and
one position frame, whatever its size.

An instance goes on following a room for about 90 seconds after its last
local user has left. Someone who reloads the page then sees the others at
once with their last position, also those who have not moved for longer than
`ttlSeconds` and have no row in Redis any more. After that, beyond 4096 such
rooms, or when its relay connection drops, the instance forgets the room. For
a member who sits still, a visitor may then wait up to 30 seconds, and the
cursor comes with the next move. The same holds for an instance that did not
follow the room before.

A position from before a dropped relay connection may have changed since. The
position in Redis replaces it, and without one it is shown for `ttlSeconds`.

### Snapshot requests

The client store asks for a snapshot with a `cursor-snapshot` frame on every
open. Each socket may send 240 of them at once and earns 40 more per second,
so a reconnect to 100 rooms loads them all right away. The same topic is
served at most every 250 ms: if a store remounts sooner, its requests share
one pending refresh with the latest state. A socket can have twice the burst
in distinct topics waiting, at least 512 and at most 4096; further ones are
dropped. Leaving the room gives up its waiting request and a read that is
under way.

A request that arrives while `platform.subscribe(ws, topic)` still waits for a
subscribe hook gets the outcome of that call. This needs an adapter that
exports `afterServerGrant` from its `subscriptions` entry. With an older one
the request is refused, and a page that only watches the room stays empty.

Set `snapshotRateLimit: { cooldownMs, burst, refillPerSec }` to change any
of the three. A zero cooldown leaves the socket budget in place. Direct
calls to `snapshot()` are never delayed.

### Reducing cursor volume

For high-density boards, three opt-in reducers cut the per-peer wire volume without touching the zero-config path:

- **`minMove`** drops sub-threshold jitter at ingest (see Options).
- **`viewport`** culls each subscriber's frame to the cursors inside its reported rect. The client reports its rect with a `{ type: 'cursor-viewport', topic, rect }` frame (routed through `cursor.hooks.message`) or you call `cursors.viewport(ws, topic, rect)`; a subscriber that never reports a rect is never culled. On a cluster each instance culls its own subscribers over the combined local + peer cursor set, so a cursor from another instance is culled identically to a local one.
- **`backpressure`** skips a subscriber whose write buffer is over the cap for a tick, bounding a slow consumer's queue.

All three are off by default and combine; with none enabled the broadcast path is byte-identical to the shared world-state tick.

### Stats

`cursors.stats()` returns a scheduler-health snapshot for operators:

| Field | Meaning |
|---|---|
| `flushes` | Total world-state ticks emitted. |
| `driftMeanMs` / `driftMaxMs` | Mean / max scheduling drift of the tick, in ms. |
| `dirtyTopicsCurrent` | Topics with pending moves awaiting the next tick. |
| `activeTopicsTotal` | Topics with at least one tracked cursor. |
| `jitterDropped` | Moves dropped by the `minMove` filter. |
| `viewportsReported` | Subscribers currently reporting a viewport rect. |
| `perSubscriberFlushes` | Ticks delivered via the per-subscriber walk (viewport or backpressure engaged). |
| `bpSkips` | Per-subscriber sends skipped because the socket buffer was over `maxBufferedBytes`. |
| `culledEntriesDropped` | Cursor entries withheld from a subscriber by viewport culling. |

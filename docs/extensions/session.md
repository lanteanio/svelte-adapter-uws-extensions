# Distributed session

[All capabilities](../../README.md#what-is-in-the-box) | [Public imports](../public-entries.md)

The adapter's in-memory session plugin stores data in a process-local map.
Redis lets a session created on one instance follow the user to another.
Store JSON-serializable data and await `get`, `set`, `touch`, `delete` and
`clear`. Any of them can fail on backend access. There is no distributed
`size()` method.

Tokens must be nonempty strings of at most 4096 UTF-16 code units.
The prefixes `byuser:` and `identity:` are reserved. See
[token rules and migration](../session-tokens.md).

Pairs with [Connection registry](registry.md): when both are wired, the session provides the durable per-user state (survives disconnect, persists across reconnect, available before a WS even opens), while the registry provides the live "where is this user right now" pointer (only meaningful while the WS is connected). They answer different questions and compose without overlap.

> **Authorization:** the session store maps tokens to data. Producing the token-to-user binding (your auth layer) and validating the token before lookup (your `upgrade()` hook or middleware) are NOT the plugin's job. If your handler calls `session.get(payload.token)` with a wire-supplied token without first confirming the caller owns it, an attacker can lift any active token they happen to know and impersonate its owner. See [Authorize every extension call](../operations/authorization.md).

### Setup

```js
import { redis } from './redis.js';
import { createDistributedSession } from 'svelte-adapter-uws-extensions/redis/session';

export const sessions = createDistributedSession(redis, {
  ttl: 30 * 60 * 1000   // 30 minutes
});
```

### Use

<!-- doc-code: fragment reason="HTTP or WebSocket handler excerpts: sessions and token come from setup; return exits the request handler." -->
```js
// On login (HTTP handler):
await sessions.set(token, { userId: 42, role: 'admin' });

// On WS upgrade or HTTP request:
const data = await sessions.get(token);
if (!data) return error(401, 'session expired');

// Refresh without reading data:
await sessions.touch(token);

// Logout:
await sessions.delete(token);
```

### Storage shape

Each session is one Redis string at `{prefix}sess:{token}` containing the JSON-encoded data, with a TTL of `ttl`. A plain store writes the whole record atomically with `SET key json PX ttl`, touches it with `PEXPIRE` and deletes it with `UNLINK`. To change a field, replace the record with `set(token, { ...await get(token), changed: 'value' })`.

### Sliding TTL

Every `set` resets the TTL to `ttl`. By default `get`, `touch` and the session load of `withHooks` extend it too (the adapter's bundled `Session` plugin does the same). Disable read-time refresh via `refreshOnGet: false` for read-only flows where reads should not act as liveness signals. A failed refresh never fails the read.

What a read costs:

| Store | Round trips of a hit |
|---|---|
| Neither `forgetUserId` nor `forgetIdentity` | One, for one command: `GETEX` reads and extends. |
| `forgetUserId` or `forgetIdentity` | Three: `GET`, the owner's index entry, then `PEXPIRE`, so that the index never expires before the session. |
| `refreshOnGet: false` | One: `GET` alone. |

Three cases of the first row send a `GET`, wait, and then send a `PEXPIRE`. The load of `withHooks` does with `maxAgeMs`, because an over-age session must not be extended. Any read does when the store has to renew the [marker of its activity](../tenant-erasure-identity.md) in Redis, because a miss must not renew it. With `keyPrefix: ''` every read does, because a token could then name a key that is not a session. When the read extends at once, a stored value that reads as a miss (invalid JSON, or not a session for `withHooks`) has its TTL extended as well.

Redis refuses `GETEX` where it would still answer a `GET`: on a replica, when it cannot save to its disk, or for a role without the command. The read then uses `GET` and `PEXPIRE`, which go out together, and the store stays with them for a minute.

`touch(token)` and `delete(token)` return `true` if the entry was present and the operation succeeded, `false` if the entry was missing or already expired. `get(token)` returns `null` for missing, expired, or corrupt (non-JSON) entries; the corrupt-entry path is treated as a miss so the next `set` cleanly overwrites. Raw `get`, `set`, `touch` and `delete` reject a token that is not a non-empty string, is longer than 4096 UTF-16 code units (`String.length`, not UTF-8 bytes) or starts with the reserved `byuser:` or `identity:` prefix, before any Redis command. `withHooks` treats an oversized token from `identify` as anonymous without touching Redis, under either `onLoadError` policy.

`purgeUser` checks each token in the user's index before building record keys. It reads the index first (and, with `forgetIdentity`, advances the erasure fence). An invalid token rejects with `code: 'ERASURE_INDEX_INCOMPLETE'`, `erasureIndexIncomplete: true` and the validation error as `cause`, and the token stays in the index for repair and a retry. One in the user's own index stops the purge before any record is removed (`removed: 0`); one in the legacy `forgetUserId` index, checked after the identity's records are erased, reports their count as `removed`.

### Options

| Option | Default | Description |
|---|---|---|
| `keyPrefix` | `'sess:'` | Prefix prepended (after the client `keyPrefix`) to every session key. |
| `ttl` | `86_400_000` (24h) | Sliding TTL window in milliseconds, the adapter's `createSession` option: any positive number, a fraction rounded up to a whole millisecond. `ttlMs` is the same option under this store's earlier name, in whole milliseconds; setting both throws unless they give the same lifetime. |
| `refreshOnGet` | `true` | Whether `get(token)` and `withHooks` refresh the TTL when reading. |
| `identify` | - | `(ctx) => token` for the lifecycle layer below: extract the token from the WS upgrade context (a cookie). Absent or falsy => anonymous connection. |
| `maxAgeMs` | - | Absolute session lifetime (ms), independent of the sliding `ttl`. A session older than this loads as anonymous (forces re-auth regardless of activity). Off by default. |
| `onLoadError` | `'reject'` | What `withHooks` does when the store is unreachable at connect (or `identify` throws): `'reject'` fails closed (refuse the upgrade), `'anonymous'` fails open. An unknown/expired token is never an error - always a clean anonymous connection. |
| `breaker` | - | Sessions keep reaching Redis so another store's failure cannot prevent a valid session from loading or being revoked. A refused admission suppresses the verdict. A [custom observer](breaker.md#custom-redis-observers) without `guard()` still receives results. |
| `metrics` | - | Optional Prometheus metrics registry. |

### Lifecycle wiring (`create` / `withHooks` / `of`)

The methods above are the low-level token API. For the common case - load the session on connect, read/write it per message, persist on disconnect - wire it into the adapter `hooks.ws` and skip the boilerplate:

<!-- doc-code: ambient names="cookies,createDistributedSession,redis" -->
```js
// session store
export const sessions = createDistributedSession(redis, {
  identify: (ctx) => ctx.cookies.sid,   // where the token lives
  maxAgeMs: 12 * 60 * 60 * 1000,        // optional absolute cap (security)
  // onLoadError defaults to 'reject' (fail closed if Redis is down at connect)
});

// at login - mint a token server-side and set it as a hardened cookie
const token = await sessions.create({ userId: 42, role: 'admin' });
cookies.set('sid', token, { httpOnly: true, secure: true, sameSite: 'lax', path: '/' });

// src/hooks.ws.js - one line, composes with your own auth hooks
export const { upgrade, close } = sessions.withHooks({
  upgrade(ctx) { /* your auth: return false to reject */ return {}; },  // optional
  close(ws, ctx) { /* your cleanup */ },                      // optional
});

// any message handler
const s = sessions.of(ws);   // live, mutable, in-memory; null when anonymous
if (s) s.lastSeen = Date.now();   // persisted once, on disconnect
```

- **One Redis read per connection, changes saved on close.** The session loads at upgrade onto `ws.userData` and `of(ws)` is a pure memory read - no per-message round-trip. `close` saves what this connection changed. A connection that changed nothing writes no data and only extends the TTL. To know what changed, an open connection also keeps the text it loaded, which takes about as much memory as the stored session (twice as much if it contains characters outside Latin-1).
- **Several connections of one session.** Each tab has its own copy. Other connections see a change only when they connect after the tab that made it has closed. `close` merges top-level keys: two tabs that set different keys both keep their change, and when both change the same key, the later close wins. A change inside a nested object counts as a change of its whole top-level key. Data other than a plain object is replaced as a whole. Connections that close on one instance at the same time share their writes. Between instances, merging needs Lua scripts in Redis: where `EVALSHA` and `EVAL` are not allowed, two tabs that close on different instances at the same moment can still overwrite each other.
- **Last write and revocation.** Close attempts the final update and index maintenance without a breaker verdict. Revocations (`delete`, `purgeUser` and `clear`) run even when the circuit is open. A Redis outage can still prevent the update or revocation. At a graceful shutdown, `redis.quit()` [waits for these updates](../operations/shutdown.md).
- **Composition.** `withHooks` runs your `upgrade` first; a `false` rejection short-circuits with no session load. Your `upgrade` answers as it does without the store: an object accepts, and `null`, `undefined`, `0`, `NaN` and `''` refuse like `false`, because they are what a lookup that found nobody answers. The [log](../errors.md#extensions-err-session-upgrade-answer) names such an answer at most once a minute. Return `{}` to accept without data of your own. Your `close` runs after the session is persisted. Return the `upgradeResponse()` wrapper directly from your hook to preserve the session and handshake headers. Copied wrappers are treated as ordinary connection data.
- **Client subscriptions.** `withHooks` always returns an `upgrade` hook, also when you pass none. The adapter then refuses every topic a client asks for until your app [allows it](../operations/authorization.md#client-subscriptions-behind-an-upgrade-hook).
- **Security - load-only, no fixation.** `withHooks` only ever *loads* a session; an unknown client-presented token is a clean anonymous connection, never an auto-created one. Sessions are minted exclusively server-side by `create()`, which generates a 256-bit CSPRNG token. Never trusting a client token is what closes the [session-fixation](https://community.owasp.org/attacks/Session_fixation) hole. Set the minted token as an `httpOnly` + `secure` + `sameSite` cookie (refresh it via the adapter's `authenticate` hook, which rides a normal HTTP response - a `Set-Cookie` on the 101 upgrade is dropped by some strict proxies).
- **`maxAgeMs`** adds an absolute timeout on top of the sliding TTL: a session older than the cap loads as anonymous and the stale key is reaped, forcing periodic re-authentication.
- **Fail-closed by default.** If Redis is unreachable at connect, `onLoadError: 'reject'` (default) refuses the upgrade rather than admitting an unauthenticated connection; switch to `'anonymous'` to prioritize availability over the auth signal.
- **Revocation.** `delete(token)` revokes server-side - the next connection loads anonymous. A connection already open holds its session in memory, so for immediate revocation also close that socket; its close updates only a record that still exists, so it never recreates a deleted or erased session.
- **Layering note.** The lifecycle layer stores a wrapped record (data + creation time) so `maxAgeMs` works; `create` / `withHooks` / `of` use it consistently. `delete` / `touch` / `clear` are shape-agnostic and serve both layers, but do not mix raw `set` / `get` with `create()` on the same token.

### Pairing with the bundled Session plugin

The stores share `get` / `set` / `delete` / `touch` / `clear` names and sliding-TTL semantics. In memory, `clear()` empties one process's map. On Redis it deletes the sessions of **every instance** using the same key prefix.

Redis-backed storage methods return promises and require `await`. The bundled plugin is synchronous and additionally exposes `size()`, which the distributed store omits. The distributed store also provides `purgeUser`, `create`, `withHooks`, and `of` for erasure and connection lifecycle integration. Both stores measure `ttl` in milliseconds. It is required in memory and defaults to 24 hours here. Redis also accepts its earlier name, `ttlMs`. Only the in-memory plugin applies `maxEntries` to bound its process-local map. The Redis store warns once if you set it.

### Pairing with the connection registry

Sessions and the [Connection registry](registry.md) answer different questions:

- **Session:** "What does the system know about this user across HTTP and WS?" Survives disconnect; persists across reconnect; available even when the user has no live WS.
- **Registry:** "Which instance currently owns this user's WS, and what attributes did the connection register with?" Lives only while the WS is connected; cleared on close (compare-and-delete).

Read the cookie from the upgrade context, where `cookies` is a plain record.
Let the session store load the user. The registry needs only the user ID.
It skips anonymous connections. If the endpoint requires a signed-in user,
close an anonymous connection before subscribing it to any topics.

```js
// src/lib/server/connections.js
import { createDistributedSession } from 'svelte-adapter-uws-extensions/redis/session';
import { createConnectionRegistry } from 'svelte-adapter-uws-extensions/redis/registry';
import { redis } from './redis.js';

export const sessions = createDistributedSession(redis, {
  identify: ({ cookies }) => cookies.session_id
});
export const registry = createConnectionRegistry(redis, {
  identify: ws => sessions.of(ws)?.userId
});
```

```js
// src/hooks.ws.js
import { sessions, registry } from '#lib/server/connections.js';

export const { upgrade, close } = sessions.withHooks({
  close: registry.hooks.close
});
export const open = registry.hooks.open;
```

### Metrics

| Metric | Description |
|---|---|
| `session_get_total{result="hit|miss"}` | Counter of get calls. Hit rate signals cache freshness; a miss spike under steady traffic suggests TTL is too short. |
| `session_set_total` | Counter of set calls. |
| `session_delete_total{result="present|absent"}` | Counter of delete calls. `present` = the entry existed; `absent` = the token was already gone (idempotent logout). |
| `session_touch_total{result="present|absent"}` | Counter of touch calls. `absent` = the entry was missing or already expired. |
| `session_create_total` | Counter of sessions minted via `create()`. |
| `session_lifecycle_total{result="loaded|anonymous|rejected"}` | Counter of `withHooks` connection loads: `loaded` = a session was attached; `anonymous` = no/unknown token (load-only, nothing created); `rejected` = the upgrade was refused (`onLoadError: 'reject'` with the store unreachable, or `identify` threw). |

### `clear()` and operational notes

`clear()` removes stored sessions for every instance under the configured `keyPrefix` via SCAN + UNLINK. The cost scales with the total session count. Reserve it for isolated tests and operator-initiated wipes. Other keys outside the prefix are untouched.

Open sockets keep their loaded session data in `session.of(ws)`. To revoke access, separately revoke or close those connections on every instance. For [graceful shutdown](../operations/shutdown.md), stop the extensions and call `redis.quit()`.

There is intentionally no `size()` method: a cluster-wide count of session keys requires SCAN every time, and exposing it as a synchronous-looking accessor would be misleading. Apps that want session counts should track a separate Redis SET on `set` / `delete` and `SCARD` it.

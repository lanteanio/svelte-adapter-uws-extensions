# Upgrade admission

[All capabilities](../../README.md#what-is-in-the-box) | [Public imports](../public-entries.md)

Two composable defenses for the WebSocket upgrade path, wired inside your `upgrade` hook. Both take a posture **string** you pass in, so they gate harder when the server is under pressure and stay relaxed when it is quiet. They are independent of any backend state machine - you forward whatever live posture your app has (commonly `'normal'` / `'elevated'` / `'siege'`).

The adapter already ships an in-process per-IP limiter and a concurrent-upgrade gate (the zero-config defaults, which stay). These modules add cluster-wide per-IP accounting and a page-load proof-of-work credential on top.

If your app had no `upgrade` hook before, adding one also means that your app has to [allow the topics clients subscribe to](../operations/authorization.md#client-subscriptions-behind-an-upgrade-hook).

<a id="per-ip-token-bucket"></a>

## Per-IP upgrade limits

`createUpgradeBucket` (`svelte-adapter-uws-extensions/redis/upgrade-bucket`) shares one upgrade budget per IP across all workers. It and `createLocalUpgradeBucket` count a visitor with IPv6 by the /64 network (a 6to4 address by its /48), as the adapter's built-in limit does. It uses the [rate limiter](ratelimit.md)'s atomic fixed-window script with a one-minute window. The [circuit breaker](breaker.md) **fails open** during a Redis outage so clients can still connect.

```js
// src/lib/server/upgrade-bucket.js
import { redis } from './redis.js';
import { createUpgradeBucket } from 'svelte-adapter-uws-extensions/redis/upgrade-bucket';

export const bucket = createUpgradeBucket(redis, {
  // Budget when posture is 'normal'. NAT/CGNAT deployments raise this or skip
  // the gate, since NAT-shared IPs share a bucket.
  perMinute: 60,
  // Posture overrides. An omitted state inherits the next-looser state's budget.
  elevated: { perMinute: 20 },
  siege:    { perMinute: 5 }
});
```

```js
// src/hooks.ws.js
import { bucket } from '#lib/server/upgrade-bucket.js';

let platform;

export function init(ctx) {
  platform = ctx.platform;
}

export async function upgrade({ remoteAddress }) {
  // One Redis roundtrip. Returns false to reject; the adapter maps false to a
  // clean rejection, so this composes with your auth.
  if (!(await bucket.admit(remoteAddress, platform?.protection))) return false;
  // ... normal auth / session work ...
  return {}; // an object accepts; returning nothing refuses
}
```

The `upgrade` hook gets no `platform`, so keep the one `init` receives. `platform.protection` stays `'normal'` unless the adapter sets `websocket.protection` to `'auto'` or a pinned level. In its own `'siege'` posture the adapter refuses every new upgrade before this hook runs, so the `siege` budget applies only to a posture string your app supplies itself.

For deployments without Redis, `createLocalUpgradeBucket` is a pure in-process bucket with the same posture-keyed budgets, a hard map-size cap (default `100000` IPs) and LRU eviction among IPs with tokens left, so the bucket map itself cannot become a memory-exhaustion vector under a spoofed-IP flood. When only spent or banned entries remain, new IPs are refused until an expired slot is found.

```js
import { createLocalUpgradeBucket } from 'svelte-adapter-uws-extensions/redis/upgrade-bucket';

export const bucket = createLocalUpgradeBucket({ perMinute: 60, maxEntries: 100000 });
```

### Options (`createUpgradeBucket` / `createLocalUpgradeBucket`)

| Option | Default | Description |
|---|---|---|
| `perMinute` | *required* | Upgrades permitted per IP per minute in the `normal` posture. Positive integer. |
| `blockDuration` | `0` | Auto-ban duration in ms once a budget is spent. 0 = no ban. |
| `elevated` | inherits `normal` | `{ perMinute, blockDuration? }` for the `elevated` posture. |
| `siege` | inherits `elevated` | `{ perMinute, blockDuration? }` for the `siege` posture. |
| `breaker` | - | Fail-open circuit breaker wrapping the Redis call (`createUpgradeBucket` only). |
| `maxEntries` | `100000` | Local IP map cap. The least recently used eligible entry can be evicted. If all slots are spent or banned, new IPs are refused until a slot expires. |
| `metrics` | - | Prometheus metrics registry. |

### API

| Method | Description |
|---|---|
| `admit(ip, posture?)` | `true` to admit, `false` to reject. The Redis variant fails open (admits) when the backend is unavailable. |
| `reset(ip)` | Clear the bucket for one IP. |
| `clear()` | Reset all per-IP state. |

An unknown posture string degrades to the `normal` budget, so forwarding an unexpected posture never throws on the upgrade hot path.

## Capability cookie

`capabilityCookie` (`svelte-adapter-uws-extensions/capability-cookie`) issues a
short-lived signed cookie on a page response. The upgrade hook can require it
before a backend lookup. Anyone who can fetch the page can obtain a cookie.
Keep application authentication in the upgrade hook. Each issue or refresh
signs a fresh random nonce with HMAC and carries no application session ID.

The default `__Host-svti-capability` cookie is secure, has path `/` and omits the
Domain attribute. In browsers that enforce the prefix, a sibling domain cannot
plant a matching cookie that remains after the host cookie expires. With
`secure: false` or a narrower path, the default is `svti-capability`. Names
without `__Host-` lack this protection.

Only the configured name is read or written. To keep next.66 cookies working
during rollout, set `cookieName: 'sauws_cap'` in the shared configuration for
both hooks. See the [migration steps](../../MIGRATION.md#capability-cookie-name-and-browser-requirements)
before switching to the new defaults.

Generate the secret once and keep it out of the repo. Both current and previous secrets require at least 16 characters with at least 8 distinct characters. These startup checks detect common placeholders; they cannot measure entropy. Generate a random key because an observer holds both the cookie's message and its signature and can guess a weak key offline:

```sh
node -e "console.log(require('crypto').randomBytes(32).toString('hex'))"
```

<!-- doc-code: no-run reason="app-context: CAP_SECRET is supplied by the application" -->
```js
// src/lib/server/cap.js - shared by both hook files.
import { capabilityCookie } from 'svelte-adapter-uws-extensions/capability-cookie';

export const cap = capabilityCookie({ secret: process.env.CAP_SECRET, ttlSeconds: 300 });
```

```js
// src/hooks.server.js - set the cookie on pages and client-side navigations.
import { cap } from '#lib/server/cap.js';

export const handle = async ({ event, resolve }) => {
  const response = await resolve(event);
  const type = response.headers.get('content-type') ?? '';
  if (type.startsWith('text/html') || (event.isDataRequest && type)) {
    cap.issue(event, response); // adds the Set-Cookie
  }
  return response;
};
```

The data requests of client-side navigation keep the cookie of an open tab
fresh. [Pages that stay open](#pages-that-stay-open) without a navigation need
one more hook. Leave other responses alone: `cap.issue()` appends a header, which throws
on the immutable headers of `Response.redirect()` or of a `fetch()` response. An
endpoint that proxies HTML has to copy it first:
`new Response(upstream.body, upstream)`.

```js
// src/hooks.ws.js - verify before any backend work.
import { cap } from '#lib/server/cap.js';

let platform;

export function init(ctx) {
  platform = ctx.platform;
}

export function upgrade({ headers }) {
  // Optional in 'normal' (verify if present, never reject on absence) so a
  // fresh first-time visitor is never locked out; required under pressure.
  const required = (platform?.protection ?? 'normal') !== 'normal';
  if (!cap.verify(headers.cookie, { required })) {
    return false;
  }
  // ... normal auth ...
  return {}; // an object accepts; returning nothing refuses
}
```

`required` keys off the live posture you pass: optional in `normal` so the zero-config first-visit case never breaks, required only when the server is actually under pressure. With the adapter's own posture that is `elevated`; the [notes on the bucket](#per-ip-token-bucket) say when it moves.

### Pages that stay open

A chat, a game or a dashboard can stay open for hours without a navigation. Its cookie runs out after `ttlSeconds`. If the connection then drops while the server is under pressure, the page cannot come back: every reconnect gets a `401`, although somebody who opens the page now gets in.

For such pages, issue a cookie before every connect as well. Add this hook to the same file:

<!-- doc-code: ambient names="cap" -->
```js
// src/hooks.ws.js
export function authenticate(event) {
  const response = new Response(null, { status: 204 });
  cap.issue(event, response);
  return response;
}
```

Then turn it on in the page:

```js
import { connect } from 'svelte-adapter-uws/client';

connect({ auth: true });
```

With svelte-realtime, call `configure({ auth: true })` instead. If you already have an `authenticate` hook, let it return this response where it accepts the user. Cookies set with `cookies.set()` are added to it.

This costs one small HTTP request before every connect, also without pressure. These requests have their own limit per address, 30 in 10 seconds by default (`websocket.authPathRateLimit`). The limit for upgrades is 10. The cookie proves no less than before: whoever can send this request can also load a page.

### Secret rotation

A cookie that does not verify is refused even without pressure. So every server has to know the new secret before the first one signs with it. Read both secrets from the environment:

<!-- doc-code: ambient names="capabilityCookie" -->
```js
export const cap = capabilityCookie({
  secret: process.env.CAP_SECRET,              // signs and verifies
  previousSecret: process.env.CAP_SECRET_PREV, // only verifies
  ttlSeconds: 300
});
```

Then rotate in three steps. Each step has to be on **every** server before the next one starts:

| Step | `CAP_SECRET` | `CAP_SECRET_PREV` | |
|---|---|---|---|
| 1 | old | new | Every server learns the new secret. |
| 2 | new | old | Servers sign with the new secret. The cookies that are out still work. |
| 3 | new | remove the variable | The old secret is gone. An empty variable stops the server from starting. Wait `ttlSeconds` plus `maxClockSkewMs` after step 2 (330 seconds by default), so that no cookie signed with it is left. |

If you start with step 2, visitors who got their cookie from an updated server are refused by the others until the deploy is through.

`cap.refresh(event, response)` does the same as `issue()`: a fresh nonce under the current secret. A cookie that is already out stays valid until it expires.

### Options

| Option | Default | Description |
|---|---|---|
| `secret` | *required* | HMAC secret. At least 16 characters with at least 8 distinct ones - length is not entropy, and a padded placeholder is the shape a weak secret takes. Generate one with `node -e "console.log(require('crypto').randomBytes(32).toString('hex'))"`. |
| `ttlSeconds` | `300` | Cookie lifetime in seconds, at least 1. Server-side expiry retains fractions. The cookie's `Max-Age` rounds down. An expired cookie is invalid even under the current secret. |
| `maxClockSkewMs` | `30000` | Maximum future `issuedAt` clock skew tolerated during verification, in milliseconds. Non-negative finite number; `0` rejects any future-dated cookie. |
| `previousSecret` | - | A second secret that is only accepted, never used to sign: the next one in step 1 of a [rotation](#secret-rotation), the old one in step 2. The same strength checks as `secret` apply. When replacing a weak old key, omit it: existing capability cookies are reissued on the next page response; application sessions are independent. |
| `cookieName` | `'__Host-svti-capability'` when secure at `/`, otherwise `'svti-capability'` | Use an RFC 6265 token. Both `__Secure-` and `__Host-` require `secure: true`. The latter also requires `path: '/'`. |
| `secure` | `true` | Set the `Secure` attribute. |
| `sameSite` | `'Lax'` | SameSite policy (`'Strict'` / `'Lax'` / `'None'`). Matched case-insensitively and normalized. `'None'` requires `secure: true`. |
| `path` | `'/'` | Cookie path. Must start with `/` and contain only printable ASCII other than whitespace, `;`, `,` and `"`. Percent-encode anything outside that set: a header value is bytes, and a raw NUL or non-ASCII path makes the header layer throw on every issued cookie. |
| `metrics` | - | Prometheus registry. Registers `capability_cookie_misses_total{reason}`: `missing` counts an absent cookie only when `required` (a first visit in normal posture is not a miss), `invalid` counts every presented cookie that fails to verify, required or not. Expired cookies land under `invalid`, sharing the same admission failure signal as unauthentic cookies; `refresh()` on page responses keeps live users out of that bucket. |

### API

| Method | Description |
|---|---|
| `issue(event, response)` | Set the capability cookie on a fresh page response. |
| `refresh(event, response)` | Issue a new nonce under the current secret, independent of the presented cookie. |
| `verify(cookieHeader, { required })` | Validate a presented `Cookie` header. Accepts both secrets. Returns `true` to admit. |

Verification checks up to eight well-formed candidates against every configured
key using constant-time signature comparison until one succeeds. Malformed or
oversized values do not consume those slots. A header containing only malformed
matches incurs one dummy check per key. A missing cookie passes unless required.
If matching cookies are present and none verifies, admission fails in either mode.

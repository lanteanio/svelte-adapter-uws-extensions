# Rate limiting

[All capabilities](../../README.md#what-is-in-the-box) | [Public imports](../public-entries.md)

Redis-backed counterpart to the core `createRateLimit` plugin, using an atomic Lua script. Await `consume` instead of reading the synchronous core result; the shared limiter also exposes `peek`. Rate limits are enforced across all server instances with exactly one Redis roundtrip per `consume()` call. `budget: 'tenant'` shares the allowance across a tenant's principals; the default is `'principal'`. Principal buckets live under `v2:` keys holding the limiter's `points/interval/blockDuration` and a JSON `[tenantId or null, key]` tuple, so two tenants, or a tenant and the unscoped space, never share a bucket even when a key contains NUL; upgrading resets all allowances and bans ([migration guide](../../MIGRATION.md#rate-limiters-keep-their-buckets-under-their-own-limits)). See [tenant namespaces, weighted costs and configured caps](../tenancy.md).

> **Authorization:** rate limiting is anti-abuse, not authorization. Identity-based access checks still live in your handler. The two layers compose: gate auth first, then meter. See [Authorize every extension call](../operations/authorization.md).

### Setup

```js
// src/lib/server/ratelimit.js
import { redis } from './redis.js';
import { createRateLimit } from 'svelte-adapter-uws-extensions/redis/ratelimit';

export const limiter = createRateLimit(redis, {
  points: 10,
  interval: 1000,
  blockDuration: 30000,
  localFloorOnStorageFailure: true
});
```

`localFloorOnStorageFailure` keeps the limiter answering while Redis is away.
Each process then counts on its own, so a client connected to several processes
can use up to `points` on each of them. Where that is too much, for example
when you limit password attempts, leave the option out. `consume()` then rejects
while Redis is away: catch the error and drop the message. An error that leaves
the `message` hook closes the connection of the sender with 1011.

### Usage

```js
// src/hooks.ws.js
import { limiter } from '#lib/server/ratelimit.js';

export async function message(ws, { data, platform }) {
  const { allowed } = await limiter.consume(ws);
  if (!allowed) return; // drop the message
  // ... handle message
}
```

### Share a bucket with HTTP

Use `consumeKey(key, cost?, tenant?)` when you already know the principal.
With the default IP key, use the same trusted address on both transports.
Pass the same tenant ID as the adapter attributes to the socket.

```js
import { limiter } from '#lib/server/ratelimit.js';

export async function POST({ getClientAddress, locals }) {
  const { allowed } = await limiter.consumeKey(getClientAddress(), 1, locals.tenantId);
  return new Response(null, { status: allowed ? 204 : 429 });
}
```

The explicit methods bypass `keyBy` and the socket tenant resolver.
A principal key must be a non-empty string. Omitting the tenant selects the unscoped bucket. With
`budget: 'tenant'`, pass the tenant as the third argument. The key is
ignored in this mode. Explicit keys cannot address a generated
`keyBy: 'connection'` bucket.

Both methods reject on storage or circuit breaker failure unless
`localFloorOnStorageFailure` is enabled. A peek only reads the current
allowance, so another request can spend it before a later consume.

### Options

| Option | Default | Description |
|---|---|---|
| `points` | *required* | Tokens available per interval |
| `interval` | *required* | Refill interval in ms |
| `blockDuration` | `0` | Auto-ban duration in ms (0 = no ban). For `maxBuckets`, `evictionSample` and `onEvict`, see [Redis rate limiter eviction options](../factory-options.md#redis-rate-limiter-eviction-options). |
| `keyBy` / `tenant` / `budget` | `'ip'` / adapter attribution / `'principal'` | Principal key, optional tenant resolver, and allowance scope (`'principal'` or `'tenant'`). Tenant mode requires an id and ignores `keyBy`; [scope and administration](../tenancy.md#one-allowance-per-tenant). A `keyBy: 'connection'` bucket belongs to the process that owns the socket: no other instance, worker or limiter shares its allowance or ban, and `reset` / `ban` / `unban` do not address it. |
| `refill` | `'window'` | Refill algorithm: `'window'` (fixed-window counter), `'sliding'` (sliding-window-counter), or `'gcra'` (leaky-bucket / GCRA). See [Refill modes](#refill-modes). |
| `localFloorOnStorageFailure` | `false` | Degraded mode for `consume()`: use an in-process rate limiter while Redis is unreachable (or the breaker is open) instead of rejecting the promise. `true` reuses `points`/`interval`; `{ points?, interval? }` sets a tighter per-instance budget. The floor mirrors the selected `refill` mode. |

> **Degraded verdicts.** Without the floor, a Redis outage rejects every `consume()` promise and the caller decides (usually fail-closed). With it, limits keep being enforced per instance with the same semantics (refill, `blockDuration` bans) - the worst case is N instances allowing N times the floor budget until the store recovers, which is why a tighter per-instance budget (`points / instanceCount`) is offered. Floor state never leaks back into Redis; admin ops (`reset` / `ban` / `unban` / `clear`) still reject while degraded. Floor-decided verdicts count in `ratelimit_storage_fallbacks_total` when a metrics registry is configured, and the first degraded verdict logs a one-shot warning.

> **`keyBy: 'ip'` behind a proxy.** In `'ip'` mode (the default) the bucket key is `userData.remoteAddress`, which the adapter resolves from `ADDRESS_HEADER` / `XFF_DEPTH`. If the server sits behind an address-rewriting proxy (a docker userland-proxy, an L4 load balancer, a non-XFF proxy) and `ADDRESS_HEADER` is unset, every client arrives as the same gateway address and the per-IP bucket collapses into one shared global bucket. Set `ADDRESS_HEADER` (and `XFF_DEPTH` for an X-Forwarded-For chain) so the real client IP is resolved, or pass an explicit `keyBy`. The limiter emits the one-shot `redis.ratelimit.proxy-collapse-risk` diagnostic on the first matching denial. It records only the private/loopback classification and configuration state; the IP value itself is omitted.

### API

All methods are asynchronous. Socket and explicit-key checks return the same `{ allowed, remaining, resetMs }` result.

| Method | Description |
|---|---|
| `consume(ws, cost?)` | Attempt to consume tokens. `cost` must be a positive integer. |
| `peek(ws, cost?)` | Read-only: the verdict a `consume(ws, cost)` **would** return - `{ allowed, remaining, resetMs }` - without spending, initializing the bucket, starting `blockDuration`, or moving the allowed/denied counters. |
| `consumeKey(key, cost?, tenant?)` | Spend a positive integer cost (default 1) from the [explicit bucket](#share-a-bucket-with-http). |
| `peekKey(key, cost?, tenant?)` | Return the verdict for the same cost without spending, creating a bucket or recording an allowed or denied request. |
| `reset(key, tenant?)` | Clear a principal bucket, or the tenant aggregate selected by `tenant`. For principal buckets, pass `null` to `reset`, `ban` or `unban` to address the shared no-key bucket. Pass `keyBy(ws) ?? null` when forwarding a custom key. |
| `ban(key, duration?, tenant?)` | Manually ban a principal bucket or tenant aggregate. Supply a positive finite duration in milliseconds or pass `undefined` for the default. Redis checks the deadline on its own clock. A call that needs this check rejects with a storage or breaker error if Redis cannot answer. A ban leaves the allowance alone: afterwards a key has what it would have had without the ban, and a key the limiter has not seen starts with a full allowance. |
| `unban(key, tenant?)` | Remove the corresponding ban. The allowance stays as it is. |
| `clear(tenant?)` | Reset the buckets of this limiter (its limits, budget and refill mode), optionally just one tenant |

### Several limiters on one client

A limiter keeps its buckets under its own `points`, `interval` and `blockDuration`. Limiters that differ in one of the three never share a bucket, a ban, a `reset` or a `clear()`, even for the same caller. Limiters with the same three values do share, which is what makes one limit hold on every server and on HTTP next to the WebSocket.

Two limits that serve different purposes but have the same three values therefore count together: the caller is refused earlier, and a `reset` after a successful login also refills the other one. Keep them apart by changing one value slightly, for example `interval: 60001`, or by creating one of them on a client with its own `keyPrefix`, which opens another Redis connection.

Changing one of the three values starts new budgets, and bans placed under the old values no longer apply. Keep a ban that has to outlive such a change in your own user data and check it before the limiter.

### IPv6 visitors

With `keyBy: 'ip'` a visitor with IPv6 is counted by network, as in the adapter's built-in limits: a global address by its /64, a 6to4 address by its /48. One home line, phone or server holds all of those addresses, so a limit per address would hold nobody back. IPv4, IPv4-mapped, NAT64, Teredo and link-local addresses keep a budget each. `consumeKey`, `peekKey`, `reset`, `ban` and `unban` apply the same rule, so `ban(address)` bans the network.

- **Many people in one network.** An office or campus often has one /64 and then shares a budget and a ban, as it does behind one IPv4 address. Count signed-in users by their id, or go back to single addresses on a network you trust with `keyBy: (ws) => ws.getUserData().remoteAddress`.
- **One person with many networks.** Some providers hand a customer a /56 or a /48, which the address does not show. Give a login a limit per account as well.
- **Keys you build yourself.** The result of a `keyBy` function is used as it is, and so is text around an address such as `'login:' + address`: an IPv6 visitor gets a new budget with every address. Use a separate limiter with `keyBy: 'ip'` instead.
- **Explicit keys that are not addresses.** On a limiter with `keyBy: 'ip'`, a key that reads like an IPv6 address is cut as well, for example `feed::42` or `aa:bb:cc:dd:ee:ff:00:11`. Pass a `keyBy` function to a limiter that counts such keys.

### Refill modes

`refill` selects the algorithm behind the limiter. Every mode is one atomic single-key roundtrip and shares the same `points` / `interval` / `blockDuration` / `keyBy` / `tenant` / emergency-scale behaviour; they differ only in how the budget refills. Each mode uses its own Redis key space, so switching modes never reads a foreign-layout bucket.

| `refill` | Behaviour |
|---|---|
| `'window'` (default) | Fixed-window counter. The whole bucket refills at once at the window edge, so it can admit up to **~2x `points` across an edge** - a full budget just before the edge plus a full budget just after (the classic fixed-window boundary burst). |
| `'sliding'` | Sliding-window-counter: weights the previous window by its remaining overlap, so admission does not jump at the edge. No boundary burst. |
| `'gcra'` | Leaky-bucket / GCRA: meters a smooth emission of one token every `interval / points` ms, tolerating a burst of up to `points`. No window edge, so no boundary burst. |

> **The fixed-window boundary burst.** In `'window'` mode a client can send a full `points` worth of traffic in the last instant of one window and another full `points` in the first instant of the next - up to ~2x the nominal rate concentrated across the edge - because the counter refills the whole bucket at once. That is fine for coarse anti-abuse metering (and it is what every prior release did). When you need the rate held smooth across window edges, choose `'sliding'` or `'gcra'`; `'gcra'` additionally paces admissions to one per `interval / points` ms.

### Spend only on failure (a recipe)

`peek` plus `consume` make a failure limiter: every request is admitted, and only one that fails costs a point, for example a rejected password. `peek` writes nothing, so it never starts `blockDuration`. Call `consume` on a denied `peek` to start the ban:

<!-- doc-code: ambient names="handle,limiter" -->
```js
export async function message(ws, { data, platform }) {
  if (!(await limiter.peek(ws)).allowed) {
    await limiter.consume(ws); // the failure budget is spent: start blockDuration
    return;
  }

  const ok = await handle(data);
  if (!ok) await limiter.consume(ws); // charge a point only on failure
}
```

`peek` reports the verdict the matching `consume` would return at that moment, including an active ban. It never initializes the bucket and never moves `ratelimit_allowed_total` / `ratelimit_denied_total`.

Attempts that arrive together all pass `peek` before the first failure is charged, so 40 passwords sent at once are all tried. Where that matters, call `consume(ws)` before the attempt and let every attempt cost a point: at most `points` attempts then run per window, however many arrive together. To keep successful attempts free, run one attempt at a time per principal instead; a guard in process memory bounds each instance on its own.

### Emergency scale (incident switch)

One shared factor retunes EVERY limiter on the same Redis - the application
limiters, the composite limiter below, and the upgrade-admission bucket - within
about a second, with no config rollout and no restart:

<!-- doc-code: ambient names="limiter" -->
```js
// During an incident: tighten every limit to 20% of its configured budget.
await limiter.emergency.set(0.2);            // expires after 1h by default
await limiter.emergency.set(0.2, { ttlMs: 0 }); // persistent (clear explicitly)
await limiter.emergency.clear();             // back to neutral
await limiter.emergency.get();               // currently stored factor (1 = neutral)
```

The factor lives at `v1:ratelimit-control:emergency` under the client prefix, outside every limiter's bucket keyspace, so any bucket name (including `emergency`) is an ordinary bucket and limiter `clear()` never touches the factor; clear it explicitly with `emergency.clear()`. A factor stored by an earlier version at `v1:ratelimit:emergency` keeps applying while no current factor is set, until it expires or `emergency.set()`/`emergency.clear()` replaces it; limiter `clear()` leaves it in place.

<!-- doc-code: ambient names="redis" -->
```js
// Ops script without a limiter instance: same shared key.
import { createRateLimitEmergency } from 'svelte-adapter-uws-extensions/redis/ratelimit';
await createRateLimitEmergency(redis).set(0.5);
```

How it behaves:

- **Effective budget = `max(1, floor(points * factor))`**, applied at check time. `0.2` tightens every limit to 20%; `2` doubles them. A bucket already holding more points than the tightened budget is clamped down immediately - a mid-window tighten applies now, not at the next refill.
- **Zero per-check cost.** Each instance reads the factor through a lazily-refreshed cache (at most one background `GET` per `refreshMs` window, default 1000ms) and passes it into the same one-roundtrip consume script as a plain argument. Propagation is bounded by the refresh window (~1s), and the cached read - not a key inside the script - is what keeps the check single-key and Redis Cluster slot-safe.
- **Survives the store going down.** The cached factor keeps applying on the in-process floor paths, so an incident clamp does not silently vanish exactly when Redis is unreachable. A blip on the refresh read keeps the last-known factor (fail sticky), and a corrupt stored value reads as neutral rather than denying all traffic.
- **Forgotten clamps expire.** `set()` applies a one-hour TTL by default; pass `{ ttlMs: 0 }` only when you want a standing factor.

### Composite limits (`createCompositeRateLimit`)

A request is often bounded along several axes at once - the account it acts
for, the endpoint it hits, the action it performs. Checking those as separate
limiters races: a burst can pass one check on every in-flight request before
the other counters increment. The composite limiter consults every dimension
in ONE atomic script, most-strict-wins:

<!-- doc-code: ambient names="redis" -->
```js
import { createCompositeRateLimit } from 'svelte-adapter-uws-extensions/redis/ratelimit';

const limits = createCompositeRateLimit(redis, {
  dimensions: {
    account: { points: 100, interval: 60000, keyBy: (ws) => ws.getUserData().userId },
    action:  { points: 10,  interval: 1000,  keyBy: (ws) => ws.getUserData().userId },
    ip:      { points: 300, interval: 60000, keyBy: 'ip' }
  },
  localFloorOnStorageFailure: true // each process counts on its own while Redis is away
});

const { allowed, tripped, remaining, resetMs } = await limits.consume(ws);
if (!allowed) {
  // tripped names the dimension that denied ('account' | 'action' | 'ip')
}
```

- **All or nothing.** A request is admitted only when EVERY dimension has budget, and consumes from all of them atomically - or from none, so a deny never skews the other counters. The verdict names the tripped dimension (declaration order decides when several would trip) and `remaining` reports every dimension's balance.
- **`keyBy` is required per dimension** - each dimension must count along its own axis; there is no shared default that could silently collapse the composite into one budget checked N times. A constant key such as `() => 'send-message'` is one budget shared by all users: a single user can spend it for everyone. A function's result is keyed as `createRateLimit` keys it: a number by its string form, `undefined` and `null` in one no-key bucket of the dimension, and an object, function or symbol makes `consume()` and `peek()` reject. Visitors without a `userId` therefore share one budget, and one of them can spend it for the others. If signed-out visitors can reach the check, give them a key too, for example ``userId ?? `ip:${remoteAddress}` ``, and keep a `keyBy: 'ip'` dimension next to it, because [an IPv6 visitor can change the address](#ipv6-visitors).
- **Per-dimension `blockDuration`** auto-bans just the dimension that tripped. `reset`, `ban` and `unban` take the dimension name first and apply the same principal-key and duration rules as the single limiter. `clear(tenant?)` empties this limiter's dimensions in one tenant's space. `clear()` with no argument does so for every tenant. A dimension is kept under its name and its limits, so two composite limiters that name a dimension alike but limit it differently count separately. A principal that contains the name and limits of another dimension keeps its own balance and ban when you clear that other dimension. A tenant id must be a string without NUL or braces. For `clear(tenant)` it must also be free of glob metacharacters.
- **`peek(ws, cost?)`** is the read-only companion: it reports the same `{ allowed, tripped, remaining, resetMs }` a `consume` would return, checking every dimension without writing to any bucket or moving a counter (the tripped dimension is named without consuming anywhere).
- **Redis Cluster:** every dimension key for a check shares one hash tag (per tenant), which is what makes the multi-key script legal - and means one tenant's composite buckets live on one shard. That is the standard trade for atomic multi-scope limiting; size budgets so a single hot tenant's check rate fits one shard.
- The emergency factor above scales every dimension, and `localFloorOnStorageFailure: true` gives the same all-or-nothing verdicts on in-process buckets while the store is down. Composite dimensions are fixed-window; per-dimension `refill` modes are not offered (use single-dimension `createRateLimit` with `refill` where a smooth mode matters).

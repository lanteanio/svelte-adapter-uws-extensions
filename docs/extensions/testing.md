# Testing your own code

[All capabilities](../../README.md#what-is-in-the-box) | [Public imports](../public-entries.md)

The `svelte-adapter-uws-extensions/testing` entry point exports the same in-memory mocks used by the extensions' own test suite. Install the test runner and Lua interpreter with `npm install -D vitest fengari@0.1.5` to run these examples without Redis or Postgres.

The Redis `presence` and `replay` plugins in `runRedisSim` also need
`fengari@0.1.5` for Lua script execution. Check `invariantViolations` before
using the results, and check `outcome` on `replay.publish()` calls. A plugin
hook that throws or rejects adds `plugin-hook-failed` with the instance, plugin
and hook name; expected closed-socket exits (`WsClosedError`) during a join do
not count as hook failures. Repeated failures of the same hook on that instance
count once. `replayRedisSim` and `replayPgSim` can reproduce a failure as
faithfully as a successful run.

If your simulated `handler` has an `upgrade` hook, its topics have to be
[allowed](../operations/authorization.md#client-subscriptions-behind-an-upgrade-hook)
as in production. Grant them in the scenario with `platform.subscribe`, or pass
`authorizeWireSubscribe: false` to `runRedisSim` or `runPgSim` when they are
public. The option takes the same values as on the adapter. A `subscribe` hook
in `handler` can decide too, except with the `presence` plugin, which installs
its own.

To confirm that a set of seeds is reproducible, pass `checkRatio: 1` to
`runRedisSimSwarm` or `runPgSimSwarm` and check each run's `reproduced` flag.

```js
import { mockRedisClient, mockPlatform, mockWs } from 'svelte-adapter-uws-extensions/testing';
import { createPresence } from 'svelte-adapter-uws-extensions/redis/presence';
import { createRateLimit } from 'svelte-adapter-uws-extensions/redis/ratelimit';
import { describe, it, expect } from 'vitest';

describe('presence', () => {
  it('tracks users across topics', async () => {
    const client = mockRedisClient();
    const ws = mockWs({ id: 'user-1', name: 'Alice' });
    const platform = mockPlatform({ sockets: [ws] });
    const presence = createPresence(client, { key: 'id' });
    try {
      await presence.join(ws, 'room:lobby', platform);
      presence.flushDiffs();

      expect(await presence.count('room:lobby')).toBe(1);
      expect(platform.subscribers('__presence:room:lobby')).toBe(1);
      const diff = platform.published.find(
        p => p.topic === '__presence:room:lobby' && p.event === 'diff'
      );
      expect(diff.data.joins['user-1']).toMatchObject({ id: 'user-1' });
    } finally {
      presence.destroy();
    }
  });
});

describe('rate limiting', () => {
  it('blocks after exhausting points', async () => {
    const client = mockRedisClient();
    const limiter = createRateLimit(client, { points: 3, interval: 10000 });
    const ws = mockWs({ remoteAddress: '1.2.3.4' });

    for (let i = 0; i < 3; i++) {
      expect((await limiter.consume(ws)).allowed).toBe(true);
    }
    expect((await limiter.consume(ws)).allowed).toBe(false);
  });
});
```

### Available mocks

| Export | What it mocks | Supports |
|---|---|---|
| `mockRedisClient(prefix?, options?)` | `createRedisClient()` | Strings, hashes, sorted sets, pub/sub, pipelines, scan, Lua and Redis Functions with `fengari@0.1.5`, optional cluster multi-slot modeling and deterministic command fault injection (`READONLY`, `OOM`, `NOSCRIPT`, `DISCONNECT`) |
| `mockPlatform({ sockets }?)` | Platform API | Seed live mock sockets so `sendTo()` and plugin-installed subscriptions follow the adapter's membership rules. Records publishes and sends and refuses names, values and codec versions the adapter refuses. `prepareSend()` reads `seq`, `epoch` and `compress` once at preparation. An explicit epoch must be an unsigned 32-bit integer or `null`. It never calls the policy of `authorizeDelivery()` or the observer of `observeDelivery()`. Read them from `deliveryAuthorization` and `deliveryObserver`. |
| `mockWs(userData?)` | uWS WebSocket | `subscribe()` requires a valid topic name. One registered prefix can precede a name of up to 256 code units. A socket may join through the platform and leave directly, or the other way around. Both remove it from delivery and subscriber counts. Leaving a tracked topic calls `unsubscribe()` once. Sends, fragments and pings report success. No other peers receive `publish()`, which returns false. The remote address is 127.0.0.1 with port 0. Both `end()` and `close()` close the socket. On a closed socket these two do nothing and the other methods except `getUserData()` throw. An invalid close code or reason throws a `TypeError`. |
| `mockPgClient(options?)` | `createPgClient()` | SQL parsing for replay, idempotency, tasks, jobs, advisory locks, LISTEN/NOTIFY, and optional deterministic query fault injection (`40001`, `40P01`, `DISCONNECT`, `57P01`, `57P03`) |

`mockPlatform().batch()` checks every entry for a string topic and event before it records any publishes. Older adapters may publish earlier entries before rejecting a non-string name. A payload that fails serialization still leaves earlier entries recorded.

The circuit breaker (`createCircuitBreaker()`) is pure logic with no I/O - use it directly in tests, no mock needed.

### Adapter wire-shape helpers

`svelte-adapter-uws-extensions/testing` also re-exports the curated wire-protocol helpers and `userData` slot constants the adapter exposes from `svelte-adapter-uws/testing`, so test code asserting on the wire format or per-connection state has one import location alongside the mocks:

```js
import {
  // Wire-protocol helpers
  esc, completeEnvelope, wrapBatchEnvelope, isValidWireTopic, createScopedTopic,
  // Behavior helpers
  collapseByCoalesceKey, resolveRequestId, createChaosState,
  // userData slot constants
  WS_SUBSCRIPTIONS, WS_COALESCED, WS_SESSION_ID, WS_PENDING_REQUESTS,
  WS_STATS, WS_PLATFORM, WS_CAPS,
  // Plus the in-memory mocks
  mockRedisClient, mockPlatform, mockWs, mockPgClient
} from 'svelte-adapter-uws-extensions/testing';
```

`WS_REQUEST_ID_KEY` remains available as a deprecated compatibility constant for the adapter's internal request-ID carrier, which may change independently of public APIs. Read `userData[WS_PLATFORM].requestId` instead. The re-exported names are the exact same identities as the adapter source (`expect(extensionsTesting.wrapBatchEnvelope).toBe(adapterTesting.wrapBatchEnvelope)`); a surface-lock test in this package pins the set so a future adapter refactor that drops one fails here. See the adapter's [testing entry point docs](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/docs/testing.md) for the per-helper reference.

`createTestServer` is intentionally not re-exported - it boots a real uWebSockets.js instance, which is the adapter's responsibility; import it directly from `svelte-adapter-uws/testing` if you need it.

The adapter's `__chaos` harness on `createTestServer` covers the WS-frame outbound path (drop / delay frames going to connected clients). It does **not** reach traffic on other transports - ioredis, pg, NATS, custom HTTP backends - because each of those goes through its own client, not through the test server's outbound chokepoint. To inject faults at those wires, wrap the transport client in a chaos proxy: `createChaosState` is re-exported above and composes with any client method via a small `Proxy` wrapper. See the adapter's [Wrap your own transport for cross-wire chaos](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/docs/testing.md#wrap-your-own-transport-for-cross-wire-chaos) section for the pattern. The `__chaos` JSDoc on the adapter's [testing.d.ts](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/src/testing.d.ts) names the WS-only scope explicitly so tests reaching for cross-wire coverage see the boundary at the type level.

### Store fault injection

Both `mockRedisClient` and `mockPgClient` accept deterministic store fault injection options and expose imperative helpers (`_injectFault`, `_setCommandFaults` / `_setQueryFaults`, `_clearFaults`, `_faultStats`):

- **Redis (`mockRedisClient(prefix?, { commandFaults, faultRng })`)**: supports `READONLY`, `OOM`, `NOSCRIPT`, `DISCONNECT` (`ECONNRESET`), and custom `Error` instances. Per-command server errors (`READONLY`, `OOM`, `NOSCRIPT`) surface as `[err, null]` tuples inside `pipeline().exec()`, while `DISCONNECT` rejects the batch and halts remaining commands. `runRedisSim({ commandFaults })` arms the configured faults during the scenario under a seed-derived RNG and disarms them before teardown.
- **Postgres (`mockPgClient({ queryFaults, faultRng })`)**: supports SQLSTATE `40001` (`SERIALIZATION`), `40P01` (`DEADLOCK`), `DISCONNECT` (`ECONNRESET`), `57P01`, `57P03`, and custom `Error` instances. Inside a pinned or dedicated transaction, `40001` and `40P01` mark the transaction aborted (subsequent queries fail with `25P02` until `ROLLBACK`, `ROLLBACK TO SAVEPOINT`, or `COMMIT`), while `40001`/`40P01` on `COMMIT` rolls back the transaction and releases its locks. `DISCONNECT`, `57P01`, and `57P03` release held advisory, transaction, and row locks, drop dedicated `LISTEN` registrations, and clear active or aborted transaction state. `runPgSim({ queryFaults })` arms the configured faults during the scenario under a seed-derived RNG and disarms them before teardown.

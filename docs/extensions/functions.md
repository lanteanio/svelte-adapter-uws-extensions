# Redis Functions

[All capabilities](../../README.md#what-is-in-the-box) | [Public imports](../public-entries.md)

`createFunctionLibrary` (`svelte-adapter-uws-extensions/redis/functions`) is a thin wrapper over Redis 7+ `FUNCTION LOAD` / `FCALL`. Versioned, hot-reloadable server-side scripts: ship a new library version and `load()` swaps it in atomically without an app redeploy.

Use letters, digits and underscores for the library name. The library code is plain Lua and must start with `#!lua name=<libname>` - the wrapper parses the name from the shebang. Inside the library, declare functions via `redis.register_function(...)`. Function names are global on the Redis server (not namespaced by library), which is why `call(funcName, ...)` keys on function name only.

`call()` passes `keys` as given, without the client's `keyPrefix`. Build them with `redis.key(...)`.

<!-- doc-code: ambient names="redis" -->
```js
import { createFunctionLibrary } from 'svelte-adapter-uws-extensions/redis/functions';

const lib = createFunctionLibrary(redis, `#!lua name=ws_presence
redis.register_function('cleanup', function(keys, args)
  -- args[1] = now (ms), args[2] = ttl (ms)
  local now = tonumber(args[1])
  local ttl = tonumber(args[2])
  local removed = 0
  -- Add your cleanup logic here. This example leaves the data unchanged.
  return removed
end)
`);

await lib.load();
const removed = await lib.call('cleanup', {
  keys: [redis.key('presence:room1')],
  args: [Date.now(), 90000]
});

await lib.delete();  // FUNCTION DELETE
```

### Options

| Option | Default | Description |
|---|---|---|
| `metrics` | - | Prometheus metrics registry. |
| `breaker` | - | Circuit breaker instance. |

### API

| Method / Property | Description |
|---|---|
| `lib.name` | Library name parsed from the shebang |
| `lib.load()` | `FUNCTION LOAD REPLACE`. Runs `INFO server` on first call and throws on Redis < 7. Idempotent. Until the client has connected for the first time it [waits for Redis](../redis-outages.md#starting-while-redis-is-away). On a Redis Cluster it loads on every master and rejects [while one is missing](../operations/failure-handling.md#work-that-has-to-reach-every-master). |
| `lib.call(funcName, { keys?, args? })` | `FCALL` returns the function's value. After a successful load, a missing-function error restores absent libraries for subsequent calls. The failed call is never replayed. |
| `lib.delete()` | `FUNCTION DELETE <libname>` |

### When to use this vs `redis.eval`

`redis.eval` is fine for one-off scripts that ship inside the app code. Use `createFunctionLibrary` when:

- Scripts have meaningful versions and ops want to roll forward without an app deploy.
- Multiple scripts belong together as a coherent library (shared helpers, etc.).
- Scripts are large enough that parsing + caching them per `eval` becomes a measurable cost.

Requires Redis 7+ or Valkey 7.2+. On Redis 6.2, use `redis.eval` directly
with your own SHA caching. The library does not automatically fall back to
`EVALSHA` because that would require maintaining both a library function
and a plain Lua script for each operation.

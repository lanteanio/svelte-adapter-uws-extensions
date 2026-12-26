# Adapter setup and deployment

[Quick start](../README.md#quick-start) | [Package guides](README.md)

## Replace adapter-node

For [HTTP only](https://svelte-realtime.dev/docs/ecosystem/adapter#http),
keep your SvelteKit routes and use the adapter on its own. In a SvelteKit 3
app, run `npm install svelte-adapter-uws@next`. The built server loads
the adapter at runtime, so keep it in `dependencies` when deploying with
`npm ci --omit=dev`. Run
`npm exec -- svelte-adapter-uws-preflight` and wait for `preflight OK`.
Change the adapter import in `vite.config.js` from `@sveltejs/adapter-node`
to `svelte-adapter-uws`. Start with `sveltekit({ adapter: adapter() })`.
Check your deployment settings, run `npm run build` and test the same routes
with `node build`. For older apps see [SvelteKit versions](#sveltekit-versions).

For either delivery option below, first enable WebSockets with
`adapter({ websocket: true })` and add the adapter's Vite plugin after
`sveltekit(...)`, as in the [two-server example](../README.md#quick-start).
Then choose the shared service your application needs.

- To send WebSocket messages between processes, use [Redis or Valkey
  pub/sub](extensions/pubsub.md).
- To forward database changes to subscribed clients, use the
  [PostgreSQL notification bridge](extensions/notify.md).

The published `svelte-adapter-uws-extensions@0.6.0-next.66` declares
`svelte-adapter-uws` as a peer at `>=0.6.0-next.98`. This checkout uses
`^0.6.0-next.98` and supports [other adapters](#choose-an-adapter).
Check the peer range of the version you install.

## Choose an adapter

Use the adapter and Vite plugin from the same package.

- The quick start uses `svelte-adapter-uws`. For Linux, check the
  [native requirements](getting-started.md#prerequisites). For Yarn,
  follow the [native dependency instructions](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/docs/native-security.md#package-managers).
- On Node without the native addon, install `svelte-adapter-ws`, change both
  adapter imports and skip the uWS preflight.
- On Bun, use `svelte-adapter-bunserve`. See the [adapter reference](https://svelte-realtime.dev/docs/ecosystem/adapter).

Check the Node minimum required by your SvelteKit and Vite versions as well.
The [safe URL helpers](extensions/safe-url.md) use the selected provider.
For DNS pinning and redirect validation it must export `createPinnedLookup`
and `validateRedirectHop`. The ws adapter at `0.0.2-next.0` lacks these helpers.

### Multiple adapters

One installed provider is selected automatically. If you have more than one,
set `SVELTE_REALTIME_ADAPTER` to the active package name, for example
`svelte-adapter-ws`, for the build and every server process. Use the same
name in TypeScript's `compilerOptions.customConditions` for its declarations.
Without that condition, TypeScript tries `svelte-adapter-uws`, then
`svelte-adapter-ws`, then `svelte-adapter-bunserve`. This fallback only
selects declarations. The server still requires an explicit choice when
multiple adapters are installed.

Copy the [build check](examples/adapter-selection.mjs) beside `vite.config.js`.
Import its default export as `verifyAdapter` and add `verifyAdapter()` to
`plugins`. It rejects missing, duplicate or mismatched providers before the
build. The bus checks the server platform when it starts.

### CommonJS and server bundles

On Node versions with synchronous ES module support, `require()` loads every
entry except `/testing` and `/sim`, whose adapter helpers load asynchronously.
Use `await import()` in CommonJS code on older versions or Bun, and for your own ES
modules that import an entry in turn.

Vite SSR builds, Rolldown's Node target and esbuild's Node platform can bundle
the entries as ES modules or CommonJS with their default conditions. For
CommonJS output from Rollup, pass `exportConditions: ['node', 'module-sync']`
to `nodeResolve()` and `transformMixedEsModules: true` to `commonjs()`. For
CommonJS output from Vite with a `NODE_ENV` other than `production`, set
`ssr.resolve.conditions` to `['node', 'module-sync']`. A
bundle carries the `svelte-adapter-uws` helpers it needs. With another
adapter, keep that package installed beside the output.

### SvelteKit versions

The examples use the SvelteKit 3 starter's `"#lib/*": "./src/lib/*"` mapping
under `imports` in `package.json`. Keep the `.js` extension on JavaScript imports.

On SvelteKit 2, replace `#lib/` with `$lib/`. Use the quick start Vite setup
on 2.62 and later in the 2.x series. Through 2.61, put the adapter under
`kit.adapter` in `svelte.config.js` and keep `uws()` after the no-argument
`sveltekit()` in Vite. See the [adapter setup](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/docs/websocket.md#quick-start-websocket).

## Matching versions

| Series | svelte-adapter-uws | svelte-adapter-uws-extensions | svelte-realtime (optional) |
| --- | --- | --- | --- |
| 0.6 prerelease | `@next` | `@next` | `@next` |
| 0.5 | `@0.5` | `@0.5` | `@0.5` |

Upgrade all three together if your application uses them.

```sh
npm install svelte-adapter-uws@next svelte-adapter-uws-extensions@next svelte-realtime@next
```

Compare `platform.introspect().versions` with the peers in
[package.json](../package.json). Apply source edits and verify the adapter
first, then extensions, then Realtime. Use [ttlSeconds](../MIGRATION.md#expiry-options-in-seconds)
for presence, cursor, registry, replay and idempotency. Distributed sessions
still use `ttl` in milliseconds.

## Deprecated names

A deprecated name keeps working until the next major version. This does not cover prereleases (`-next`): names can change between them.

The promise starts with the stable 0.6.0. While the version starts with 0, the next major version is 1.0.

## Before production

The quick start uses a public room. Before exposing a private topic, check
the caller's identity and membership on the server for both subscriptions
and publishes. A room name supplied by a client cannot establish membership.

Derive user and tenant keys from authenticated server state. Apply the same
checks to reads, replay, queued jobs and erasure. See the [authorization
examples](operations/authorization.md) and [tenant isolation](https://svelte-realtime.dev/docs/multi-tenant).

- Choose a [failure policy](operations/failure-handling.md) for each dependency.
- Separate tenant [keys, channels and topics](operations/multi-tenant.md).
- Check [capacity](reference/capacity.md) and [monitoring](https://svelte-realtime.dev/docs/ecosystem/extensions/metrics).
- Review [hardening](operations/hardening.md) and [credential rotation](credential-rotation.md).
- Exercise [graceful shutdown](operations/shutdown.md) and [recovery](recovery.md).

See the [extension reference](https://svelte-realtime.dev/docs/ecosystem/extensions/sub-exports)
and [resilience testing](https://svelte-realtime.dev/docs/ecosystem/extensions/resilience-testing).
Use the [test doubles and simulations](extensions/testing.md) in your own tests
and the [development dashboard](extensions/dashboard.md) to inspect a running app.

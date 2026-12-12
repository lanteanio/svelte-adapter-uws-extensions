# Development dashboard

[All capabilities](../../README.md#what-is-in-the-box) | [Public imports](../public-entries.md)

With `NODE_ENV=development`, active extensions contribute a `cluster-health`
section to the adapter dashboard at `/__uws/dashboard`. It shows Redis connection
and subscriber state, Postgres pool pressure, relay attachment and queue depth,
leadership, clock skew, and anonymous registry and presence counts. Backend
addresses, key prefixes, channel names, user identities and payloads are excluded.

Each component reports its most recently initialized instance; recreating it during
hot reload replaces its reading. `quit()`, `end()`, `deactivate()`, `stop()` and
`destroy()` remove their own readings, and an older instance stopping cannot remove
its replacement. The contributor makes no backend requests or background polls and
uses the same runtime values as the metrics exporter. Unmeasured values are `null`
rather than estimated. The adapter owns snapshot sequencing and rendering. Outside development, no contributor is registered.

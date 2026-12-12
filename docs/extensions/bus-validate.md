# Bus envelope validation

[All capabilities](../../README.md#what-is-in-the-box) | [Public imports](../public-entries.md)

`svelte-adapter-uws-extensions/bus-validate` is a supported advanced API for
custom shared-transport integrations. Existing buses already use it. Validate
raw bytes before parsing with `acceptRaw`, then topic/event fields with
`acceptEnvelope`; the helper is defense in depth and does not authorize
application actions. Its [declarations](../../src/shared/bus-validate.d.ts) define
size limits and the explicit system-topic allowlist.

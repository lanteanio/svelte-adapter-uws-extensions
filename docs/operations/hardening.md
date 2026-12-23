# Production hardening

[All capabilities](../../README.md#what-is-in-the-box) | [Public imports](../public-entries.md)

Decide which proxies to trust and how to prevent resource enumeration. Apply those policies at each boundary.

- [Authorize every extension call](authorization.md) using server-established identity and tenant scope before accessing shared state.
- Configure [capability cookies](../extensions/upgrade-admission.md#capability-cookie), [rotate their secret in three steps](../extensions/upgrade-admission.md#secret-rotation), and set up [clock-skew self-fencing](../extensions/clock-skew.md#self-fencing-fence) (the sampler's `fence` option plus `attachClockFence(platform, skew)`), so a clustered `live.smooth` authority on a drifted clock hands its lease to a healthy sibling instead of stamping skewed time.
- Combine [composite limits](../extensions/ratelimit.md#composite-limits-createcompositeratelimit), the [emergency scale](../extensions/ratelimit.md#emergency-scale-incident-switch), [message admission](../extensions/admission.md) and [upgrade admission](../extensions/upgrade-admission.md) with measured resource pressure and CPU quota.
- For caller-influenced destinations, [pin the addresses returned by `checkUrlResolved`](../extensions/safe-url.md#resolved-destinations-the-check-names-the-address-you-connect-to) and check each redirect separately.

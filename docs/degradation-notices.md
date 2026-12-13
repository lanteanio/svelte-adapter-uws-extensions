# Localized and accessible degradation notices

[Package overview](../README.md) | [Proactive degradation policy](extensions/pubsub.md#proactive-degradation-policy) | [Release history](../CHANGELOG.md)

A degradation policy emits one shared machine event for every display language. The server sends a machine-readable code and structured parameters. Applications choose the language, render the notice and supply a generic fallback for a missing or unknown code.

## Notice fields and bounds

Both `mitigation` and `recovery` accept these optional fields:

| Field | Contract |
| --- | --- |
| `streams` | Optional array of at most 256 stream topic strings, each at most 256 UTF-16 code units (the adapter's topic length limit). |
| `rpcs` | Optional array of at most 256 RPC path strings, each at most 256 UTF-16 code units. |
| `messageKey` | An application catalog key containing only ASCII letters, digits, `.`, `_`, or `-`, at most 128 UTF-8 bytes. It does not name a built-in catalog. |
| `messageParams` | A plain interpolation object with at most 64 entries. Keys follow `messageKey` syntax and bounds. Values are strings, finite numbers, booleans, or null; each string is at most 1024 UTF-8 bytes and the serialized object is at most 4096 UTF-8 bytes. |

Use a code such as `orders.unavailable` and parameters such as
`{ service: 'orders', retry: 30 }`. The application decides how to present
the service name and format the retry time. Keep display strings in the app.

Replace `bannerCopy` with `messageKey` and optional `messageParams`. Static
policies reject the old field at construction. When a mitigation or recovery
callback returns it, the bus drops only that field. The affected streams,
RPCs, retry delay and jitter still reach clients. A callback that throws or
returns any other invalid detail leaves the transition without policy details.

The first failure emits
[`health.policy.failed`](errors.md#extensions-err-health-policy) with the policy,
field and reason. For `bannerCopy`, the diagnostic names `messageKey` as its
replacement. Values and exception text stay private. A successful call
resets reporting for that callback.

## Observable state transitions

- A `degraded` event means a backend capability became unavailable. The
  WebSocket may still be connected. Read `mitigation.streams` and
  `mitigation.rpcs` to identify affected operations. If present,
  `retryAfterMs` gives a delay in milliseconds. Measure it once on receipt.
- A `recovered` event ends the degraded state. Clear the retry deadline and
  inspect `recovery.clearCache` and `recovery.refetch` before using cached data.
  A refetch request can also arrive while already healthy. It does not imply
  a second outage.
- Track state independently of the notice text. A transition can arrive
  without an envelope. Keep controls, focus management and announcements
  in the application.

See [Notifying clients of degradation](operations/failure-handling.md#notifying-clients-of-degradation)
for timestamp and transport semantics.

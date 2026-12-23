# Sensitive data

[All capabilities](../../README.md#what-is-in-the-box) | [Public imports](../public-entries.md)

Three helpers in [`shared/sensitive.js`](../../src/shared/sensitive.js) (re-exported from `svelte-adapter-uws-extensions/sensitive`) cover the recurring "this value might be a credential" problem so callers do not have to write a redactor per call site.

## `stripInternal(obj)` -- safe to spread, safe to log

Recursively strips sensitive and adapter-internal keys from a user-supplied object, returning a clone you can hand to `Object.assign`, `JSON.stringify`, or `console.log` without leaking credentials or polluting the prototype chain.

<!-- doc-code: ambient names="req,target" -->
```js
import { stripInternal } from 'svelte-adapter-uws-extensions/sensitive';

const userData = JSON.parse(req.body);
const safe = stripInternal(userData);

console.log('upload from', safe);   // safe to log
Object.assign(target, safe);        // safe to spread
JSON.stringify(safe);               // safe to serialize
```

**Safe to spread** (no prototype pollution at the target).

- Keys starting with `__` are dropped at every depth. Catches `__proto__` on a `JSON.parse('{"__proto__":{...}}')` payload before it can reach an `Object.assign` target.
- The literal own-property names `constructor` and `prototype` are dropped. Catches the parallel "shadow via own property on the target" class.
- The result is still a plain `{}` (not `Object.create(null)`) so callers depend on `.toString()`, `.hasOwnProperty()`, and `instanceof Object`. The spread-safety guarantee comes from filtering the dangerous keys at iteration, not from a null-prototype result.

**Safe to log** (no credentials in logs).

- Keys matching `/token|secret|password|passwd|passphrase|api[_-]?key|private[_-]?key|access[_-]?key|auth|session|cookie|jwt|credential/i` are dropped at every depth. Conservative substring match: a `session_id` field is dropped; a `payment_method` field is not. If your domain field name happens to contain one of those substrings, give the public-surface field a different name.
- Binary views (`Buffer`, `Uint8Array`, any `TypedArray`, `DataView`, raw `ArrayBuffer`) are replaced with the string `'[bytes: <byteLength>]'`. Naively walking a `Buffer` via `Object.keys` yields `{"0":byte0,"1":byte1,...}` which `JSON.stringify` happily serializes -- if those bytes were a JWT, the credential lands in stderr.

**Cycle-safe.** A per-call `WeakSet` tracks ancestors; the second visit to a node returns `undefined` rather than recursing forever.

**Not safe for** keys whose name does not match the conservative pattern. `account_balance`, `internal_billing_ref`, `medical_record_id` -- the helper does not know those are sensitive in your domain. If your app has domain-specific PII, layer a second redactor on top of `stripInternal`.

## `redactConnectionUrl(url)` -- safe to embed in logs and errors

Redacts the password segment of a connection URL so the URL is safe to include in error messages, structured log lines, or assertion context. Substitutes `:password@` userinfo and `password=` / `pass=` / `pwd=` / `sslpassword=` / `sentinelPassword=` query params with `***`.

A query password runs to the next `&` or `#`; with neither after it, everything to the end of the input is replaced. A userinfo password runs from the first `:` after `://` to the last `@` before the next `/`, `?` or `#`, so when a URL with no path, query or fragment is followed by text containing an `@`, everything from that `:` to the last such `@` is removed, host and port included. Other bytes pass through unchanged, except that a JSON string that held a password is re-encoded.

The input can be a whole message or stack trace holding several URLs, and a valid JSON document is redacted string by string, keeping its structure and other fields. A string nested more than eight JSON string layers deep is replaced with `***` when it contains an `@`, a `?` or a `\u` escape. Non-string input passes through `String(url)` without scanning, so callers can pipe arbitrary error context through without a type guard. Used internally by every connection failure log so a leaked DSN cannot escape via an unwrapped `err.message`.

The scanner also recognizes addresses without `://`, including Unix socket paths with query parameters and PostgreSQL scheme-only connection strings. For bare userinfo in free text, it uses the last authority `@` followed by a host byte. Text that resembles a bare connection address can be masked even when it came from prose. The byte-level scan handles three cases that a naive regex misses:

- **Passwords containing `@`** (`redis://user:p@ssword@host`) -- a first-`@` regex stops too early and leaks the password tail; the scan walks to the LAST `@` in the authority region.
- **IPv6 hosts** (`redis://:secret@[::1]:6379`) -- host brackets are kept, and brackets inside a password count as password bytes, since drivers accept them there.
- **Query-string passwords** (`postgres://host/db?password=hunter2`) -- pg accepts `password` and `sslpassword` as connection parameters, ioredis `password` and `sentinelPassword`; redaction matches these, `pass` and `pwd` case-insensitively, also when percent-encoded.

```js
import { redactConnectionUrl } from 'svelte-adapter-uws-extensions/sensitive';

const url = 'postgres://user:hunter2@db.internal:5432/app?sslmode=require';
console.error('connect failed:', redactConnectionUrl(url));
// connect failed: postgres://user:***@db.internal:5432/app?sslmode=require
```

## `createSensitiveWarner(prefix)` -- one-shot dev warning

Returns a function that scans a userData object (up to depth 3) and calls `console.warn` once if it finds a key matching `/token|secret|password|passwd|passphrase|key|auth|session|cookie|jwt|credential/i`. After the first warning the function latches and is a no-op. It skips binary views (`Buffer`, any `TypedArray`, `DataView`, raw `ArrayBuffer`) and stops after visiting 1000 objects, keys and array entries, so a large payload costs a bounded scan. Meant for an app's own broadcast surfaces: wire one warner per surface and it gives a one-time hint when a developer forgets to strip credentials from the data. The presence and cursor trackers do not use it; their default `select` copies only an identity field.

<!-- doc-code: ambient names="userData" -->
```js
import { createSensitiveWarner } from 'svelte-adapter-uws-extensions/sensitive';
const warn = createSensitiveWarner('chat-roster');
warn(userData); // logs once if userData has anything credential-shaped
warn(userData); // no-op after the latch
```

The warner uses the broader pattern (the bare substring `"key"` is included) because at the warning stage the cost of a false positive is just a developer-facing `console.warn` line, not silent data loss. The redaction pattern used by `stripInternal` deliberately omits `"key"` to avoid dropping legitimate id-like fields.

## What these helpers do not do

- **Inbound payload validation.** These helpers redact what flows OUT; they do not validate what comes IN. Use a schema validator (`zod`, `valibot`, custom) at the message-handler boundary.
- **Wire-format payloads to clients.** A handler that returns user data to the client should redact at the boundary explicitly. Piping through `stripInternal` works but is a heavy hammer -- a typed select projection is usually clearer.
- **Domain-specific PII filtering.** The conservative substring pattern catches generic credentials, not application-specific PII. If your domain has fields the helper cannot recognize, layer a second redactor.
- **Replace not logging sensitive data in the first place.** The cheapest credential leak is the one you never log. Default to redaction at the source.

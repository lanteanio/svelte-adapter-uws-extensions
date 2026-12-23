/**
 * Sensitive-key helpers. Used framework-side to keep credential-shaped
 * keys (`token`, `secret`, `password`, etc.) out of broadcast payloads
 * and log lines, and exposed publicly so app-level code can apply the
 * same redaction rules to its own log surfaces.
 */

/**
 * Match keys that look like auth/session credentials. Excludes the bare
 * substring "key" because legitimate id-like fields often contain it; only
 * the api, private and access key forms (`apiKey`, `private_key`) match.
 * Used by `stripInternal()` to redact userData before it leaves the
 * process.
 */
export const SENSITIVE_STRIP_RE: RegExp;

/**
 * Same as `SENSITIVE_STRIP_RE`, plus "key". Used only for warnings;
 * legitimate id-like fields often contain "key" so we tell the developer
 * instead of silently dropping the field.
 */
export const SENSITIVE_WARN_RE: RegExp;

/**
 * Recursively strip internal/sensitive keys from a user-supplied object.
 * Drops keys starting with `__` (internal adapter state - catches
 * `__proto__` so the result is safe to spread / `Object.assign` without
 * triggering prototype pollution), keys matching `SENSITIVE_STRIP_RE`
 * (token/secret/password/passwd/passphrase/api key/private key/access key/
 * auth/session/cookie/jwt/credential), and the
 * `constructor` / `prototype` keys (defense-in-depth against shadow-via-
 * `Object.assign` on consumer targets).
 *
 * Binary views (`Buffer`, `TypedArray`, `DataView`, `ArrayBuffer`) are
 * substituted with a `"[bytes: <byteLength>]"` placeholder string rather
 * than walked as objects: a naive walk would JSON.stringify each byte by
 * its stringified index, leaking raw bytes (which may include auth
 * tokens) into log lines.
 *
 * Cycle-safe via a per-call `WeakSet`, and bounded on BOTH axes a hostile
 * shape can grow: past `STRIP_MAX_DEPTH` levels a subtree becomes `"[deep]"`,
 * and past `STRIP_MAX_NODES` charged slots the rest becomes `"[truncated]"`.
 * Each container is charged its own width once, so a wide leaf reached through
 * many references cannot be re-expanded for free.
 *
 * `ancestors` is the recursion accumulator. Passing your own is supported but
 * unnecessary; if you do, note that it is a PATH set - entries are removed on
 * the way back up - so reusing one across calls only works because every exit,
 * including the exceptional one, unwinds its own entry.
 *
 * Returns `obj` unchanged when it is not a non-null object. Returns
 * `undefined` when called on an object already in the ancestor chain
 * (cycle break). Returns a `string` for binary-view input and for either
 * placeholder.
 */
export function stripInternal(obj: unknown, ancestors?: WeakSet<object>, depth?: number, budget?: { n: number }): unknown;

/** Depth past which a subtree is replaced with a `"[deep]"` placeholder. */
export const STRIP_MAX_DEPTH: number;

/** Charged-slot budget past which the walk yields `"[truncated]"`. */
export const STRIP_MAX_NODES: number;

/**
 * Redact the password segment of a connection URL so the URL is safe to
 * embed in log lines and error messages. Substitutes the userinfo
 * password with `***` and any `password=` / `pass=` / `pwd=` /
 * `sslpassword=` / `sentinelPassword=` query-string value with `***`. Other URL bytes (scheme,
 * user, host, port, path, fragment, non-password query params) pass through
 * unchanged where their boundaries are unambiguous. Defensive
 * against non-string input so callers can pipe through arbitrary error
 * context without a type guard.
 *
 * Implementation is a byte-level scan (not URL parsing) so it correctly
 * redacts:
 *
 * - **Passwords containing `@`** (`redis://user:p@ssword@host`). Walks
 *   to the last `@` in the authority region.
 * - **IPv6 hosts** (`redis://:secret@[::1]:6379`). Keeps host brackets
 *   without treating brackets inside a password as host syntax.
 * - **Query-string passwords** (`postgres://host/db?password=hunter2`).
 *   Case-insensitive match on decoded `password` / `pass` / `pwd` /
 *   `sslpassword` / `sentinelPassword` keys;
 *   the value runs to the next `&` or `#`, or to the end of the string.
 * - **Redis addresses without a scheme.** Protocol-relative and bare hosts
 *   support userinfo and query passwords. An absolute Unix socket path
 *   uses query options directly, so only an ampersand ends its password.
 *   In free text, a conventional error label followed by prose and a
 *   separate mailbox or address is kept. An explicit scheme disambiguates
 *   a username and password that would otherwise read as that prose.
 *   Named connection fields in JSON, including dsn, url and
 *   connectionString, are read as addresses. Diagnostic punctuation and
 *   terminal styling can precede an address. The scanner also checks
 *   repeated JSON slash escaping in free text and PostgreSQL query options
 *   on scheme-only addresses.
 * - **Every URL in the string.** Whole messages and whole stack traces are
 *   valid input and routinely carry the DSN more than once. The scan does
 *   not stop at whitespace or punctuation, since pg and ioredis accept both
 *   in a password: a userinfo password runs to the last `@` before the next
 *   `/`, `?` or `#`. Free text after a URL can be redacted with it, never
 *   text before it. Valid JSON input is redacted per string value and keeps
 *   its other fields and formatting. A string nested more than eight JSON
 *   string layers deep is replaced with `***` when it contains an `@`, a
 *   `?` or a `\u` escape.
 *
 * @example
 * redactConnectionUrl('redis://:s3cret@redis.internal:6379');
 * // => 'redis://:***@redis.internal:6379'
 *
 * redactConnectionUrl('redis://user:p@ssword@[::1]:6379');
 * // => 'redis://user:***@[::1]:6379'
 *
 * redactConnectionUrl('postgres://host/db?sslmode=require&password=hunter2');
 * // => 'postgres://host/db?sslmode=require&password=***'
 */
export function redactConnectionUrl(url: unknown): string;

/**
 * Create a one-shot warner for sensitive userData keys. The returned
 * function recursively scans up to depth 3, calls `console.warn` on the
 * first match it finds, and latches so subsequent calls are no-ops. Binary
 * views (`Buffer`, `TypedArray`, `DataView`, `ArrayBuffer`) are skipped, and
 * one call stops after visiting 1000 objects, keys and array entries.
 *
 * @param prefix - Module label, e.g. `"redis/cursor"`.
 */
export function createSensitiveWarner(
	prefix: string
): (data: unknown, depth?: number) => void;

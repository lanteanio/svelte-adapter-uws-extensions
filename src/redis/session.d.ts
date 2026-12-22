import type { UpgradeContext, CloseContext, WebSocket } from '#adapter';
import type { RedisClient, RedisClusterClient } from './index.js';
import type { MetricsRegistry } from '../prometheus/index.js';
import type { BreakerObserver, CircuitBreaker } from '../shared/breaker.js';
import type { ForgetIdentity } from '../shared/forget-identity.js';

export type { ForgetIdentity };

/**
 * The subset of the adapter `hooks.ws` handler that `withHooks` composes with.
 * Your `upgrade` runs first; your `close` runs after the session is persisted.
 *
 * Returning `false` from `upgrade` rejects the connection and skips the session
 * load. So do `null`, `undefined`, `0`, `NaN` and `''`, bare or as the user data
 * of `upgradeResponse()`, because they are what a lookup that found nobody
 * answers. Return `{}` to accept without data of your own.
 */
export interface SessionWsHooks {
	upgrade?(ctx: UpgradeContext): unknown;
	close?(ws: WebSocket<any>, ctx: CloseContext): void | Promise<void>;
}

export interface DistributedSessionOptions<T = unknown, B extends BreakerObserver = CircuitBreaker> {
	/**
	 * Prefix prepended (after the client `keyPrefix`) to every session key.
	 * @default 'sess:'
	 */
	keyPrefix?: string;

	/**
	 * Time to live in milliseconds, with the unit and meaning of `ttl` on the
	 * adapter's `createSession`: each `set` refreshes to it, and by default
	 * `get` and `touch` do too (sliding window). Any positive number: Redis
	 * takes whole milliseconds, so a fraction is rounded up, and a lifetime
	 * past a century is held to one. The in-memory store requires it; this one
	 * defaults to 24 hours.
	 * @default 86400000
	 */
	ttl?: number;

	/**
	 * `ttl` under this store's earlier name, in whole milliseconds; a lifetime
	 * past a century is held to one. Setting both throws unless they give the
	 * same lifetime.
	 */
	ttlMs?: number;

	/**
	 * Accepted from a configuration written for the adapter's in-memory
	 * `createSession`, and not applied. There it bounds the map of one process
	 * by evicting its oldest entries; this store keeps no sessions in the
	 * process, and evicting from Redis by count would end sessions other
	 * instances are serving. Setting it prints one advisory per process, and
	 * a value the adapter refuses throws here too. Bound sessions with `ttl`
	 * and `maxAgeMs`, and Redis memory with its `maxmemory` policy.
	 */
	maxEntries?: number;

	/**
	 * Whether `get(token)` extends the TTL on a hit. Set to `false` for
	 * read-only flows where reads should not act as liveness signals.
	 * @default true
	 */
	refreshOnGet?: boolean;

	/**
	 * Extract the session token from the WebSocket upgrade context (typically a
	 * cookie). Required for `withHooks` / `of` to load a session; without it -
	 * or when it returns a falsy/non-string value or a token longer than 4096
	 * UTF-16 code units - the connection is anonymous without Redis access.
	 * Runs at the HTTP upgrade, where the cookie is available (there is no
	 * socket yet, which is why this takes the ctx, not a ws).
	 */
	identify?: (ctx: UpgradeContext) => string | null | undefined;

	/**
	 * Absolute session lifetime in milliseconds, independent of the sliding
	 * `ttlMs`. A session older than this (by its server-minted creation time) is
	 * treated as expired on load and the connection becomes anonymous, forcing
	 * re-authentication regardless of activity. Off by default. Only the
	 * lifecycle layer (`create` / `withHooks` / `of`) stamps and enforces it.
	 */
	maxAgeMs?: number;

	/**
	 * What `withHooks` does when the session store is unreachable at connect,
	 * or `identify` throws or returns a reserved `byuser:` token. `'reject'` (default) fails
	 * closed - the upgrade is refused; `'anonymous'` fails open - the connection
	 * proceeds with no session. An unknown or expired token is NOT an error: it
	 * is always a clean anonymous connection (load-only never creates a session).
	 * A failed erasure-index refresh is not a load error either: the session
	 * loads, and its TTL is not extended.
	 * @default 'reject'
	 */
	onLoadError?: 'reject' | 'anonymous';

	/**
	 * Right-to-erasure: extract the owning userId from session data so
	 * `live.forget` can revoke every session a user holds. Without it, sessions
	 * are not user-purgeable (the token is opaque to the store).
	 *
	 * The store keeps a per-user index of tokens. Every write (`set`, `create`,
	 * the close-time persist) writes the owner's index field before the record,
	 * and every refresh (`touch`, a sliding `get` or lifecycle load) refreshes
	 * it before extending the record's TTL; the field outlives the record by a
	 * fixed minute. The extractor receives application data only, as stored
	 * after a JSON round trip, both when a session is indexed and when
	 * `purgeUser` checks it (no class methods or prototype getters, dates as
	 * strings): for a lifecycle record (`create` / `withHooks`) it gets the
	 * session data, never the stored wrapper. A raw `set` value whose stored
	 * JSON is exactly an object with `d` and a numeric `c` has the lifecycle
	 * record's shape and is attributed by its `d` in the same way.
	 *
	 * `set`, `create` and `touch` reject (the close-time persist skips its
	 * write) with `code: 'ERASURE_INDEX_INCOMPLETE'` and
	 * `erasureIndexIncomplete: true` when the extractor throws or returns
	 * anything other than a string, finite number, bigint, `null` or
	 * `undefined`, or the index write fails; the record is then neither written
	 * nor extended. A number or bigint counts as its text. A missing, `null` or
	 * empty owner leaves the session unindexed. Reads never reject
	 * because of the index.
	 */
	forgetUserId?: (data: T) => string | number | bigint | null | undefined;

	/**
	 * Tenant-qualified alternative to `forgetUserId`; configuring both throws.
	 * Receives the same application data and returns the exact
	 * `{ tenantId, userId }` owning it (`tenantId` is server-trusted: 1 to 64
	 * characters of `[a-zA-Z0-9_.:-]`, or `null` for the untenanted scope), or
	 * `null` / `undefined` for an unattributed session, which is stored
	 * without an index entry and is not reachable by `purgeUser`.
	 *
	 * The identity is extracted once per write and stored beside the record
	 * as `{"identity:v1":[tenantId,userId],"r":<record>}`; refreshes,
	 * replacements and purges read it from there. The index is
	 * `sess:identity:v1:byuser:<base64url(JSON [tenantId,userId])>`, written
	 * before the record, as with `forgetUserId`. A replacement for another
	 * identity drops the token from the previous identity's index. A throwing
	 * or malformed extractor (a missing `tenantId`, an invalid tenant, an empty
	 * `userId`) rejects `set` and `create` with
	 * `code: 'ERASURE_INDEX_INCOMPLETE'` (the close-time persist skips its
	 * write), and nothing is written.
	 *
	 * A record written before the option was enabled is adopted where a
	 * legacy store would slide it (`touch`, and a `get` or lifecycle load with
	 * `refreshOnGet`): its identity is extracted, indexed, and the record is
	 * rewritten in the qualified layout with a fresh TTL. One whose identity
	 * cannot be extracted stays readable but is not extended, and `touch`
	 * resolves `false` for it.
	 */
	forgetIdentity?: (data: T) => ForgetIdentity | null | undefined;

	/**
	 * Session operations reach Redis even while open and report outcomes only when admitted.
	 * The final update on disconnect bypasses the breaker without a verdict and cannot recreate a deleted session.
	 */
	breaker?: B;
	metrics?: MetricsRegistry;
}

/**
 * Raw token methods require a non-empty string of at most 4096 UTF-16 code
 * units (String.length), excluding the reserved `byuser:` and `identity:`
 * prefixes. Invalid tokens reject before Redis access or erasure-index writes.
 */
export interface DistributedSession<T = unknown> {
	/**
	 * Look up by token. Returns the stored data if present and not yet
	 * expired, else `null`. By default refreshes the TTL on a hit
	 * (sliding window); disable via `refreshOnGet: false`.
	 *
	 * Returns `null` for a missing token, an expired key, or a corrupt
	 * (non-JSON) entry. The corrupt-entry path is treated as a miss so
	 * the next `set` cleanly overwrites.
	 *
	 * Rejects an invalid token or a Redis read failure. With `forgetUserId`, the TTL
	 * refresh first refreshes the owner's erasure-index field; when that
	 * fails, `get` still resolves the data and leaves the TTL unchanged.
	 */
	get(token: string): Promise<T | null>;

	/**
	 * Store or replace data for `token`. Resets the TTL via `SET PX`.
	 * All token operations reject the reserved, case-sensitive `byuser:` and
	 * `identity:` prefixes.
	 * The data must be JSON-serializable.
	 *
	 * With `forgetUserId`, the owner's erasure-index field is written first, and
	 * an extractor or index failure rejects with `code: 'ERASURE_INDEX_INCOMPLETE'`
	 * before the record is written. Without `forgetIdentity`, a `set`,
	 * `create` or `touch` that is due to renew the `identity:v1:legacy-active`
	 * coverage key waits for the renewal, and rejects with its Redis error,
	 * writing nothing, when it fails; a refreshing `get` or load then returns
	 * the session without extending it.
	 */
	set(token: string, data: T): Promise<void>;

	/**
	 * Extend TTL. Returns `true` if the entry was present and refreshed, `false`
	 * if the token was missing or already expired.
	 *
	 * With `forgetUserId`, touch reads the record to find its owner and
	 * refreshes the owner's erasure-index field before extending the TTL. An
	 * extractor or index failure rejects with `code: 'ERASURE_INDEX_INCOMPLETE'`
	 * and leaves the TTL unchanged; a corrupt (non-JSON) record returns `false`
	 * and is not extended.
	 */
	touch(token: string): Promise<boolean>;

	/**
	 * Remove an entry. Returns `true` if the token was present, `false`
	 * if it was missing or already expired. Removes the deleted token from its
	 * owner's erasure index, including on Redis versions without field expiry.
	 */
	delete(token: string): Promise<boolean>;

	/**
	 * Remove every session under this store's `keyPrefix`. SCAN-based
	 * cleanup - cluster-wide cost scales with total session count.
	 * Deletes stored sessions for every instance sharing the prefix. Open
	 * sockets retain their loaded data until separately revoked or closed.
	 * Reserve this for isolated tests and operator-initiated wipes. For
	 * shutdown, stop the extensions and call redis.quit() (README, Graceful shutdown).
	 */
	clear(): Promise<void>;

	/**
	 * Revoke every session a user holds (needs `forgetUserId` or
	 * `forgetIdentity`; a no-op
	 * returning 0 without it). Reads only this user's erasure index, never the
	 * rest of the keyspace, so the cost scales with the user's own sessions.
	 * An indexed record is deleted only while its stored bytes still name this
	 * user; a record replaced for another user, or for none, is kept and only
	 * leaves this user's index.
	 *
	 * Rejects with `code: 'ERASURE_INDEX_INCOMPLETE'` and
	 * `erasureIndexIncomplete: true` when Redis fails, an indexed token is
	 * invalid, a record cannot be parsed or attributed, or a record keeps
	 * changing during the purge. The user's other reachable sessions are still
	 * revoked (none are when the index itself cannot be read), and the
	 * unresolved index fields stay for a retry. An oversized or reserved-prefix
	 * token in the index the purge reads first rejects before anything is
	 * deleted; a qualified purge writes its erasure fence before that check.
	 * Such a token in the legacy index, found after the qualified records were
	 * erased, rejects with those records counted in `removed`. With
	 * `forgetUserId`, user IDs are globally unique and tenantId does not
	 * partition the store.
	 *
	 * With `forgetIdentity` (needed instead of `forgetUserId`), the purge
	 * reads only the index of exactly `(tenantId, userId)`, `null` being only
	 * the untenanted scope, and deletes only records stored with that
	 * identity. An invalid `tenantId` throws. Records written before
	 * qualified mode name no tenant and have no qualified index entry, so
	 * while one may still exist it rejects with `code: 'ERASURE_INCOMPLETE'`,
	 * `legacyResidue: true` and the `removed` count. The first qualified purge
	 * scans the keyspace once, for at most 5 seconds, and keeps the answer at
	 * `sess:identity:v1:legacy`: none found opens no window; some found, a
	 * scan out of time, or Cluster slots moving during it opens one for
	 * `ttlMs`. A store without `forgetIdentity` keeps the key
	 * `sess:identity:v1:legacy-active` alive, on the server's clock, for
	 * `1.5 * ttlMs` after its last renewal (which a write or slide due for one
	 * waits for, and which fails that write when it fails); purges report
	 * residue while it
	 * exists.
	 * Records still listed by the `forgetUserId` index of the same raw user
	 * id are residue as well. A write still in flight can land after a purge.
	 * Every rejection carries `removed`, the sessions this call revoked.
	 */
	purgeUser(tenantId: string | null, userId: string): Promise<number>;

	/**
	 * Mint a NEW session server-side and return its opaque 256-bit CSPRNG token.
	 * Call at login (or in the adapter's `authenticate` hook) and set the
	 * returned token as an httpOnly + secure + sameSite cookie; `identify` then
	 * reads it on connect. Minting tokens only server-side - never trusting a
	 * client-presented token - is what makes the lifecycle immune to session
	 * fixation. Stores a wrapped record (data + creation time); use the lifecycle
	 * layer (`create` / `withHooks` / `of`) consistently rather than mixing raw
	 * `set` / `get` on a minted token. Rejects like `set` when the erasure index
	 * cannot be written, and then stores no session.
	 */
	create(data?: T): Promise<string>;

	/**
	 * Compose session load + persist into the adapter `hooks.ws`. Returns
	 * `{ upgrade, close }` to spread into your WS handler. Your own `upgrade`
	 * runs first (a `false` rejection short-circuits with no session load) and
	 * your `close` runs after the session is persisted. The session is loaded
	 * LOAD-ONLY (an unknown token never creates one) and attached to the
	 * connection for `of(ws)`. On close, the top-level keys this connection
	 * changed are merged into the stored record; when two connections change
	 * the same key, the later close wins. A connection that changed nothing
	 * only extends the TTL. The close only updates a record that still exists,
	 * so a session deleted or erased while the socket was open stays gone. It
	 * is best-effort: when it fails, including an erasure-index failure, the
	 * stored session keeps its previous data.
	 */
	withHooks(userHooks?: SessionWsHooks): {
		upgrade(ctx: UpgradeContext): Promise<unknown>;
		close(ws: WebSocket<any>, ctx: CloseContext): Promise<void>;
	};

	/**
	 * The live, mutable session data for a connection wired via `withHooks`, or
	 * `null` for an anonymous connection (no/unknown token) or a closed socket.
	 * Mutate the returned object in place; changes are persisted once, on
	 * disconnect, and other connections see them when they connect after that.
	 */
	of(ws: WebSocket<any>): T | null;
}

/**
 * Create a Redis-backed session store with sliding TTL: the cluster-wide
 * counterpart of the adapter's bundled `createSession` plugin
 * (`svelte-adapter-uws/plugins/session`). It shares that plugin's `get` /
 * `set` / `delete` / `touch` / `clear` and its `ttl` option. It differs in
 * that every method returns a promise, `ttl` is optional, there is no
 * `size()`, and `maxEntries` is not applied; and it adds the lifecycle and
 * erasure members of {@link DistributedSession}.
 *
 * Pairs with `createConnectionRegistry`: when both are wired,
 * `session` provides the durable per-user state and `registry`
 * provides the live "where are they right now" pointer.
 */
export function createDistributedSession<T = unknown>(
	client: RedisClient | RedisClusterClient,
	options?: DistributedSessionOptions<T, BreakerObserver>
): DistributedSession<T>;

/**
 * Durable right-to-erasure store for `live.forget`. Composes wired per-backend
 * stores (registry, idempotency, presence, ...) into the single duck-typed
 * `{ purgeUser }` the realtime layer consumes via `configureForget({ store })`.
 *
 * With `options.redis`, the purge also erases the user from the cluster-wide
 * room state in Redis (room-owner hashes and presence rosters, tenant-scoped)
 * and resolves the owner-succession envelope so the realtime layer can
 * announce each room's successor on its `:owner` stream.
 *
 * @module svelte-adapter-uws-extensions/forget-store
 */

export type { ForgetIdentity } from './forget-identity.js';

export interface ForgetableStore {
	purgeUser(
		tenantId: string | null,
		userId: string,
		cascade?: unknown
	): Promise<number | Record<string, number>> | number | Record<string, number>;
}

/**
 * One room's ownership change produced by the cluster-wide owner eviction.
 * `topic` is the WIRE data topic (tenant prefix included); `owner` is the
 * successor, or `null` with reason `'vacated'` when the room emptied.
 */
export interface ForgetOwnerSuccession {
	topic: string;
	owner: string | null;
	reason: 'succeeded' | 'vacated';
}

/**
 * The envelope resolved when the store was built with `options.redis`:
 * the per-store removal counts (the built-in legs report under `roomOwners`
 * and `presenceRoster`), the ownership changes the eviction produced, and the
 * wire topics (tenant prefix included, sorted, deduplicated) whose cluster
 * presence roster or cursor-publisher roster entry the sweep actually erased.
 */
export interface ForgetEnvelope {
	rowsAffected: Record<string, number>;
	ownerSuccessions: ForgetOwnerSuccession[];
	presenceTopics: string[];
	cursorTopics: string[];
}

export interface ForgetStoreOptions {
	/**
	 * The same Redis client the app stashes on `platform.redis` (a raw ioredis
	 * instance, or a client wrapper exposing one on `.redis`). Pass the wrapper
	 * to both only if Realtime supports the `key()` prefix on room keys.
	 * With raw-only Realtime versions, pass the raw instance to both. Opts the purge
	 * into the cluster-wide room-owner force-evict (atomic per-room script
	 * mirroring the realtime leave transition's successor rule, ownership
	 * checked in-script) and the presence-roster field erasure, both scoped to
	 * the purged tenant. Switches the resolved shape to {@link ForgetEnvelope}.
	 */
	redis?: unknown;
}

export interface ForgetStore {
	/**
	 * Erase a user across every composed store. Attempts all stores even if one
	 * fails, then rejects if any failed (so the realtime layer can surface the
	 * incomplete erasure for retry). Resolves to a per-store removal-count
	 * breakdown - or, when the store was built with `options.redis`, the
	 * envelope carrying owner successions and erased wire topics.
	 *
	 * On rejection the thrown error still carries `ownerSuccessions`,
	 * `presenceTopics` and `cursorTopics` for work that ALREADY committed before
	 * a sibling failed, plus `failures`, `failedStores` and `partialCounts`. The realtime layer
	 * announces those committed changes even on the failure path, because a
	 * retry re-drives only the failed work and would not re-report them.
	 *
	 * `tenantId` is `null` for the untenanted scope, or a string of at most 64
	 * characters from `[a-zA-Z0-9_.:-]` - domains and namespaced ids included.
	 * `/` is refused permanently: the scope is a prefix match on `@t/<id>/`,
	 * so allowing it would let tenant `a` and tenant `a/b` both match
	 * `@t/a/b/x`. A non-string throws rather than being coerced, because on an
	 * erasure path a silent miss is worse than a loud failure.
	 */
	purgeUser(
		tenantId: string | null,
		userId: string,
		cascade?: unknown
	): Promise<Record<string, number> | ForgetEnvelope>;
}

/**
 * Compose wired stores into one `{ purgeUser }`. Accepts a named map for a
 * labelled breakdown, or an array. Entries without a `purgeUser` are skipped.
 */
export function createForgetStore(
	stores: Record<string, ForgetableStore | null | undefined> | Array<ForgetableStore | null | undefined>,
	options?: ForgetStoreOptions
): ForgetStore;

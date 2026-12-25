import type { Platform } from 'svelte-adapter-uws';
import type { RedisClient } from './index.js';
import type { MetricsRegistry } from '../prometheus/index.js';
import type { CircuitBreaker } from '../shared/breaker.js';

export interface RedisPresenceOptions {
	/** Field in selected data for user dedup. @default 'id' */
	key?: string;
	/** Extract public fields from userData. @default identity */
	select?: (userData: any) => Record<string, any>;
	/** Heartbeat interval in ms (refresh TTL). @default 30000 */
	heartbeat?: number;
	/** TTL in seconds for presence hash entries. @default 90 */
	ttl?: number;
	/**
	 * Subscribe to `__keyevent@*__:expired` so a topic's local subscribers
	 * receive an empty `list` event the moment its presence hash expires.
	 * Catches the instance-died scenario where a sync-only observer would
	 * otherwise show stale data forever.
	 *
	 * Requires `CONFIG SET notify-keyspace-events Ex` (or any flagset
	 * including `K`/`E` and `x`) on the Redis server. If the psubscribe
	 * fails the failure is logged once and the rest of the tracker keeps
	 * working without the keyspace branch.
	 *
	 * @default false
	 */
	keyspaceNotifications?: boolean;
	/** Prometheus metrics registry. */
	metrics?: MetricsRegistry;
	/** Circuit breaker instance. */
	breaker?: CircuitBreaker;
}

/**
 * Wire shape clients see on `__presence:{topic}`. Mirrors the adapter's
 * bundled `createPresence` plugin so a single client decoder works for
 * both single-instance and cluster deployments.
 */
export type PresenceWireEvent =
	| { event: 'state'; data: Record<string, Record<string, any>> }
	| { event: 'diff'; data: { joins: Record<string, Record<string, any>>; leaves: Record<string, Record<string, any>> } }
	| { event: 'heartbeat'; data: string[] };

export interface PresenceMetricsSnapshot {
	/** Sum of unique-users-per-topic across all topics this instance is locally tracking. */
	totalOnline: number;
	/** Duration of the most recent heartbeat tick in milliseconds. */
	heartbeatLatencyMs: number;
	/** Cumulative count of stale fields removed by the heartbeat-driven cleanup script since startup. */
	staleCleanedTotal: number;
}

/**
 * Thrown by `join()` when the websocket closes during an async gap before
 * the join can commit. Server-side state is fully rolled back before the
 * throw. Catch on `err.code === 'WS_CLOSED'` rather than the class - the
 * same code is shared with `cursor.attach` and any future RPC-shaped
 * operation in this package.
 */
export class WsClosedError extends Error {
	name: 'WsClosedError';
	code: 'WS_CLOSED';
	operation: string;
	topic: string;
}

export interface RedisPresenceTracker {
	/**
	 * Add a connection to a topic's presence.
	 * Ignores `__`-prefixed topics. Idempotent.
	 *
	 * @throws {WsClosedError} (`err.code === 'WS_CLOSED'`) if the websocket
	 *   closes during one of the internal async gaps (subscribe, Redis eval,
	 *   snapshot fetch, ws.subscribe). Server state is rolled back before
	 *   the throw; callers do not need to compensate.
	 */
	join(ws: any, topic: string, platform: Platform): Promise<void>;

	/** Remove a connection from a specific topic, or all topics if omitted. */
	leave(ws: any, platform: Platform, topic?: string): Promise<void>;

	/** Send current presence list without joining. */
	sync(ws: any, topic: string, platform: Platform): Promise<void>;

	/** Get the current presence list for a topic. */
	list(topic: string): Promise<Record<string, any>[]>;

	/** Get the number of unique users present on a topic. */
	count(topic: string): Promise<number>;

	/**
	 * Snapshot of local presence health metrics. Synchronous; reads
	 * in-memory state only. The same numbers are exposed as Prometheus
	 * gauges (`presence_total_online`, `presence_heartbeat_latency_ms`)
	 * when a metrics registry is attached.
	 */
	metrics(): PresenceMetricsSnapshot;

	/**
	 * Drain the pending diff buffer synchronously. The diff buffer
	 * normally flushes on the next microtask after a join / leave /
	 * update; call this when a test or graceful-shutdown path needs
	 * the `diff` to land before the await chain continues.
	 */
	flushDiffs(): void;

	/** Clear all presence state. */
	clear(): Promise<void>;

	/** Stop heartbeat timer and Redis subscriber. */
	destroy(): void;

	/**
	 * Ready-made WebSocket hooks for zero-config presence.
	 *
	 * `subscribe` handles both regular topics (calls `join`) and `__presence:*`
	 * topics (calls `sync` so the client gets the current list immediately). It
	 * resolves to a denial when your subscribe hook refuses the room, so return
	 * its result when you wrap it.
	 * `message` answers a parsed `{ type: 'presence-snapshot', topic }` message
	 * with the current list, under the same rule.
	 * `unsubscribe` removes presence from a single topic when the client
	 * unsubscribes (requires core adapter v0.4.0+).
	 * `close` calls `leave`.
	 *
	 * @example
	 * ```js
	 * import { presence } from '$lib/server/presence';
	 * export const { subscribe, unsubscribe, close } = presence.hooks;
	 * ```
	 */
	hooks: {
		subscribe(ws: any, topic: string, ctx: { platform: Platform }): Promise<string | void>;
		message(ws: any, ctx: { data: any; platform: Platform }): void;
		unsubscribe(ws: any, topic: string, ctx: { platform: Platform }): Promise<void>;
		close(ws: any, ctx: { platform: Platform }): Promise<void>;
	};
}

/**
 * Create a Redis-backed presence tracker.
 */
export function createPresence(client: RedisClient, options?: RedisPresenceOptions): RedisPresenceTracker;

import type { Platform, WebSocket } from '#adapter';
import type { RedisClient, RedisClusterClient } from './index.js';
import type { MetricsRegistry } from '../prometheus/index.js';
import type { CircuitBreaker } from '../shared/breaker.js';

export type GroupRole = 'member' | 'admin' | 'viewer';

export interface RedisGroupOptions {
	/**
	 * Maximum members allowed. When full, `join()` returns `false` and
	 * `onFull` fires. Pass `Infinity` to disable the cap.
	 * @default 1_000_000
	 */
	maxMembers?: number;
	/** Initial group metadata. */
	meta?: Record<string, any>;
	/** Member entry TTL in seconds. Entries from crashed instances expire after this. @default 120 */
	memberTtl?: number;
	/** Minimum retention in milliseconds from this close. Longer closures take precedence. Omit for permanent closure.
	 * Use unique lifetime-specific names. Retire admission before close and drain handles on every worker before expiry.
	 * Once the marker expires, a new handle can join that name. */
	closedRetentionMs?: number;
	/**
	 * Synchronous admission hook, called before membership is installed.
	 * Return `false` to reject, a role to override the requested role, or
	 * `undefined` to accept it unchanged. Throwing also fails closed.
	 */
	onJoin?: (ws: WebSocket<any>, role: GroupRole) => GroupRole | false | void;
	/**
	 * Called after a member leaves, and after a join that others heard of was
	 * cancelled, but not for a visitor whom `onJoin` let in but who never
	 * became a member.
	 */
	onLeave?: (ws: WebSocket<any>, role: GroupRole) => void;
	/** Called when a join is rejected because the group is full. */
	onFull?: (ws: WebSocket<any>, role: GroupRole) => void;
	/** Called when the group is closed. */
	onClose?: () => void;
	/** Prometheus metrics registry. */
	metrics?: MetricsRegistry;
	/**
	 * Reject inbound group event envelopes larger than this many bytes BEFORE
	 * `JSON.parse` runs, and refuse to publish an outbound envelope past the
	 * same bound - every peer would drop it on receipt.
	 * @default 1048576
	 */
	maxEnvelopeBytes?: number;
	/** Circuit breaker instance. */
	breaker?: CircuitBreaker;
}

export interface RedisGroup {
	/** The group name. */
	readonly name: string;

	/** The resolved member cap, including the default when none was passed. */
	readonly maxMembers: number;

	/** Get group metadata from Redis. */
	getMeta(): Promise<Record<string, any>>;

	/** Set group metadata in Redis. */
	setMeta(meta: Record<string, any>): Promise<void>;

	/**
	 * Add a member. Returns true on success, false if refused, full, closed or cancelled by `leave()` or `destroy()`.
	 *
	 * Joining again without a role, or with the one the member has, changes
	 * nothing. With another role `onJoin` decides, and the member changes role
	 * without losing its place; when `onJoin` refuses, it keeps the old one.
	 *
	 * A join with the `platform` of the hook that decides this group's own topic
	 * belongs to the page and ends with its subscription. Any other join belongs
	 * to your code and lasts until `leave()` or the connection closes.
	 *
	 * With svelte-adapter-uws 0.6.0-next.98 and older, joining again changes
	 * nothing, and the page's unsubscribe ends every membership.
	 */
	join(ws: WebSocket<any>, platform: Platform, role?: GroupRole): Promise<boolean>;

	/** Remove a member. */
	leave(ws: WebSocket<any>, platform: Platform): Promise<void>;

	/**
	 * Broadcast to all members, or filter by role.
	 *
	 * Rejects when the encoded envelope exceeds `maxEnvelopeBytes`. The
	 * check runs BEFORE the local fan-out, so an oversized payload reaches
	 * nobody rather than delivering locally and to no peer - a split-brain
	 * only the sender can detect. The role-filtered envelope is the one
	 * measured, since it is the one that gets published.
	 */
	publish(platform: Platform, event: string, data?: any, role?: GroupRole): Promise<void>;

	/** Send to a single member (validates membership). */
	send(platform: Platform, ws: WebSocket<any>, event: string, data?: any): void;

	/** List members on this instance. */
	localMembers(): Array<{ ws: WebSocket<any>; role: GroupRole }>;

	/** Total member count across all instances. */
	count(): Promise<number>;

	/** Check if a ws is a member on this instance. */
	has(ws: WebSocket<any>): boolean;

	/** Dissolve the group, notify all members, clean up. */
	close(platform: Platform): Promise<void>;

	/** Stop the Redis subscriber and the heartbeat, and cancel joins in progress. Established members expire after `memberTtl`. */
	destroy(): void;

	/**
	 * Ready-made WebSocket hooks for zero-config group membership.
	 *
	 * `subscribe` auto-joins when the client subscribes to this group's internal
	 * topic `__group:{name}`, and resolves `false` when the group is full or
	 * closed. A client that leaves the group and joins it again within 250 ms
	 * joins when that time is over. It resolves `'RATE_LIMITED'` when the client
	 * left before its join was done, and `false` when `leave()` took it out.
	 *
	 * `__group:` is a registered plugin namespace, as for the adapter's groups
	 * plugin: the client subscribe reaches this hook without
	 * `allowSystemTopicSubscribe` and under an armed `authorizeWireSubscribe`
	 * gate, and it lands only when `join()` subscribed the socket.
	 * A member who subscribes again gets the member list again.
	 * `unsubscribe` auto-leaves when the client unsubscribes (requires core v0.4.0+).
	 * A membership of your own code stays.
	 * `close` leaves the group on disconnect.
	 *
	 * `subscribe` is marked as a plugin side effect, so exporting it as-is does
	 * not disarm an armed `authorizeWireSubscribe` server-grant gate for
	 * application topics. The gate is armed by default when the app exports
	 * `upgrade`; clients then join this group, and no other topic, without a
	 * decision of the app.
	 *
	 * @example
	 * ```js
	 * // src/hooks.ws.js
	 * import { lobby } from '#lib/server/lobby.js';
	 * export const { subscribe, unsubscribe, close } = lobby.hooks;
	 * ```
	 */
	hooks: {
		subscribe(ws: WebSocket<any>, topic: string, ctx: { platform: Platform }): Promise<false | 'RATE_LIMITED' | void>;
		unsubscribe(ws: WebSocket<any>, topic: string, ctx: { platform: Platform }): Promise<void>;
		close(ws: WebSocket<any>, ctx: { platform: Platform }): Promise<void>;
	};
}

/**
 * Create a Redis-backed broadcast group.
 */
export function createGroup(client: RedisClient | RedisClusterClient, name: string, options?: RedisGroupOptions): RedisGroup;

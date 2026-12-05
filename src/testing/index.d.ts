/**
 * Test utilities for svelte-adapter-uws-extensions.
 *
 * In-memory mocks for Redis, Postgres, Platform, and WebSocket that mirror
 * the real APIs closely enough to test extension-consuming code without
 * running any infrastructure, plus pass-throughs of the adapter's curated
 * wire-protocol helpers and userData slot constants so test code can assert
 * on the same shapes the production runtime produces.
 *
 * @module svelte-adapter-uws-extensions/testing
 */

import type { RedisClient } from '../redis/index.js';
import type { PgClient } from '../postgres/index.js';
import type { Platform } from 'svelte-adapter-uws';

export {
	esc,
	completeEnvelope,
	wrapBatchEnvelope,
	isValidWireTopic,
	createScopedTopic,
	collapseByCoalesceKey,
	resolveRequestId,
	createChaosState,
	WS_SUBSCRIPTIONS,
	WS_COALESCED,
	WS_SESSION_ID,
	WS_PENDING_REQUESTS,
	WS_STATS,
	WS_PLATFORM,
	WS_CAPS
} from 'svelte-adapter-uws/testing';

/** @deprecated Read request IDs through userData[WS_PLATFORM].requestId. */
export const WS_REQUEST_ID_KEY: '__adapter_uws_request_id__';

// - Mock Redis ---------------------------------------------------------------

export interface MockRedisClient extends RedisClient {
	/** Direct access to the string store (key -> value). */
	readonly _store: Map<string, string>;
	/** Direct access to sorted sets (key -> Array<{score, member}>). */
	readonly _sortedSets: Map<string, Array<{ score: number; member: string }>>;
	/** Direct access to hashes (key -> Map<field, value>). */
	readonly _hashes: Map<string, Map<string, string>>;
	/** True when constructed with `{ cluster: true }` (multi-slot hazard modeling). */
	readonly _cluster: boolean;
	/** Resolve a key's Redis Cluster hash slot. */
	_slotOf(key: string): number;
	/** Resolve a key's owning node index under the modeled cluster topology. */
	_nodeOf(key: string): number;
}

/**
 * Create an in-memory Redis client mock.
 *
 * Supports strings, hashes, sorted sets, pub/sub, pipelines, scan, the Redis
 * `TIME` command, and extension scripts. Install `fengari@0.1.5` as a devDependency
 * to run Lua scripts and Redis Functions against the mock keyspace. Its clock
 * follows the injectable runtime seam, so a deterministic harness can replay
 * TTLs and time-derived script output. Pass `{ cluster: true }` to model the
 * ioredis multi-slot pipeline hazard (a batch spanning more than one node
 * silently no-ops the off-node commands).
 */
export function mockRedisClient(
	keyPrefix?: string,
	options?: { cluster?: boolean; nodeCount?: number }
): MockRedisClient;

// - Mock Platform ------------------------------------------------------------

interface MockPlatformState {
	/** All `publish()` calls recorded as `{ topic, event, data, options }`. */
	published: Array<{ topic: string; event: string; data: any; options?: any }>;
	/** Batched publishes with their call-level compression option. */
	publishedBatches: Array<{ messages: Array<{ topic: string; event: string; data?: any; coalesceKey?: string; options?: any }>; options?: { compress?: boolean } }>;
	/** All `send()` calls recorded as `{ ws, topic, event, data, options }`. */
	sent: Array<{ ws: any; topic: string; event: string; data: any; options?: any }>;
	/** All `relayCoalesced()` calls recorded as `{ topic, event, data, coalesceKey }`, the key as the string the relay carries (`''` when none). Each returns `false`: no sibling is simulated. */
	relayedCoalesced: Array<{ topic: string; event: string; data?: unknown; coalesceKey: string }>;
	/** The installed `authorizeDelivery()` policy as `{ callback, options }`, or `null`. A second install throws, as on the adapter; `reset()` clears it. The mock delivers nothing, so it never calls the policy. */
	deliveryAuthorization: { callback: any; options?: any } | null;
	/** A UUID, distinct per mock. Writable, so a test can give two mocks one process id, as sibling workers share one. */
	processId: string;
	/** All `subscribe()` calls recorded as `{ ws, topic }`. Resolves `null` (allow) on valid topics, `'INVALID_TOPIC'` or `'RATE_LIMITED'` when refused. */
	subscribed: Array<{ ws: any; topic: string }>;
	/** All `unsubscribe()` calls recorded as `{ ws, topic }`. Returns `true` when the socket held the topic and `false` otherwise. */
	unsubscribed: Array<{ ws: any; topic: string }>;
	/** All `checkSubscribe()` calls recorded as `{ ws, topic, options }`. Resolves `null` (allow) by default. */
	/**
	 * Every `checkSubscribe` call, including the third argument. `options`
	 * is what distinguishes an OBSERVER lane (`{ requireGrant: true }` - may
	 * this connection SEE this topic) from a grant-establishing one; a mock
	 * that dropped it made that distinction untestable.
	 */
	checkedSubscribe: Array<{ ws: any; topic: string; options?: { requireGrant?: boolean } }>;
	/** Verdict `checkSubscribe` returns: `null` allows, a string denies. */
	checkSubscribeDenial: string | null;
	connections: number;
	requestId: string;
	/** The live W3C trace context. Defaults to `null`; reassign directly. */
	traceContext: { traceparent: string; tracestate?: string } | null;
	/**
	 * Structural trace surface. `enabled` defaults to `false`, an adapter
	 * with no tracing provider; set it to `true` before wrapping or activating
	 * to model one. `current()` answers `traceContext`, `run()` records into
	 * `traceOperations` and calls straight through, and `withContext()`
	 * records into `traceRestored`.
	 */
	trace: {
		enabled: boolean;
		current(): { traceparent: string; tracestate?: string } | null;
		extract(carrier: unknown): unknown;
		inject<T>(carrier: T, context?: { traceparent: string; tracestate?: string } | null): T;
		run<T>(name: string, options: { kind?: string; parent?: unknown; attributes?: Record<string, string | number | boolean> }, fn: (span: null) => T): T;
		withContext<T>(context: unknown, fn: () => T): T;
	};
	/** Every `trace.run()` call, as `{ name, options }`. */
	traceOperations: Array<{ name: string; options: { kind?: string; parent?: unknown; attributes?: Record<string, string | number | boolean> } }>;
	/** Every context handed to `trace.withContext()`. */
	traceRestored: unknown[];
	/** Mirrors the adapter default of 1 MB; reassign directly to test other caps. */
	maxPayloadLength: number;
	/**
	 * Framework-convention slot: svelte-realtime's auto-replay routing
	 * reads `platform.replay`. Defaults to `undefined`; tests that need to
	 * drive replay paths reassign it directly (`platform.replay = createReplay(...)`).
	 */
	replay?: unknown;
	/**
	 * Mirrors the adapter's resolved protection posture
	 * (`'normal' | 'elevated' | 'siege'`). Defaults to `'normal'`; reassign
	 * directly to drive posture transitions and assert the bus wraps forward
	 * the live value (`platform.protection = 'siege'`).
	 */
	protection: 'normal' | 'elevated' | 'siege';
	publish(topic: string, event: string, data?: any, options?: any): boolean;
	send(ws: any, topic: string, event: string, data?: any, options?: any): number;
	batch(messages: Array<{ topic: string; event: string; data?: any; options?: any }>): boolean[];
	publishBatched(messages: Array<{ topic: string; event: string; data?: any; coalesceKey?: string; options?: any }>, options?: { compress?: boolean }): void;
	subscribers(topic: string): number;
	subscribe(ws: any, topic: string): Promise<string | null>;
	unsubscribe(ws: any, topic: string): boolean;
	checkSubscribe(ws: any, topic: string, options?: { requireGrant?: boolean }): Promise<string | null>;
	/** Always returns 0 in the mock. Tests requiring backpressure simulation can override. */
	bufferedAmount(ws: any): number;
	/** Register a publish-rate listener. Returns an unsubscribe function. Drive callbacks via `_emitPublishRate(events)`. */
	onPublishRate(cb: (events: Array<{ topic: string; messagesPerSec: number; bytesPerSec: number }>) => void): () => void;
	/** Test-only: invoke every registered publish-rate listener with the given events. */
	_emitPublishRate(events: Array<{ topic: string; messagesPerSec: number; bytesPerSec: number }>): void;
	topic(t: string): {
		publish(event: string, data?: any, options?: any): boolean;
		created(data?: any, options?: any): boolean;
		updated(data?: any, options?: any): boolean;
		deleted(data?: any, options?: any): boolean;
		set(value?: any, options?: any): boolean;
		increment(amount?: number, options?: any): boolean;
		decrement(amount?: number, options?: any): boolean;
	};
	/** Clear recorded call logs, per-topic sequence counters, delivery authorization, and wire-subscribe authorization state. */
	reset(): void;
}

/** Adapter members plus the mock's recorders and configurable defaults. */
export interface MockPlatform extends Omit<Platform, keyof MockPlatformState>, MockPlatformState {}

/**
 * Create an in-memory Platform mock that records all publish/send calls.
 *
 * The publish and send members refuse what the adapter's platforms refuse,
 * with the same errors and before anything is recorded: a topic or event name
 * that cannot be framed, and a value with no JSON form (a BigInt, a cycle, a
 * function, a symbol, a `toJSON` that throws or returns undefined).
 * `publishBatched` and `publishWireBatch` record none of a batch with one
 * refused entry; `batch` and `sendWireBatch` record the entries ahead of it.
 * `request` rejects for a value `JSON.stringify` throws on.
 * Pass mock sockets in `sockets` to model live connections, including those
 * whose subscriptions are installed directly by a plugin.
 */
export function mockPlatform(options?: { sockets?: Iterable<MockWs> }): MockPlatform;

/** Every public Platform member name: the adapter's `PLATFORM_MEMBERS` from `svelte-adapter-uws/platform-contract`. */
export const PLATFORM_KEYS: ReadonlyArray<string>;

// - Mock WebSocket -----------------------------------------------------------

export interface MockWs<T extends Record<string, any> = Record<string, any>> {
	getUserData(): T;
	subscribe(topic: string): boolean;
	unsubscribe(topic: string): boolean;
	isSubscribed(topic: string): boolean;
	getTopics(): string[];
	send(data: string | ArrayBuffer | ArrayBufferView, isBinary?: boolean, compress?: boolean): number;
	cork(callback: () => void): this;
	getBufferedAmount(): number;
	/** Simulate socket close. After this, native socket operations throw. The user data remains available. */
	close(): void;
	/** Whether close() has been called. */
	readonly _closed: boolean;
	/** Currently subscribed topics. */
	readonly _topics: Set<string>;
}

/**
 * Create an in-memory WebSocket mock. Throws after close(), matching uWS behavior.
 */
export function mockWs<T extends Record<string, any> = Record<string, any>>(userData?: T): MockWs<T>;

// - Mock Postgres ------------------------------------------------------------

export interface MockPgClient {
	readonly pool: {};
	query(textOrObj: string | { text: string; values?: any[] }, values?: any[]): Promise<{ rows: any[]; rowCount: number }>;
	end(): Promise<void>;
	/** Get all stored rows (Postgres replay mock). */
	_getRows(): any[];
	/** Get sequence counters by topic (Postgres replay mock). */
	_getSeqCounters(): Map<string, number>;
	/** Held advisory locks (lock id -> holder connection id). */
	_getAdvisoryLocks(): Map<string, number>;
	/** Held row locks (kind + row key -> holder connection id). */
	_getRowLocks(): Map<string, number>;
	/** Registered LISTEN channels (channel -> set of listening clients). */
	_getChannelListeners(): Map<string, Set<any>>;
	/** Test helper: emit a NOTIFY on a channel to its registered listeners. */
	_notify(channel: string, payload?: string): void;
	/** Reset all state. */
	_reset(): void;
}

/**
 * Create an in-memory Postgres client mock.
 * Parses SQL to simulate the replay buffer table operations.
 */
export function mockPgClient(): MockPgClient;

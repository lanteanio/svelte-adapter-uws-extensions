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
import type { Platform, TopicPublishRate, WebSocket } from '#adapter';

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
} from '#adapter/testing';

/** @deprecated Read request IDs through userData[WS_PLATFORM].requestId. */
export const WS_REQUEST_ID_KEY: '__adapter_uws_request_id__';

// - Mock Redis ---------------------------------------------------------------

export type RedisCommandFaultKind = 'READONLY' | 'OOM' | 'NOSCRIPT' | 'DISCONNECT';

export interface RedisCommandFaultRule {
	/** Built-in Redis fault kind or a custom Error instance to reject with. */
	kind: RedisCommandFaultKind | Error;
	/** Number of matching commands to fail (default 1; pass Infinity to keep failing until cleared). */
	count?: number;
	/** Number of matching commands to allow before this rule fires (default 0). */
	after?: number;
	/** Restrict which commands match (lowercase names or predicate). Defaults by fault kind. */
	commands?: string[] | ((command: string, args: unknown[]) => boolean);
}

export interface RedisCommandFaultConfig {
	/** Probability in [0,1] that a write command fails with READONLY. */
	readonly?: number;
	/** Probability in [0,1] that a write command fails with OOM. */
	oom?: number;
	/** Probability in [0,1] that an evalsha or defined script command fails with NOSCRIPT. */
	noscript?: number;
	/** Probability in [0,1] that an operational command fails with a disconnect error (ECONNRESET). */
	disconnect?: number;
	/** Restrict which commands are eligible for probabilistic or hook faults. */
	match?: string[] | ((command: string, args: unknown[]) => boolean);
	/** Custom fault hook returning an Error to inject, or null/undefined to allow the command. */
	inject?: (command: string, args: unknown[]) => Error | null | undefined;
}

export type RedisCommandFaults =
	| RedisCommandFaultConfig
	| ((command: string, args: unknown[]) => Error | null | undefined);

export interface StoreFaultStats {
	/** Total number of injected faults. */
	injected: number;
	/** Injected fault counts grouped by kind. */
	byKind: Record<string, number>;
}

export interface MockRedisOptions {
	/** Model multi-master Redis Cluster slot topology and cross-slot pipeline no-ops. */
	cluster?: boolean;
	/** Number of cluster masters when `cluster` is true (default 3). */
	nodeCount?: number;
	/** Optional seeded fault engine for cross-instance pub/sub delivery. */
	faultEngine?: { plan(payload: unknown): Array<{ delayMs: number; payload: unknown }> };
	/** Optional command-level fault injection config or hook (READONLY, OOM, NOSCRIPT, DISCONNECT). */
	commandFaults?: RedisCommandFaults | null;
	/** Optional seeded RNG (`float()` or `u32()`) for probabilistic command faults. */
	faultRng?: { float(): number } | { u32(): number };
}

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
	/** Queue a deterministic command fault rule (one-shot by default). */
	_injectFault(spec: RedisCommandFaultKind | Error | RedisCommandFaultRule): void;
	/** Set, replace, or clear active probabilistic or hook command faults. */
	_setCommandFaults(faults: RedisCommandFaults | null): void;
	/** Clear all queued and active command faults. */
	_clearFaults(): void;
	/** Snapshot of how many command faults have been injected. */
	_faultStats(): StoreFaultStats;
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
 * silently no-ops the off-node commands). Pass `{ commandFaults }` or call
 * `_injectFault()` to inject deterministic `READONLY`, `OOM`, `NOSCRIPT`, or
 * `DISCONNECT` command failures.
 */
export function mockRedisClient(
	keyPrefix?: string,
	options?: MockRedisOptions
): MockRedisClient;

// - Mock Platform ------------------------------------------------------------

interface MockPlatformState {
	/** All `publish()` calls recorded as `{ topic, event, data, options }`. */
	published: Array<{ topic: string; event: string; data: any; options?: any }>;
	/** Batched publishes with their call-level compression option. */
	publishedBatches: Array<{ messages: Array<{ topic: string; event: string; data?: any; coalesceKey?: string; options?: any }>; options?: { compress?: boolean } }>;
	/** All `send()` calls recorded as `{ ws, topic, event, data, options }`. */
	sent: Array<{ ws: WebSocket<any>; topic: string; event: string; data: any; options?: any }>;
	/** All `relayCoalesced()` calls recorded as `{ topic, event, data, coalesceKey }`, the key as the string the relay carries (`''` when none). Each returns `false`: no sibling is simulated. */
	relayedCoalesced: Array<{ topic: string; event: string; data?: unknown; coalesceKey: string }>;
	/** The installed `authorizeDelivery()` policy as `{ callback, options }`, or `null`. A second install throws, as on the adapter; `reset()` clears it. The mock delivers nothing, so it never calls the policy. */
	deliveryAuthorization: { callback: any; options?: any } | null;
	/** The installed `observeDelivery()` callback, or `null`. A second install throws, as on the adapter; the returned function and `reset()` clear it. The mock delivers nothing, so it never calls the observer. */
	deliveryObserver: ((delivery: { topic: string; event: string; data: unknown; recipients: number }) => unknown) | null;
	/** A UUID, distinct per mock. Writable, so a test can give two mocks one process id, as sibling workers share one. */
	processId: string;
	/** All `subscribe()` calls recorded as `{ ws, topic }`. Resolves `null` (allow) on valid topics, `'INVALID_TOPIC'` or `'RATE_LIMITED'` when refused. */
	subscribed: Array<{ ws: WebSocket<any>; topic: string }>;
	/** All `unsubscribe()` calls recorded as `{ ws, topic }`. Returns `true` when the socket held the topic and `false` otherwise. */
	unsubscribed: Array<{ ws: WebSocket<any>; topic: string }>;
	/** All `checkSubscribe()` calls recorded as `{ ws, topic, options }`. Resolves `null` (allow) by default. */
	/**
	 * Every `checkSubscribe` call, including the third argument. `options`
	 * is what distinguishes an OBSERVER lane (`{ requireGrant: true }` - may
	 * this connection SEE this topic) from a grant-establishing one; a mock
	 * that dropped it made that distinction untestable.
	 */
	checkedSubscribe: Array<{ ws: WebSocket<any>; topic: string; options?: { requireGrant?: boolean; tap?: string; tapOnly?: boolean } }>;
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
		extract: Platform['trace']['extract'];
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
	/** Whether the worker takes traffic. Defaults to `true`; reassign directly to model startup or shutdown. */
	ready: boolean;
	publish(topic: string, event: string, data?: any, options?: any): boolean;
	send(ws: WebSocket<any>, topic: string, event: string, data?: any, options?: any): number;
	batch(messages: Array<{ topic: string; event: string; data?: any; options?: any }>): boolean[];
	publishBatched(messages: Array<{ topic: string; event: string; data?: any; coalesceKey?: string; options?: any }>, options?: { compress?: boolean }): void;
	subscribers(topic: string): number;
	subscribe(ws: WebSocket<any>, topic: string): Promise<string | null>;
	unsubscribe(ws: WebSocket<any>, topic: string): boolean;
	checkSubscribe(ws: WebSocket<any>, topic: string, options?: { requireGrant?: boolean; tap?: string; tapOnly?: boolean }): Promise<string | null>;
	/** Always returns 0 in the mock. Tests requiring backpressure simulation can override. */
	bufferedAmount(ws: WebSocket<any>): number;
	/** Register a publish-rate listener. Returns an unsubscribe function. Drive callbacks via `_emitPublishRate(events)`. */
	onPublishRate: Platform['onPublishRate'];
	/** Test-only: invoke every registered publish-rate listener. Omitted deliveriesPerSec defaults to zero. */
	_emitPublishRate(events: Array<Omit<TopicPublishRate, 'deliveriesPerSec'> & { deliveriesPerSec?: number }>): void;
	topic(t: string): {
		publish(event: string, data?: any, options?: any): boolean;
		created(data?: any, options?: any): boolean;
		updated(data?: any, options?: any): boolean;
		deleted(data?: any, options?: any): boolean;
		set(value?: any, options?: any): boolean;
		increment(amount?: number, options?: any): boolean;
		decrement(amount?: number, options?: any): boolean;
	};
	/** Clear recorded call logs, per-topic sequence counters, delivery authorization, the delivery observer, and wire-subscribe authorization state. */
	reset(): void;
}

/** Adapter members plus the mock's recorders and configurable defaults. */
export interface MockPlatform extends Omit<Platform, keyof MockPlatformState>, MockPlatformState {}

/**
 * Create an in-memory Platform mock that records all publish/send calls.
 *
 * The publish and send members refuse what the adapter's platforms refuse,
 * including a topic or event name that cannot be framed and a value with
 * no JSON form (a BigInt, a cycle, a function, a symbol, a `toJSON` that
 * throws or returns undefined).
 * `publishBatched` and `publishWireBatch` record none of a batch with one
 * refused entry. `batch` checks all topic and event types before delivery.
 * Older adapters can publish a prefix before rejecting a non-string name.
 * For serialization failures, `batch` and `sendWireBatch` record earlier entries.
 * `request` rejects for a value `JSON.stringify` throws on.
 * Pass mock sockets in `sockets` to model live connections, including those
 * whose subscriptions are installed directly by a plugin.
 */
export function mockPlatform(options?: { sockets?: Iterable<MockWs> }): MockPlatform;

/** Every public Platform member name: the active adapter's `PLATFORM_MEMBERS`. */
export const PLATFORM_KEYS: ReadonlyArray<string>;

// - Mock WebSocket -----------------------------------------------------------

export interface MockWs<T extends Record<string, any> = Record<string, any>> extends WebSocket<T> {
	cork(callback: () => void): this;
	/** Simulate socket close. After this, native socket operations except `close()` and `end()` throw. The user data remains available. */
	close(): void;
	/** Whether close() or end() has been called. */
	readonly _closed: boolean;
	/** Currently subscribed topics. */
	readonly _topics: Set<string>;
}

/**
 * Create an in-memory WebSocket mock. After close() or end(), native
 * operations throw, except close() and end(), which do nothing then.
 * end() refuses the close codes and reasons that the adapter refuses.
 * Sends and pings succeed. The socket has no peers (publish returns false)
 * and reports the loopback address 127.0.0.1 and port 0.
 */
export function mockWs<T extends Record<string, any> = Record<string, any>>(userData?: T): MockWs<T>;

// - Mock Postgres ------------------------------------------------------------

export type PgQueryFaultKind = '40001' | 'SERIALIZATION' | '40P01' | 'DEADLOCK' | 'DISCONNECT' | '57P01' | '57P03';

export interface PgQueryFaultContext {
	connId: number;
	inTx: boolean;
}

export interface PgQueryFaultRule {
	/** Built-in Postgres fault SQLSTATE/kind or a custom Error instance to reject with. */
	kind: PgQueryFaultKind | Error;
	/** Number of matching queries to fail (default 1; pass Infinity to keep failing until cleared). */
	count?: number;
	/** Number of matching queries to allow before this rule fires (default 0). */
	after?: number;
	/** Restrict which queries match (substring, RegExp, or predicate). Defaults by fault kind. */
	match?: string | RegExp | ((sql: string, values: unknown[], ctx: PgQueryFaultContext) => boolean);
}

export interface PgQueryFaultConfig {
	/** Probability in [0,1] that a data query fails with SQLSTATE 40001 (serialization failure). */
	serialization?: number;
	/** Probability in [0,1] that a mutating or locking query fails with SQLSTATE 40P01 (deadlock detected). */
	deadlock?: number;
	/** Probability in [0,1] that a query fails with a connection disconnect error (ECONNRESET). */
	disconnect?: number;
	/** Restrict which queries are eligible for probabilistic or hook faults. */
	match?: string | RegExp | ((sql: string, values: unknown[], ctx: PgQueryFaultContext) => boolean);
	/** Custom fault hook returning an Error to inject, or null/undefined to allow the query. */
	inject?: (sql: string, values: unknown[], ctx: PgQueryFaultContext) => Error | null | undefined;
}

export type PgQueryFaults =
	| PgQueryFaultConfig
	| ((sql: string, values: unknown[], ctx: PgQueryFaultContext) => Error | null | undefined);

export interface MockPgOptions {
	/** Optional seeded fault engine for cross-instance LISTEN/NOTIFY delivery. */
	faultEngine?: { plan(payload: unknown): Array<{ delayMs: number; payload: unknown }> };
	/** Optional query-level fault injection config or hook (40001, 40P01, DISCONNECT, 57P01, 57P03, or custom errors). */
	queryFaults?: PgQueryFaults | null;
	/** Optional seeded RNG (`float()` or `u32()`) for probabilistic query faults. */
	faultRng?: { float(): number } | { u32(): number };
}

export interface MockPgPoolConnection {
	query(textOrObj: string | { text: string; values?: any[] }, values?: any[]): Promise<{ rows: any[]; rowCount: number }>;
	release(error?: unknown): void;
}

export interface MockPgDedicatedClient {
	readonly _connId: number;
	on(event: string, fn: (...args: any[]) => void): this;
	removeListener(event: string, fn: (...args: any[]) => void): this;
	connect(): Promise<void>;
	query(textOrObj: string | { text: string; values?: any[] }, values?: any[]): Promise<{ rows: any[]; rowCount: number }>;
	end(): Promise<void>;
	_isOpen(): boolean;
}

export interface MockPgClient {
	readonly pool: { connect(): Promise<MockPgPoolConnection> };
	check(): Promise<{ serverVersionNum: number }>;
	connect(): Promise<MockPgPoolConnection>;
	createClient(): MockPgDedicatedClient;
	query(textOrObj: string | { text: string; values?: any[] }, values?: any[]): Promise<{ rows: any[]; rowCount: number }>;
	end(): Promise<void>;
	/** Get all stored rows (Postgres replay mock). */
	_getRows(): any[];
	/** Get sequence counters by topic (Postgres replay mock). */
	_getSeqCounters(): Map<string, number>;
	/** Held advisory locks (lock id -> holder connection id). */
	_getAdvisoryLocks(): Map<number | string, number>;
	/** Held row locks (kind + row key -> holder connection id). */
	_getRowLocks(): Map<string, number>;
	/** Registered LISTEN channels (channel -> set of listening clients). */
	_getChannelListeners(): Map<string, Set<any>>;
	/** Test helper: emit a NOTIFY on a channel to its registered listeners. */
	_notify(channel: string, payload?: string): void;
	/** Queue a deterministic query fault rule (one-shot by default). */
	_injectFault(spec: PgQueryFaultKind | Error | PgQueryFaultRule): void;
	/** Set, replace, or clear active probabilistic or hook query faults. */
	_setQueryFaults(faults: PgQueryFaults | null): void;
	/** Clear all queued and active query faults. */
	_clearFaults(): void;
	/** Snapshot of how many query faults have been injected. */
	_faultStats(): StoreFaultStats;
	/** Reset all state. */
	_reset(): void;
}

/**
 * Create an in-memory Postgres client mock.
 * Parses SQL to simulate the replay buffer table operations, advisory locks,
 * SKIP LOCKED row claims, LISTEN/NOTIFY, and optional deterministic query fault
 * injection (`40001`, `40P01`, `DISCONNECT`, `57P01`, `57P03`).
 */
export function mockPgClient(options?: MockPgOptions): MockPgClient;

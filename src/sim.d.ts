// Type declarations for the redis/postgres deterministic simulation backends
// (svelte-adapter-uws-extensions/sim).

import type { MockRedisClient, MockPgClient, RedisCommandFaults, PgQueryFaults } from './testing/index.js';

/** Seeded fault spec applied to a store's cross-instance delivery channel. */
export interface SimFaults {
	/** Probability in [0,1] that a relayed message is dropped. */
	drop?: number;
	/** Probability in [0,1] that a relayed message is re-delivered. */
	duplicate?: number;
	/** Probability in [0,1] that a relayed message has one byte flipped. */
	corrupt?: number;
	/** Fixed delay (ms) or a [min,max] range sampled per message. */
	delayMs?: number | [number, number];
	/** Probability in [0,1] that a message gets independent jitter (reorder). */
	reorder?: number;
	/** Cap on the sampled jitter window (ms). */
	maxJitterMs?: number;
}

/** A connected sim client (from the adapter's in-memory app). */
export interface SimClientFacade {
	readonly state: 'connecting' | 'open' | 'rejected' | 'closed';
	frames(): Array<{ payload: string | Uint8Array; isBinary: boolean }>;
	texts(): string[];
	json(): any[];
	send(obj: unknown): boolean;
	subscribe(topic: string, ref?: number | string): boolean;
	unsubscribe(topic: string): boolean;
	close(code?: number, reason?: string): void;
}

/** One instance's handle within a scenario. */
export interface SimRedisInstanceApi {
	connect(opts?: { headers?: Record<string, string>; query?: string }): SimClientFacade;
	clients(): SimClientFacade[];
	publish(topic: string, event: string, data?: unknown, options?: unknown): boolean;
	publishBatched(messages: unknown[], options?: { compress?: boolean }): void;
	/** The bus-wrapped platform (publishing through it relays cross-instance). */
	platform: any;
	/** The raw createTestServer platform. */
	rawPlatform: any;
	/** The replay tracker constructed against the shared client (when plugins includes 'replay'). */
	replay?: any;
	/** The presence tracker constructed against the shared client (when plugins includes 'presence'). */
	presence?: any;
}

export interface SimRedisApi {
	now(): number;
	instances: number;
	/** The ONE shared mock-redis client (inject faults or inspect store state directly). */
	client: MockRedisClient;
	instance(i: number): SimRedisInstanceApi;
	advance(rounds?: number): Promise<void>;
}

export interface SimRedisConfig {
	seed?: string;
	/** Number of server instances (default 2). */
	instances?: number;
	clients?: number;
	topics?: string[];
	steps?: number;
	startEpoch?: number;
	tz?: string;
	/** Redis pub/sub channel (default 'uws:sim'). */
	channel?: string;
	/** Faults applied to the per-instance client wire channel. */
	faults?: SimFaults;
	/** Faults applied to the cross-instance redis pub/sub relay. */
	relayFaults?: SimFaults;
	/** Seeded command faults applied to the shared Redis double during the scenario. */
	commandFaults?: RedisCommandFaults | null;
	/** Stateful plugins to wire per instance against the shared client. */
	plugins?: Array<'replay' | 'presence'>;
	/** Per-plugin options keyed by plugin name. */
	pluginOptions?: Record<string, any>;
	/** The createTestServer handler (merged with plugin hooks; plugin hooks win). */
	handler?: Record<string, any>;
	/**
	 * Client subscription policy of every instance, as the adapter's
	 * `websocket.authorizeWireSubscribe`. A `handler` with `upgrade` and no
	 * subscribe hook of its own needs server grants by default; plugin hooks do
	 * not decide. `false` makes every topic public.
	 */
	authorizeWireSubscribe?: boolean | 'strict';
	scenario?: (api: SimRedisApi, opts: { instances: number; clients: number; topics: string[] }) => void | Promise<void>;
	gitCommit?: string;
}

export interface SimPgInstanceApi {
	connect(opts?: { headers?: Record<string, string>; query?: string }): SimClientFacade;
	clients(): SimClientFacade[];
	platform: any;
	server: any;
	/** The replay tracker constructed against the shared client (when plugins includes 'replay'). */
	replay?: any;
}

export interface SimPgApi {
	now(): number;
	instances: number;
	/** The ONE shared mock-pg client (drive advisory locks / SKIP LOCKED claims through it). */
	client: MockPgClient;
	instance(i: number): SimPgInstanceApi;
	/** Emit a change across the cluster via pg_notify (every instance's bridge relays it). */
	notify(topic: string, event: string, data?: unknown): Promise<void>;
	advance(rounds?: number): Promise<void>;
	advanceTime(ms: number): Promise<void>;
}

export interface SimPgConfig {
	seed?: string;
	instances?: number;
	clients?: number;
	topics?: string[];
	steps?: number;
	startEpoch?: number;
	tz?: string;
	/** LISTEN/NOTIFY channel (default 'sim_changes'). */
	channel?: string;
	faults?: SimFaults;
	/** Faults applied to the cross-instance LISTEN/NOTIFY relay. */
	relayFaults?: SimFaults;
	/** Seeded query faults applied to the shared Postgres double during the scenario. */
	queryFaults?: PgQueryFaults | null;
	/** Stateful plugins to wire per instance against the shared client. */
	plugins?: Array<'replay'>;
	/** Per-plugin options keyed by plugin name. */
	pluginOptions?: Record<string, any>;
	handler?: Record<string, any>;
	/**
	 * Client subscription policy of every instance, as the adapter's
	 * `websocket.authorizeWireSubscribe`. A `handler` with `upgrade` and no
	 * subscribe hook of its own needs server grants by default; plugin hooks do
	 * not decide. `false` makes every topic public.
	 */
	authorizeWireSubscribe?: boolean | 'strict';
	scenario?: (api: SimPgApi, opts: { instances: number; clients: number; topics: string[] }) => void | Promise<void>;
	gitCommit?: string;
}

/** Known simulation violation categories (open to future categories). */
export type SimViolationCategory =
	| 'plugin-hook-failed'
	| 'subs.shape'
	| 'subs.bookkeeping'
	| 'subs.bookkeeping.missing'
	| 'cluster.state-divergence'
	| 'redis.replay.seq-regression'
	| 'steady.time-nonmonotonic'
	| 'steady.no-quiescence'
	| 'steady.delivery-nonmonotonic'
	| 'steady.starvation'
	| 'topic.zero-subscribers'
	| (string & {});

export interface SimResult {
	seed: string;
	gitCommit: string | null;
	config: Record<string, any>;
	steps: number;
	virtualTimeMs: number;
	/**
	 * Per-step auditor violations plus plugin hook failures and end-of-run
	 * passes, de-duplicated. Includes `plugin-hook-failed` (an unexpected
	 * throw or rejection from a requested plugin hook), `cluster.state-divergence`,
	 * `redis.replay.seq-regression`, the steady-state hypothesis categories
	 * (`steady.time-nonmonotonic`, `steady.no-quiescence`,
	 * `steady.delivery-nonmonotonic`, `steady.starvation`), and the terminal
	 * `topic.zero-subscribers`. A clean run is `[]`.
	 */
	invariantViolations: Array<{ category: SimViolationCategory; context: any }>;
	metrics: { instances: number; clients: number; framesDelivered: number };
	/** Per-instance client frames, sorted by instance. */
	clusterFrames: Array<{ instance: number; clients: any[][] }>;
	finalState: Array<{ instance: number; topicCounts: Record<string, number>; openConnections: number }>;
	/** True only on a replay result whose frames + state + metrics matched the reproducer. */
	reproduced?: boolean;
}

export function runRedisSim(config?: SimRedisConfig): Promise<SimResult>;
export function replayRedisSim(reproducer: SimResult): Promise<SimResult>;
export function runPgSim(config?: SimPgConfig): Promise<SimResult>;
export function replayPgSim(reproducer: SimResult): Promise<SimResult>;

/** One run's compact outcome within a swarm (fatals/uncaught are always 0 for
 *  the store-backed tier; the field is kept for cross-tier shape parity). */
export interface SimSwarmRun {
	seed: string;
	ok: boolean;
	faulted: boolean;
	fingerprint: string;
	violations: number;
	fatals: number;
	uncaught: number;
	violationCategories: SimViolationCategory[];
	reproduced: boolean | null;
}

export interface SimSwarmSummary {
	total: number;
	passed: number;
	failed: number;
	firstFailingSeed: string | null;
	failingSeeds: string[];
	faultMode: 'off' | 'on' | 'random';
	faulted: number;
	determinismChecks: number;
	determinismFailures: number;
	determinismFailingSeeds: string[];
	gitCommit: string | null;
	ok: boolean;
}

export interface SimSwarmResult {
	summary: SimSwarmSummary;
	runs: SimSwarmRun[];
}

export interface SimRedisSwarmConfig {
	/** Explicit seed list; takes precedence over count/startSeed. */
	seeds?: Array<string | number>;
	/** Number of consecutive integer seeds (default 50). */
	count?: number;
	/** First integer seed when using `count` (default 1). */
	startSeed?: number;
	/** Base SimRedisConfig applied to every run (`seed`/`relayFaults` overridden per run). */
	base?: SimRedisConfig;
	/** Fault-enablement: 'off' (default), 'on', or 'random' (per-seed seeded coin). */
	faultMode?: 'off' | 'on' | 'random';
	/** Fault profile layered onto the redis pub/sub relay when a run is faulted. */
	faultProfile?: SimFaults;
	faultProbability?: number;
	checkRatio?: number;
	gitCommit?: string;
	/**
	 * Called after each run. The swarm does not wait for a returned promise,
	 * but one that rejects before the swarm ends fails it like a throw.
	 */
	onResult?: (run: SimSwarmRun, index: number) => void;
}

export interface SimPgSwarmConfig {
	seeds?: Array<string | number>;
	count?: number;
	startSeed?: number;
	base?: SimPgConfig;
	faultMode?: 'off' | 'on' | 'random';
	/** Fault profile layered onto the LISTEN/NOTIFY relay when a run is faulted. */
	faultProfile?: SimFaults;
	faultProbability?: number;
	checkRatio?: number;
	gitCommit?: string;
	/**
	 * Called after each run. The swarm does not wait for a returned promise,
	 * but one that rejects before the swarm ends fails it like a throw.
	 */
	onResult?: (run: SimSwarmRun, index: number) => void;
}

export function runRedisSimSwarm(config?: SimRedisSwarmConfig): Promise<SimSwarmResult>;
export function runPgSimSwarm(config?: SimPgSwarmConfig): Promise<SimSwarmResult>;

export const DEFAULT_REDIS_SEED: string;
export const DEFAULT_PG_SEED: string;

// Convenience re-exports (the doubles and fault types the runners build on).
export { mockRedisClient, mockPgClient } from './testing/index.js';
export type {
	MockRedisClient, MockRedisOptions, MockPgClient, MockPgOptions,
	MockPgPoolConnection, MockPgDedicatedClient,
	RedisCommandFaults, RedisCommandFaultConfig, RedisCommandFaultRule, RedisCommandFaultKind,
	PgQueryFaults, PgQueryFaultConfig, PgQueryFaultRule, PgQueryFaultKind, PgQueryFaultContext,
	StoreFaultStats
} from './testing/index.js';

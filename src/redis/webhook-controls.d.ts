/**
 * Cluster-shared outbound-webhook delivery controls (first-attempt admission,
 * retry budget and endpoint ejection), backed by Redis. Cluster substitutes for
 * the adapter's in-process `createWebhookAdmission` / `createRetryBudget` /
 * `createWebhookBreaker`, with their options and members, implementing the
 * interfaces the adapter's `deliverWebhook` consumes as `hooks.admission`,
 * `hooks.budget` and `hooks.breaker`. Where the adapter's controls answer at
 * once, these answer asynchronously. In either token bucket, take() reserves
 * the unnamed slot until reset() clears all keys. reset('') replenishes its
 * allowance and preserves its slot. Named-only buckets expire when fully refilled.
 *
 * Pass all three controls directly to
 * `configureWebhooks({ admission, budget, breaker })`.
 *
 * @module svelte-adapter-uws-extensions/redis/webhook-controls
 */

import type { RedisClient, RedisClusterClient } from './index.js';

/** A first-attempt admission gate: one token bucket per destination, shared by
 * the fleet. The delivery path passes `<address>:<port>` for every address it
 * pinned the socket to. Its asynchronous take() implements the admission hook
 * accepted by the adapter's deliverWebhook. */
export interface WebhookAdmission {
	/** Consume one token of the destination's allowance, resolving to whether
	 * there was one. Rejects on a Redis error; the adapter's delivery admits on a
	 * rejected `take`, so a store outage fails open at the delivery layer and
	 * only a `false` refuses. */
	take(destination?: string): Promise<boolean>;
	/** The tokens a destination holds now. Reads only: a destination without a
	 * bucket has spent nothing and reports `capacity`, whether or not a slot is
	 * free for it. */
	tokensFor(destination?: string): Promise<number>;
	/** Hand one destination its full allowance back, or every destination's when
	 * called without an argument. */
	reset(destination?: string): Promise<void>;
}

/** A retry budget: one token bucket per endpoint (the webhook registration id),
 * shared by the fleet. */
export interface RetryBudget {
	/** Consume one token of the endpoint's budget, resolving to whether a retry
	 * may proceed. Rejects on a Redis error; the adapter's delivery retries on a
	 * rejected `take`, so a store outage fails open there as well. */
	take(key?: string): Promise<boolean>;
	/** The tokens an endpoint holds now. Reads only, as on the gate. */
	tokensFor(key?: string): Promise<number>;
	/** Hand one endpoint its full budget back, or every endpoint's when called
	 * without an argument. */
	reset(key?: string): Promise<void>;
}

/** An endpoint-ejection circuit breaker. `guard` throws when the key's circuit
 * is open; `success`/`failure` record the terminal delivery outcome and return
 * a promise that never rejects. */
export interface WebhookBreaker {
	/** Returns a one-shot release for a half-open probe that ends without a
	 * verdict, or a shared no-op while healthy. Releasing a probe leaves its
	 * elapsed cooldown and shared failure count intact. */
	guard(key?: string): () => void;
	success(key?: string): Promise<void>;
	failure(err: any, key?: string): Promise<void>;
	/** The key's circuit as this instance sees it. Reads only. `'broken'` stays
	 * the answer after `resetMs` until a `guard` lets the half-open probe
	 * through, as on the adapter. */
	stateOf(key?: string): 'healthy' | 'broken' | 'probing';
	/** Force one key back to healthy, clearing its shared failure count, or every
	 * key when called without an argument. Rejects on a Redis error. */
	reset(key?: string): Promise<void>;
}

/** Options for {@link createWebhookAdmission}: the adapter's
 * `WebhookAdmissionOptions`, with the fleet in place of the instance. */
export interface RedisWebhookAdmissionOptions {
	/** Max tokens per destination, any positive number (default 100). */
	capacity?: number;
	/** Continuous refill rate in tokens/second, zero or more (default 10). With
	 * 0 an allowance returns only through `reset`. */
	refillPerSec?: number;
	/** How many destinations hold an allowance at once across the fleet
	 * (default 1024). At the cap a new destination takes the slot of one whose
	 * bucket has refilled to full; if none has, it is refused rather than
	 * admitted untracked, which makes `maxKeys * capacity` a bound on the burst
	 * the fleet admits. Destinations that keep spending can therefore hold
	 * every slot. Redis admits a new destination as soon as a slot refills. The
	 * adapter backs off after a scan that found no free slot. */
	maxKeys?: number;
	/** Backend circuit breaker for Redis fault isolation (shared `createCircuitBreaker`). */
	breaker?: object;
}

/** Options for {@link createRetryBudget}: the adapter's `RetryBudgetOptions`,
 * with the fleet in place of the instance. */
export interface RedisRetryBudgetOptions {
	/** Max tokens per endpoint, any positive number (default 100). A retry costs
	 * one whole token, so a capacity below one allows none. */
	capacity?: number;
	/** Continuous refill rate in tokens/second, zero or more (default 10). With
	 * 0 a budget returns only through `reset`. */
	refillPerSec?: number;
	/** How many endpoints hold a budget at once across the fleet (default 1024).
	 * At the cap a new endpoint takes the slot of one whose bucket has refilled
	 * to full; if none has, its retry is refused rather than granted an
	 * untracked budget. Redis checks the refill score on every miss, so it
	 * can admit the endpoint during the in-process budget's scan backoff. */
	maxKeys?: number;
	/** Backend circuit breaker for Redis fault isolation (shared `createCircuitBreaker`). */
	breaker?: object;
}

/** Options for {@link createWebhookBreaker}: the adapter's
 * `WebhookBreakerOptions`. */
export interface RedisWebhookBreakerOptions {
	/** Combined fleet failures before an endpoint's circuit opens (default 5). */
	failureThreshold?: number;
	/** Ms an open circuit waits before allowing a half-open probe, zero or more
	 * (default 30000). The shared failure count is cleared by a success and
	 * expires `max(resetMs, 24 hours)` after the latest failure. */
	resetMs?: number;
	/** How many keys this instance tracks at once (default 1024), with the
	 * adapter's rule: at the cap a new key takes the slot of one with no failure
	 * since its last success, and when there is none it goes untracked and is
	 * never ejected on this instance, rather than an ejected endpoint being
	 * dropped. An untracked key's failures still count toward the shared count. */
	maxKeys?: number;
	/** Backend circuit breaker for Redis fault isolation (shared `createCircuitBreaker`). */
	breaker?: object;
}

/** Thrown by {@link createWebhookBreaker}'s `guard` when a key's circuit is open. */
export declare class WebhookCircuitOpenError extends Error {
	readonly code: 'WEBHOOK_CIRCUIT_OPEN';
}

/**
 * Create a Redis-backed first-attempt admission gate shared across the fleet -
 * the cluster substitute for the adapter's in-process `createWebhookAdmission`.
 * One continuously refilled token bucket per destination, on the Redis server's
 * clock, and one `maxKeys` bound for the whole fleet. Every gate on one client
 * key prefix shares one state and should be given the same options. Its two
 * keys share a Cluster slot so allocating a slot and enforcing maxKeys are atomic.
 */
export function createWebhookAdmission(client: RedisClient | RedisClusterClient, options?: RedisWebhookAdmissionOptions): WebhookAdmission;

/**
 * Create a Redis-backed retry budget shared across the fleet - the cluster
 * substitute for the adapter's in-process `createRetryBudget`, one continuously
 * refilled token bucket per endpoint. Every budget on one client key prefix
 * shares one state and should be given the same options.
 */
export function createRetryBudget(client: RedisClient | RedisClusterClient, options?: RedisRetryBudgetOptions): RetryBudget;

/**
 * Create a Redis-backed endpoint-ejection breaker shared across the fleet - the
 * cluster substitute for the adapter's in-process `createWebhookBreaker`.
 */
export function createWebhookBreaker(client: RedisClient | RedisClusterClient, options?: RedisWebhookBreakerOptions): WebhookBreaker;

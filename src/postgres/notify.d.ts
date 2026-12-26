import type { Platform } from '#adapter';
import type { PlatformContract } from '#adapter/platform-contract';
import type { PgClient } from './index.js';
import type { MetricsRegistry } from '../prometheus/index.js';
import type { CircuitBreaker } from '../shared/breaker.js';
import type { TraceContext } from '../shared/trace-context.js';

export interface NotifyEnvelope {
	topic: string;
	event: string;
	data?: unknown;
	/** Explicit restored context. Invalid/null explicitly suppresses carrier fallback. */
	traceContext?: TraceContext | null;
	/** W3C carrier fields accepted by the default parser and custom parsers. */
	traceparent?: string;
	tracestate?: string;
}

type GapTopics = readonly string[];
type GapTopicResult = GapTopics | Promise<GapTopics>;

export type NotifyBridgeOptions = NotifyBridgeSettings & (
	| {
		multiListener?: 'all';
		/**
		 * Select the topics to notify locally when LISTEN resumes, including
		 * the first success after failed startup. By default this covers all
		 * tracked application subscriptions and the 8192 most recently
		 * forwarded topics at each recovery. Pending rounds retain up to
		 * 16384 distinct forwarded topics through subsequent traffic and
		 * further recoveries. Without sendTo only the forwarding history is
		 * available. A first LISTEN without an earlier failure covers just
		 * the topics that connections already hold at that moment.
		 *
		 * An array replaces the default. A provider receives the deduplicated
		 * union of both lists and can filter it or return its own list.
		 * Use [] to disable notices.
		 */
		gapTopics?: GapTopics | ((topics: string[]) => GapTopicResult);
	}
	| {
		multiListener: 'advisory';
		lockId: number;
		/**
		 * Complete list of application topics across all workers. The leader
		 * calls the provider without arguments on every acquisition.
		 */
		gapTopics: GapTopics | (() => GapTopicResult);
	}
);

interface NotifyBridgeSettings {
	/** Receiving adapter's worker capabilities. Defaults to the active adapter's production contract. */
	platformContract?: PlatformContract;
	/** Postgres LISTEN channel name (1 to 63 ASCII identifier bytes). Required. */
	channel: string;

	/**
	 * Parse the notification payload into a publish call.
	 * Return null to skip the notification.
	 * Defaults to JSON.parse expecting `{ topic, event, data }`.
	 */
	parse?: (payload: string, channel: string) => NotifyEnvelope | null;

	/** Reconnect on connection loss. @default true */
	autoReconnect?: boolean;

	/** Reconnect baseline in ms; retries wait a jittered delay from this value up to twice it. @default 3000 */
	reconnectInterval?: number;

	/**
	 * `'all'` (default) - every replica opens its own LISTEN connection
	 * and forwards locally with `relay: false`. Recovery notices use
	 * `deliverReceived` where declared and otherwise `publish`. The reason
	 * is `'reconnect'`. Each bridge spaces rounds at least ten seconds apart.
	 * Bridges scanning the same platform object share successful notices
	 * for overlapping topics in a one-second hold. The reload window is
	 * 1 ms per open connection, clamped to 1000-2000 ms (default 1000 ms).
	 *
	 * `'advisory'` - every replica polls `pg_try_advisory_lock(lockId)`
	 * on a dedicated connection. The replica that wins the lock holds
	 * the LISTEN connection and forwards notifications *with* relay so
	 * the cross-instance pub/sub bus fans out to non-leader replicas.
	 * If the leader's connection drops, the lock auto-releases and the
	 * next poll on another replica picks it up. Requires `lockId` and `gapTopics`.
	 *
	 * Use `'advisory'` to avoid N LISTEN consumers in an N-replica
	 * deployment. Every contender still owns one dedicated database session. Use a direct or session-pooled DSN, never transaction pooling. The platform must be wrapped by a cross-instance bus
	 * (e.g. `createPubSubBus`) so non-leader replicas receive the
	 * leader's publishes.
	 *
	 * @default 'all'
	 */
	multiListener?: 'all' | 'advisory';

	/**
	 * Postgres advisory lock id. Required when `multiListener` is
	 * `'advisory'`. Choose a stable value across deployments (e.g.
	 * a CRC32 of a channel-scoped string).
	 */
	lockId?: number;

	/** ms between leader-election polls. @default 5000 */
	pollInterval?: number;

	/** Prometheus metrics registry. */
	metrics?: MetricsRegistry;
	/** Circuit breaker instance. */
	breaker?: CircuitBreaker;

	/**
	 * Reject inbound `NOTIFY` payloads larger than this many bytes before
	 * `JSON.parse` runs. Defends against a buggy or hostile trigger
	 * flooding the bridge with oversized payloads.
	 * @default 1048576 (1 MB)
	 */
	maxEnvelopeBytes?: number;

	/**
	 * When `false` (default), parsed envelopes addressed to `__`-prefixed
	 * topics are dropped before the publish call. Closes the
	 * NOTIFY-injection class where a foreign publisher (or hostile DBA)
	 * could otherwise inject forged `__signal:*` / `__rpc` /
	 * plugin-internal frames via `pg_notify`. Apps that legitimately
	 * bridge user-defined `__`-prefixed topics (rare) can opt back in
	 * via `allowSystemTopics: true`.
	 * @default false
	 */
	allowSystemTopics?: boolean;
}

export interface NotifyBridge {
	/**
	 * Await session setup before serving traffic. A healthy advisory follower resolves; connection/setup failures reject.
	 * While `init` runs and nothing answers at the database address, it waits instead and reports that once; with
	 * `autoReconnect: false` it rejects.
	 * Each new session must receive a probe notification sent through the client's query route while it is idle, before
	 * any LISTEN or advisory lock; otherwise startup rejects with a `ConnectionError` whose code is
	 * `PG_NOTIFY_SESSION_UNSTABLE` (a transaction- or statement-pooling proxy, a query route that reaches another database,
	 * or a read-only query route). One five-second deadline covers sending and receiving the probe. Concurrent calls share startup.
	 * In 'all' mode, activating a replacement platform preserves pending recovery and its deadline.
	 */
	activate(platform: Platform): Promise<void>;

	/** Await timer cancellation and session closure. Owned PgClient.end() calls this before closing its pool. */
	deactivate(): Promise<void>;
}

/**
 * Create a Postgres LISTEN/NOTIFY bridge.
 */
export function createNotifyBridge(client: PgClient, options: NotifyBridgeOptions): NotifyBridge;

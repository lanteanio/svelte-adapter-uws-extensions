/** Localizable notice metadata. Application catalogs own the translated text. */
export interface DegradationNotice {
	/** Application catalog key using only ASCII letters, digits, `.`, `_`, or `-`; at most 128 UTF-8 bytes. Unknown keys use `bannerCopy`, then the application's generic localized fallback. */
	messageKey?: string;
	/** Plain interpolation object: at most 64 entries, 1024 UTF-8 bytes per string, and 4096 bytes serialized. Numbers must be finite. */
	messageParams?: Record<string, string | number | boolean | null>;
	/** Optional source-English fallback notice. Well-formed plain text containing a non-ignorable letter or number, at most 2048 UTF-8 bytes, without control/format characters or line breaks; ZWNJ/ZWJ may accompany text. Render as text. */
	bannerCopy?: string;
}

/**
 * The precomputed client mitigation broadcast when a failure class degrades.
 * Other fields pass through to clients unchanged. The envelope travels as
 * JSON: it must serialize to a JSON object without cycles or `BigInt` values,
 * and no object in it may have a `__proto__`, `constructor` or `prototype` key.
 * The policy and every receiving Redis bus apply the same checks.
 */
export interface Mitigation extends DegradationNotice {
	/** Stream topics to treat as unavailable while degraded (at most 256 entries, each at most 256 UTF-16 code units like a topic). */
	streams?: string[];
	/** RPC paths to treat as unavailable while degraded (at most 256 entries, each at most 256 UTF-16 code units). */
	rpcs?: string[];
	/** How long (ms) the client should hold off before retrying. */
	retryAfterMs?: number;
}

/** The optional recovery hint broadcast when the failure class recovers. The same envelope rules as `Mitigation` apply. */
export interface RecoveryHint extends DegradationNotice {
	/** The client should refetch affected streams. */
	refetch?: boolean;
	/** The client should clear any local cache for the affected data. */
	clearCache?: boolean;
}

export interface DegradationTransition {
	from: string;
	to: string;
}

export interface DegradationSpec {
	/**
	 * The envelope broadcast on degrade - a static mitigation, or a function of the
	 * breaker transition for dynamic policies.
	 */
	mitigation?: Mitigation | ((transition: DegradationTransition) => Mitigation | null);
	/**
	 * De-herd window (ms) for the degraded push. Default `min(retryAfterMs / 4, 5000)`
	 * when the mitigation sets `retryAfterMs`, else 0 (no jitter). Max 60000.
	 */
	jitterMs?: number;
	/** Optional envelope broadcast on recover. */
	recovery?: RecoveryHint | ((transition: DegradationTransition) => RecoveryHint | null);
	/** De-herd window (ms) for the recovered push. Max 60000. */
	recoveryJitterMs?: number;
}

export interface DegradationPolicy {
	/** Resolve the degraded mitigation + its de-herd window for a transition. */
	onDegraded(transition: DegradationTransition): { mitigation: Mitigation; jitterMs: number } | null;
	/** Resolve the recovery hint + its de-herd window for a transition. */
	onRecovered(transition: DegradationTransition): { recovery: RecoveryHint; jitterMs: number } | null;
}

/**
 * Create a degradation policy. Pass it to `createPubSubBus(client, { breaker,
 * degradationPolicy })`: on a breaker transition the bus ships the resolved envelope on
 * the `degraded` / `recovered` system event, de-herded with the resolved jitter window
 * so the clients' resulting retries spread across the cooldown instead of spiking at t+0.
 */
export function createDegradationPolicy(spec?: DegradationSpec): DegradationPolicy;

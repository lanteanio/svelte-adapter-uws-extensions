import type { MetricsRegistry } from './prometheus/index.js';

export interface CapabilityCookieOptions {
	/** HMAC secret. At least 16 characters and 8 distinct characters; use a cryptographically generated key. */
	secret: string;
	/** Cookie lifetime in seconds, at least 1. @default 300 */
	ttlSeconds?: number;
	/** Maximum tolerated future `issuedAt` clock skew during verification, in milliseconds. @default 30000 */
	maxClockSkewMs?: number;
	/**
	 * A second secret that is accepted but never signs; the same strength checks
	 * as secret apply. Rotate in three steps, each on every server before the
	 * next one starts: `{ secret: old, previousSecret: new }`, then
	 * `{ secret: new, previousSecret: old }`, then `{ secret: new }` after
	 * `ttlSeconds` plus `maxClockSkewMs`.
	 */
	previousSecret?: string;
	/**
	 * Defaults to `__Host-svti-capability` when secure at path `/`, otherwise `svti-capability`.
	 * Set `cookieName: 'sauws_cap'` on issuers and verifiers to keep the next.66 name during rollout.
	 * Both `__Secure-` and `__Host-` require secure. `__Host-` also requires path `/`.
	 */
	cookieName?: string;
	/** Set the `Secure` attribute. @default true */
	secure?: boolean;
	/**
	 * SameSite policy, matched case-insensitively and emitted in canonical
	 * casing - `'lax'` works and is sent as `SameSite=Lax`. Only the three
	 * RFC 6265 values are accepted. `None` requires `secure: true`.
	 * @default 'Lax'
	 */
	sameSite?: 'Strict' | 'Lax' | 'None' | (string & {});
	/** Cookie path. @default '/' */
	path?: string;
	/**
	 * Prometheus metrics registry. Registers
	 * `capability_cookie_misses_total{reason}` with reasons `missing` (cookie
	 * absent while `required`) and `invalid` (cookie presented but failed to
	 * verify - bad signature, malformed, expired, or future-dated). Expired is
	 * deliberately not its own reason; expired and unauthentic cookies share
	 * the same admission failure signal.
	 */
	metrics?: MetricsRegistry;
}

export interface CapabilityCookieVerifyOptions {
	/** When true, an absent cookie fails verification. @default false */
	required?: boolean;
}

export interface CapabilityCookie {
	/** Set the capability cookie on a fresh page response. */
	issue(event: any, response: any): void;
	/** Issue a fresh capability nonce, including when refreshing a legacy cookie. */
	refresh(event: any, response: any): void;
	/**
	 * Validate a presented `Cookie` header value. Accepts a cookie signed by the
	 * current or previous secret (rotation window). Up to eight well-formed
	 * candidates are checked. A missing cookie passes unless required.
	 * An invalid cookie always fails if no checked candidate verifies.
	 */
	verify(cookieHeader: string | null | undefined, opts?: CapabilityCookieVerifyOptions): boolean;
}

/**
 * Build a capability-cookie issuer/verifier. HMAC of `nonce | issuedAt | salt`
 * via `node:crypto`; no Redis dependency.
 */
export function capabilityCookie(options: CapabilityCookieOptions): CapabilityCookie;

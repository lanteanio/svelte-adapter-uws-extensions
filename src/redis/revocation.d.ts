import type {
	RevocationOptions, RevocationRegistry, RevocationErrorCode as LocalRevocationErrorCode
} from '#adapter/plugins/revocation';
import type { RedisClient, RedisClusterClient } from './index.js';

export interface RedisRevocationOptions<UserData> extends RevocationOptions<UserData> {
	/** Secret with at least 32 cryptographically random bytes, shared by every participating worker. */
	secret: Uint8Array;
	/** Stable, unique worker slot. A replacement using the same id ends the previous owner, whose identified sockets close with 1012. */
	workerId: string;
	/** Durable stream and HMAC domain. Default 'default'. */
	namespace?: string;
	/** Stream capacity (1..1000000). Default 10000. */
	maxEvents?: number;
	/** Maximum registered worker slots (1..65536). Default 128. */
	maxWorkers?: number;
	/** Poll interval in milliseconds. Default 100. */
	pollIntervalMs?: number;
	/** Maximum number of distinct identities retained locally for live sockets and holds. A further one closes with 1013. Default 10000. */
	maxTracked?: number;
	/** Local reverse-index retention after a recoverable close. Set to at least the presence grace period. Defaults to windowMs. */
	holdWindowMs?: number;
	/** Enumerate locally held identities when holds can outlive the worker or predate installation of its hooks. Bounded by maxTracked. */
	heldIdentities?: () => Iterable<string>;
}

export type RevocationErrorCode = LocalRevocationErrorCode | 'transport_unavailable' | 'configuration_mismatch'
	| 'worker_capacity' | 'stream_capacity' | 'worker_replaced' | 'history_gap' | 'closed';
export class RevocationError extends Error {
	readonly code: RevocationErrorCode;
	constructor(code: RevocationErrorCode);
}

export interface RedisRevocationRegistry<UserData> {
	/**
	 * `open` returns `false` when it closed the socket: with 4403 for a revoked identity, with 1013
	 * (the client retries) while this worker has not caught up or tracks `maxTracked` identities.
	 */
	hooks: RevocationRegistry<UserData>['hooks'];
	/** Register and process the current stream high-water mark before serving authenticated opens. After Redis lost history it registers again. Rejects with `closed` once another process took the `workerId`. */
	ready(): Promise<void>;
	/** Close local matches and durably append the command. Returns the local count. Remote workers acknowledge independently. */
	revoke(...args: Parameters<RevocationRegistry<UserData>['revoke']>): Promise<number>;
	/** Stop polling, close remaining tracked identities with 1012 and retire the durable worker slot. */
	destroy(): Promise<void>;
}

export function createRevocation<UserData = unknown>(
	client: RedisClient | RedisClusterClient, options: RedisRevocationOptions<UserData>
): RedisRevocationRegistry<UserData>;

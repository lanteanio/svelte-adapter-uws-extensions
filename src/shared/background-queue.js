import { clearIntervalTimer, clearTimer, microtask, monotonicNow, randomUuid, setIntervalTimer, setTimer } from './runtime.js';
import { evalCached } from './eval-cached.js';
import { LEASE_RELEASE_SCRIPT } from './lease-scripts.js';
import { onPgShutdown } from '../postgres/_client-lifecycle.js';
import { emitRegisteredFailure } from './diagnostic.js';
import { EXTENSIONS_ERROR_IDS } from '../error-registry.js';

const SAMPLE_MS = 1000;
const DEADLINE_MS = 1500;
const LEASE_MS = 5000;
const MAX_SAMPLE_RETRY_MS = 30_000;

// Each sampled queue has one owner across processes. Producers on the same
// registry aggregate locally, so independent tables do not overwrite each other.
function sampleQueue(background, backend, onSnapshot) {
	let stopped = false;
	let flight = null;
	let generation = 0;
	let expiry = null;
	let sampled = false;
	let retryAt = 0;
	let retryMs = SAMPLE_MS;
	function clearSnapshot() {
		if (!sampled) return;
		background.queue(0, 0);
		onSnapshot?.(null);
		sampled = false;
	}
	function failed(error) {
		if (stopped || !backend.reportFailure) return;
		const first = retryAt === 0;
		retryMs = Math.min(MAX_SAMPLE_RETRY_MS, retryMs * 2);
		retryAt = monotonicNow() + retryMs;
		if (first) backend.reportFailure(error);
	}
	function lost() {
		generation++;
		clearTimer(expiry);
		expiry = null;
		clearSnapshot();
	}
	async function tick() {
		if (stopped || flight || (retryAt !== 0 && monotonicNow() < retryAt)) return flight;
		const expected = generation;
		flight = (async () => {
			let timer;
			let expired = false;
			const current = () => !stopped && expected === generation;
			const pending = Promise.resolve().then(() => current() ? backend.read(lost, current) : null);
			try {
				const deadline = new Promise((resolve) => {
					timer = setTimer(() => { expired = true; lost(); resolve(null); }, DEADLINE_MS);
					timer?.unref?.();
				});
				const result = await Promise.race([pending, deadline]);
				if (expired) {
					failed(new Error('PostgreSQL background queue sample timed out'));
					// Retain this flight until its underlying work and close settle.
					// A hung driver may disable metrics, never accumulate waiters.
					await Promise.allSettled([pending, backend.close()]);
					return;
				}
				if (stopped || expected !== generation) return;
				retryAt = 0;
				retryMs = SAMPLE_MS;
				if (!result || (result.validUntil !== undefined && monotonicNow() >= result.validUntil)) {
					clearTimer(expiry);
					expiry = null;
					clearSnapshot();
					return;
				}
				const count = Number(result.queued);
				const oldest = Number(result.oldest);
				const observed = Number(result.observed);
				background.queue(count, count > 0 && result.oldest != null && Number.isFinite(oldest) ? Math.max(0, observed - oldest) / 1000 : 0);
				sampled = true;
				onSnapshot?.(result);
				clearTimer(expiry);
				const lifetime = result.validUntil === undefined ? SAMPLE_MS + DEADLINE_MS : Math.max(0, result.validUntil - monotonicNow());
				expiry = setTimer(lost, lifetime);
				expiry?.unref?.();
			} catch (error) {
				failed(error);
				lost();
				await backend.close();
			} finally {
				clearTimer(timer);
			}
		})().finally(() => { flight = null; });
		return flight;
	}
	const timer = setIntervalTimer(() => { tick().catch(() => {}); }, SAMPLE_MS);
	timer?.unref?.();
	microtask(() => { tick().catch(() => {}); });
	return {
		stop() {
			if (stopped) return Promise.resolve();
			stopped = true;
			clearIntervalTimer(timer);
			lost();
			try { return Promise.resolve(backend.close()).catch(() => {}); }
			catch { return Promise.resolve(); }
		}
	};
}

// Renew a database-clock lease instead of holding a connection between samples.
// A sampler that dies loses eligibility after LEASE_MS. A late reply cannot
// extend the previous owner's local gauge beyond its original grant.
export function samplePgBackgroundQueue(client, table, text, ready, background, onSnapshot = undefined) {
	const token = randomUuid();
	const leases = table + '_sampler';
	let owns = false;
	async function close() {
		if (!owns) return;
		owns = false;
		try {
			await client.query({ text: `DELETE FROM ${leases} WHERE slot = 1 AND owner = $1::uuid`, values: [token], query_timeout: DEADLINE_MS });
		} catch { /* The lease also expires if the connection has already closed. */ }
	}

	let stop = () => Promise.resolve();
	let off;
	// Registration can refuse a closing client; do it before any timer starts.
	try { off = onPgShutdown(client, () => stop()); }
	catch (error) { background.stop(); throw error; }
	let sampler;
	try {
		sampler = sampleQueue(background, {
			close,
			reportFailure(error) {
				emitRegisteredFailure(EXTENSIONS_ERROR_IDS.POSTGRES_BACKGROUND_QUEUE_SAMPLE, { error, redact: true });
			},
			async read(lost, valid) {
				await ready();
				if (!valid()) return null;
				const connection = await client.connect();
				let error;
				try {
					if (!valid()) return null;
					const started = monotonicNow();
					const election = await connection.query({
						text: `INSERT INTO ${leases} AS lease (slot, owner, expires_at)
						       VALUES (1, $1::uuid, statement_timestamp() + $2 * interval '1 millisecond')
						       ON CONFLICT (slot) DO UPDATE SET owner = EXCLUDED.owner, expires_at = EXCLUDED.expires_at
						       WHERE lease.owner = EXCLUDED.owner OR lease.expires_at <= statement_timestamp()
						       RETURNING slot`,
						values: [token, LEASE_MS], query_timeout: DEADLINE_MS
					});
					owns = election.rowCount === 1;
					if (!owns || !valid()) return null;
					const { rows } = await connection.query({ text, query_timeout: DEADLINE_MS });
					return rows[0] ? { ...rows[0], validUntil: started + LEASE_MS } : null;
				} catch (cause) {
					error = cause;
					throw cause;
				} finally {
					connection.release(error);
					if (!valid()) await close();
				}
			}
		}, onSnapshot);
	} catch (error) {
		off();
		background.stop();
		throw error;
	}
	const stopSampler = sampler.stop;
	stop = sampler.stop = () => { off(); return stopSampler(); };
	return sampler;
}

const REDIS_DLQ_METRICS_SCRIPT = `-- DLQ_BACKGROUND_METRICS svti:background-dlq-metrics
pcall(redis.replicate_commands)
local owner = redis.call('GET', KEYS[1])
if owner and owner ~= ARGV[1] then return {0} end
redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2])
local t = redis.call('TIME')
local observed = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local cutoff = '-inf'
if tonumber(ARGV[3]) > 0 then cutoff = '(' .. (observed - tonumber(ARGV[3])) end
local count = redis.call('ZCOUNT', KEYS[2], cutoff, '+inf')
local oldest = redis.call('ZRANGEBYSCORE', KEYS[2], cutoff, '+inf', 'WITHSCORES', 'LIMIT', 0, 1)
return {1, count, oldest[2] or 0, observed}
`;

/** The lease and ordered DLQ index share the {dlq} cluster slot. */
export function sampleRedisBackgroundQueue(client, orderKey, ttlMs, background) {
	const token = randomUuid();
	const leaseKey = client.key('dlq:metrics-owner:{dlq}');
	const redis = client.redis;
	return sampleQueue(background, {
		close: () => evalCached(redis, LEASE_RELEASE_SCRIPT, 1, leaseKey, token),
		async read() {
			const started = monotonicNow();
			const result = await evalCached(redis, REDIS_DLQ_METRICS_SCRIPT, 2, leaseKey, orderKey, token, LEASE_MS, ttlMs);
			if (Number(result[0]) !== 1) return null;
			return { queued: result[1], oldest: result[2], observed: result[3], validUntil: started + LEASE_MS };
		}
	});
}

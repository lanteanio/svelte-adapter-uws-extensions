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

/** Sample PostgreSQL through one confirmed, session-stable advisory owner. */
export function samplePgBackgroundQueue(client, table, text, ready, background, onSnapshot = undefined) {
	let entry = null;
	let closing = null;
	// A timeout can end the observer's wait while its PostgreSQL pool checkout
	// is still pending. Keep ownership of that checkout until it actually
	// settles, and release a late socket without issuing a stale probe.
	let announcing = null;
	function announce(current, channel, nonce) {
		announcing = (async () => {
			const sender = await client.connect();
			let failure;
			try {
				if (entry === current && !current.failed) await sender.query({
					text: 'SELECT pg_notify($1, $2)', values: [channel, nonce], query_timeout: DEADLINE_MS
				});
			} catch (error) {
				failure = error;
				throw error;
			} finally { sender.release(failure); }
		})().finally(() => { announcing = null; });
		return announcing;
	}
	function close() {
		if (closing) return closing;
		const current = entry;
		entry = null;
		if (!current) return Promise.resolve();
		current.fail();
		closing = Promise.resolve().then(() => current.connection.end()).catch(() => {}).finally(() => {
			current.connection.removeListener?.('error', current.fail);
			current.connection.removeListener?.('end', current.fail);
			closing = null;
		});
		return closing;
	}
	function wait(current, promise) {
		return Promise.race([promise, current.ended]);
	}

	async function confirm(current) {
		const connection = current.connection;
		const channel = 'svti_bg_probe_' + randomUuid().replace(/-/g, '');
		const nonce = randomUuid();
		let received;
		const arrival = new Promise((resolve) => { received = resolve; });
		const onNotification = (message) => {
			if (message.channel === channel && message.payload === nonce) received();
		};
		connection.on('notification', onNotification);
		const controller = new AbortController();
		const cancelled = new Promise((resolve, reject) => {
			controller.signal.addEventListener('abort', () => reject(new Error('background queue session probe timed out')), { once: true });
		});
		cancelled.catch(() => {});
		const deadline = setTimer(() => controller.abort(), DEADLINE_MS);
		deadline?.unref?.();
		try {
			await wait(current, connection.query({ text: `LISTEN "${channel}"`, query_timeout: DEADLINE_MS }));
			// A query on the listening connection cannot establish session
			// stability through a transaction-pooling proxy. Send while idle.
			await wait(current, announce(current, channel, nonce));
			await wait(current, Promise.race([arrival, cancelled]));
			if (current.failed || entry !== current) throw new Error('background queue owner ended');
			await wait(current, connection.query({ text: `UNLISTEN "${channel}"`, query_timeout: DEADLINE_MS }));
		} finally {
			clearTimer(deadline);
			controller.abort();
			connection.removeListener('notification', onNotification);
		}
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
				if (closing) await closing;
				if (announcing && !entry) return null;
				await ready();
				if (!valid()) return null;
				if (!entry) {
					const connection = client.createClient();
					let rejectEnded;
					const ended = new Promise((resolve, reject) => { rejectEnded = reject; });
					ended.catch(() => {});
					const current = { connection, ended, failed: false, owner: false, fail: null };
					current.fail = () => {
						if (current.failed) return;
						current.failed = true;
						rejectEnded(new Error('background queue owner ended'));
						lost();
					};
					connection.on('error', current.fail);
					connection.on('end', current.fail);
					entry = current;
					await wait(current, connection.connect());
					if (!valid() || current.failed) throw new Error('background queue owner ended');
					await confirm(current);
				}
				const current = entry;
				if (!current || current.failed || !valid()) throw new Error('background queue owner ended');
				if (!current.owner) {
					const result = await wait(current, current.connection.query({
						text: 'SELECT pg_try_advisory_lock(1937134698, $1::regclass::oid::integer) AS acquired',
						values: [table], query_timeout: DEADLINE_MS
					}));
					if (entry !== current || current.failed) throw new Error('background queue owner ended');
					current.owner = result.rows[0]?.acquired === true;
					if (!current.owner) return null;
				}
				// The lock is session-scoped and non-reentrant here: it is acquired
				// once, never once per scrape, and closing releases it completely.
				const result = await wait(current, current.connection.query({ text, query_timeout: DEADLINE_MS }));
				if (entry !== current || current.failed) throw new Error('background queue owner ended');
				return result.rows[0] ?? null;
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

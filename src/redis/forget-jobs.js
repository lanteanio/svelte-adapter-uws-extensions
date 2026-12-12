/** Durable erasure jobs with server-clock leases and cancellation fences. */
import { withBreaker } from '../shared/breaker.js';
import { needsClusterTag } from '../shared/cluster.js';
import { keepClientCommandDataOutOfErrors, rethrowWithoutCommandData } from '../shared/command-errors.js';
import { evalCached } from '../shared/eval-cached.js';
import { setIntervalTimer, clearIntervalTimer } from '../shared/runtime.js';
import { emitRegisteredFailure } from '../shared/diagnostic.js';
import { EXTENSIONS_ERROR_IDS } from '../error-registry.js';
import { defineOptions, option } from '../shared/options.js';
import { FORGET_JOBS_SCRIPT } from './forget-jobs/lua.js';

const validateOptions = defineOptions({
	factory: 'createForgetJobStore', label: 'redis forget job store',
	types: 'RedisForgetJobStoreOptions in redis/forget-jobs.d.ts'
}, { max: option.known, breaker: option.collaborator });
const statuses = new Set(['pending', 'failed', 'exhausted', 'completed', 'abandoned']);
const active = new Set();
const owners = new WeakMap();

// Several stores can use one command connection. Keep a single terminal
// listener on it and detach when the last store releases its timer.
function trackStore(redis, store) {
	let owner = owners.get(redis);
	if (!owner) {
		const stores = new Set();
		owner = { stores, end() { for (const item of stores) item.destroy(); } };
		owners.set(redis, owner);
		redis.on?.('end', owner.end);
	}
	owner.stores.add(store);
}

function untrackStore(redis, store) {
	const owner = owners.get(redis);
	if (!owner) return;
	owner.stores.delete(store);
	if (owner.stores.size === 0) {
		redis.off?.('end', owner.end);
		owners.delete(redis);
	}
}

function shutdown() { for (const store of [...active]) store.destroy(); }
const names = value => Array.isArray(value) ? value.filter(name => typeof name === 'string').map(encode) : [];
// JSON strings are injective even for lone UTF-16 surrogates, unlike an UTF-8
// key conversion. Lua treats these encoded identities as opaque strings.
const encode = value => JSON.stringify(value);
const decode = value => value == null ? null : JSON.parse(value);
const array = value => Array.isArray(value) ? value : [];

function requestIdentity(request, optionalRun = false) {
	if (typeof request?.id !== 'string' || (typeof request.runId !== 'string' && !(optionalRun && request.runId === undefined))) {
		throw new TypeError('redis forget job store: invalid job or run id');
	}
	return { id: encode(request.id), runId: encode(request.runId) };
}
function leaseRequest(request) {
	const input = requestIdentity(request);
	if (!Number.isFinite(request.leaseMs)) throw new TypeError('redis forget job store: leaseMs must be finite');
	return { ...input, leaseMs: request.leaseMs };
}

function publicJob(job) {
	if (!job) return null;
	return { ...job, id: decode(job.id), tenantId: decode(job.tenantId), userIdHash: decode(job.userIdHash),
		error: job.error == null ? null : { code: decode(job.error.code), failedSurfaces: array(job.error.failedSurfaces).map(decode) } };
}

/**
 * Create a durable store with the shared erasure job interface.
 * @param {import('./index.js').RedisClient} client
 * @param {{ max?: number, breaker?: import('../shared/breaker.js').CircuitBreaker }} [options]
 */
export function createForgetJobStore(client, options = {}) {
	keepClientCommandDataOutOfErrors(client);
	options = validateOptions(options);
	const max = Number.isInteger(options?.max) && options.max > 0 ? options.max : 10000;
	needsClusterTag(client);
	const redis = client.redis;
	if (redis.status === 'end') throw new Error('forget job store: Redis client has ended');
	const keys = ['records', 'created', 'due', 'exhausted-due', 'cancelled', 'terminal-expiry', 'finished', 'exhausted', 'sequence',
		'created:pending', 'created:failed', 'created:exhausted', 'created:completed', 'created:abandoned']
		.map(name => client.key('forget:{jobs}:' + name));
	let destroyed = false, maintaining = false;
	async function run(operation, request = {}) {
		let retireThrough;
		for (;;) {
			if (destroyed) throw new Error('forget job store: destroyed');
			let raw;
			try {
				raw = await evalCached(redis, FORGET_JOBS_SCRIPT,
					keys.length, ...keys, operation, JSON.stringify(request), max, retireThrough ?? '');
			} catch (error) {
				rethrowWithoutCommandData(error);
			}
			const reply = JSON.parse(raw);
			for (const reference of array(reply.evicted)) {
				emitRegisteredFailure(EXTENSIONS_ERROR_IDS.FORGET_JOB_EVICTED, { attributes: { job: decode(reference) } });
			}
			retireThrough = reply.retireThrough;
			if (retireThrough === undefined) return reply.value;
		}
	}
	const store = {
		async begin(intent) {
			const lease = leaseRequest(intent);
			if (typeof intent.userId !== 'string' || typeof intent.userIdHash !== 'string' || (intent.tenantId !== null && typeof intent.tenantId !== 'string')) {
				throw new TypeError('redis forget job store: invalid erasure identity');
			}
			const cascade = JSON.stringify(intent.cascade);
			if (cascade === undefined) throw new TypeError('redis forget job store: cascade must be serializable');
			await run('begin', { ...lease, userId: encode(intent.userId), userIdHash: encode(intent.userIdHash),
				tenantId: encode(intent.tenantId), cascade, shared: names(intent.shared) });
		},
		renew(request) { return run('renew', leaseRequest(request)); },
		async claim(request) {
			const job = await run('claim', { ...leaseRequest(request), exhausted: request.exhausted === true });
			return job == null ? null : { userId: decode(job.userId), userIdHash: decode(job.userIdHash), tenantId: decode(job.tenantId),
				cascade: JSON.parse(job.cascade), attempts: job.attempts, shared: array(job.shared).map(decode) };
		},
		complete(outcome) { return run('complete', { ...requestIdentity(outcome), rowsAffected: Number(outcome.rowsAffected) || 0 }); },
		fail(outcome) {
			return run('fail', { ...requestIdentity(outcome), rowsAffected: Number(outcome.rowsAffected) || 0, code: encode(outcome.code),
				failedSurfaces: names(outcome.failedSurfaces), sharedDone: names(outcome.sharedDone),
				retryAfterMs: Number(outcome.retryAfterMs) || 0, exhausted: outcome.exhausted === true });
		},
		abandon(request) { return run('abandon', requestIdentity(request, true)); },
		async get(request) {
			if (typeof request?.id !== 'string') throw new TypeError('redis forget job store: invalid job id');
			return publicJob(await run('get', { id: encode(request.id) }));
		},
		async list(filter = {}) {
			const limit = Number.isInteger(filter.limit) && filter.limit > 0 ? filter.limit : 100;
			return array(await run('list', { status: statuses.has(filter.status) ? filter.status : null, limit })).map(publicJob);
		},
		async due(request = {}) {
			const limit = Number.isInteger(request?.limit) && request.limit > 0 ? request.limit : 0;
			return array(await run('due', { limit, exhausted: request?.exhausted === true })).map(publicJob);
		},
		async clear() { await run('clear'); },
		destroy() {
			if (destroyed) return;
			destroyed = true; clearIntervalTimer(timer);
			untrackStore(redis, store);
			active.delete(store);
			if (active.size === 0) process.removeListener('sveltekit:shutdown', shutdown);
		}
	};
	const timer = setIntervalTimer(async () => {
		if (destroyed || maintaining) return;
		maintaining = true;
		try { await withBreaker(options.breaker, () => run('maintain')); }
		catch {
			if (!destroyed) emitRegisteredFailure(EXTENSIONS_ERROR_IDS.FORGET_JOB_MAINTENANCE);
		} finally { maintaining = false; }
	}, 60000);
	timer?.unref?.();
	if (active.size === 0) process.once('sveltekit:shutdown', shutdown);
	active.add(store);
	trackStore(redis, store);
	if (redis.status === 'end') { store.destroy(); throw new Error('forget job store: Redis client has ended'); }
	return store;
}

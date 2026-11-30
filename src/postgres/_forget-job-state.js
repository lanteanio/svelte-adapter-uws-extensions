const finished = job => job.status === 'completed' || job.status === 'abandoned';
const names = value => Array.isArray(value) ? value.filter(name => typeof name === 'string') : [];
const copy = value => JSON.parse(JSON.stringify(value));
const cancelledFor = (job, runId) => job.status === 'abandoned' && job.cancelledRunId !== null && job.cancelledRunId === runId;
const held = (job, runId) => !finished(job) && job.leaseRunId === runId;
export const TERMINAL_RETENTION_MS = 30 * 24 * 60 * 60 * 1000;
export const terminalForgetJob = finished;

export function newForgetJob(intent, now) {
	return {
		id: intent.id, userIdHash: intent.userIdHash, tenantId: intent.tenantId,
		userId: intent.userId, cascade: copy(intent.cascade), shared: names(intent.shared),
		status: 'pending', attempts: 1, createdAt: now, updatedAt: now, completedAt: null,
		retryAt: null, rowsAffected: 0, error: null, cancelRequested: false, cancelledRunId: null,
		leaseRunId: intent.runId, leaseUntil: now + intent.leaseMs
	};
}
export function publicForgetJob(job) {
	return {
		id: job.id, userIdHash: job.userIdHash, tenantId: job.tenantId,
		status: job.status, attempts: job.attempts, createdAt: job.createdAt,
		updatedAt: job.updatedAt, completedAt: job.completedAt,
		retryAt: job.status === 'failed' ? job.retryAt : null,
		rowsAffected: job.rowsAffected,
		error: job.error === null ? null : { code: job.error.code, failedSurfaces: [...job.error.failedSurfaces] }
	};
}
export function abandonForgetJob(job, now) {
	const cancelledRunId = job.cancelRequested ? job.leaseRunId : null;
	Object.assign(job, {
		status: 'abandoned', updatedAt: now, retryAt: null, cancelRequested: false, cancelledRunId,
		userId: null, userIdHash: null, cascade: null, shared: [], leaseRunId: null, leaseUntil: 0
	});
}

/** The caller holds the row lock and supplies a fresh database epoch clock. */
export function transitionForgetJob(job, method, req, now) {
	if (method === 'abandon') {
		if (finished(job)) return { changed: false, result: false };
		if (job.leaseRunId !== null && job.leaseRunId !== req.runId) {
			Object.assign(job, { cancelRequested: true, updatedAt: now, userId: null, userIdHash: null, cascade: null });
			return { changed: true, result: 'cancelled' };
		}
		abandonForgetJob(job, now);
		return { changed: true, result: true };
	}
	if (cancelledFor(job, req.runId)) return { changed: false, result: 'cancelled' };
	if (!held(job, req.runId)) return { changed: false, result: false };
	if (method === 'renew') {
		if (job.cancelRequested) return { changed: false, result: 'cancelled' };
		job.leaseUntil = now + req.leaseMs;
		return { changed: true, result: true };
	}
	if (method === 'complete') {
		Object.assign(job, { status: 'completed', updatedAt: now, completedAt: now, retryAt: null, rowsAffected: job.rowsAffected + (Number(req.rowsAffected) || 0), error: null, userId: null, userIdHash: null, cascade: null, shared: [], cancelRequested: false, cancelledRunId: null, leaseRunId: null, leaseUntil: 0 });
		return { changed: true, result: true };
	}
	if (method === 'fail') {
		if (job.cancelRequested) { abandonForgetJob(job, now); return { changed: true, result: 'cancelled' }; }
		const done = new Set(names(req.sharedDone)), exhausted = req.exhausted === true;
		Object.assign(job, {
			status: exhausted ? 'exhausted' : 'failed', updatedAt: now, retryAt: exhausted ? null : now + (Number(req.retryAfterMs) || 0),
			shared: job.shared.filter(name => !done.has(name)), rowsAffected: job.rowsAffected + (Number(req.rowsAffected) || 0),
			error: { code: req.code, failedSurfaces: names(req.failedSurfaces) }, leaseRunId: null, leaseUntil: 0
		});
		return { changed: true, result: true };
	}
	throw new TypeError('postgres forget jobs: unknown operation');
}

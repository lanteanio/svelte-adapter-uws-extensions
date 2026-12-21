import { admittedBreaker, guardBreaker } from '../shared/breaker-admission.js';
import { refusedBeforeAdmission } from './_pool-operations.js';

function neutralRefusal(error, unsafeTransaction) {
	try {
		if (unsafeTransaction) return false;
		if (refusedBeforeAdmission(error)) return true;
		// pg exposes the translated severity. Only a clear statement
		// error is safe here: connection startup can fail with 22023.
		const code = error?.code;
		return error?.severity === 'ERROR'
			&& typeof code === 'string' && /^22[0-9A-Z]{3}$/.test(code);
	} catch {
		// A driver accessor must not mask the error or strand a probe.
		return false;
	}
}

// Failed transaction cleanup is a dependency verdict. Otherwise local
// admission and data exceptions leave the probe unchanged.
export function pgFailure(breaker, error, cancelProbe, unsafeTransaction = false) {
	if (neutralRefusal(error, unsafeTransaction)) {
		cancelProbe?.();
		return;
	}
	admittedBreaker(breaker, cancelProbe)?.failure(error);
}

export async function withBreaker(breaker, run) {
	if (!breaker) return run();
	const cancelProbe = guardBreaker(breaker);
	// Shared with withTransaction. The work error alone does not tell
	// whether the connection survived its rollback.
	const transactionScope = { unsafe: false };
	try {
		const result = await run(transactionScope);
		admittedBreaker(breaker, cancelProbe)?.success();
		return result;
	} catch (error) {
		pgFailure(breaker, error, cancelProbe, transactionScope.unsafe);
		throw error;
	}
}

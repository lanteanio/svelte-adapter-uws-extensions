import { admittedBreaker, guardBreaker } from '../shared/breaker-admission.js';
import { refusedBeforeAdmission } from './_pool-operations.js';

function neutralRefusal(error, unsafeTransaction) {
	try {
		if (unsafeTransaction) return false;
		if (refusedBeforeAdmission(error)) return true;
		const code = error?.code;
		if (typeof code !== 'string' || !/^22[0-9A-Z]{3}$/.test(code)) return false;
		// pg exposes the translated severity. A refused connection setting
		// also reports 22023, so that code needs the untranslated name.
		const severity = error.severity;
		if (code === '22023') return severity === 'ERROR';
		return typeof severity === 'string' && severity !== '' && severity !== 'FATAL' && severity !== 'PANIC';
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

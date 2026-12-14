// Reuse a small working set of labels for runtime queue names and mapped
// topics. Additional values use the normal registry path without retaining
// user input beyond the series and memory limits of the registry.
export function singleLabel(key) {
	const labels = new Map();
	return (value) => {
		const cached = labels.get(value);
		if (cached) return cached;
		const next = { [key]: value };
		if (labels.size < 32 && typeof value === 'string' && value.length <= 128) {
			labels.set(value, Object.freeze(next));
		}
		return next;
	};
}

/**
 * Guard an opt-in Prometheus label mapper so a throw or non-string/empty
 * return falls back to `fallback` instead of failing the caller's operation.
 * Defaults to identity when `mapper` is omitted.
 *
 * @param {((value: string) => string) | undefined} mapper
 * @param {string} [fallback='other']
 * @returns {(value: string) => string}
 */
export function safeLabelMapper(mapper, fallback = 'other') {
	if (!mapper) return (value) => value;
	return (value) => {
		try {
			const mapped = mapper(value);
			return typeof mapped === 'string' && mapped.length > 0 ? mapped : fallback;
		} catch {
			return fallback;
		}
	};
}

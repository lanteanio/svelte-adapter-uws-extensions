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

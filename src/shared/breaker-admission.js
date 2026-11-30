// Shared by healthy and absent breakers so ordinary admission allocates nothing.
export const noCancellation = () => {};

export function guardBreaker(b, key) {
	if (!b) return noCancellation;
	const release = b.guard(key);
	return typeof release === 'function' ? release : noCancellation;
}

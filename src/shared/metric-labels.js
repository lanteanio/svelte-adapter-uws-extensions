import { synchronousMapper } from './callbacks.js';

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
	mapper = synchronousMapper(mapper);
	return (value) => {
		try {
			const mapped = mapper(value);
			return typeof mapped === 'string' && mapped.length > 0 ? mapped : fallback;
		} catch {
			return fallback;
		}
	};
}

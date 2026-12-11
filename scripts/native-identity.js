// The adapter's native addon, read from its package.json. An adapter that
// bundles the addon declares the exact accepted version; the addon is acquired
// from that version's release archive, the value of the compatibility row's
// uwebsockets column. Earlier adapters (0.6.0-next.97 and before) declare the
// archive URL itself.

export const NATIVE = 'uWebSockets.js';
const ARCHIVE_PREFIX = 'https://github.com/uNetworking/uWebSockets.js/archive/refs/tags/v';
const ARCHIVE = /^https:\/\/github\.com\/uNetworking\/uWebSockets\.js\/archive\/refs\/tags\/v(\d+\.\d+\.\d+)\.tar\.gz$/;
const EXACT = /^\d+\.\d+\.\d+$/;

/** The native spec the adapter declares, or undefined. */
function nativeSpec(adapter) {
	return adapter?.optionalDependencies?.[NATIVE] ?? adapter?.dependencies?.[NATIVE];
}

/**
 * The release archive the adapter's native addon comes from: an exact version
 * maps to its archive, an archive URL is returned as declared, and anything
 * else (a git spec, a missing pin) is returned unchanged for the caller to
 * refuse.
 */
export function nativeIdentity(adapter) {
	const spec = nativeSpec(adapter);
	return typeof spec === 'string' && EXACT.test(spec) ? ARCHIVE_PREFIX + spec + '.tar.gz' : spec;
}

/** The exact version of a release archive URL, or null for any other value. */
export function nativeArchiveVersion(identity) {
	return typeof identity === 'string' ? ARCHIVE.exec(identity)?.[1] ?? null : null;
}

/** Whether the adapter package carries the native addon in its own tarball. */
export function bundlesNative(adapter) {
	const bundled = adapter?.bundleDependencies ?? adapter?.bundledDependencies;
	return bundled === true || (Array.isArray(bundled) && bundled.includes(NATIVE));
}

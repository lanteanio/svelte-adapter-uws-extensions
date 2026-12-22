import { fileURLToPath } from 'node:url';
import { adapter, adapterInstalled, bundled, requirePeer, resolvePeer, unavailableAdapter } from './adapter.js';

// Adapter entries without top-level await, for require() and for CommonJS
// bundles. Node cannot require() a module that an import() is still loading,
// so the public entries under adapter-entries finish the adapter imports
// before they load the shared implementation.
const loaded = new Map();

/** @param {...string} subpaths */
export async function preload(...subpaths) {
	if (!adapterInstalled) throw unavailableAdapter();
	await Promise.all(subpaths.map(async subpath => {
		loaded.set(subpath, await import(/* @vite-ignore */ adapter + '/' + subpath));
	}));
}

/** @param {string} subpath */
export function nativeModule(subpath) {
	if (!adapterInstalled) throw unavailableAdapter();
	return loaded.get(subpath) ?? requirePeer(fileURLToPath(resolvePeer(adapter + '/' + subpath)));
}

/**
 * `inlined` requires the same entry of the default adapter by a literal name,
 * so a bundler carries it. Rollup leaves the call alone in ES modules, where
 * `require` is undefined at run time.
 *
 * @param {string} subpath
 * @param {() => any} inlined
 */
export function bundledModule(subpath, inlined) {
	return adapter === bundled && typeof require !== 'undefined' ? inlined() : nativeModule(subpath);
}

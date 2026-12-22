import { createRequire } from 'node:module';
import { pathToFileURL } from 'node:url';

// Resolve once per module graph. Import only the requested helper so a Redis
// worker does not need the adapter's testing or server startup dependencies.
const providers = ['svelte-adapter-uws', 'svelte-adapter-ws', 'svelte-adapter-bunserve'];
// The adapter a bundle can carry without its package being installed.
export const bundled = 'svelte-adapter-uws';

// A CommonJS bundle has no import.meta.resolve, and esbuild also drops the
// module URL. Native ESM resolves peers that only export an import condition.
export const requirePeer = import.meta.url ? createRequire(import.meta.url) : require;

/** @param {string} name */
export function resolvePeer(name) {
	return import.meta.resolve ? import.meta.resolve(name) : pathToFileURL(requirePeer.resolve(name)).href;
}

/**
 * @param {string} name
 * @returns {string | undefined}
 */
export function optionalPeer(name) {
	try {
		return resolvePeer(name);
	} catch (error) {
		if (error.code === 'ERR_MODULE_NOT_FOUND' || error.code === 'MODULE_NOT_FOUND') return undefined;
		throw error;
	}
}

function selectAdapter() {
	const selected = process.env.SVELTE_REALTIME_ADAPTER;
	if (selected !== undefined) {
		if (providers.includes(selected) && (optionalPeer(selected) || selected === bundled)) return selected;
		throw new Error('SVELTE_REALTIME_ADAPTER must name an installed adapter (' + providers.join(', ') + ').');
	}
	const available = providers.filter(optionalPeer);
	if (available.length <= 1) return available[0] ?? bundled;
	throw new Error('Multiple adapters installed. Set SVELTE_REALTIME_ADAPTER to the active package (' + available.join(', ') + ').');
}

export const adapter = selectAdapter();
export const adapterInstalled = optionalPeer(adapter) !== undefined;

/** @param {unknown} [cause] */
export function unavailableAdapter(cause) {
	const message = process.env.SVELTE_REALTIME_ADAPTER === undefined
		? 'Install a supported adapter'
		: 'SVELTE_REALTIME_ADAPTER must name an installed adapter';
	return new Error(message + ' (' + providers.join(', ') + ').', { cause });
}

/**
 * Load one entry of the selected adapter. `inlined` is the same entry of the
 * default adapter as a literal import, so a bundler that inlines this package
 * also inlines the entry. It runs when no adapter is installed beside the build.
 *
 * The modules under adapter-modules call this with a top-level await. A Vite
 * production build replaces their import.meta.env.PROD check and drops the
 * await, which a CommonJS output cannot carry.
 *
 * @template T
 * @param {string} subpath
 * @param {() => Promise<T>} inlined
 * @returns {Promise<T>}
 */
export async function adapterModule(subpath, inlined) {
	if (adapterInstalled) return import(/* @vite-ignore */ adapter + '/' + subpath);
	try {
		return await inlined();
	} catch (error) {
		if (error?.code !== 'ERR_MODULE_NOT_FOUND') throw error;
		throw unavailableAdapter(error);
	}
}

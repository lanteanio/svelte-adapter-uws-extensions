// Resolve once per module graph. Import only the requested helper so a Redis
// worker does not need the adapter's testing or server startup dependencies.
const providers = ['svelte-adapter-uws', 'svelte-adapter-ws', 'svelte-adapter-bunserve'];
// The adapter a bundle can carry without its package being installed.
const bundled = 'svelte-adapter-uws';

function installed(name) {
	try {
		import.meta.resolve(name);
		return true;
	} catch (error) {
		if (error.code === 'ERR_MODULE_NOT_FOUND') return false;
		throw error;
	}
}

function selectAdapter() {
	const selected = process.env.SVELTE_REALTIME_ADAPTER;
	if (selected !== undefined) {
		if (providers.includes(selected) && (installed(selected) || selected === bundled)) return selected;
		throw new Error('SVELTE_REALTIME_ADAPTER must name an installed adapter (' + providers.join(', ') + ').');
	}
	const available = providers.filter(installed);
	if (available.length <= 1) return available[0] ?? bundled;
	throw new Error('Multiple adapters installed. Set SVELTE_REALTIME_ADAPTER to the active package (' + available.join(', ') + ').');
}

export const adapter = selectAdapter();
export const adapterInstalled = installed(adapter);

/**
 * Load one entry of the selected adapter. `inlined` is the same entry of the
 * default adapter as a literal import, so a bundler that inlines this package
 * also inlines the entry. It runs when no adapter is installed beside the build.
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
		if (process.env.SVELTE_REALTIME_ADAPTER !== undefined) {
			throw new Error('SVELTE_REALTIME_ADAPTER must name an installed adapter (' + providers.join(', ') + ').', { cause: error });
		}
		throw new Error('Install a supported adapter (' + providers.join(', ') + ').', { cause: error });
	}
}

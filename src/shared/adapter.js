// Resolve once per module graph. Import only the requested helper so a Redis
// worker does not need the adapter's testing or server startup dependencies.
const providers = ['svelte-adapter-uws', 'svelte-adapter-ws', 'svelte-adapter-bunserve'];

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
		if (!providers.includes(selected) || !installed(selected)) {
			throw new Error('SVELTE_REALTIME_ADAPTER must name an installed adapter (' + providers.join(', ') + ').');
		}
		return selected;
	}
	const available = providers.filter(installed);
	if (available.length === 1) return available[0];
	if (available.length === 0) throw new Error('Install a supported adapter (' + providers.join(', ') + ').');
	throw new Error('Multiple adapters installed. Set SVELTE_REALTIME_ADAPTER to the active package (' + available.join(', ') + ').');
}

export const adapter = selectAdapter();

/** @param {string} subpath */
export function adapterModule(subpath) {
	return import(/* @vite-ignore */ adapter + '/' + subpath);
}

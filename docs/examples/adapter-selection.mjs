// Copy next to vite.config.js in applications that install multiple adapters.
const providers = new Set(['svelte-adapter-uws', 'svelte-adapter-ws', 'svelte-adapter-bunserve']);

export default function verifyAdapter() {
	return {
		name: 'verify-websocket-adapter',
		async configResolved({ plugins }) {
			const selected = process.env.SVELTE_REALTIME_ADAPTER;
			const names = plugins.map(plugin => plugin.name).filter(name => providers.has(name));
			if (names.length !== 1 || names[0] !== selected) {
				throw new Error('Set SVELTE_REALTIME_ADAPTER to the package name of the one active WebSocket plugin.');
			}
			// Check resolution from the installed extension package before building.
			await import('svelte-adapter-uws-extensions/redis/pubsub');
		}
	};
}

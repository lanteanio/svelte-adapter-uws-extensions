import { adapterModule } from '../../adapter.js';

export default import.meta.env?.PROD
	? require('../../adapter-sync/plugins/presence.js').default
	: await adapterModule('plugins/presence', () => import('svelte-adapter-uws/plugins/presence'));

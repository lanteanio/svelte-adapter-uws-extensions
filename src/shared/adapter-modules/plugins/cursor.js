import { adapterModule } from '../../adapter.js';

export default import.meta.env?.PROD
	? require('../../adapter-sync/plugins/cursor.js').default
	: await adapterModule('plugins/cursor', () => import('svelte-adapter-uws/plugins/cursor'));

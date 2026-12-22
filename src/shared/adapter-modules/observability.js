import { adapterModule } from '../adapter.js';

export default import.meta.env?.PROD
	? require('../adapter-sync/observability.js').default
	: await adapterModule('observability', () => import('svelte-adapter-uws/observability'));

import { adapterModule } from '../adapter.js';

export default import.meta.env?.PROD
	? require('../adapter-sync/safe-url.js').default
	: await adapterModule('safe-url', () => import('svelte-adapter-uws/safe-url'));

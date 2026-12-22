import { adapterModule } from '../adapter.js';

export default import.meta.env?.PROD
	? require('../adapter-sync/platform-contract.js').default
	: await adapterModule('platform-contract', () => import('svelte-adapter-uws/platform-contract'));

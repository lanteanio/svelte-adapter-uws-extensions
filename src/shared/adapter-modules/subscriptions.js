import { adapterModule } from '../adapter.js';

export default import.meta.env?.PROD
	? require('../adapter-sync/subscriptions.js').default
	: await adapterModule('subscriptions', () => import('svelte-adapter-uws/subscriptions'));

import { adapterModule } from '../../adapter.js';

export default import.meta.env?.PROD
	? require('../../adapter-sync/plugins/revocation.js').default
	: await adapterModule('plugins/revocation', () => import('svelte-adapter-uws/plugins/revocation'));

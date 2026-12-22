import { adapterModule } from '../adapter.js';

export default import.meta.env?.PROD
	? require('../adapter-sync/connection.js').default
	: await adapterModule('connection', () => import('svelte-adapter-uws/connection'));

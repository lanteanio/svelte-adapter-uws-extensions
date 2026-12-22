import { bundledModule } from '../../adapter-sync.js';

export default bundledModule('plugins/revocation', () => require('svelte-adapter-uws/plugins/revocation'));

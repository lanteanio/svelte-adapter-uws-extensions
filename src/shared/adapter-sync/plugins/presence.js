import { bundledModule } from '../../adapter-sync.js';

export default bundledModule('plugins/presence', () => require('svelte-adapter-uws/plugins/presence'));

import { bundledModule } from '../adapter-sync.js';

export default bundledModule('connection', () => require('svelte-adapter-uws/connection'));

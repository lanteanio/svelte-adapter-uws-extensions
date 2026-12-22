import { nativeModule } from './adapter-sync.js';

// The query names the adapter entry. The private imports map gives each entry
// its own module URL.
export default nativeModule(new URL(import.meta.url).search.slice(1));

import * as connection from 'svelte-adapter-uws/connection';

// The published next.97 connection entry has session and attribution accessors.
// Later adapters export their current close contract from the same public path.
const mayHoldAfterClose = Reflect.get(connection, 'mayHoldAfterClose');
const floorCodes = new Set([1000, 1001, 1005, 1006, 1011, 1012, 1014]);
export const holdsOnClose = typeof mayHoldAfterClose === 'function'
	? mayHoldAfterClose
	: close => close?.leave !== true && floorCodes.has(close?.code);

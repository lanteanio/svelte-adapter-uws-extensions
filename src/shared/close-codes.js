import { adapterModule } from './adapter.js';
const connection = await adapterModule('connection', () => import('svelte-adapter-uws/connection'));

// Let the adapter decide whether a close can hold presence. Without its
// close predicate, hold only ordinary disconnects that did not request leave.
const mayHoldAfterClose = Reflect.get(connection, 'mayHoldAfterClose');
const floorCodes = new Set([1000, 1001, 1005, 1006, 1011, 1012, 1014]);
export const holdsOnClose = typeof mayHoldAfterClose === 'function'
	? mayHoldAfterClose
	: close => close?.leave !== true && floorCodes.has(close?.code);

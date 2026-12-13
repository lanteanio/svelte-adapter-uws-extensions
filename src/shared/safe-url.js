import { adapterModule } from './adapter.js';

const policy = await adapterModule('safe-url', () => import('svelte-adapter-uws/safe-url'));
export const { checkUrl, checkUrlResolved, classifyAddress, isAddressSafe, isSafeUrl } = policy;

// Never replace a missing transport safeguard with an ordinary DNS lookup.
function requireHelper(name) {
	return policy[name] ?? (() => {
		throw new TypeError(name + ' requires an adapter that provides it in /safe-url.');
	});
}

export const createPinnedLookup = requireHelper('createPinnedLookup');
export const validateRedirectHop = requireHelper('validateRedirectHop');

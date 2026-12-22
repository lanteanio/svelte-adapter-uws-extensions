import { preload } from '../adapter-sync.js';

await preload('safe-url');
export const {
	checkUrl, checkUrlResolved, classifyAddress, createPinnedLookup,
	isAddressSafe, isSafeUrl, validateRedirectHop
} = await import('../../shared/safe-url.js');

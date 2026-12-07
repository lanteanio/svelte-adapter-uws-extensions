import { definePlatformContract, TEST_PLATFORM_CONTRACT } from 'svelte-adapter-uws/platform-contract';

export { mockPlatform } from '../../src/testing/mock-platform.js';

export function mockPlatformContractWithout(...members) {
	const selected = { ...TEST_PLATFORM_CONTRACT.members };
	for (const name of members) delete selected[name];
	return definePlatformContract({ schemaVersion: 1, adapter: 'extensions-test-alternate', members: selected });
}

import { adapterModule } from './adapter.js';
const {
	assertPlatformContract,
	definePlatformContract,
	INVALID_PLATFORM_CONTRACT,
	PLATFORM_CONTRACT,
	PLATFORM_ACTIVATION_FAILED
} = await adapterModule('platform-contract', () => import('svelte-adapter-uws/platform-contract'));

export { PLATFORM_ACTIVATION_FAILED };

/**
 * Resolve an adapter platform contract once at factory creation time.
 *
 * Defaults to the active adapter's production contract when omitted. Explicit
 * contracts (such as `TEST_PLATFORM_CONTRACT` for `createTestServer` or an
 * alternate adapter's declaration) are validated and frozen once, and every
 * required worker-scoped member for this coordinator is checked up front before
 * any timer or backend connection starts.
 *
 * Capability flags (`publishWire`, `batch`, `coalesced`, `subscribers`,
 * `sendTo`) are derived from worker-scoped declarations in the contract rather
 * than probed on hot paths.
 *
 * @param {import('#adapter/platform-contract').PlatformContract | undefined} input
 * @param {string} label
 * @param {ReadonlyArray<string | readonly [string, string]>} [required=[]]
 */
export function resolvePlatformContract(input, label, required = []) {
	const contract = input === undefined ? PLATFORM_CONTRACT : definePlatformContract(input);
	const hasWorkerKind = (name, kind) => {
		const member = contract.members[name];
		return member !== undefined && member.context === 'worker' && member.kind === kind;
	};
	const hasWorkerFunction = (name) => hasWorkerKind(name, 'function');
	for (const req of required) {
		const name = typeof req === 'string' ? req : req[0];
		const kind = typeof req === 'string' ? 'function' : req[1];
		if (!hasWorkerKind(name, kind)) {
			const error = new TypeError(
				`${label}: platform contract must declare worker member ${name}${kind === 'function' ? '()' : ` (${kind})`}`
			);
			/** @type {any} */ (error).code = INVALID_PLATFORM_CONTRACT;
			throw error;
		}
	}
	return {
		commitReceipts: /^svelte-adapter-(?:uws|ws|bunserve)(?:\/testing)?$/.test(contract.adapter),
		receive: hasWorkerFunction('deliverReceived') ? 'deliverReceived' : 'publish',
		receiveBatch: hasWorkerFunction('deliverReceivedBatch'),
		publishWire: hasWorkerFunction('publishWire'),
		batch: hasWorkerFunction('publishBatched'),
		coalesced: hasWorkerFunction('forEachSubscriber') && hasWorkerFunction('sendCoalesced'),
		subscribers: hasWorkerFunction('subscribers'),
		sendTo: hasWorkerFunction('sendTo'),
		/** Validate `platform` against the contract in worker context. */
		assertWorker(platform) {
			assertPlatformContract(platform, contract, { context: 'worker' });
		}
	};
}

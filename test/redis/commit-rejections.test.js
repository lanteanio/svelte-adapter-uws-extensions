import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { TEST_PLATFORM_CONTRACT as platformContract } from 'svelte-adapter-uws/platform-contract';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { captureRegistered } from '../helpers/diagnostic-line.js';
import { commitForms } from '../helpers/commit-forms.js';
import { createPubSubBus } from '../../src/redis/pubsub.js';
import { createShardedBus } from '../../src/redis/sharded-pubsub.js';
import { EXTENSIONS_ERROR_IDS } from '../../src/error-registry.js';

const flush = () => new Promise((resolve) => setImmediate(resolve));
const forms = Object.keys(commitForms({}, () => {}));

/** An adapter that reports a rejected onCommit itself, unlike the plain mock. */
function reportingPlatform(report) {
	const inner = mockPlatform();
	const watch = (options) => typeof options?.onCommit !== 'function' ? options : {
		...options,
		onCommit(receipt) { Promise.resolve(options.onCommit(receipt)).catch(report); }
	};
	const watchAll = (messages) => messages.map((entry) => ({ ...entry, options: watch(entry.options) }));
	return Object.assign(Object.create(inner), {
		publish: (topic, event, data, options) => inner.publish(topic, event, data, watch(options)),
		publishWire: (topic, event, data, wire, options) => inner.publishWire(topic, event, data, wire, watch(options)),
		publishWireBatch: (topic, event, entries, wire, options) => inner.publishWireBatch(topic, event, entries, wire, watch(options)),
		batch: (messages, options) => inner.batch(watchAll(messages), watch(options)),
		publishBatched: (messages, options) => inner.publishBatched(watchAll(messages), watch(options))
	});
}

describe.each([['pub/sub', createPubSubBus], ['sharded', createShardedBus]])('onCommit through the %s bus', (_bus, create) => {
	let sink, bus;
	const unhandled = vi.fn();
	beforeEach(() => {
		sink = captureRegistered();
		unhandled.mockClear();
		process.on('unhandledRejection', unhandled);
	});
	afterEach(async () => {
		await bus.deactivate();
		process.off('unhandledRejection', unhandled);
		sink.stop();
	});

	async function wrap(platform) {
		bus = create(mockRedisClient('commit:'), { platformContract });
		await bus.activate(platform);
		return bus.wrap(platform);
	}
	const reports = () => sink.ids().filter((id) => id === EXTENSIONS_ERROR_IDS.PUBLISH_ON_COMMIT);

	describe.each([['drops', false], ['reports', true]])('with an adapter that %s what the callback returns', (_label, reporting) => {
		it.each(forms)('%s: a rejection is reported once', async (form) => {
			const adapterReport = vi.fn();
			const platform = await wrap(reporting ? reportingPlatform(adapterReport) : mockPlatform());
			const onCommit = vi.fn(async () => { throw new Error('receipt not stored'); });
			commitForms(platform, () => ({ onCommit }))[form]();
			await flush();
			expect(onCommit).toHaveBeenCalledOnce();
			expect(reports()).toHaveLength(1);
			expect(adapterReport).not.toHaveBeenCalled();
			expect(unhandled).not.toHaveBeenCalled();
			expect(sink.records.find((record) => record.event === 'redis.publish.on-commit.failed').attributes.error.message).toBe('receipt not stored');
		});
	});

	it.each(forms)('%s: a rejection is reported once while tracing', async (form) => {
		const run = vi.fn((_name, _options, fn) => fn());
		const platform = await wrap(Object.assign(mockPlatform(), { trace: { enabled: true, run } }));
		commitForms(platform, () => ({ onCommit: async () => { throw new Error('receipt not stored'); } }))[form]();
		await flush();
		expect(reports()).toHaveLength(1);
		expect(unhandled).not.toHaveBeenCalled();
		expect(run.mock.calls.length > 0).toBe(!/local|stateful|WireBatch/.test(form));
	});

	it.each(forms)('%s: a throw still reaches the caller', async (form) => {
		const platform = await wrap(mockPlatform());
		const publish = commitForms(platform, () => ({ onCommit() { throw new Error('refused'); } }))[form];
		expect(publish).toThrow('refused');
		expect(reports()).toEqual([]);
	});
});

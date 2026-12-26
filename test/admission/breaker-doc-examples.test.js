import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { inventoryMarkdown } from '../../scripts/check-doc-code.js';
import { createAdmissionControl } from '../../src/shared/admission.js';
import { createCircuitBreaker } from '../../src/shared/breaker.js';
import { createReplay, ReplicationTimeoutError } from '../../src/redis/replay.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { stubReplicatedConnections } from '../helpers/replicated-connections.js';

const root = fileURLToPath(new URL('../..', import.meta.url));
const AsyncFunction = Object.getPrototypeOf(async function () {}).constructor;

function sectionBlock(relativePath, sectionSuffix) {
	const source = readFileSync(join(root, relativePath), 'utf8');
	const matches = inventoryMarkdown(source, relativePath).filter(
		(block) => block.language === 'js' && block.section.endsWith(sectionSuffix)
	);
	expect(matches, `${relativePath} section "${sectionSuffix}"`).toHaveLength(1);
	return matches[0];
}

function compileAdmissionHandler(block) {
	expect(block.marker).toEqual({
		directive: 'ambient',
		attributes: { names: 'ac,replay' }
	});
	expect(block.content).toContain('export async function POST');
	const body = block.content.replace(/\bexport\s+async\s+function\s+POST\b/, 'async function POST') + '\nreturn POST;';
	return (bindings) => new Function(
		'ac',
		'replay',
		'console',
		body
	)(
		bindings.ac,
		bindings.replay,
		bindings.console ?? console
	);
}

function makePressurePlatform(reason = 'NONE') {
	const platform = mockPlatform();
	Object.defineProperty(platform, 'pressure', {
		configurable: true,
		enumerable: true,
		get: () => ({
			active: reason !== 'NONE',
			reason,
			subscriberRatio: 0,
			publishRate: 0,
			memoryMB: reason === 'MEMORY' ? 1024 : 0
		})
	});
	return platform;
}

function makeJsonRequest(payload) {
	return new Request('http://localhost/chat', {
		method: 'POST',
		headers: { 'content-type': 'application/json' },
		body: JSON.stringify(payload)
	});
}

describe('documented admission, breaker, and replay examples', () => {
	const cleanups = [];

	afterEach(() => {
		for (const cleanup of cleanups.splice(0).reverse()) cleanup();
		vi.restoreAllMocks();
	});

	describe.each(['sortedset', 'stream'])('docs/extensions/admission.md breaker composition (%s)', (storage) => {
		const buildPost = compileAdmissionHandler(
			sectionBlock('docs/extensions/admission.md', 'Composition with the breaker')
		);

		function setup(options = {}) {
			const client = mockRedisClient(`doc-admission-${storage}:`);
			const breaker = createCircuitBreaker({ failureThreshold: 5, resetTimeout: 30_000 });
			const replay = createReplay(client, { storage, breaker, ...options });
			const ac = createAdmissionControl({
				classes: { normal: ['MEMORY', 'PUBLISH_RATE'] }
			});
			cleanups.push(() => {
				replay.destroy();
				breaker.destroy();
			});
			return { client, breaker, replay, ac };
		}

		it('answers 204, stores the message, and delivers it when healthy', async () => {
			const { replay, ac } = setup();
			const platform = makePressurePlatform('NONE');
			const payload = { text: 'hello' };
			const POST = buildPost({ ac, replay });

			const response = await POST({ platform, request: makeJsonRequest(payload) });

			expect(response).toBeInstanceOf(Response);
			expect(response.status).toBe(204);
			expect(await replay.seq('chat')).toBe(1);
			const stored = await replay.since('chat', 0);
			expect(stored).toHaveLength(1);
			expect(stored[0]).toMatchObject({ seq: 1, event: 'msg', data: payload });
			expect(platform.published).toHaveLength(1);
			expect(platform.published[0]).toMatchObject({
				topic: 'chat',
				event: 'msg',
				data: payload,
				options: { seq: 1 }
			});
		});

		it('answers 503 and stores or delivers nothing when the shared breaker is open', async () => {
			const { breaker, replay, ac } = setup();
			for (let i = 0; i < 5; i++) breaker.failure(new Error('redis down'));
			expect(breaker.state).toBe('broken');

			const platform = makePressurePlatform('NONE');
			const payload = { text: 'during outage' };
			const POST = buildPost({ ac, replay });

			const response = await POST({ platform, request: makeJsonRequest(payload) });

			expect(response).toBeInstanceOf(Response);
			expect(response.status).toBe(503);
			expect(await response.text()).toBe('backend unavailable');
			expect(platform.published).toEqual([]);

			breaker.reset();
			expect(await replay.seq('chat')).toBe(0);
			expect(await replay.since('chat', 0)).toEqual([]);
		});

		it('sheds with 503 on local pressure before touching Redis or the breaker', async () => {
			const { breaker, replay, ac } = setup();
			const publishSpy = vi.spyOn(replay, 'publish');
			const platform = makePressurePlatform('MEMORY');
			const payload = { text: 'shed locally' };
			const POST = buildPost({ ac, replay });

			const response = await POST({ platform, request: makeJsonRequest(payload) });

			expect(response).toBeInstanceOf(Response);
			expect(response.status).toBe(503);
			expect(await response.text()).toBe('busy');
			expect(publishSpy).not.toHaveBeenCalled();
			expect(breaker.failures).toBe(0);
			expect(platform.published).toEqual([]);
		});

		it('warns and avoids 503 or 2xx on fanout-failed when storage already committed', async () => {
			const { replay, ac } = setup();
			const platform = makePressurePlatform('NONE');
			platform.publish = () => {
				throw new Error('local socket failure');
			};
			const warn = vi.fn();
			const payload = { text: 'fanout failed' };
			const POST = buildPost({ ac, replay, console: { warn } });

			const response = await POST({ platform, request: makeJsonRequest(payload) });

			expect(response).toBeInstanceOf(Response);
			expect(response.status).toBe(500);
			expect(await response.text()).toBe('publish not confirmed');
			expect(warn).toHaveBeenCalledWith('Replay publish', 'fanout-failed', 'fanout', true);
			expect(await replay.seq('chat')).toBe(1);
		});

		it('warns and avoids 503 or 2xx on indeterminate outcomes after a persisted write loses its reply', async () => {
			const { client, replay, ac } = setup();
			const platform = makePressurePlatform('NONE');
			await replay.publish(platform, 'chat', 'msg', { text: 'prime' });
			platform.published.length = 0;

			const originalEval = client.redis.eval.bind(client.redis);
			client.redis.eval = async (...args) => {
				// The store reserves room for its topics in scripts of their own.
				if (!args.some(arg => String(arg).includes('lost reply'))) return originalEval(...args);
				client.redis.eval = originalEval;
				await originalEval(...args);
				const err = new Error('Connection is closed.');
				err.code = 'ECONNRESET';
				throw err;
			};
			const warn = vi.fn();
			const payload = { text: 'lost reply' };
			const POST = buildPost({ ac, replay, console: { warn } });

			const response = await POST({ platform, request: makeJsonRequest(payload) });

			expect(response).toBeInstanceOf(Response);
			expect(response.status).toBe(500);
			expect(await response.text()).toBe('publish not confirmed');
			expect(warn).toHaveBeenCalledWith('Replay publish', 'indeterminate', 'storage', null);
			expect(platform.published).toEqual([]);
			expect(await replay.seq('chat')).toBe(2);
			const stored = await replay.since('chat', 1);
			expect(stored).toHaveLength(1);
			expect(stored[0]).toMatchObject({ seq: 2, event: 'msg', data: payload });
		});

		it('warns and avoids 503 on degraded outcomes when localFanoutOnStorageFailure is enabled', async () => {
			const { breaker, replay, ac } = setup({ localFanoutOnStorageFailure: true });
			for (let i = 0; i < 5; i++) breaker.failure(new Error('redis down'));
			const platform = makePressurePlatform('NONE');
			const warn = vi.fn();
			const payload = { text: 'local fallback' };
			const POST = buildPost({ ac, replay, console: { warn } });

			const response = await POST({ platform, request: makeJsonRequest(payload) });

			expect(response).toBeInstanceOf(Response);
			expect(response.status).toBe(500);
			expect(await response.text()).toBe('publish not confirmed');
			expect(warn).toHaveBeenCalledWith('Replay publish', 'degraded', 'complete', false);
			expect(platform.published).toHaveLength(1);
			expect(platform.published[0].options).toEqual({ seq: false });
		});
	});

	describe('docs/extensions/breaker.md replay publish outcomes', () => {
		const block = sectionBlock('docs/extensions/breaker.md', 'Replay publish outcomes');
		const runSnippet = new AsyncFunction('data', 'platform', 'replay', 'console', block.content);

		it('logs storage-rejected when the breaker is open and stays quiet when committed', async () => {
			const client = mockRedisClient('doc-breaker:');
			const breaker = createCircuitBreaker({ failureThreshold: 5, resetTimeout: 30_000 });
			const replay = createReplay(client, { breaker });
			cleanups.push(() => {
				replay.destroy();
				breaker.destroy();
			});

			const platform = mockPlatform();
			const warn = vi.fn();

			for (let i = 0; i < 5; i++) breaker.failure(new Error('redis down'));
			await runSnippet({ text: 'outage' }, platform, replay, { warn });
			expect(warn).toHaveBeenCalledTimes(1);
			expect(warn).toHaveBeenCalledWith('Replay publish', 'storage-rejected', 'storage', false);

			warn.mockClear();
			breaker.reset();
			await runSnippet({ text: 'healthy' }, platform, replay, { warn });
			expect(warn).not.toHaveBeenCalled();
			expect(platform.published).toHaveLength(1);
		});
	});

	describe('docs/extensions/redis-replay.md replicated durability', () => {
		const block = sectionBlock('docs/extensions/redis-replay.md', 'Replicated durability');
		const importLine = "import { createReplay, ReplicationTimeoutError } from 'svelte-adapter-uws-extensions/redis/replay';";
		expect(block.content).toContain(importLine);
		const body = block.content.replace(importLine, '') + '\nreturn replay;';
		const runSnippet = new AsyncFunction(
			'createReplay',
			'ReplicationTimeoutError',
			'order',
			'platform',
			'redis',
			'console',
			body
		);

		it('reaches the ReplicationTimeoutError indeterminate branch when no replicas acknowledge', async () => {
			const client = mockRedisClient('doc-replicated:');
			const stub = stubReplicatedConnections(client);
			stub.acks = 0;
			const platform = mockPlatform();
			const warn = vi.fn();

			const replay = await runSnippet(
				createReplay,
				ReplicationTimeoutError,
				{ id: 'ord-1' },
				platform,
				client,
				{ warn }
			);
			cleanups.push(() => replay.destroy());

			expect(warn).toHaveBeenCalledTimes(1);
			expect(warn).toHaveBeenCalledWith('Replica acknowledgements', 0, 1);
			expect(platform.published).toEqual([]);
			expect(await replay.seq('orders')).toBe(1);
		});

		it('commits and broadcasts without warning when replicas acknowledge', async () => {
			const client = mockRedisClient('doc-replicated-ok:');
			const stub = stubReplicatedConnections(client);
			stub.acks = 1;
			const platform = mockPlatform();
			const warn = vi.fn();

			const replay = await runSnippet(
				createReplay,
				ReplicationTimeoutError,
				{ id: 'ord-2' },
				platform,
				client,
				{ warn }
			);
			cleanups.push(() => replay.destroy());

			expect(warn).not.toHaveBeenCalled();
			expect(platform.published).toHaveLength(1);
			expect(platform.published[0]).toMatchObject({
				topic: 'orders',
				event: 'created',
				data: { id: 'ord-2' },
				options: { seq: 1 }
			});
		});
	});
});

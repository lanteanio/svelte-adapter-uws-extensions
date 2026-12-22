import { readFileSync } from 'node:fs';
import { EventEmitter } from 'node:events';
import { describe, it, expect } from 'vitest';
import * as safeUrl from '../../src/shared/safe-url.js';
import { inventoryMarkdown } from '../../scripts/check-doc-code.js';
import { loadDocExample } from '../helpers/doc-example.js';

const PAGE = 'docs/extensions/safe-url.md';

function runFirstExample({ userWebhookUrl, lookup, get, fetch }) {
	return loadDocExample(PAGE, 'isSafeUrl(userWebhookUrl)', {
		modules: {
			'svelte-adapter-uws-extensions/safe-url': safeUrl,
			'node:dns/promises': { lookup },
			'node:https': { get }
		},
		globals: { userWebhookUrl, fetch }
	});
}

describe('docs/extensions/safe-url.md examples', () => {
	const markdown = readFileSync(new URL('../../' + PAGE, import.meta.url), 'utf8');
	const blocks = inventoryMarkdown(markdown, PAGE)
		.filter((block) => block.language === 'js' || block.language === 'ts')
		.map((block) => block.content);

	it('no example fetches a URL checked only with isSafeUrl or checkUrl', () => {
		expect(blocks.length).toBeGreaterThanOrEqual(2);
		for (const block of blocks) {
			const makesRequest = /\bfetch\s*\(|\bget\s*\(|\brequest\s*\(/.test(block);
			if (makesRequest) {
				expect(block).toContain('checkUrlResolved');
				expect(block).toContain('createPinnedLookup');
			}
		}
		// The first example explicitly states the literal check does not resolve DNS.
		expect(blocks[0]).not.toMatch(/await\s+fetch\s*\(\s*userWebhookUrl\s*\)/);
		expect(blocks[0]).toContain('checkUrlResolved');
		expect(blocks[0]).toContain('createPinnedLookup');
		expect(blocks[0]).toMatch(/does NOT resolve DNS|literal/i);
	});

	it.each([
		['loopback ::1 (ip6-localhost)', 'https://ip6-localhost/admin', [{ address: '::1', family: 6 }]],
		['cloud metadata 169.254.169.254', 'https://rebind.example/latest/meta-data/', [{ address: '169.254.169.254', family: 4 }]],
		['mixed public + metadata DNS answer', 'https://dual.example/hook', [{ address: '93.184.216.34', family: 4 }, { address: '169.254.169.254', family: 4 }]],
		['mixed public + ::1 DNS answer', 'https://dual6.example/hook', [{ address: '93.184.216.34', family: 4 }, { address: '::1', family: 6 }]]
	])('first example refuses before making any request for %s', async (_label, url, records) => {
		// Confirm the literal-only check WOULD have allowed this hostname.
		expect(safeUrl.isSafeUrl(url)).toBe(true);

		let requestsAttempted = 0;
		const lookup = async () => records;
		const get = () => {
			requestsAttempted++;
			throw new Error('unexpected https.get call');
		};
		const fetch = async () => {
			requestsAttempted++;
			return new Response('leaked');
		};

		await expect(
			runFirstExample({ userWebhookUrl: url, lookup, get, fetch })
		).rejects.toThrow(/not allowed|blocked/i);
		expect(requestsAttempted).toBe(0);
	});

	it('first example rejects non-HTTPS URLs before connecting even when DNS resolves publicly', async () => {
		let requestsAttempted = 0;
		const lookup = async () => [{ address: '93.184.216.34', family: 4 }];
		const get = () => {
			requestsAttempted++;
			throw new Error('unexpected https.get call');
		};
		const fetch = async () => {
			requestsAttempted++;
			return new Response('ok');
		};

		await expect(
			runFirstExample({
				userWebhookUrl: 'http://hooks.example.com/webhook',
				lookup,
				get,
				fetch
			})
		).rejects.toThrow(/HTTPS/i);
		expect(requestsAttempted).toBe(0);
	});

	it('first example connects through a fresh connection pinned to the approved address for a safe HTTPS destination', async () => {
		const lookup = async (host) => {
			expect(host).toBe('hooks.example.com');
			return [{ address: '93.184.216.34', family: 4 }];
		};
		let capturedOpts;
		let pinnedResult;
		const get = (url, opts, cb) => {
			expect(url.href).toBe('https://hooks.example.com/webhook');
			capturedOpts = opts;
			const req = new EventEmitter();
			opts.lookup('hooks.example.com', {}, (err, address, family) => {
				pinnedResult = { err, address, family };
				const res = new EventEmitter();
				res.resume = () => {
					queueMicrotask(() => res.emit('end'));
				};
				cb(res);
			});
			return req;
		};
		const fetch = async () => {
			throw new Error('fetch should not be called');
		};

		await runFirstExample({
			userWebhookUrl: 'https://hooks.example.com/webhook',
			lookup,
			get,
			fetch
		});

		expect(capturedOpts.agent).toBe(false);
		expect(typeof capturedOpts.lookup).toBe('function');
		expect(pinnedResult).toEqual({ err: null, address: '93.184.216.34', family: 4 });
	});
});

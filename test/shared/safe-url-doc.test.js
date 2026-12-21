import { readFileSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { EventEmitter } from 'node:events';
import { describe, it, expect } from 'vitest';
import {
	isSafeUrl,
	checkUrl,
	checkUrlResolved,
	createPinnedLookup
} from '../../src/shared/safe-url.js';

const ROOT = resolve(dirname(fileURLToPath(import.meta.url)), '../..');
const DOC_PATH = resolve(ROOT, 'docs/extensions/safe-url.md');

function extractJsBlocks(markdown) {
	const blocks = [];
	const re = /```(?:js|javascript|ts|typescript)\r?\n([\s\S]*?)```/g;
	let match;
	while ((match = re.exec(markdown)) !== null) {
		blocks.push(match[1]);
	}
	return blocks;
}

function runFirstExample(block, { userWebhookUrl, lookup, get, fetch }) {
	const body = block.replace(/^\s*import\s+[\s\S]*?;\s*$/gm, '');
	const AsyncFunction = Object.getPrototypeOf(async function () {}).constructor;
	const fn = new AsyncFunction(
		'isSafeUrl',
		'checkUrl',
		'checkUrlResolved',
		'createPinnedLookup',
		'lookup',
		'get',
		'fetch',
		'userWebhookUrl',
		body
	);
	return fn(isSafeUrl, checkUrl, checkUrlResolved, createPinnedLookup, lookup, get, fetch, userWebhookUrl);
}

describe('docs/extensions/safe-url.md examples', () => {
	const markdown = readFileSync(DOC_PATH, 'utf8');
	const blocks = extractJsBlocks(markdown);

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
		expect(isSafeUrl(url)).toBe(true);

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
			runFirstExample(blocks[0], { userWebhookUrl: url, lookup, get, fetch })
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
			runFirstExample(blocks[0], {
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

		await runFirstExample(blocks[0], {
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

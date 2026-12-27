import { createServer } from 'node:http';
import { readFileSync } from 'node:fs';
import { describe, it, expect } from 'vitest';
import { parse } from 'yaml';
import { externalLinksOf, collectExternalUrls, crawlUrl, crawlExternalLinks, looksLikeSoft404, publicUrlProblem, rawMarkdownUrl } from '../scripts/check-external-links.js';
describe('scheduled external documentation checks', () => {
	it('collects visible targets with deduplicated URLs', () => {
		expect(externalLinksOf('`[not](https://example.com/no)`')).toEqual([]);
		const result = collectExternalUrls([{ relative: 'README.md', text: '[one](https://example.com/x#a) [two](https://example.com/x#b)' }]);
		expect([...result.urls.keys()]).toEqual(['https://example.com/x']);
		expect(result.urls.get('https://example.com/x')).toHaveLength(2);
	});
	it('refuses private and credentialed targets', async () => {
		for (const url of ['http://127.0.0.1/', 'http://localhost./', 'https://user:secret@example.com']) expect(publicUrlProblem(url)).toBeTruthy();
		let fetched = false;
		expect((await crawlUrl('http://localhost./', { fetchImpl: () => { fetched = true; } })).ok).toBe(false);
		expect(fetched).toBe(false);
	});
	it('distinguishes successful pages, redirects and missing pages', async () => {
		const fetchImpl = async (url) => url.endsWith('/old') ? new Response('', { status: 301, headers: { location: '/new' } }) : new Response('<h1>Guide</h1>', { status: 200 });
		expect((await crawlUrl('https://example.com/new', { fetchImpl })).ok).toBe(true);
		expect((await crawlUrl('https://example.com/old', { fetchImpl })).kind).toBe('redirect');
		expect((await crawlUrl('https://example.com/gone', { fetchImpl: async () => new Response('<title>404 - Page not found</title>', { headers: { 'content-type': 'text/html' } }) })).ok).toBe(false);
		expect(looksLikeSoft404('<h1>How to handle 404 responses</h1>')).toBe(false);
	});
	it('paces requests to one site and fails on a rate limit or a missing page', async () => {
		const times = [];
		const site = createServer((req, res) => {
			times.push(Date.now());
			res.writeHead(req.url === '/busy' ? 429 : req.url === '/gone' ? 404 : 200);
			res.end();
		});
		await new Promise(resolve => site.listen(0, '127.0.0.1', resolve));
		try {
			const root = 'http://127.0.0.1:' + site.address().port;
			const results = await crawlExternalLinks(['/busy', '/gone', '/ok'].map(path => root + path), { allowPrivate: true });
			expect(results.map(r => [r.ok, r.kind])).toEqual([[false, 'rate-limited'], [false, 'http-error'], [true, 'ok']]);
			expect(times).toHaveLength(3);
			expect(times[2] - times[0]).toBeGreaterThan(1000);
		} finally {
			await new Promise(resolve => site.close(resolve));
		}
	}, 10000);

	it('recognizes only an exact sign-in redirect for an authenticated GitHub form', async () => {
		const form = 'https://github.com/lanteanio/svelte-adapter-uws-extensions/issues/new?template=bug_report.yml';
		const fetchImpl = url => url === form
			? new Response('', { status: 302, headers: { location: '/login?return_to=' + encodeURIComponent(form) } })
			: new Response('Sign in');
		expect(await crawlUrl(form, { fetchImpl })).toMatchObject({ ok: true, kind: 'login' });
		for (const url of [form + '&other=1', form.replace('issues/new', 'docs')]) {
			expect((await crawlUrl(url, { fetchImpl: value => fetchImpl(value === url ? form : value) })).kind).toBe('redirect');
		}
	});

	it('requires the matching registry manifest when npm denies a versions page', async () => {
		const url = 'https://www.npmjs.com/package/example?activeTab=versions';
		const check = (name, version = '1.0.0') => crawlUrl(url, { fetchImpl: target => {
			if (target === url) return new Response('', { status: 403 });
			expect(target).toBe('https://registry.npmjs.org/example/latest');
			return Response.json({ name, version });
		} });
		expect(await check('example')).toMatchObject({ ok: true, kind: 'registry' });
		expect(await check('another')).toMatchObject({ ok: false, kind: 'registry' });
		for (const version of [{}, '  ', null]) {
			expect(await check('example', version)).toMatchObject({ ok: false, kind: 'registry' });
		}
		expect((await crawlUrl(url, { fetchImpl: () => new Response('', { status: 404 }) })).ok).toBe(false);
	});

	it('bounds concurrent requests and retains input order', async () => {
		let active = 0, peak = 0;
		const urls = Array.from({ length: 7 }, (_, i) => 'https://site' + i + '.example.com/');
		const result = await crawlExternalLinks(urls, { concurrency: 2, fetchImpl: async () => { active++; peak = Math.max(peak, active); await new Promise((resolve) => setTimeout(resolve, 2)); active--; return new Response('ok'); } });
		expect(peak).toBe(2);
		expect(result.map((entry) => entry.url)).toEqual(urls);
	});
	it('keeps external requests off push and pull request runs', () => {
		const workflow = parse(readFileSync(new URL('../.github/workflows/docs-links.yml', import.meta.url), 'utf8'));
		expect(workflow.on).toHaveProperty('schedule');
		expect(workflow.on).toHaveProperty('workflow_dispatch');
		expect(workflow.on).not.toHaveProperty('push');
		expect(workflow.on).not.toHaveProperty('pull_request');
		expect(workflow.permissions.contents).toBe('read');
	});
});

it('retains and verifies owned sibling Markdown fragments', async () => {
	const base = 'https://github.com/lanteanio/svelte-adapter-uws';
	const links = collectExternalUrls([{ relative: 'README.md', text: '[live](' + base + '#testing) [dead](' + base + '#retired)' }]);
	expect([...links.urls.keys()]).toEqual([base + '#testing', base + '#retired']);
	const fetched = [];
	// The raw Markdown, as raw.githubusercontent.com serves it: anchors come
	// from the heading-slug rule and explicit HTML anchors, never from the
	// rendered page, which carries no heading ids for a README this large.
	const markdown = [
		'# Adapter', '',
		'## Testing', '',
		'## Layered admission (upgrade path / message path)', '',
		'<a id="compat-anchor"></a>', ''
	].join('\n');
	const fetchImpl = async (url) => {
		fetched.push(url);
		return new Response(markdown, { headers: { 'content-type': 'text/plain; charset=utf-8' } });
	};
	expect((await crawlUrl(base + '#testing', { fetchImpl })).ok).toBe(true);
	expect((await crawlUrl(base + '#layered-admission-upgrade-path--message-path', { fetchImpl })).ok).toBe(true);
	expect((await crawlUrl(base + '#compat-anchor', { fetchImpl })).ok).toBe(true);
	expect((await crawlUrl(base + '#retired', { fetchImpl })).kind).toBe('missing-fragment');
	expect((await crawlUrl(base + '/blob/dev/docs/releasing.md#stable-promotion', { fetchImpl })).kind).toBe('missing-fragment');
	expect(fetched).toContain('https://raw.githubusercontent.com/lanteanio/svelte-adapter-uws/HEAD/README.md');
	expect(fetched).toContain('https://raw.githubusercontent.com/lanteanio/svelte-adapter-uws/dev/docs/releasing.md');
	expect(fetched.every((url) => url.startsWith('https://raw.githubusercontent.com/'))).toBe(true);
	// A rendered page answering in place of the Markdown never confirms a fragment.
	const htmlImpl = async () => new Response('<h2 id="user-content-testing">Testing</h2>', { headers: { 'content-type': 'text/html' } });
	expect((await crawlUrl(base + '#testing', { fetchImpl: htmlImpl })).kind).toBe('missing-fragment');
	expect(rawMarkdownUrl(new URL('https://github.com/lanteanio/svelte-realtime/blob/main/CHANGELOG.md'))).toBe('https://raw.githubusercontent.com/lanteanio/svelte-realtime/main/CHANGELOG.md');
});

it('reports malformed owned fragments without interrupting the remaining crawl', async () => {
	const urls = ['https://github.com/lanteanio/svelte-adapter-uws#bad%ZZ', 'https://example.com/valid'];
	const results = await crawlExternalLinks(urls, { fetchImpl: async () => new Response('ok') });
	expect(results.map(result => result.kind)).toEqual(['invalid-url', 'ok']);
});

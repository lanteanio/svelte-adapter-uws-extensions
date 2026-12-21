import { describe, it, expect } from 'vitest';
import { capabilityCookie } from '../src/capability-cookie.js';
import { loadDocExample } from './helpers/doc-example.js';

const cap = capabilityCookie({ secret: '9c6a2e5f8b3d10474edb92c05af6138b', ttlSeconds: 300 });
const { handle } = await loadDocExample('docs/extensions/upgrade-admission.md', 'export const handle', {
	modules: { '#lib/server/cap.js': { cap } }
});
const typed = type => new Response('body', { headers: { 'content-type': type } });

describe('documented capability cookie handle hook', () => {
	it.each([
		['a page', false, typed('text/html')],
		['a page with a charset', false, typed('text/html; charset=utf-8')],
		['navigation data', true, typed('application/json')],
		['streamed navigation data', true, typed('text/sveltekit-data')]
	])('issues a valid cookie on %s', async (_name, isDataRequest, response) => {
		await handle({ event: { isDataRequest }, resolve: () => response });
		const [cookie, ...others] = response.headers.getSetCookie();
		expect(others).toEqual([]);
		expect(cap.verify(cookie.split(';')[0], { required: true })).toBe(true);
	});

	it.each([
		['an API response', false, typed('application/json')],
		['an empty response', false, new Response(null, { status: 204 })],
		['a redirect', false, Response.redirect('https://shop.example/login', 303)],
		['a redirected data request', true, Response.redirect('https://shop.example/login', 303)],
		['a network error', false, Response.error()]
	])('returns %s unchanged', async (_name, isDataRequest, response) => {
		expect(await handle({ event: { isDataRequest }, resolve: () => response })).toBe(response);
		expect(response.headers.getSetCookie()).toEqual([]);
	});
});

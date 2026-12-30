// The capability cookie guide inside a real SvelteKit app: its hooks are built
// with the adapter, started with Node and visited with the adapter's client.
import { spawn, spawnSync } from 'node:child_process';
import { once } from 'node:events';
import { cpSync, mkdirSync, readdirSync, readFileSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { stripVTControlCharacters } from 'node:util';
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from 'vitest';
import { WebSocket } from 'ws';
import { docExample } from './helpers/doc-example.js';
import { kitAppDirectory } from './helpers/kit-app.js';

const root = fileURLToPath(new URL('..', import.meta.url));
const vite = join(root, 'node_modules/vite/bin/vite.js');
const PAGE = 'docs/extensions/upgrade-admission.md';
const EXTENSIONS = 'svelte-adapter-uws-extensions';
const TTL_SECONDS = 5;
const OLD = '4f1c9a7be2d05836a1f4c7093bd8e625', NEW = 'b83e0d6f5a2971c4e60d8b1f7a4c3952';
const POSTURES = ['normal', 'elevated'];
let app;

function write(path, content) {
	mkdirSync(dirname(join(app, path)), { recursive: true });
	writeFileSync(join(app, path), content);
}

/** Link installed packages. The extensions are copied, because Vite treats a linked package as source. */
function installPackages() {
	const from = join(root, 'node_modules'), to = join(app, 'node_modules');
	const link = name => symlinkSync(join(from, name), join(to, name), 'junction');
	mkdirSync(to);
	for (const name of readdirSync(from)) {
		if (name.startsWith('.') || name === EXTENSIONS) continue;
		if (!name.startsWith('@')) { link(name); continue; }
		mkdirSync(join(to, name));
		for (const scoped of readdirSync(join(from, name))) link(name + '/' + scoped);
	}
	cpSync(join(root, 'src'), join(to, EXTENSIONS, 'src'), { recursive: true });
	cpSync(join(root, 'package.json'), join(to, EXTENSIONS, 'package.json'));
}

beforeAll(() => {
	app = kitAppDirectory('capability-cookie-app');
	installPackages();
	write('package.json', JSON.stringify({
		name: 'capability-cookie-app', private: true, type: 'module', imports: { '#lib/*': './src/lib/*' },
		dependencies: { [EXTENSIONS]: '*', 'svelte-adapter-uws': '*' }
	}));
	write('vite.config.js', `import adapter from 'svelte-adapter-uws';
		import uws from 'svelte-adapter-uws/vite';
		import { sveltekit } from '@sveltejs/kit/vite';
		const protection = process.env.POSTURE;
		export default { plugins: [sveltekit({ adapter: adapter({ out: 'build-' + protection, websocket: { protection } }) }), uws()] };`);
	write('src/app.html', '<!doctype html><html><head>%sveltekit.head%</head><body>%sveltekit.body%</body></html>');
	write('src/routes/+page.svelte', '<h1>Board</h1>');
	write('src/routes/+page.server.js', 'export const load = () => ({ at: Date.now() });');
	write('src/hooks.server.js', docExample(PAGE, 'export const handle'));
	write('src/hooks.ws.js', docExample(PAGE, 'cap.verify(') + '\n' + docExample(PAGE, 'export function authenticate'));
	const cookies = docExample(PAGE, 'previousSecret: process.env');
	const shortLived = cookies.replace('ttlSeconds: 300', 'ttlSeconds: ' + TTL_SECONDS);
	expect(shortLived).not.toBe(cookies);
	write('src/lib/server/cap.js', `import { capabilityCookie } from '${EXTENSIONS}/capability-cookie';\n` + shortLived);
	for (const POSTURE of POSTURES) {
		const result = spawnSync(process.execPath, [vite, 'build'], {
			cwd: app, encoding: 'utf8', timeout: 60_000,
			env: { ...process.env, POSTURE, NODE_ENV: undefined, VITEST: undefined }
		});
		expect(result.status, result.stdout + result.stderr).toBe(0);
	}
}, 150_000);

afterAll(() => {
	if (app) rmSync(app, { recursive: true, force: true, maxRetries: 10, retryDelay: 200 });
});

const cleanups = [];
afterEach(async () => {
	for (const cleanup of cleanups.splice(0).reverse()) await cleanup();
	vi.unstubAllGlobals();
});

/** Start one built server and wait for its address. */
async function serve(posture, { secret, previousSecret }) {
	const env = { ...process.env, NODE_ENV: undefined, VITEST: undefined, HOST: '127.0.0.1', PORT: '0', ADDRESS_HEADER: 'x-client-ip', CAP_SECRET: secret };
	delete env.CAP_SECRET_PREV;
	if (previousSecret) env.CAP_SECRET_PREV = previousSecret;
	const child = spawn(process.execPath, ['build-' + posture], { cwd: app, env, stdio: ['ignore', 'pipe', 'pipe'] });
	const closed = once(child, 'close');
	const stop = async () => { child.kill('SIGKILL'); await closed; };
	cleanups.push(stop);
	let output = '';
	const listening = new Promise(resolve => {
		for (const stream of [child.stdout, child.stderr]) stream.on('data', chunk => {
			output = stripVTControlCharacters(output + chunk);
			const address = /http:\/\/127\.0\.0\.1:\d+(?=\D)/.exec(output);
			if (address) resolve(address[0]);
		});
	});
	const address = await Promise.race([listening, closed.then(() => null)]);
	if (!address) throw new Error('the server exited\n' + output);
	return { address, stop };
}

/**
 * One browser: a cookie jar that forgets expired cookies, an address of its
 * own, and the adapter's client. `statuses` lists the answers to its upgrades.
 */
let visitors = 0;
function browser() {
	const ip = '10.0.' + (++visitors >> 8) + '.' + (visitors & 255);
	const jar = new Map();
	const statuses = [], sockets = [];
	const headers = url => {
		for (const [name, { until }] of jar) if (Date.now() >= until) jar.delete(name);
		const cookie = [...jar].map(([name, { value }]) => name + '=' + value).join('; ');
		return { origin: new URL(url).origin.replace('ws:', 'http:'), 'x-client-ip': ip, ...(cookie && { cookie }) };
	};
	const request = async (url, init = {}) => {
		const response = await realFetch(url, { ...init, headers: { ...headers(url), ...init.headers } });
		for (const line of response.headers.getSetCookie()) {
			const [, name, value, maxAge] = /^([^=]+)=([^;]*);.*Max-Age=(\d+)/i.exec(line);
			jar.set(name, { value, until: Date.now() + maxAge * 1000 });
		}
		return response;
	};
	class BrowserSocket extends WebSocket {
		constructor(url, protocols) {
			super(url, protocols, { headers: headers(url) });
			sockets.push(this);
			this.on('open', () => statuses.push(101));
			this.on('unexpected-response', (_request, response) => {
				statuses.push(response.statusCode);
				response.resume();
				this.emit('error', new Error('upgrade refused'));
				this.emit('close', 1006, Buffer.alloc(0));
			});
			this.on('error', () => {});
		}
	}
	return {
		statuses, jar,
		async open(address, path = '/') {
			const response = await request(address + path);
			expect(response.status).toBe(200);
			await response.text();
		},
		/** Connect with the adapter's client. It holds one connection at a time. */
		async connect(address, options = {}) {
			vi.stubGlobal('window', globalThis);
			vi.stubGlobal('fetch', request);
			vi.stubGlobal('WebSocket', BrowserSocket);
			const { connect } = await import('svelte-adapter-uws/client');
			const connection = connect({ url: address.replace('http:', 'ws:') + '/ws', reconnectInterval: 100, ...options });
			cleanups.push(() => connection.close());
			return connection;
		},
		cut() { for (const socket of sockets) socket.terminate(); },
		cookiesExpired: () => vi.waitFor(() => {
			headers('http://127.0.0.1');
			expect(jar.size).toBe(0);
		}, { timeout: (TTL_SECONDS + 5) * 1000 })
	};
}
const realFetch = globalThis.fetch;

describe('a page that stays open longer than its cookie, while the server is under pressure', () => {
	it.each([
		['comes back with the authenticate hook and auth: true', { auth: true }, 101],
		['is refused without them', {}, 401]
	])('%s', async (_name, options, answer) => {
		const { address } = await serve('elevated', { secret: OLD });
		const page = browser();
		await page.open(address);
		await page.connect(address, options);
		await vi.waitFor(() => expect(page.statuses).toEqual([101]), 5000);

		await page.cookiesExpired();
		page.cut();
		await vi.waitFor(() => expect(page.statuses.length).toBeGreaterThan(1), 10_000);
		expect(page.statuses.slice(0, 2)).toEqual([101, answer]);
	}, 60_000);

	it('a client-side navigation renews the cookie', async () => {
		const { address } = await serve('elevated', { secret: OLD });
		const page = browser();
		await page.open(address);
		const [[name, { value }]] = page.jar;
		await page.open(address, '/__data.json');
		expect(page.jar.get(name).value).not.toBe(value);
	}, 60_000);
});

/** The settings of the three steps, as the page prints them. */
function rotationSteps() {
	const values = { old: OLD, new: NEW, 'remove the variable': undefined };
	const rows = readFileSync(join(root, PAGE), 'utf8').matchAll(/^\| (\d) \| (old|new) \| (old|new|remove the variable) \|/gm);
	return [...rows].map(([, step, secret, previousSecret]) => ({
		step: Number(step), settings: { secret: values[secret], previousSecret: values[previousSecret] }
	}));
}

/**
 * 24 visitors behind a balancer that takes the servers in turn: every pair of
 * the server that renders the page and the one that gets the upgrade occurs.
 */
async function answersToVisitors(servers) {
	const answers = [];
	for (let i = 0; i < 24; i++) {
		const page = browser();
		await page.open(servers[i % 3].address);
		const connection = await page.connect(servers[Math.floor(i / 3) % 3].address);
		await vi.waitFor(() => expect(page.statuses).not.toEqual([]), { timeout: 5000, interval: 5 });
		connection.close();
		answers.push(page.statuses[0]);
	}
	return answers;
}

describe.each(POSTURES)('rotating the secret on three servers, posture %s', posture => {
	const everybodyIn = Array(24).fill(101);

	it('lets every visitor in at the first try after each server of each step', async () => {
		const steps = rotationSteps();
		expect(steps.map(({ step }) => step)).toEqual([1, 2, 3]);
		const servers = await Promise.all([1, 2, 3].map(() => serve(posture, { secret: OLD })));
		expect(await answersToVisitors(servers)).toEqual(everybodyIn);
		for (const { step, settings } of steps) {
			// The page says to wait until no cookie of the old secret is left.
			if (step === 3) {
				const last = browser();
				await last.open(servers[2].address);
				await last.cookiesExpired();
			}
			for (let i = 0; i < 3; i++) {
				await servers[i].stop();
				servers[i] = await serve(posture, settings);
				expect(await answersToVisitors(servers), `step ${step}, server ${i + 1}`).toEqual(everybodyIn);
			}
		}
	}, 180_000);

	it('refuses visitors when the first step is left out', async () => {
		const settings = [{ secret: NEW, previousSecret: OLD }, { secret: OLD }, { secret: OLD }];
		const servers = await Promise.all(settings.map(one => serve(posture, one)));
		const answers = await answersToVisitors(servers);
		expect(answers.filter(status => status === 401).length).toBeGreaterThan(0);
	}, 60_000);
});

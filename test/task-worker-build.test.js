// The worker example of docs/extensions/tasks.md inside a real SvelteKit app:
// served by `vite dev`, then built with the adapter and started with Node.
import { spawn, spawnSync } from 'node:child_process';
import { once } from 'node:events';
import { cpSync, existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { stripVTControlCharacters } from 'node:util';
import { afterAll, beforeAll, expect, it } from 'vitest';
import { docExample } from './helpers/doc-example.js';

const root = fileURLToPath(new URL('..', import.meta.url));
const vite = join(root, 'node_modules/vite/bin/vite.js');
const PAGE = 'docs/extensions/tasks.md';
const EXTENSIONS = 'svelte-adapter-uws-extensions';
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
	app = mkdtempSync(join(tmpdir(), 'task-worker-app-'));
	installPackages();
	write('package.json', JSON.stringify({
		name: 'task-worker-app', private: true, type: 'module', imports: { '#lib/*': './src/lib/*' },
		dependencies: { [EXTENSIONS]: '*', 'svelte-adapter-uws': '*', sharp: '*' }
	}));
	write('vite.config.js', `import adapter from 'svelte-adapter-uws';
		import { sveltekit } from '@sveltejs/kit/vite';
		export default { plugins: [sveltekit({ adapter: adapter() })] };`);
	write('src/app.html', '<!doctype html><html><head>%sveltekit.head%</head><body>%sveltekit.body%</body></html>');
	write('src/lib/server/tasks.js', `import { createTaskRunner } from '${EXTENSIONS}/postgres/tasks';
		import { mockPgClient } from '${EXTENSIONS}/testing';
		export const tasks = createTaskRunner(mockPgClient(), { recoveryInterval: 0, dispatchInterval: 0, cleanupInterval: 0 });`);
	write('src/lib/server/thumbnails.js', docExample(PAGE, 'function createThumbnail'));
	write('src/routes/thumbnails/+server.js', `import { createThumbnail } from '#lib/server/thumbnails.js';
		export async function GET({ url }) {
			try { return Response.json(await createThumbnail(url.searchParams.get('key'))); }
			catch (error) { return Response.json({ code: error.code, message: error.message }, { status: 500 }); }
		}`);
	write('workers/resize.js', docExample(PAGE, 'export default async function resize'));
	write('workers/storage.js', `import { mkdir, readFile, writeFile } from 'node:fs/promises';
		const file = key => new URL('../objects/' + key, import.meta.url);
		export const readObject = key => readFile(file(key));
		export async function writeObject(key, bytes) {
			await mkdir(new URL('.', file(key)), { recursive: true });
			await writeFile(file(key), bytes);
		}`);
	rmSync(join(app, 'node_modules/sharp'), { recursive: true, force: true });
	write('node_modules/sharp/package.json', '{"type":"module","exports":"./index.js"}');
	write('node_modules/sharp/index.js', `import { isMainThread } from 'node:worker_threads';
		export default image => ({ resize: (width, height) => ({
			toBuffer: async () => Buffer.from([isMainThread ? 'main' : 'worker', width + 'x' + height, image].join(' '))
		}) });`);
	write('objects/uploads/123.jpg', 'image');
}, 60_000);

afterAll(() => rmSync(app, { recursive: true, force: true, maxRetries: 10, retryDelay: 200 }));

/** Start a server in the app, request one thumbnail and return the answer with the server's output. */
async function requestThumbnail(args) {
	rmSync(join(app, 'objects/thumbs'), { recursive: true, force: true });
	const child = spawn(process.execPath, args, {
		cwd: app, env: { ...process.env, NODE_ENV: undefined, VITEST: undefined, HOST: '127.0.0.1', PORT: '0' },
		stdio: ['ignore', 'pipe', 'pipe'], timeout: 60_000, killSignal: 'SIGKILL'
	});
	let output = '', answer;
	const closed = once(child, 'close');
	// Both servers pick a free port and print it.
	const listening = new Promise(resolve => {
		for (const stream of [child.stdout, child.stderr]) stream.on('data', chunk => {
			output = stripVTControlCharacters(output + chunk);
			const address = /http:\/\/127\.0\.0\.1:\d+(?=\D)/.exec(output);
			if (address) resolve(address[0]);
		});
	});
	try {
		const address = await Promise.race([listening, closed.then(() => null)]);
		if (!address) throw new Error('the server exited');
		const response = await fetch(address + '/thumbnails?key=uploads/123.jpg');
		answer = { status: response.status, body: await response.json() };
	} catch (error) {
		throw new Error(error.message + '\n' + output, { cause: error });
	} finally {
		child.kill('SIGKILL');
		await closed;
	}
	return { ...answer, output };
}
function build() {
	const result = spawnSync(process.execPath, [vite, 'build'], {
		cwd: app, encoding: 'utf8', env: { ...process.env, NODE_ENV: undefined, VITEST: undefined }, timeout: 60_000
	});
	expect(result.status, result.stdout + result.stderr).toBe(0);
	return result.stdout + result.stderr;
}
const thumbnail = () => readFileSync(join(app, 'objects/thumbs/uploads/123.jpg'), 'utf8');
const done = { status: 200, body: { key: 'thumbs/uploads/123.jpg' } };

it('runs the documented worker in development and in the built server', async () => {
	expect(await requestThumbnail([vite, 'dev', '--host', '127.0.0.1', '--port', '0'])).toMatchObject(done);
	expect(thumbnail()).toBe('worker 320x320 image');

	expect(build()).not.toContain('POSTGRES-TASKS-WORKER-FILE');
	expect(await requestThumbnail(['build'])).toMatchObject(done);
	expect(thumbnail()).toBe('worker 320x320 image');
}, 120_000);

it('names a worker file that the build left out, without failing the build', async () => {
	write('src/lib/server/thumbnails.js', docExample(PAGE, 'function createThumbnail')
		.replace("pathToFileURL('workers/resize.js')", "new URL('./workers/resize.js', import.meta.url)"));
	write('src/lib/server/workers/resize.js', 'export default async ({ input }) => ({ key: input.key });');
	const report = /event=postgres\.tasks\.worker-file\.missing .*workers\/resize\.js/;
	expect(build()).toMatch(report);
	const result = await requestThumbnail(['build']);
	expect(result).toMatchObject({ status: 500, body: { code: 'ERR_MODULE_NOT_FOUND' } });
	expect(result.output).toMatch(report);
	expect(existsSync(join(app, 'objects/thumbs'))).toBe(false);
}, 120_000);

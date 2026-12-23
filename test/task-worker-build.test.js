// The worker example of docs/extensions/tasks.md inside a real SvelteKit app:
// served by `vite dev`, then built with the adapter and started with Node.
import { existsSync, readFileSync, rmSync } from 'node:fs';
import { join } from 'node:path';
import { afterAll, beforeAll, expect, it } from 'vitest';
import { docExample } from './helpers/doc-example.js';
import { createKitApp, EXTENSIONS, vite } from './helpers/kit-app.js';

const PAGE = 'docs/extensions/tasks.md';
let app, kit, write;

beforeAll(() => {
	kit = createKitApp('task-worker-app', { sharp: '*' });
	({ path: app, write } = kit);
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

afterAll(() => kit?.remove());

/** Start a server in the app, request one thumbnail and return the answer with the server's output. */
async function requestThumbnail(args) {
	rmSync(join(app, 'objects/thumbs'), { recursive: true, force: true });
	const { result, output } = await kit.serve(args, async address => {
		const response = await fetch(address + '/thumbnails?key=uploads/123.jpg');
		return { status: response.status, body: await response.json() };
	});
	return { ...result, output };
}
function build() {
	const { status, output } = kit.build();
	expect(status, output).toBe(0);
	return output;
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

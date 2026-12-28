import { execFileSync, spawnSync } from 'node:child_process';
import { copyFileSync, cpSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { afterAll, beforeAll, expect, it, vi } from 'vitest';
import { npmCli } from './helpers/npm-cli.js';

const name = 'svelte-adapter-uws-extensions';
const peer = 'svelte-adapter-uws';
const alternate = 'svelte-adapter-ws';
const repo = fileURLToPath(new URL('..', import.meta.url));
let temp;
let root;
let ws;

beforeAll(() => {
	temp = mkdtempSync(join(tmpdir(), 'extensions-loader-'));
	root = join(temp, 'default');
	ws = join(temp, 'alternate');
	const [packed] = JSON.parse(execFileSync(process.execPath, [
		npmCli('adapter consumer'), 'pack', '--json', '--ignore-scripts', '--pack-destination', temp
	], { cwd: repo, encoding: 'utf8' }));
	for (const consumer of ['default', 'alternate']) {
		const installed = consumer + '/node_modules/' + name;
		mkdirSync(join(temp, installed), { recursive: true });
		execFileSync('tar', ['-xf', packed.filename, '--strip-components=1', '-C', installed], { cwd: temp });
		writeFileSync(join(temp, consumer, 'package.json'), '{"type":"module"}');
		writeFileSync(join(temp, consumer, 'policy.js'), `export { isSafeUrl } from '${name}/safe-url';`);
	}
	for (const part of ['package.json', 'src']) {
		cpSync(join(repo, 'node_modules', peer, part), join(root, 'node_modules', peer, part), { recursive: true });
	}
	writeFileSync(join(root, 'rate.js'), `export { createRateLimit } from '${name}/redis/ratelimit';`);
	const provider = join(ws, 'node_modules', alternate);
	mkdirSync(provider);
	writeFileSync(join(provider, 'package.json'), JSON.stringify({
		name: alternate, type: 'module', exports: { '.': './index.js', './safe-url': './policy.js' }
	}));
	writeFileSync(join(provider, 'index.js'), "throw Error('server startup imported');");
	copyFileSync(join(repo, 'node_modules', peer, 'src/safe-url.js'), join(provider, 'helper.js'));
	writeFileSync(join(provider, 'policy.js'), `
		import { isSafeUrl } from './helper.js';
		isSafeUrl.provider = '${alternate}';
		export { isSafeUrl };
	`);
}, 60_000);

afterAll(() => {
	if (temp) rmSync(temp, { recursive: true, force: true });
});

// Each Node process loads Vite from scratch and checks both SSR settings.
for (const flags of [[], ['--no-experimental-require-module']]) {
	it.each([peer, alternate])(`loads development SSR with both noExternal settings and %s (${flags[0] ?? 'default'})`, provider => {
		const run = spawnSync(process.execPath, [...flags, '--input-type=module', '-e', `
			import assert from 'node:assert/strict';
			import { createServer } from 'vite';
			for (const noExternal of [true, ['${name}']]) {
				const server = await createServer({
					root: process.argv[1], configFile: false, logLevel: 'silent', ssr: { noExternal },
					server: { middlewareMode: true, watch: null, hmr: false },
					optimizeDeps: { noDiscovery: true }
				});
				try {
					if ('${provider}' === '${peer}') {
						const { createRateLimit } = await server.ssrLoadModule('/rate.js');
						assert.throws(() => createRateLimit({}, { points: 0, interval: 1 }), /positive integer/);
					}
					const { isSafeUrl } = await server.ssrLoadModule('/policy.js');
					if ('${provider}' === '${alternate}') assert.equal(isSafeUrl.provider, '${alternate}');
					assert.equal(isSafeUrl('https://example.com/'), true);
					assert.equal(isSafeUrl('http://127.0.0.1/'), false);
				} finally {
					await server.close();
				}
			}
		`, provider === peer ? root : ws], {
			cwd: repo, env: { ...process.env, NODE_ENV: 'development', SVELTE_REALTIME_ADAPTER: provider },
			encoding: 'utf8', timeout: 30_000
		});
		if (run.error) throw run.error;
		expect(run.status, run.stderr).toBe(0);
	}, 30_000);
}

it.runIf(process.features.require_module).each([
	['with the alternate at build time', true],
	['with the alternate installed after the build', false]
])('uses the selected peer in a CommonJS build %s', async (_label, installed) => {
	const { build } = await import('vite');
	const input = installed ? ws : root;
	vi.stubEnv('NODE_ENV', 'production');
	await build({
		root: input, configFile: false, logLevel: 'silent', ssr: { noExternal: true },
		build: {
			ssr: join(input, 'policy.js'),
			outDir: join(ws, 'dist'),
			rolldownOptions: { output: { format: 'cjs', entryFileNames: 'policy.cjs' } }
		}
	});
	vi.unstubAllEnvs();
	const run = spawnSync(process.execPath, ['-e', `
		const assert = require('node:assert/strict');
		assert.throws(() => require.resolve('${peer}'), { code: 'MODULE_NOT_FOUND' });
		const { isSafeUrl } = require('./dist/policy.cjs');
		assert.equal(isSafeUrl.provider, '${alternate}');
		assert.equal(isSafeUrl('https://example.com/'), true);
		assert.equal(isSafeUrl('http://127.0.0.1/'), false);
	`], { cwd: ws, env: { ...process.env, SVELTE_REALTIME_ADAPTER: alternate }, encoding: 'utf8' });
	expect(run.status, run.stderr).toBe(0);
}, 30_000);

it('joins concurrent native imports of the adapter in a fresh process', () => {
	for (let i = 0; i < 5; i++) {
		const run = spawnSync(process.execPath, ['--input-type=module', '-e', `
			import assert from 'node:assert/strict';
			const [admission, manifest, policy, helper] = await Promise.all([
				import('${name}/admission'), import('${peer}/observability'),
				import('${name}/safe-url'), import('${peer}/safe-url')
			]);
			assert.deepEqual(admission.PRESSURE_REASONS, Object.keys(manifest.PRESSURE_REASON_CODES));
			assert.equal(policy.isSafeUrl, helper.isSafeUrl);
		`], { cwd: root, encoding: 'utf8' });
		expect(run.status, run.stderr).toBe(0);
	}
}, 30_000);

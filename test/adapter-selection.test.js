import { spawnSync } from 'node:child_process';
import { copyFileSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { describe, expect, it } from 'vitest';

const repo = fileURLToPath(new URL('..', import.meta.url));
const manifest = JSON.parse(readFileSync(join(repo, 'package.json'), 'utf8'));

function node(flags, code, options) {
	return spawnSync(process.execPath, [...flags, '-e', code], { cwd: repo, encoding: 'utf8', ...options });
}

it('exports the same names and objects with and without synchronous ESM support', () => {
	for (const flags of [[], ['--no-experimental-require-module']]) {
		const result = node([...flags, '--input-type=module'], `
			import assert from 'node:assert/strict';
			import { readFileSync } from 'node:fs';
			const { name, exports: entries } = JSON.parse(readFileSync('./package.json', 'utf8'));
			await Promise.all(Object.entries(entries).map(async ([entry, target]) => {
				const mod = await import(name + entry.slice(1));
				const implementation = await import(target.default);
				assert.deepEqual(Object.keys(mod), Object.keys(implementation), entry);
				for (const key of Object.keys(mod)) assert.equal(mod[key], implementation[key], entry + '.' + key);
			}));
		`);
		expect(result.status, result.stderr).toBe(0);
	}
}, 30_000);

it.runIf(process.features.require_module)('loads every production entry with require()', () => {
	const result = node([], `
		const assert = require('node:assert/strict');
		const { name, exports: entries } = require('./package.json');
		for (const entry of Object.keys(entries)) {
			// The adapter's own testing helpers use top-level await.
			if (entry === './testing' || entry === './sim') continue;
			assert.ok(Object.keys(require(name + entry.slice(1))).length, entry);
		}
		import(name + '/redis/pubsub').then(esm => {
			assert.equal(esm.createPubSubBus, require(name + '/redis/pubsub').createPubSubBus);
		});
	`);
	expect(result.status, result.stderr).toBe(0);
});

// Bun keeps the query of a target in the file name, which Node drops.
it('names plain files for Bun, in the conditions of every version', () => {
	const pick = (target, conditions) => {
		if (typeof target === 'string') return target;
		for (const [condition, inner] of Object.entries(target)) {
			const found = condition === 'default' || conditions.includes(condition) ? pick(inner, conditions) : undefined;
			if (found) return found;
		}
	};
	const target = manifest.imports['#adapter-module/*'];
	for (const added of [[], ['module-sync']]) {
		expect(pick(target, ['bun', 'node', 'node-addons', 'import', ...added])).toBe('./src/shared/adapter-modules/*.js');
	}
	expect(pick(target, ['node', 'node-addons', 'import', 'module-sync'])).toContain('adapter-native.js');
});

const bun = spawnSync('bun', ['--version'], { encoding: 'utf8' }).status === 0;
it.runIf(bun)('loads every entry on Bun', () => {
	const result = spawnSync('bun', ['-e', `
		const { name, exports: entries } = await Bun.file('./package.json').json();
		for (const entry of Object.keys(entries)) {
			if (!Object.keys(await import(name + entry.slice(1))).length) throw new Error(entry);
		}
		console.log('loaded');
	`], { cwd: repo, encoding: 'utf8', env: { ...process.env, SVELTE_REALTIME_ADAPTER: 'svelte-adapter-uws' } });
	expect(result.stdout.trim(), result.stderr).toBe('loaded');
}, 30_000);

function consumer(peers, selected, importOnly = false) {
	const root = mkdtempSync(join(tmpdir(), 'extensions-adapters-'));
	try {
		writeFileSync(join(root, 'package.json'), JSON.stringify(manifest));
		for (const file of ['adapter.js', 'adapter-sync.js', 'adapter-native.js', 'adapter-modules/safe-url.js', 'adapter-entries/safe-url.js', 'safe-url.js']) {
			mkdirSync(dirname(join(root, 'src/shared', file)), { recursive: true });
			copyFileSync(join(repo, 'src/shared', file), join(root, 'src/shared', file));
		}
		for (const name of peers) {
			const folder = join(root, 'node_modules', name);
			mkdirSync(folder, { recursive: true });
			writeFileSync(join(folder, 'package.json'), JSON.stringify({
				name, type: 'module', exports: importOnly
					? { '.': { import: './index.js' }, './safe-url': { import: './policy.js' } }
					: { '.': './index.js', './safe-url': './policy.js' }
			}));
			writeFileSync(join(folder, 'index.js'), "throw Error('server startup imported');");
			writeFileSync(join(folder, 'policy.js'), "export const checkUrl = () => '" + name + "';");
		}
		const env = { ...process.env };
		delete env.SVELTE_REALTIME_ADAPTER;
		if (selected !== undefined) env.SVELTE_REALTIME_ADAPTER = selected;
		return spawnSync(process.execPath, ['--input-type=module', '-e', `
			import { checkUrl, createPinnedLookup } from '${manifest.name}/safe-url';
			import assert from 'node:assert/strict';
			assert.throws(() => createPinnedLookup([]), /requires an adapter/);
			console.log(checkUrl());
		`], { cwd: root, env, encoding: 'utf8' });
	} finally {
		rmSync(root, { recursive: true, force: true });
	}
}

describe('adapter selection in an isolated application', () => {
	const peers = ['svelte-adapter-uws', 'svelte-adapter-ws', 'svelte-adapter-bunserve'];
	it.each(peers)('loads only the requested helper from %s', name => {
		for (const result of [consumer([name]), consumer(peers, name)]) {
			expect(result.status, result.stderr).toBe(0);
			expect(result.stdout.trim()).toBe(name);
		}
	});

	it('resolves an adapter that only exports an import condition', () => {
		const result = consumer([peers[0]], undefined, true);
		expect(result.status, result.stderr).toBe(0);
		expect(result.stdout.trim()).toBe(peers[0]);
	});

	it('rejects absent, ambiguous, unsupported and uninstalled providers', () => {
		expect(consumer([]).stderr).toContain('Install a supported adapter');
		expect(consumer(peers).stderr).toContain('Multiple adapters installed');
		expect(consumer(peers, 'other').stderr).toContain('must name an installed adapter');
		expect(consumer([peers[0]], peers[1]).stderr).toContain('must name an installed adapter');
		expect(consumer([peers[1]], peers[0]).stderr).toContain('must name an installed adapter');
	});
});

const entries = Object.keys(manifest.exports).filter(entry => entry !== './testing' && entry !== './sim');

/** Bundle every production entry the way each tool does by default. */
async function bundle(tool, format, input, root) {
	const output = { dir: root, format, entryFileNames: format === 'cjs' ? 'entry.cjs' : 'entry.mjs', chunkFileNames: format === 'cjs' ? '[hash].cjs' : '[hash].mjs' };
	const external = ['pg-native', 'uWebSockets.js'];
	if (tool === 'vite') {
		const { build } = await import('vite');
		return build({
			configFile: false, logLevel: 'silent', root: repo, ssr: { noExternal: true },
			build: { ssr: input, outDir: root, emptyOutDir: false, rolldownOptions: { external, output } }
		});
	}
	let bundled;
	if (tool === 'rolldown') {
		const { rolldown } = await import('rolldown');
		bundled = await rolldown({ input, platform: 'node', logLevel: 'silent', external });
	} else {
		// The adapter bundles the server output with Rollup and its own resolver.
		const [{ rollup }, { default: commonjs }, { default: json }, { serverBundleResolver }] = await Promise.all([
			import('rollup'), import('@rollup/plugin-commonjs'), import('@rollup/plugin-json'),
			import(new URL('../node_modules/svelte-adapter-uws/src/build-resolve.js', import.meta.url).href)
		]);
		bundled = await rollup({ input, external, onwarn() {}, plugins: [serverBundleResolver(), commonjs({ strictRequires: true }), json()] });
	}
	await bundled.write(output);
	await bundled.close();
}

it.each([
	['vite', 'es'], ['vite', 'cjs'], ['rolldown', 'es'], ['rolldown', 'cjs'], ['rollup', 'es']
])('carries the adapter in a %s bundle (%s) that runs without an installed adapter', async (tool, format) => {
	const root = mkdtempSync(join(tmpdir(), 'extensions-bundle-'));
	const input = join(repo, 'extensions-bundle-' + process.pid + '-' + tool + '-' + format + '.mjs');
	const environment = process.env.NODE_ENV;
	try {
		process.env.NODE_ENV = 'production';
		writeFileSync(input, entries.map((entry, i) => `export * as e${i} from '${manifest.name + entry.slice(1)}';`).join('\n'));
		await bundle(tool, format, input, root);
		for (const flags of [[], ['--no-experimental-require-module']]) {
			const run = node([...flags, '--input-type=module'], `
				import assert from 'node:assert/strict';
				import { createRequire } from 'node:module';
				import { pathToFileURL } from 'node:url';
				const require = createRequire(process.cwd() + '/entry.cjs');
				assert.throws(() => require.resolve('svelte-adapter-uws'), { code: 'MODULE_NOT_FOUND' });
				const loaded = ${format === 'cjs' ? "require('./entry.cjs')" : "await import(pathToFileURL(process.cwd() + '/entry.mjs'))"};
				for (let i = 0; i < ${entries.length}; i++) assert.ok(Object.keys(loaded['e' + i]).length);
				const { isSafeUrl } = loaded.e${entries.indexOf('./safe-url')};
				assert.equal(isSafeUrl('https://example.com/'), true);
				assert.equal(isSafeUrl('http://127.0.0.1/'), false);
				process.exit(0);
			`, { cwd: root });
			expect(run.status, run.stderr).toBe(0);
		}
	} finally {
		process.env.NODE_ENV = environment;
		rmSync(input, { force: true });
		rmSync(root, { recursive: true, force: true });
	}
}, 60_000);

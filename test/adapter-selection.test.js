import { spawnSync } from 'node:child_process';
import { copyFileSync, mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { describe, expect, it } from 'vitest';

function consumer(peers, selected) {
	const root = mkdtempSync(join(tmpdir(), 'extensions-adapters-'));
	try {
		writeFileSync(join(root, 'package.json'), '{"type":"module"}');
		for (const file of ['adapter.js', 'safe-url.js']) {
			copyFileSync(new URL('../src/shared/' + file, import.meta.url), join(root, file));
		}
		for (const name of peers) {
			const folder = join(root, 'node_modules', name);
			mkdirSync(folder, { recursive: true });
			writeFileSync(join(folder, 'package.json'), JSON.stringify({
				name, type: 'module', exports: { '.': './index.js', './safe-url': './policy.js' }
			}));
			writeFileSync(join(folder, 'index.js'), "throw Error('server startup imported');");
			writeFileSync(join(folder, 'policy.js'), "export const checkUrl = () => '" + name + "';");
		}
		const env = { ...process.env };
		delete env.SVELTE_REALTIME_ADAPTER;
		if (selected !== undefined) env.SVELTE_REALTIME_ADAPTER = selected;
		return spawnSync(process.execPath, ['--input-type=module', '-e', `
			import { checkUrl, createPinnedLookup } from './safe-url.js';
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

	it('rejects absent, ambiguous, unsupported and uninstalled providers', () => {
		expect(consumer([]).stderr).toContain('Install a supported adapter');
		expect(consumer(peers).stderr).toContain('Multiple adapters installed');
		expect(consumer(peers, 'other').stderr).toContain('must name an installed adapter');
		expect(consumer([peers[0]], peers[1]).stderr).toContain('must name an installed adapter');
		expect(consumer([peers[1]], peers[0]).stderr).toContain('must name an installed adapter');
	});
});

it('carries the adapter in a server bundle that runs without an installed adapter', async () => {
	const { build } = await import('vite');
	const root = mkdtempSync(join(tmpdir(), 'extensions-bundle-'));
	try {
		const result = await build({
			configFile: false, logLevel: 'silent', root,
			build: { ssr: fileURLToPath(new URL('../src/redis/ratelimit.js', import.meta.url)), outDir: root, emptyOutDir: false, minify: false },
			ssr: { noExternal: true }
		});
		writeFileSync(join(root, 'package.json'), '{"type":"module"}');
		const entry = [result].flat().flatMap(bundle => bundle.output).find(chunk => chunk.isEntry).fileName;
		const run = spawnSync(process.execPath, [join(root, entry)], { cwd: root, encoding: 'utf8' });
		expect(run.stderr).toBe('');
		expect(run.status).toBe(0);
	} finally {
		rmSync(root, { recursive: true, force: true });
	}
}, 60000);

import { spawnSync } from 'node:child_process';
import { cpSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import ts from 'typescript';
import { afterEach, describe, expect, it } from 'vitest';

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const script = join(root, 'scripts', 'check-types.js');

/** @type {string[]} */
const fixtures = [];

afterEach(() => {
	for (const dir of fixtures.splice(0)) rmSync(dir, { recursive: true, force: true });
});

/**
 * A package directory holding the given files, with package.json built from
 * `exports`, and the gate's output when run over it.
 *
 * @param {Record<string, unknown>} exports
 * @param {Record<string, string>} files
 */
function check(exports, files) {
	const dir = mkdtempSync(join(tmpdir(), 'extensions-check-types-'));
	fixtures.push(dir);
	writeFileSync(join(dir, 'package.json'), JSON.stringify({ name: 'fixture-pkg', version: '0.0.0', files: ['src'], exports }));
	writeFileSync(join(dir, 'MIGRATION.md'), '# Migration\n');
	for (const [path, text] of Object.entries(files)) {
		mkdirSync(dirname(join(dir, path)), { recursive: true });
		writeFileSync(join(dir, path), text);
	}
	const result = spawnSync(process.execPath, [script, '--root', dir], { encoding: 'utf8' });
	return { status: result.status, output: (result.stdout || '') + (result.stderr || '') };
}

describe('check-types', () => {
	it('passes the real package', () => {
		const result = spawnSync(process.execPath, [script], { encoding: 'utf8' });
		expect(result.stdout + result.stderr).toContain('0 undeclared');
		expect(result.status).toBe(0);
	}, 30_000);

	it('passes a subpath whose every named export is declared', () => {
		const { status, output } = check(
			{ './widget': { types: './src/widget.d.ts', default: './src/widget.js' } },
			{
				'src/widget.js': 'export function make() {}\nexport const SIZE = 1;\n',
				'src/widget.d.ts': 'export function make(): void;\nexport const SIZE: number;\n'
			}
		);
		expect(output).toContain('0 undeclared');
		expect(status).toBe(0);
	});

	// A JavaScript subpath with no declaration target types as `any` for every
	// consumer, and there is nothing to pair it with.
	it('fails a JavaScript subpath with no types target, in either spelling', () => {
		for (const entry of ['./src/widget.js', { default: './src/widget.js' }]) {
			const { status, output } = check({ './widget': entry }, { 'src/widget.js': 'export function make() {}\n' });
			expect(output, JSON.stringify(entry)).toContain('./widget: ./src/widget.js has no types condition');
			expect(status).toBe(1);
		}
	});

	it('fails a named export its declaration does not declare', () => {
		const { status, output } = check(
			{ './widget': { types: './src/widget.d.ts', default: './src/widget.js' } },
			{
				'src/widget.js': 'export function make() {}\nexport function internalHelper() {}\n',
				// A commented-out declaration is absent, not present.
				'src/widget.d.ts': 'export function make(): void;\n// export function internalHelper(): void;\n'
			}
		);
		expect(output).toContain('exports `internalHelper` but ./src/widget.d.ts does not declare it');
		expect(output).not.toContain('`make`');
		expect(status).toBe(1);
	});

	// Re-exporting a whole module on both sides declares exactly what the
	// runtime exposes, whatever that module adds later.
	it('accepts a module re-exported whole on both sides', () => {
		const { status } = check(
			{ './widget': { types: './src/widget.d.ts', default: './src/widget.js' } },
			{
				'src/widget.js': "export * from './impl.js';\n",
				'src/widget.d.ts': "export * from './impl.js';\n",
				'src/impl.js': 'export function make() {}\n'
			}
		);
		expect(status).toBe(0);
	});

	// Each nested types condition lets TypeScript try the next provider when
	// resolution fails. The last target is a local declaration re-export.
	it('resolves the only installed adapter and honors explicit selection', () => {
		const providers = ['svelte-adapter-uws', 'svelte-adapter-ws', 'svelte-adapter-bunserve'];
		const dir = mkdtempSync(join(tmpdir(), 'extensions-adapter-types-'));
		fixtures.push(dir);
		const manifest = readFileSync(join(root, 'package.json'));
		for (let mask = 1; mask < 1 << providers.length; mask++) {
			const installed = providers.filter((_name, index) => mask & (1 << index));
			const base = join(dir, installed.join('+'));
			for (const name of installed) {
				const peer = join(base, 'node_modules', name);
				mkdirSync(peer, { recursive: true });
				writeFileSync(join(peer, 'package.json'), JSON.stringify({
					name, type: 'module', exports: { '.': './index.d.ts', './testing': './testing.d.ts' }
				}));
				for (const file of ['index.d.ts', 'testing.d.ts']) {
					writeFileSync(join(peer, file), `export type Provider = '${name}/${file}';\n`);
				}
			}
			writeFileSync(join(base, 'package.json'), manifest);
			cpSync(join(root, 'src/adapter-types'), join(base, 'src/adapter-types'), { recursive: true });
			const entry = join(base, 'app.mts');
			for (const selection of [undefined, ...providers]) {
				const chosen = selection ?? installed[0];
				writeFileSync(entry, [
					`const adapter: import('#adapter').Provider = '${chosen}/index.d.ts';`,
					`const testing: import('#adapter/testing').Provider = '${chosen}/testing.d.ts';`
				].join('\n'));
				for (const module of [ts.ModuleKind.NodeNext, ts.ModuleKind.Preserve]) {
					const options = {
						module, strict: true, noEmit: true, noLib: true, types: [], customConditions: selection ? [selection] : []
					};
					// A temporary directory can live below another installation.
					// Keep resolution inside this consumer, including its peers.
					const host = ts.createCompilerHost(options);
					const directoryExists = host.directoryExists;
					host.directoryExists = path => resolve(path).startsWith(base) && directoryExists(path);
					const program = ts.createProgram([entry], options, host);
					const diagnostics = program.getSemanticDiagnostics();
					if (installed.includes(chosen)) {
						expect(diagnostics.map(d => d.messageText), chosen + ' in ' + base).toEqual([]);
					} else {
						// An explicit missing provider must not silently resolve to a different peer.
						expect(diagnostics.some(d => d.code === 2307 || d.code === 2694), chosen + ' in ' + base).toBe(true);
					}
				}
			}
		}
	}, 30_000);

	it('keeps adapter defaults type-only and @types/pg on a caret range', () => {
		const pkg = JSON.parse(readFileSync(join(root, 'package.json'), 'utf8'));
		const lock = JSON.parse(readFileSync(join(root, 'package-lock.json'), 'utf8'));

		for (const key of ['#adapter', '#adapter/*']) {
			const entry = pkg.imports[key];
			expect(Array.isArray(entry.types)).toBe(false);
			expect(Object.hasOwn(entry, 'default')).toBe(false);
			const keys = Object.keys(entry);
			const typesIndex = keys.indexOf('types');
			for (const condition of ['svelte-adapter-bunserve', 'svelte-adapter-uws', 'svelte-adapter-ws']) {
				expect(keys.indexOf(condition)).toBeGreaterThanOrEqual(0);
				expect(keys.indexOf(condition)).toBeLessThan(typesIndex);
			}
		}

		expect(pkg.dependencies['@types/pg']).toMatch(/^\^8\.\d+\.\d+$/);
		expect(lock.packages[''].dependencies['@types/pg']).toBe(pkg.dependencies['@types/pg']);
		expect(lock.packages['node_modules/@types/pg'].version).toMatch(/^8\.\d+\.\d+$/);
	});
});

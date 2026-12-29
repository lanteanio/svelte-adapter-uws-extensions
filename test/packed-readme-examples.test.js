import { execFileSync } from 'node:child_process';
import { existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, symlinkSync, unlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import ts from 'typescript';
import MarkdownIt from 'markdown-it';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { analyzeModule, checkExamples, inventoryMarkdown } from '../scripts/check-doc-code.js';
import { npmCli } from './helpers/npm-cli.js';

const root = fileURLToPath(new URL('..', import.meta.url));
const pages = { 'README.md': readFileSync(join(root, 'README.md'), 'utf8') };
for (const directory of ['extensions', 'reference', 'operations']) {
	for (const file of readdirSync(join(root, 'docs', directory))) {
		if (!file.endsWith('.md')) continue;
		const name = `docs/${directory}/${file}`;
		pages[name] = readFileSync(join(root, name), 'utf8');
	}
}
const packageName = JSON.parse(readFileSync(new URL('../package.json', import.meta.url), 'utf8')).name;
const executed = checkExamples(pages).filter(block => block.classification === 'executed');

describe('packed README examples', () => {
	let temp;
	let consumer;
	const dependencyLinks = [];

	beforeAll(() => {
		temp = mkdtempSync(join(tmpdir(), 'extensions-readme-'));
		const npm = npmCli('packed README examples test');
		const packed = JSON.parse(execFileSync(process.execPath, [npm, 'pack', '--json', '--ignore-scripts', '--pack-destination', temp], {
			cwd: root, encoding: 'utf8', timeout: 120_000, windowsHide: true
		}));
		consumer = join(temp, 'consumer');
		const installed = join(consumer, 'node_modules', packageName);
		mkdirSync(installed, { recursive: true });
		// Relative paths: GNU tar (Git Bash, Linux) reads a drive-letter path as host:path.
		execFileSync('tar', ['-xf', packed[0].filename, '-C', 'consumer/node_modules/' + packageName, '--strip-components=1'], {
			cwd: temp, encoding: 'utf8', timeout: 120_000, windowsHide: true
		});
		writeFileSync(join(consumer, 'package.json'), JSON.stringify({ name: 'readme-consumer', private: true, type: 'module' }));
		// A temporary directory inside the checkout would inherit its test/ filter.
		writeFileSync(join(consumer, 'vitest.config.js'), 'export default { test: { include: ["readme-*.test.*"] } };\n');
		// Supply the lockfile-resolved dependency tree while the package itself
		// always resolves to the extracted tarball, never the source checkout.
		for (const entry of readdirSync(join(root, 'node_modules'))) {
			if (entry.startsWith('.') || entry === packageName) continue;
			const target = join(consumer, 'node_modules', entry);
			if (existsSync(target)) continue;
			symlinkSync(join(root, 'node_modules', entry), target, 'junction');
			dependencyLinks.push(target);
		}
	}, 180_000);

	afterAll(() => {
		for (const path of dependencyLinks) unlinkSync(path);
		if (temp) rmSync(temp, { recursive: true, force: true });
	});

	it('routes adapter migrations to HTTP first and optional shared services in the package', () => {
		const installed = join(consumer, 'node_modules', packageName);
		const page = path => readFileSync(join(installed, path), 'utf8');
		const markdown = new MarkdownIt({ html: true });
		const links = text => markdown.parse(text, {}).flatMap(token => token.children ?? [])
			.filter(token => token.type === 'link_open').map(token => token.attrGet('href'));
		for (const intro of ['README.md', 'docs/README.md', 'docs/public-entries.md']) {
			const prefix = intro === 'README.md' ? 'docs/' : '';
			expect(links(page(intro)), intro).toContain(prefix + 'setup.md#replace-adapter-node');
		}
		const migration = page('docs/setup.md').split('## Replace adapter-node')[1]?.split('\n## ')[0];
		expect(migration).toContain('npm install svelte-adapter-uws@next');
		expect(migration).toContain('sveltekit({ adapter: adapter() })');
		const destinations = links(migration);
		expect(destinations).toContain('https://svelte-realtime.dev/docs/ecosystem/adapter#http');
		expect(destinations).not.toContain('https://svelte-realtime.dev/docs/ecosystem/adapter#replace-adapter-node');
		for (const file of ['pubsub', 'notify']) {
			expect(destinations).toContain('extensions/' + file + '.md');
			expect(page('docs/extensions/' + file + '.md')).toContain(file === 'pubsub' ? 'createPubSubBus' : 'createNotifyBridge');
		}
	});

	it('runs the socket cleanup example shipped in the migration guide', () => {
		const guide = readFileSync(join(consumer, 'node_modules', packageName, 'MIGRATION.md'), 'utf8');
		const examples = inventoryMarkdown(guide, 'MIGRATION.md').filter(block =>
			block.language === 'js' && block.section.includes('`mockWs`') && block.content.includes('ws.close()')
		);
		expect(examples).toHaveLength(1);
		execFileSync(process.execPath, ['--input-type=module'], {
			cwd: consumer, input: examples[0].content, timeout: 15_000, windowsHide: true
		});
	});

	it('runs the documented Vitest examples against the packed package', () => {
		const examples = Object.entries(pages).flatMap(([name, text]) => inventoryMarkdown(text, name)).filter(block =>
			['js', 'ts'].includes(block.language) && analyzeModule(block).imports?.includes('vitest')
		);
		expect(examples.length, 'No README Vitest example detected').toBeGreaterThan(0);
		for (const [index, { language, content }] of examples.entries()) {
			writeFileSync(join(consumer, `readme-${index}.test.${language}`), content);
		}
		execFileSync(process.execPath, [join(root, 'node_modules/vitest/vitest.mjs'), 'run', '--no-cache'], {
			cwd: consumer, encoding: 'utf8', timeout: 60_000, windowsHide: true
		});
	}, 90_000);

	it('executes every packed-runtime fence using the packed public exports', () => {
		expect(executed.length).toBeGreaterThan(0);
		const failures = [];
		for (const block of executed) {
			const path = join(consumer, `readme-${block.line}.mjs`);
			const source = block.content;
			writeFileSync(path, block.language === 'ts' ? ts.transpileModule(source, {
				compilerOptions: { target: ts.ScriptTarget.ES2022, module: ts.ModuleKind.ESNext }
			}).outputText : source);
			try {
				execFileSync(process.execPath, [path], {
					cwd: consumer, encoding: 'utf8', timeout: 15_000, windowsHide: true,
					stdio: ['ignore', 'pipe', 'pipe']
				});
			} catch (error) {
				const detail = (error.stderr || error.message || '').toString().split('\n').slice(0, 6).join('\n');
				failures.push(`${block.document}:${block.line} (${block.section}) failed:\n${detail}`);
			}
		}
		expect(failures, failures.join('\n\n')).toEqual([]);
	}, 180_000);
});

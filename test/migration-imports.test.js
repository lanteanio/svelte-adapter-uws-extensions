import { spawnSync } from 'node:child_process';
import {
	afterAll,
	beforeAll,
	describe,
	expect,
	it
} from 'vitest';
import {
	mkdirSync,
	mkdtempSync,
	readFileSync,
	renameSync,
	rmSync,
	symlinkSync
} from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import ts from 'typescript';
import { inventoryMarkdown } from '../scripts/check-doc-code.js';
import { adapter } from '../src/shared/adapter.js';
import { npmCli } from './helpers/npm-cli.js';

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const pkg = JSON.parse(readFileSync(join(root, 'package.json'), 'utf8'));
const migration = readFileSync(join(root, 'MIGRATION.md'), 'utf8');
const escapedPackageName = pkg.name.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
const importPattern = new RegExp(
	String.raw`(?:from\s+|import\s+|import\s*\(\s*|require\s*\(\s*)['"](${escapedPackageName}(?:\/[^'"]+)?)['"]`,
	'g'
);

// The packed declaration tests compile the guide's type example. Only imports
// that survive TypeScript belong in the runtime consumer.
function runtimeSpecifiers(markdown) {
	const lines = markdown.replace(/\r\n?/g, '\n').split('\n');
	// Replace just the TypeScript bodies, bottom up to preserve fence positions.
	for (const { language, content, line } of inventoryMarkdown(markdown, 'MIGRATION.md').reverse()) {
		if (language !== 'ts') continue;
		const code = ts.transpileModule(content, {
			compilerOptions: { module: ts.ModuleKind.ESNext, verbatimModuleSyntax: true }
		}).outputText;
		lines.splice(line, content.split('\n').length - 1, code);
	}
	return [...new Set([...lines.join('\n').matchAll(importPattern)].map(match => match[1]))].sort();
}

const migrationSpecifiers = runtimeSpecifiers(migration);

let workDir;
let consumerDir;

function run(command, args, cwd = root) {
	const result = spawnSync(command, args, {
		cwd,
		encoding: 'utf8',
		timeout: 60_000
	});
	if (result.status !== 0) {
		throw new Error(
			`${command} ${args.join(' ')} failed\n${result.stdout || ''}\n${result.stderr || ''}`
		);
	}
	return result;
}

beforeAll(() => {
	const npm = npmCli('migration import pack test');
	workDir = mkdtempSync(join(tmpdir(), 'extensions-migration-imports-'));
	const packed = run(
		process.execPath,
		[npm, 'pack', '--json', '--pack-destination', workDir]
	);
	const metadata = JSON.parse(packed.stdout);
	const tarball = join(workDir, metadata[0].filename);
	const extractDir = join(workDir, 'extract');
	consumerDir = join(workDir, 'consumer');
	mkdirSync(extractDir, { recursive: true });
	mkdirSync(join(consumerDir, 'node_modules'), { recursive: true });
	// The testing entry loads the installed adapter's subscriptions helper.
	symlinkSync(join(root, 'node_modules', adapter), join(consumerDir, 'node_modules', adapter), 'junction');
	// Relative names: GNU tar reads a Windows drive letter in an absolute
	// path as a remote host, so the archive and target are addressed from workDir.
	run('tar', ['-xf', metadata[0].filename, '-C', 'extract'], workDir);
	renameSync(
		join(extractDir, 'package'),
		join(consumerDir, 'node_modules', pkg.name)
	);
	// Two child processes with 60 s budgets each; the 10 s default hook
	// deadline would cut a pack on a loaded host short of its own limit.
}, 180_000);

afterAll(() => {
	if (workDir) rmSync(workDir, { recursive: true, force: true });
});

describe('migration-guide package imports', () => {
	it('keeps value imports from TypeScript examples and erases type-only imports', () => {
		const example = [
			`Read with require('${pkg.name}/redis/lock').`,
			'```ts',
			`import type { RedisGroup } from '${pkg.name}/redis/groups';`,
			`import { mockWs } from '${pkg.name}/testing';`,
			'```',
			'```js',
			`await import('${pkg.name}/redis/lease-scripts');`,
			'```'
		].join('\n');
		expect(runtimeSpecifiers(example)).toEqual([`${pkg.name}/redis/lease-scripts`, `${pkg.name}/redis/lock`, `${pkg.name}/testing`]);
	});

	it('imports every documented runtime subpath from the packed artifact', () => {
		expect(migrationSpecifiers.length).toBeGreaterThan(0);
		const probe = run(process.execPath, [
			'--input-type=module',
			'--eval',
			`for (const specifier of ${JSON.stringify(migrationSpecifiers)}) await import(specifier);`
		], consumerDir);
		expect(probe.stderr).toBe('');
	});

	it('ships the lease scripts the lock actually runs, and nothing else from redis/lock', () => {
		const probe = run(process.execPath, [
			'--input-type=module',
			'--eval',
			`import { LEASE_RENEW_SCRIPT, LEASE_RELEASE_SCRIPT } from '${pkg.name}/redis/lease-scripts';\n` +
			`import * as lock from '${pkg.name}/redis/lock';\n` +
			`if (!/pexpire/i.test(LEASE_RENEW_SCRIPT) || !/del/i.test(LEASE_RELEASE_SCRIPT)) process.exit(2);\n` +
			`if ('HEARTBEAT_SCRIPT' in lock || 'RELEASE_SCRIPT' in lock) process.exit(3);`
		], consumerDir);
		expect(probe.stderr).toBe('');
	});
});

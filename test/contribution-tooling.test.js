import { describe, it, expect } from 'vitest';
import { execFileSync, spawnSync } from 'node:child_process';
import { mkdtempSync, rmdirSync, rmSync, symlinkSync, unlinkSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { fileURLToPath } from 'node:url';
import { checkText, findOffenses, parseEditorConfig, propertiesFor } from '../scripts/check-formatting.js';
import { exerciseSharedCursors } from '../scripts/smoke.js';
import { mockRedisClient } from '../src/testing/mock-redis.js';

const properties = { indent_style: 'tab', end_of_line: 'lf', insert_final_newline: 'true', trim_trailing_whitespace: 'true', charset: 'utf-8' };
describe('format conformance', () => {
	it('applies EditorConfig section precedence instead of duplicating styles', () => {
		const config = parseEditorConfig('[*]\nindent_style = tab\n[*.json]\nindent_style = space\nindent_size = 2\n');
		expect(propertiesFor(config, 'test/a.json')).toEqual({ indent_style: 'space', indent_size: '2' });
		expect(checkText('test/a.json', '   {}\n', propertiesFor(config, 'test/a.json'), 'lf')).toEqual([expect.stringContaining('multiple of 2')]);
	});
	it('checks committed EOL while permitting CRLF working copies', () => {
		expect(checkText('a.js', '\tlet a;\r\n', properties, 'lf')).toEqual([]);
		expect(checkText('a.js', '\tlet a;\n', properties, 'crlf')).toEqual([expect.stringContaining('committed end-of-line')]);
	});
	it('checks index endings for quoted paths and working text for untracked files', () => {
		const dir = mkdtempSync(join(tmpdir(), 'extensions-eol-'));
		const git = (...args) => execFileSync('git', ['-C', dir, ...args], { windowsHide: true });
		const name = 'gr\u00f6sse.md';
		try {
			git('init', '-q');
			git('config', 'core.quotePath', 'true');
			writeFileSync(join(dir, '.editorconfig'), '[*]\nend_of_line = lf\ninsert_final_newline = true\n');
			writeFileSync(join(dir, name), '# Guide\r\n');
			git('-c', 'core.autocrlf=false', 'add', '--', name);
			writeFileSync(join(dir, name), '# Guide\n');
			writeFileSync(join(dir, 'new.md'), '# New');
			expect(findOffenses(dir).offenses.sort()).toEqual([
				name + ': committed end-of-line is crlf, declared lf',
				'new.md: no final newline'
			]);
		} finally { rmSync(dir, { recursive: true, force: true }); }
	}, 30_000);
	it('detects missing final newline, trailing whitespace, indentation and BOM', () => {
		expect(checkText('a.txt', 'text', properties, 'none')).toEqual([expect.stringContaining('no final newline')]);
		expect(checkText('a.js', ' let a; \n', properties, 'lf')).toHaveLength(2);
		expect(checkText('a.txt', String.fromCharCode(0xfeff) + 'text\n', properties, 'lf')).toEqual([expect.stringContaining('byte-order mark')]);
	});
	it('preserves indentation and whitespace inside literal data', () => {
		const source = 'const sql = `\n  select 1  \n`;\n';
		expect(checkText('a.js', source, properties, 'lf')).toEqual([]);
	});
});

it('the smoke asserts shared cursor delivery and removal through the public tracker', async () => {
	const client = mockRedisClient('smoke-test:');
	await exerciseSharedCursors(client, client);
});

it('a missing Docker executable fails the default smoke without claiming real coverage', () => {
	const env = { ...process.env, PATH: '', Path: '' };
	delete env.SMOKE_REDIS_URL;
	const result = spawnSync(process.execPath, [fileURLToPath(new URL('../scripts/smoke.js', import.meta.url))], {
		encoding: 'utf8', timeout: 30_000, windowsHide: true, env
	});
	expect(result.error).toBeUndefined();
	expect(result.status).toBe(1);
	expect(result.stdout).toContain('PASS mock Redis');
	expect(result.stdout).not.toContain('PASS real Redis');
	expect(result.stderr).toContain('docker info failed');
}, 35_000);

it('runs a linked CLI and propagates its failure even on the older Node entry check', () => {
	const dir = mkdtempSync(join(tmpdir(), 'extensions-entry-'));
	const link = join(dir, 'scripts');
	try {
		symlinkSync(fileURLToPath(new URL('../scripts', import.meta.url)), link, process.platform === 'win32' ? 'junction' : 'dir');
		try {
			const entry = join(link, 'check-packed-tree.js');
			const result = spawnSync(process.execPath, [entry], { encoding: 'utf8', windowsHide: true });
			expect(result.status).toBe(1);
			expect(result.stderr).toContain('check-packed-tree failed');
			const helper = new URL('../scripts/is-main.js', import.meta.url);
			const target = new URL('../scripts/check-packed-tree.js', import.meta.url);
			const probe = 'import { isMain } from ' + JSON.stringify(helper.href) + '; if (!isMain({ url: ' + JSON.stringify(target.href) + ' }) || isMain({ url: ' + JSON.stringify(helper.href) + ' })) process.exitCode = 1;';
			for (const [typed, cwd] of [[entry, undefined], [join(link, 'check-packed-tree'), undefined], ['scripts/check-packed-tree', dir]]) {
				const fallback = spawnSync(process.execPath, ['--input-type=module', '-e', probe, typed], { cwd, encoding: 'utf8', windowsHide: true });
				expect(fallback.status, typed + ' ' + fallback.stderr).toBe(0);
			}
		} finally { unlinkSync(link); }
	} finally { rmdirSync(dir); }
}, 20000);

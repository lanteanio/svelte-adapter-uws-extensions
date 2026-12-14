import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterEach, describe, expect, it } from 'vitest';
import { FAMILY, mergeSiblingsRecord, quoteCmdArg, siblingsOf, windowsNpmCommand } from '../../scripts/siblings.js';

/** @type {string[]} */
const dirs = [];

afterEach(() => {
	for (const dir of dirs.splice(0)) rmSync(dir, { recursive: true, force: true });
});

function makeTarget(manifest, installed = {}, record = null) {
	const dir = mkdtempSync(join(tmpdir(), 'extensions-siblings-'));
	dirs.push(dir);
	writeFileSync(join(dir, 'package.json'), JSON.stringify(manifest, null, '\t') + '\n');
	mkdirSync(join(dir, 'node_modules'), { recursive: true });
	for (const [name, version] of Object.entries(installed)) {
		const pkgDir = join(dir, 'node_modules', name);
		mkdirSync(pkgDir, { recursive: true });
		writeFileSync(join(pkgDir, 'package.json'), JSON.stringify({ name, version }) + '\n');
	}
	if (record !== null) {
		const text = typeof record === 'string' ? record : JSON.stringify(record, null, '\t') + '\n';
		writeFileSync(join(dir, 'node_modules', '.siblings.json'), text);
	}
	return dir;
}

describe('scripts/siblings.js', () => {
	it('lists all five family packages in dependency order', () => {
		expect(FAMILY).toEqual([
			'svelte-adapter-uws',
			'svelte-adapter-ws',
			'svelte-adapter-bunserve',
			'svelte-adapter-uws-extensions',
			'svelte-realtime'
		]);
	});

	it('orders depended-on siblings in FAMILY order and omits the target itself', () => {
		const target = makeTarget({
			name: 'svelte-adapter-uws-extensions',
			peerDependencies: {
				'svelte-realtime': '^0.6.0-next.93',
				'svelte-adapter-ws': '^0.0.2-next.0',
				'svelte-adapter-bunserve': '^0.0.4-next.0',
				'svelte-adapter-uws': '^0.6.0-next.98',
				'svelte-adapter-uws-extensions': '^0.6.0-next.66'
			}
		});
		expect(siblingsOf(target).names).toEqual([
			'svelte-adapter-uws',
			'svelte-adapter-ws',
			'svelte-adapter-bunserve',
			'svelte-realtime'
		]);
	});

	it('quotes Windows cmd.exe arguments and wraps the /c command in outer quotes', () => {
		expect(quoteCmdArg('pack')).toBe('pack');
		expect(quoteCmdArg('--loglevel=error')).toBe('--loglevel=error');
		expect(quoteCmdArg('')).toBe('""');
		expect(quoteCmdArg('C:\\Users\\Alice Smith\\Temp\\out')).toBe('"C:\\Users\\Alice Smith\\Temp\\out"');
		expect(quoteCmdArg('C:\\Users\\Alice Smith\\')).toBe('"C:\\Users\\Alice Smith\\\\"');
		expect(quoteCmdArg('C:\\Users\\100%real\\out')).toBe('"C:\\Users\\100"^%"real\\out"');
		expect(quoteCmdArg('%TEMP%\\dir')).toBe('""^%"TEMP"^%"\\dir"');
		expect(quoteCmdArg('a"b&c')).toBe('"a""b&c"');

		expect(windowsNpmCommand([
			'pack',
			'--pack-destination',
			'C:\\Users\\Alice Smith\\Temp\\out',
			'--loglevel=error'
		])).toBe('"npm.cmd pack --pack-destination "C:\\Users\\Alice Smith\\Temp\\out" --loglevel=error"');

		expect(windowsNpmCommand([
			'install',
			'C:\\My Repos\\__cuts\\a.tgz',
			'C:\\My Repos\\__cuts\\100%b.tgz'
		])).toBe('"npm.cmd install "C:\\My Repos\\__cuts\\a.tgz" "C:\\My Repos\\__cuts\\100"^%"b.tgz""');
	});

	it('merges newly installed cuts over still-matching entries on --only installs', () => {
		const target = makeTarget(
			{ name: 'svelte-adapter-uws-extensions' },
			{
				'svelte-adapter-uws': '0.6.0-next.98',
				'svelte-adapter-ws': '0.0.2-next.1',
				'svelte-realtime': '0.6.0-next.94'
			},
			{
				'svelte-adapter-uws': {
					version: '0.6.0-next.98',
					commit: 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
					tarball: '/cuts/svelte-adapter-uws.tgz'
				},
				'svelte-adapter-ws': {
					version: '0.0.2-next.0',
					commit: 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb',
					tarball: '/cuts/svelte-adapter-ws-old.tgz'
				},
				'svelte-adapter-bunserve': {
					version: '0.0.4-next.0',
					commit: 'cccccccccccccccccccccccccccccccccccccccc',
					tarball: '/cuts/svelte-adapter-bunserve.tgz'
				},
				'svelte-realtime': {
					version: '0.6.0-next.93',
					commit: 'dddddddddddddddddddddddddddddddddddddddd',
					tarball: '/cuts/svelte-realtime-old.tgz'
				}
			}
		);

		const merged = mergeSiblingsRecord(target, [
			{
				name: 'svelte-realtime',
				version: '0.6.0-next.94',
				commit: 'eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee',
				file: '/cuts/svelte-realtime-new.tgz'
			}
		]);

		// svelte-adapter-uws still matches node_modules and is kept;
		// svelte-adapter-ws changed version and svelte-adapter-bunserve is absent so both are dropped;
		// svelte-realtime is overwritten with the new cut.
		expect({ ...merged }).toEqual({
			'svelte-adapter-uws': {
				version: '0.6.0-next.98',
				commit: 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
				tarball: '/cuts/svelte-adapter-uws.tgz'
			},
			'svelte-realtime': {
				version: '0.6.0-next.94',
				commit: 'eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee',
				tarball: '/cuts/svelte-realtime-new.tgz'
			}
		});
	});

	it('rebuilds the record cleanly when .siblings.json is missing or malformed', () => {
		const missing = makeTarget({ name: 'app' }, { 'svelte-adapter-uws': '0.6.0-next.98' });
		const cut = {
			name: 'svelte-adapter-uws',
			version: '0.6.0-next.98',
			commit: '1111111111111111111111111111111111111111',
			file: '/cuts/uws.tgz'
		};
		expect({ ...mergeSiblingsRecord(missing, [cut]) }).toEqual({
			'svelte-adapter-uws': {
				version: '0.6.0-next.98',
				commit: '1111111111111111111111111111111111111111',
				tarball: '/cuts/uws.tgz'
			}
		});

		const corrupt = makeTarget({ name: 'app' }, { 'svelte-adapter-uws': '0.6.0-next.98' }, '{bad json');
		expect({ ...mergeSiblingsRecord(corrupt, [cut]) }).toEqual({
			'svelte-adapter-uws': {
				version: '0.6.0-next.98',
				commit: '1111111111111111111111111111111111111111',
				tarball: '/cuts/uws.tgz'
			}
		});
	});
});

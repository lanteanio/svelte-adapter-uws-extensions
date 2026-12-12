import { afterAll, describe, expect, it } from 'vitest';
import { spawnSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { gzipSync } from 'node:zlib';
import { blobId, comparePackedInventory, comparePackedTree, packedInventoryErrors, packedTreeErrors, parseTree, readCommitTree, readTarball } from '../scripts/check-packed-tree.js';
import { packCheckout } from '../scripts/npm.js';

const scratch = [];
const temporary = prefix => { const directory = mkdtempSync(join(tmpdir(), prefix)); scratch.push(directory); return directory; };

// Fixture repositories ignore the machine's git configuration: a global
// line-ending or hook setting must not decide what a test sees.
const emptyConfig = join(temporary('extensions-gitconfig-'), 'gitconfig');
writeFileSync(emptyConfig, '');
const gitEnv = {
	...process.env,
	GIT_CONFIG_GLOBAL: emptyConfig,
	GIT_CONFIG_NOSYSTEM: '1',
	GIT_AUTHOR_NAME: 'Test', GIT_AUTHOR_EMAIL: 'test@example.invalid',
	GIT_COMMITTER_NAME: 'Test', GIT_COMMITTER_EMAIL: 'test@example.invalid'
};
function git(directory, ...args) {
	const result = spawnSync('git', args, { cwd: directory, encoding: 'utf8', env: gitEnv, windowsHide: true });
	if (result.status !== 0) throw new Error('git ' + args.join(' ') + ': ' + result.stderr);
	return result.stdout.trim();
}

// One tar entry with a ustar header.
const entry = (name, body, { type = '0', prefix = '' } = {}) => {
	const header = Buffer.alloc(512);
	header.write(name, 0, 100, 'utf8');
	header.write('0000644\0', 100, 8, 'latin1');
	header.write(body.length.toString(8).padStart(11, '0') + '\0', 124, 12, 'latin1');
	header.write(type, 156, 1, 'latin1');
	header.write('ustar\0', 257, 6, 'latin1');
	header.write(prefix, 345, 155, 'utf8');
	return Buffer.concat([header, body, Buffer.alloc((512 - (body.length % 512)) % 512)]);
};
const archive = (...entries) => gzipSync(Buffer.concat([...entries, Buffer.alloc(1024)]));

/** A committed package checkout. Returns its directory and HEAD. */
function repository(name, version, files = {}) {
	const directory = temporary('extensions-release-');
	mkdirSync(join(directory, 'src'));
	const all = {
		'package.json': JSON.stringify({ name, version, type: 'module', files: ['src'] }, null, '\t') + '\n',
		'.gitignore': '*.log\n',
		'README.md': '# ' + name + '\n',
		'src/index.js': 'export const name = ' + JSON.stringify(name) + ';\n',
		...files
	};
	for (const [path, text] of Object.entries(all)) writeFileSync(join(directory, path), text);
	git(directory, 'init', '-q');
	git(directory, 'add', '-A');
	git(directory, 'commit', '-q', '-m', 'Test');
	return { directory, commit: git(directory, 'rev-parse', 'HEAD') };
}

afterAll(() => {
	for (const directory of scratch) rmSync(directory, { recursive: true, force: true, maxRetries: 5, retryDelay: 100 });
});

describe('packed tree comparison', () => {
	it('reads the files of a real npm tarball and matches each with its committed blob', () => {
		const { directory, commit } = repository('svelte-adapter-uws-extensions', '1.0.0');
		const tarball = packCheckout(directory);
		const files = readTarball(tarball);
		expect([...files.keys()].sort()).toEqual(['README.md', 'package.json', 'src/index.js']);
		expect(files.get('src/index.js').toString()).toBe('export const name = "svelte-adapter-uws-extensions";\n');
		const { tree } = readCommitTree(directory, 'HEAD');
		expect(readCommitTree(directory).commit).toBe(commit);
		expect(tree.get('src/index.js')).toBe(blobId(files.get('src/index.js')));
		expect(comparePackedTree(files, tree)).toEqual({ compared: 3, untracked: [], changed: [] });
		expect(packedTreeErrors(tarball, tree, commit)).toEqual({ compared: 3, errors: [] });
	}, 60_000);

	it('reads prefixed, extended and long names and skips directories', () => {
		const long = 'package/' + 'd/'.repeat(60) + 'file.js';
		const record = 'path=' + long + '\n';
		// A pax record states its own length, digits and separator included.
		let length = record.length + 2;
		while (String(length).length + 1 + record.length !== length) length++;
		const tar = archive(
			entry('package/', Buffer.alloc(0), { type: '5' }),
			entry('a.js', Buffer.from('a'), { prefix: 'package/src' }),
			entry('PaxHeader', Buffer.from(length + ' ' + record), { type: 'x' }),
			entry('package/truncated', Buffer.from('b')),
			entry('././@LongLink', Buffer.from('package/gnu-long-name.js\0'), { type: 'L' }),
			entry('package/short', Buffer.from('c'))
		);
		expect([...readTarball(tar)].map(([path, bytes]) => [path, bytes.toString()])).toEqual([
			['src/a.js', 'a'], [long.slice('package/'.length), 'b'], ['gnu-long-name.js', 'c']
		]);
	});

	it('refuses links, paths outside the package, duplicates and data that is not a tarball', () => {
		expect(() => readTarball(archive(entry('package/link', Buffer.alloc(0), { type: '2' })))).toThrow('is not a regular file');
		expect(() => readTarball(archive(entry('other/file.js', Buffer.from('x'))))).toThrow('outside package/');
		expect(() => readTarball(archive(entry('package/../escape.js', Buffer.from('x'))))).toThrow('outside package/');
		expect(() => readTarball(archive(entry('package/a.js', Buffer.from('x')), entry('package/a.js', Buffer.from('y'))))).toThrow('holds a.js twice');
		expect(() => readTarball(archive())).toThrow('holds no file');
		expect(() => readTarball(Buffer.from('plain text'))).toThrow('not gzip data');
		const cut = entry('package/a.js', Buffer.from('x'.repeat(2000))).subarray(0, 1024);
		expect(() => readTarball(gzipSync(cut))).toThrow('ends inside an entry');
	});

	it('names packed files the commit does not hold and packed files with other bytes', () => {
		const tree = parseTree('100644 blob ' + blobId(Buffer.from('same')) + '\tsrc/a.js\x00100644 blob ' + blobId(Buffer.from('committed')) + '\tsrc/b.js\x00160000 commit ' + 'c'.repeat(40) + '\tvendor\x00');
		expect([...tree.keys()]).toEqual(['src/a.js', 'src/b.js']);
		const files = new Map([['src/a.js', Buffer.from('same')], ['src/b.js', Buffer.from('on disk')], ['src/c.log', Buffer.from('stray')]]);
		expect(comparePackedTree(files, tree)).toEqual({ compared: 3, untracked: ['src/c.log'], changed: ['src/b.js'] });
		const sha256 = new Map([['src/a.js', blobId(Buffer.from('same'), 'sha256')]]);
		expect(comparePackedTree(new Map([['src/a.js', Buffer.from('same')]]), sha256).changed).toEqual([]);
		expect(() => parseTree('not a tree record')).toThrow('unreadable git ls-tree record');
	});

	it('compares the packed paths with the npm receipt in both directions', () => {
		const files = new Map([['src/a.js', Buffer.from('a')], ['src/b.js', Buffer.from('b')]]);
		expect(comparePackedInventory(files, ['src/a.js', 'src/c.js'])).toEqual({
			compared: 2, missing: ['src/c.js'], unexpected: ['src/b.js']
		});
		const bytes = archive(...[...files].map(([path, body]) => entry('package/' + path, body)));
		expect(packedInventoryErrors(bytes, ['src/a.js', 'src/c.js'])).toEqual({
			compared: 2,
			errors: [
				'the tarball is missing 1 file(s) from the npm pack inventory: src/c.js',
				'the tarball packs 1 file(s) outside the npm pack inventory: src/b.js'
			]
		});
		expect(packedInventoryErrors(bytes, [...files.keys()])).toEqual({ compared: 2, errors: [] });
	});

	it('sees an ignored file inside a packed directory although git status is clean', () => {
		const { directory, commit } = repository('fixture-ignored', '1.0.0');
		writeFileSync(join(directory, 'src', 'debug.log'), 'left behind\n');
		expect(git(directory, 'status', '--porcelain', '--untracked-files=all')).toBe('');
		const { errors } = packedTreeErrors(packCheckout(directory), readCommitTree(directory).tree, commit);
		expect(errors).toHaveLength(1);
		expect(errors[0]).toContain('the tarball packs 1 file(s) commit ' + commit + ' does not hold: src/debug.log');
	}, 60_000);

	it('sees bytes that differ from the committed blob although git status is clean', () => {
		const { directory, commit } = repository('fixture-stale', '1.0.0');
		// The index is told not to look at the file again, which is what a
		// stale stat cache amounts to.
		git(directory, 'update-index', '--assume-unchanged', 'src/index.js');
		writeFileSync(join(directory, 'src', 'index.js'), 'export const name = "fixture-stale";\r\n');
		expect(git(directory, 'status', '--porcelain', '--untracked-files=all')).toBe('');
		const tarball = packCheckout(directory);
		const { errors } = packedTreeErrors(tarball, readCommitTree(directory).tree, commit);
		expect(errors).toHaveLength(1);
		expect(errors[0]).toContain('the tarball packs 1 file(s) whose bytes are not the blob of commit ' + commit + ': src/index.js');
		expect(errors[0]).toContain('git ls-files --eol');
		// The same through the command a workflow runs.
		const file = join(directory, 'packed.tgz');
		writeFileSync(file, tarball);
		const copy = join(directory, 'scripts');
		mkdirSync(copy);
		writeFileSync(join(copy, 'is-main.js'), readFileSync(new URL('../scripts/is-main.js', import.meta.url)));
		writeFileSync(join(copy, 'check-packed-tree.js'), readFileSync(new URL('../scripts/check-packed-tree.js', import.meta.url)));
		const run = (...args) => spawnSync(process.execPath, [join(copy, 'check-packed-tree.js'), ...args], { cwd: directory, encoding: 'utf8', windowsHide: true });
		const refused = run(file);
		expect(refused.status).toBe(1);
		expect(refused.stderr).toContain('check-packed-tree failed:');
		expect(refused.stderr).toContain('src/index.js');
		git(directory, 'update-index', '--no-assume-unchanged', 'src/index.js');
		writeFileSync(join(directory, 'src', 'index.js'), 'export const name = "fixture-stale";\n');
		const clean = join(directory, 'clean.tgz');
		writeFileSync(clean, packCheckout(directory));
		const accepted = run(clean, '--ref', commit);
		expect(accepted.status, accepted.stderr).toBe(0);
		expect(accepted.stdout).toContain('3 packed files are the blobs of commit ' + commit);
		expect(run().status).toBe(1);
		expect(run(clean, '--unknown').stderr).toContain('unknown argument: --unknown');
	}, 60_000);
});

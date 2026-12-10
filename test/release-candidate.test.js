import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { spawnSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, lstatSync, readdirSync, readFileSync, realpathSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { gzipSync } from 'node:zlib';
import { PUBLISH_ORDER, digestMismatches, earlierMembers, parseCandidates, readCandidates, registryTarballUrl, tarballDigests } from '../scripts/candidates.js';
import { blobId, comparePackedInventory, comparePackedTree, packedInventoryErrors, packedTreeErrors, parseTree, readCommitTree, readTarball } from '../scripts/check-packed-tree.js';
import { CANDIDATES_ENV, packCheckout, packInventory, parseArguments, readRegistryVersion, validateMaterializedLinks, verifyCandidate } from '../scripts/verify-candidate.js';
import { lockTrainAdapter } from '../scripts/lock-train-adapter.js';

const root = fileURLToPath(new URL('..', import.meta.url));
const pkg = JSON.parse(readFileSync(new URL('../package.json', import.meta.url), 'utf8'));
const [ADAPTER, EXTENSIONS, REALTIME] = PUBLISH_ORDER;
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

const hasSymlinks = (() => {
	const directory = temporary('extensions-symlink-probe-');
	try {
		writeFileSync(join(directory, 'target'), '');
		symlinkSync(join(directory, 'target'), join(directory, 'link'));
		return lstatSync(join(directory, 'link')).isSymbolicLink();
	} catch { return false; }
})();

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

const VERSIONS = { [ADAPTER]: '0.6.0-next.901', [EXTENSIONS]: '0.6.0-next.902', [REALTIME]: '0.6.0-next.903' };
/** Three checkouts, their packed tarballs and a candidates file naming them. */
const set = {};

beforeAll(() => {
	set.repos = {};
	set.bytes = {};
	set.directory = temporary('extensions-candidates-');
	const packages = [];
	// The adapter is packed first: the extensions checkout's lockfile names
	// its bytes, as a checkout pinned to an adapter of the same set does.
	for (const name of PUBLISH_ORDER) {
		const extra = name === EXTENSIONS
			? {
				'package-lock.json': JSON.stringify({ name, version: VERSIONS[name], lockfileVersion: 3, packages: { '': { name, version: VERSIONS[name] }, ['node_modules/' + ADAPTER]: { version: VERSIONS[ADAPTER], resolved: registryTarballUrl(ADAPTER, VERSIONS[ADAPTER]), integrity: tarballDigests(set.bytes[ADAPTER]).integrity } } }, null, '\t') + '\n',
				'src/.npmignore': ''
			}
			: {};
		set.repos[name] = repository(name, VERSIONS[name], extra);
		set.bytes[name] = packCheckout(set.repos[name].directory);
		const tarball = name + '-' + VERSIONS[name] + '.tgz';
		writeFileSync(join(set.directory, tarball), set.bytes[name]);
		packages.push({ name, version: VERSIONS[name], commit: set.repos[name].commit, tarball, ...tarballDigests(set.bytes[name]) });
	}
	set.bunserve = repository('svelte-adapter-bunserve', '1.0.0');
	set.value = { schemaVersion: 1, packedWith: { node: process.versions.node, npm: 'fixture', platform: process.platform + '-' + process.arch }, packages };
	set.file = join(set.directory, 'candidates.json');
	writeFileSync(set.file, JSON.stringify(set.value, null, 2));
}, 120_000);

afterAll(() => {
	for (const directory of scratch) rmSync(directory, { recursive: true, force: true, maxRetries: 5, retryDelay: 100 });
});

/** A candidates file with one change applied, beside the fixture tarballs. */
let changed = 0;
function candidatesWith(edit) {
	const value = structuredClone(set.value);
	edit(value, value.packages);
	const file = join(set.directory, 'changed-' + (++changed) + '.json');
	writeFileSync(file, JSON.stringify(value));
	return file;
}

/** A registry that holds exactly the given `name@version` identities. */
const registryOf = entries => async (name, version) => entries[name + '@' + version] ?? null;
const published = (...names) => Object.fromEntries(names.map(name => {
	const entry = set.value.packages.find(candidate => candidate.name === name);
	return [name + '@' + entry.version, { integrity: entry.integrity, shasum: entry.shasum, gitHead: entry.commit }];
}));
function qualificationFor(packages, customize = () => {}) {
	const report = {
		schemaVersion: 1, ok: true, platform: process.platform + '-' + process.arch,
		node: process.versions.node, commit: 'a'.repeat(40), packages,
		scenarios: [{ name: 'install and connect', status: 'passed', passed: 1, failed: 0, skipped: 0, failedTitles: [] }]
	};
	customize(report);
	const path = join(set.directory, 'report-' + (++changed) + '.json');
	writeFileSync(path, JSON.stringify(report));
	return path;
}

function verify(overrides = {}, candidatesPath = set.file, directory = set.repos[EXTENSIONS].directory, reportPaths) {
	return Promise.resolve().then(() => verifyCandidate({
		directory, candidatesPath,
		reportPaths: reportPaths ?? [qualificationFor(readCandidates(candidatesPath).packages)],
		readers: {
			registry: registryOf(published(ADAPTER)),
			inventory: () => [...readTarball(set.bytes[EXTENSIONS]).keys()],
			...overrides
		}
	}));
}

describe('candidates file', () => {
	it('reads the three packages in publish order and resolves tarballs beside the file', () => {
		const candidates = readCandidates(set.file);
		expect(candidates.packages.map(entry => entry.name)).toEqual(['svelte-adapter-uws', 'svelte-adapter-uws-extensions', 'svelte-realtime']);
		expect(Object.keys(candidates.packages[0])).toEqual(['name', 'version', 'commit', 'tarball', 'integrity', 'shasum']);
		expect(candidates.find(EXTENSIONS).version).toBe(VERSIONS[EXTENSIONS]);
		expect(candidates.tarballPath(candidates.find(REALTIME))).toBe(join(set.directory, REALTIME + '-' + VERSIONS[REALTIME] + '.tgz'));
		expect(earlierMembers(candidates.packages, ADAPTER)).toEqual([]);
		expect(earlierMembers(candidates.packages, EXTENSIONS).map(entry => entry.name)).toEqual([ADAPTER]);
		expect(earlierMembers(candidates.packages, REALTIME).map(entry => entry.name)).toEqual([ADAPTER, EXTENSIONS]);
		expect(() => earlierMembers(candidates.packages, 'other')).toThrow('not a package of the candidates file');
	});

	it('ignores keys it does not know and refuses a schema version it does not know', () => {
		const extended = structuredClone(set.value);
		extended.qualifiedBy = 'fixture';
		extended.packages[1].size = 1;
		expect(parseCandidates(extended)).toEqual(parseCandidates(set.value));
		expect(() => parseCandidates({ ...set.value, packedWith: undefined })).toThrow('no packedWith object');
		for (const schemaVersion of [2, '1', undefined]) {
			expect(() => parseCandidates({ ...set.value, schemaVersion })).toThrow('this reader knows 1');
		}
		for (const value of [null, [], 'text']) expect(() => parseCandidates(value)).toThrow('not a JSON object');
	});

	it('refuses another package list, order or malformed identity', () => {
		const mutated = edit => { const value = structuredClone(set.value); edit(value.packages, value); return value; };
		expect(() => parseCandidates(mutated(packages => packages.reverse()))).toThrow('in that order');
		expect(() => parseCandidates(mutated(packages => packages.pop()))).toThrow('must be exactly');
		expect(() => parseCandidates(mutated(packages => packages.push(packages[0])))).toThrow('must be exactly');
		expect(() => parseCandidates(mutated((_packages, value) => { value.packages = {}; }))).toThrow('no packages array');
		for (const [field, value, message] of [
			['version', '^0.6.0', 'no exact version'], ['version', '0.6.0+build', 'no exact version'],
			['commit', 'abc1234', 'no full 40-hex commit'], ['commit', 'A'.repeat(40), 'no full 40-hex commit'],
			['tarball', '../outside.tgz', 'inside the directory'], ['tarball', '/absolute.tgz', 'inside the directory'],
			['tarball', 'C:\\absolute.tgz', 'inside the directory'], ['tarball', '', 'inside the directory'],
			['integrity', 'sha512-short', 'no sha512 integrity'], ['integrity', 'sha256-' + 'A'.repeat(86) + '==', 'no sha512 integrity'],
			['shasum', 'abc', 'no sha1 shasum']
		]) expect(() => parseCandidates(mutated(packages => { packages[1][field] = value; })), field + ' ' + value).toThrow(message);
	});

	it('reports unreadable files and compares bytes with a recorded identity', () => {
		expect(() => readCandidates(join(set.directory, 'absent.json'))).toThrow('cannot read candidates file');
		writeFileSync(join(set.directory, 'broken.json'), '{');
		expect(() => readCandidates(join(set.directory, 'broken.json'))).toThrow('cannot read candidates file');
		const entry = set.value.packages[1];
		expect(digestMismatches(set.bytes[EXTENSIONS], entry, 'tarball')).toEqual([]);
		const flipped = Buffer.from(set.bytes[EXTENSIONS]);
		flipped[flipped.length - 1] ^= 1;
		const mismatches = digestMismatches(flipped, entry, 'tarball');
		expect(mismatches).toHaveLength(2);
		expect(mismatches[0]).toContain('the candidate of ' + EXTENSIONS + ' has ' + entry.integrity);
		expect(mismatches[1]).toContain('has shasum');
	});
});

describe('packed tree comparison', () => {
	it('reads the files of a real npm tarball and matches each with its committed blob', () => {
		const { directory, commit } = set.repos[EXTENSIONS];
		const files = readTarball(set.bytes[EXTENSIONS]);
		expect([...files.keys()].sort()).toEqual(['README.md', 'package.json', 'src/index.js']);
		expect(files.get('src/index.js').toString()).toBe('export const name = "svelte-adapter-uws-extensions";\n');
		const { tree } = readCommitTree(directory, 'HEAD');
		expect(readCommitTree(directory).commit).toBe(commit);
		expect(tree.get('src/index.js')).toBe(blobId(files.get('src/index.js')));
		expect(comparePackedTree(files, tree)).toEqual({ compared: 3, untracked: [], changed: [] });
		expect(packedTreeErrors(set.bytes[EXTENSIONS], tree, commit)).toEqual({ compared: 3, errors: [] });
	});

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

describe('frozen materialization links', () => {
	const linkStat = { isSymbolicLink: () => true, isDirectory: () => false };
	const virtualLink = (root, link, target, realpath) => {
		const io = {
			lstat: path => path === link ? linkStat : lstatSync(path),
			readlink: () => target
		};
		if (realpath) io.realpath = realpath;
		return io;
	};

	it.each(['absolute', 'relative'])('rejects an %s escaping link without resolving or scanning its target', kind => {
		const root = temporary('extensions-link-root-');
		const external = temporary('extensions-link-external-');
		mkdirSync(join(root, 'src'));
		const link = join(root, 'src', '.npmignore');
		writeFileSync(link, '');
		const target = kind === 'absolute' ? join(external, 'ignore') : '../../outside';
		const resolved = [], scanned = [];
		const io = {
			...virtualLink(root, link, target),
			readdir: path => { scanned.push(path); return readdirSync(path); },
			realpath: path => { resolved.push(path); return realpathSync.native(path); }
		};
		expect(() => validateMaterializedLinks(root, io)).toThrow('frozen checkout symbolic link resolves outside the commit: src/.npmignore');
		expect(resolved).toEqual([realpathSync.native(root)]);
		expect(scanned.includes(external)).toBe(false);
	});

	it('accepts an internal link and rejects an internal path that resolves through an external directory', () => {
		const root = temporary('extensions-link-root-');
		const external = temporary('extensions-link-external-');
		mkdirSync(join(root, 'src'));
		mkdirSync(join(root, 'config'));
		const link = join(root, 'src', '.npmignore');
		const target = join(root, 'config', 'ignore');
		writeFileSync(link, '');
		writeFileSync(target, '');
		expect(() => validateMaterializedLinks(root, virtualLink(root, link, '../config/ignore'))).not.toThrow();
		const io = virtualLink(root, link, '../config/ignore', path => path === target ? external : realpathSync.native(path));
		expect(() => validateMaterializedLinks(root, io)).toThrow('frozen checkout symbolic link resolves outside the commit: src/.npmignore');
	});
});

describe('verify step before npm publish', () => {
	it('passes when this checkout publishes the qualified bytes and the adapter is already published', async () => {
		const result = await verify({ inventory: () => packInventory(set.repos[EXTENSIONS].directory) });
		expect(result.errors).toEqual([]);
		expect(result).toMatchObject({ ok: true, name: EXTENSIONS, version: VERSIONS[EXTENSIONS], commit: set.repos[EXTENSIONS].commit });
		expect(result.passed).toEqual(expect.arrayContaining([
			'package.json states the candidate version ' + VERSIONS[EXTENSIONS],
			'HEAD is the candidate commit ' + set.repos[EXTENSIONS].commit,
			'the working tree is clean',
			'.git is a directory, so the publish records its gitHead',
			'package-lock.json names the candidate bytes of ' + ADAPTER + '@' + VERSIONS[ADAPTER] + ' at its registry address',
			EXTENSIONS + ' tarball matches its recorded integrity and shasum',
			'npm pack yields the candidate integrity ' + set.value.packages[1].integrity,
			'3 packed files are the blobs of commit ' + set.repos[EXTENSIONS].commit,
			'3 packed files match the npm pack inventory',
			ADAPTER + '@' + VERSIONS[ADAPTER] + ' is on the registry with its candidate integrity',
			EXTENSIONS + '@' + VERSIONS[EXTENSIONS] + ' is not on the registry yet'
		]));
	}, 60_000);

	it('refuses another version, another commit and other bytes than the candidate records', async () => {
		const other = await verify({ pack: () => set.bytes[EXTENSIONS] }, candidatesWith((_value, packages) => {
			packages[1].version = '0.6.0-next.999';
			packages[1].commit = 'c'.repeat(40);
			Object.assign(packages[1], tarballDigests(Buffer.from('other bytes')));
		}));
		expect(other.ok).toBe(false);
		expect(other.errors).toEqual(expect.arrayContaining([
			'package.json states version ' + VERSIONS[EXTENSIONS] + ', the candidate is 0.6.0-next.999',
			'HEAD is ' + set.repos[EXTENSIONS].commit + ', the candidate was packed from ' + 'c'.repeat(40),
			'npm pack of this checkout has integrity ' + set.value.packages[1].integrity + ', the candidate of ' + EXTENSIONS + ' has ' + tarballDigests(Buffer.from('other bytes')).integrity,
			'npm pack of this checkout has shasum ' + set.value.packages[1].shasum + ', the candidate of ' + EXTENSIONS + ' has ' + tarballDigests(Buffer.from('other bytes')).shasum
		]));
	}, 60_000);

	it('refuses a working tree with an untracked or modified file', async () => {
		const { directory } = set.repos[EXTENSIONS];
		writeFileSync(join(directory, 'src', 'extra.js'), 'export {};\n');
		try {
			const result = await verify();
			expect(result.ok).toBe(false);
			expect(result.errors[0]).toBe('the working tree is not clean (1 path(s)): ?? src/extra.js');
			expect(result.errors.join('\n')).toContain('npm pack of this checkout has integrity');
			expect(result.errors.join('\n')).toContain('does not hold: src/extra.js');
		} finally { rmSync(join(directory, 'src', 'extra.js')); }
	}, 60_000);

	it('checks a retained artifact from a linked worktree and requires a primary checkout for directory publication', async () => {
		const { directory, commit } = set.repos[EXTENSIONS];
		const linked = join(temporary('extensions-worktree-'), 'linked');
		git(directory, 'worktree', 'add', '-q', '--detach', linked, commit);
		try {
			const result = await verify({}, set.file, linked);
			expect(result.errors).toEqual(['.git is not a directory: npm records the registry gitHead only for a publish from the main checkout, not from a linked worktree']);
			const reportPaths = [qualificationFor(set.value.packages)];
			const options = parseArguments([set.file, '--report', reportPaths[0], '--retained'], {});
			const retained = await verifyCandidate({
				...options, directory: linked,
				readers: {
					registry: registryOf(published(ADAPTER)),
					pack: () => { throw new Error('retained verification must not repack'); }
				}
			});
			expect(retained.errors).toEqual([]);
			expect(retained.passed).toContain('3 packed files are the blobs of commit ' + commit);
		} finally { git(directory, 'worktree', 'remove', '--force', linked); }
	}, 60_000);

	it('compares the retained archive with the frozen tree even when its recorded digests match', async () => {
		const tarball = 'different-tree.tgz';
		const bytes = set.bytes[REALTIME];
		writeFileSync(join(set.directory, tarball), bytes);
		const candidatesPath = candidatesWith((_value, packages) => {
			Object.assign(packages[1], { tarball, ...tarballDigests(bytes) });
		});
		const result = await verifyCandidate({
			directory: set.repos[EXTENSIONS].directory,
			candidatesPath,
			reportPaths: [qualificationFor(readCandidates(candidatesPath).packages)],
			retained: true,
			readers: {
				registry: registryOf(published(ADAPTER)),
				pack: () => { throw new Error('retained verification must not repack'); }
			}
		});
		expect(result.ok).toBe(false);
		expect(result.passed).toContain(EXTENSIONS + ' tarball matches its recorded integrity and shasum');
		expect(result.errors).toEqual([expect.stringContaining('whose bytes are not the blob of commit ' + set.repos[EXTENSIONS].commit)]);
	}, 60_000);

	it('refuses an omission hidden by a mutable package manifest', async () => {
		const directory = set.repos[EXTENSIONS].directory;
		const manifest = join(directory, 'package.json');
		const original = readFileSync(manifest, 'utf8');
		const working = JSON.parse(original);
		working.files = ['README.md'];
		const files = readTarball(set.bytes[EXTENSIONS]);
		files.delete('src/index.js');
		const bytes = archive(...[...files].map(([path, body]) => entry('package/' + path, body)));
		const tarball = 'hidden-manifest-missing-file.tgz';
		writeFileSync(join(set.directory, tarball), bytes);
		const candidatesPath = candidatesWith((_value, packages) => {
			Object.assign(packages[1], { tarball, ...tarballDigests(bytes) });
		});
		git(directory, 'update-index', '--assume-unchanged', 'package.json');
		writeFileSync(manifest, JSON.stringify(working, null, '\t') + '\n');
		let result;
		try {
			expect(git(directory, 'status', '--porcelain', '--untracked-files=all')).toBe('');
			result = await verifyCandidate({
				directory,
				candidatesPath,
				reportPaths: [qualificationFor(readCandidates(candidatesPath).packages)],
				retained: true,
				readers: {
					registry: registryOf(published(ADAPTER)),
					pack: () => { throw new Error('retained verification must not repack'); }
				}
			});
		} finally {
			git(directory, 'update-index', '--no-assume-unchanged', 'package.json');
			writeFileSync(manifest, original);
		}
		expect(result.ok).toBe(false);
		expect(result.passed).toContain(EXTENSIONS + ' tarball matches its recorded integrity and shasum');
		expect(result.passed).toContain('2 packed files are the blobs of commit ' + set.repos[EXTENSIONS].commit);
		expect(result.errors).toEqual(['the tarball is missing 1 file(s) from the npm pack inventory: src/index.js']);
	}, 60_000);

	it('refuses an omission hidden by a nested npmignore', async () => {
		const directory = set.repos[EXTENSIONS].directory;
		const ignore = join(directory, 'src', '.npmignore');
		const original = readFileSync(ignore, 'utf8');
		const files = readTarball(set.bytes[EXTENSIONS]);
		files.delete('src/index.js');
		const bytes = archive(...[...files].map(([path, body]) => entry('package/' + path, body)));
		const tarball = 'hidden-ignore-missing-file.tgz';
		writeFileSync(join(set.directory, tarball), bytes);
		const candidatesPath = candidatesWith((_value, packages) => {
			Object.assign(packages[1], { tarball, ...tarballDigests(bytes) });
		});
		git(directory, 'update-index', '--assume-unchanged', 'src/.npmignore');
		writeFileSync(ignore, 'index.js\n');
		let result;
		try {
			expect(git(directory, 'status', '--porcelain', '--untracked-files=all')).toBe('');
			result = await verifyCandidate({
				directory,
				candidatesPath,
				reportPaths: [qualificationFor(readCandidates(candidatesPath).packages)],
				retained: true,
				readers: {
					registry: registryOf(published(ADAPTER)),
					pack: () => { throw new Error('retained verification must not repack'); }
				}
			});
		} finally {
			git(directory, 'update-index', '--no-assume-unchanged', 'src/.npmignore');
			writeFileSync(ignore, original);
		}
		expect(result.ok).toBe(false);
		expect(result.passed).toContain(EXTENSIONS + ' tarball matches its recorded integrity and shasum');
		expect(result.passed).toContain('2 packed files are the blobs of commit ' + set.repos[EXTENSIONS].commit);
		expect(result.errors).toEqual(['the tarball is missing 1 file(s) from the npm pack inventory: src/index.js']);
	}, 60_000);

	it.runIf(hasSymlinks)('refuses an omission hidden by an absolute external ignore symlink', async () => {
		const external = temporary('extensions-external-ignore-');
		const target = join(external, 'ignore');
		writeFileSync(target, '');
		const candidateRepo = repository(EXTENSIONS, VERSIONS[EXTENSIONS], {
			'package-lock.json': readFileSync(join(set.repos[EXTENSIONS].directory, 'package-lock.json'), 'utf8')
		});
		git(candidateRepo.directory, 'config', 'core.symlinks', 'true');
		const link = join(candidateRepo.directory, 'src', '.npmignore');
		symlinkSync(target, link);
		git(candidateRepo.directory, 'add', 'src/.npmignore');
		git(candidateRepo.directory, 'commit', '-q', '-m', 'Link ignore file');
		candidateRepo.commit = git(candidateRepo.directory, 'rev-parse', 'HEAD');
		const valid = packCheckout(candidateRepo.directory);
		writeFileSync(target, 'index.js\n');
		expect(git(candidateRepo.directory, 'status', '--porcelain', '--untracked-files=all')).toBe('');
		const files = readTarball(valid);
		files.delete('src/index.js');
		const bytes = archive(...[...files].map(([path, body]) => entry('package/' + path, body)));
		const tarball = 'external-absolute-ignore-missing-file.tgz';
		writeFileSync(join(set.directory, tarball), bytes);
		const candidatesPath = candidatesWith((_value, packages) => {
			Object.assign(packages[1], { commit: candidateRepo.commit, tarball, ...tarballDigests(bytes) });
		});
		const result = await verifyCandidate({
			directory: candidateRepo.directory,
			candidatesPath,
			reportPaths: [qualificationFor(readCandidates(candidatesPath).packages)],
			retained: true,
			readers: {
				registry: registryOf(published(ADAPTER)),
				pack: () => { throw new Error('retained verification must not repack'); }
			}
		});
		expect(result.ok).toBe(false);
		expect(result.passed).toContain(EXTENSIONS + ' tarball matches its recorded integrity and shasum');
		expect(result.passed).toContain('2 packed files are the blobs of commit ' + candidateRepo.commit);
		expect(result.errors).toEqual(['cannot compare the packed files with the npm pack inventory: frozen checkout symbolic link resolves outside the commit: src/.npmignore']);
	}, 60_000);

	it('refuses until every earlier package is on the registry with its candidate integrity', async () => {
		const adapter = set.value.packages[0], key = ADAPTER + '@' + VERSIONS[ADAPTER];
		const pack = () => set.bytes[EXTENSIONS];
		const absent = await verify({ pack, registry: registryOf({}) });
		expect(absent.errors).toEqual([key + ' is not on the registry; it is published before ' + EXTENSIONS]);
		const otherBytes = await verify({ pack, registry: registryOf({ [key]: { integrity: 'sha512-other', shasum: adapter.shasum } }) });
		expect(otherBytes.errors).toEqual(['the registry holds ' + key + ' with integrity sha512-other, the candidate has ' + adapter.integrity]);
		const otherShasum = await verify({ pack, registry: registryOf({ [key]: { integrity: adapter.integrity, shasum: 'f'.repeat(40) } }) });
		expect(otherShasum.errors).toEqual(['the registry holds ' + key + ' with shasum ' + 'f'.repeat(40) + ', the candidate has ' + adapter.shasum]);
		const unreachable = await verify({ pack, registry: async () => { throw new Error('getaddrinfo ENOTFOUND'); } });
		expect(unreachable.errors).toEqual([
			'cannot read ' + key + ' from the registry: getaddrinfo ENOTFOUND',
			'cannot read ' + EXTENSIONS + '@' + VERSIONS[EXTENSIONS] + ' from the registry: getaddrinfo ENOTFOUND'
		]);
		// Realtime is published after extensions: its absence is expected.
		const asked = [];
		await verify({ pack, registry: async (name, version) => { asked.push(name + '@' + version); return published(ADAPTER)[name + '@' + version] ?? null; } });
		expect(asked).toEqual([key, EXTENSIONS + '@' + VERSIONS[EXTENSIONS]]);
	}, 60_000);

	it.each([false, true])('checks the earlier registry commit for retained=%s', async (retained) => {
		const adapter = set.value.packages[0];
		const report = qualificationFor(set.value.packages);
		const args = [set.file, '--report', report];
		if (retained) args.push('--retained');
		const options = parseArguments(args, {});
		for (const [gitHead, accepted] of [[adapter.commit, true], [undefined, retained], [null, false], ['f'.repeat(40), false]]) {
			const registry = (name, version) => readRegistryVersion(name, version, {
				fetch: async () => name === ADAPTER
					? Response.json({ name, version, dist: { integrity: adapter.integrity, shasum: adapter.shasum }, gitHead })
					: new Response(null, { status: 404 })
			});
			const result = await verifyCandidate({ ...options, directory: set.repos[EXTENSIONS].directory, readers: { registry } });
			expect(result.errors).toEqual(accepted ? [] : [ADAPTER + '@' + adapter.version + ' has no matching registry gitHead for commit ' + adapter.commit]);
		}
	}, 60_000);

	it('refuses a version the registry already holds', async () => {
		const pack = () => set.bytes[EXTENSIONS];
		const own = set.value.packages[1], key = EXTENSIONS + '@' + VERSIONS[EXTENSIONS];
		const same = await verify({ pack, registry: registryOf(published(ADAPTER, EXTENSIONS)) });
		expect(same.errors).toEqual([key + ' is already on the registry with the candidate integrity; there is nothing to publish']);
		const other = await verify({ pack, registry: registryOf({ ...published(ADAPTER), [key]: { integrity: 'sha512-other', shasum: own.shasum } }) });
		expect(other.errors).toEqual(['the registry already holds ' + key + ' with integrity sha512-other, not the candidate ' + own.integrity]);
	});

	it('refuses a lockfile that names other bytes for the adapter version of the set', async () => {
		const pack = () => set.bytes[EXTENSIONS];
		const other = tarballDigests(Buffer.from('another adapter'));
		// The candidate adapter changed after this checkout was locked to it.
		const file = candidatesWith((_value, packages) => Object.assign(packages[0], other));
		const result = await verify({ pack, registry: registryOf({ [ADAPTER + '@' + VERSIONS[ADAPTER]]: other }) }, file);
		expect(result.errors).toContain('package-lock.json names ' + ADAPTER + '@' + VERSIONS[ADAPTER] + ' with integrity ' + set.value.packages[0].integrity + ', the candidate has ' + other.integrity);
		// A checkout pinned to an adapter of an earlier set says nothing
		// about this set's adapter bytes.
		const earlier = candidatesWith((_value, packages) => { packages[0].version = '0.6.0-next.950'; });
		const pinnedEarlier = await verify({ pack, registry: registryOf({ [ADAPTER + '@0.6.0-next.950']: { ...tarballDigests(set.bytes[ADAPTER]), gitHead: set.repos[ADAPTER].commit } }) }, earlier);
		expect(pinnedEarlier.errors).toEqual([]);
		expect(pinnedEarlier.passed.join('\n')).not.toContain('package-lock.json');
	});

	it('requires jointly qualified versions, commits and integrities without skipped scenarios', async () => {
		const pack = () => set.bytes[EXTENSIONS];
		const detached = qualificationFor(structuredClone(set.value.packages), report => {
			report.packages[0].commit = 'f'.repeat(40);
			report.scenarios[0].skipped = 1;
		});
		await expect(verify({ pack }, set.file, undefined, [])).resolves.toMatchObject({ ok: false, errors: ['no joint qualification report is named'] });
		const invalid = await verify({ pack }, set.file, undefined, [detached]);
		expect(invalid.errors.join('\n')).toMatch(/ran at commit[\s\S]*did not pass cleanly/);
	});

	it('refuses a local tarball URL in the frozen lock entry', async () => {
		const pack = () => set.bytes[EXTENSIONS];
		const directory = set.repos[EXTENSIONS].directory;
		const result = await verify({ pack, json: name => {
			const value = JSON.parse(readFileSync(join(directory, name), 'utf8'));
			if (name === 'package-lock.json') value.packages['node_modules/' + ADAPTER].resolved = 'file:adapter.tgz';
			return value;
		} });
		expect(result.errors).toEqual([expect.stringMatching(/file:adapter\.tgz, not from its registry address/)]);
	});

	it('requires the lock to carry the declared adapter pin', async () => {
		const pack = () => set.bytes[EXTENSIONS];
		const directory = set.repos[EXTENSIONS].directory;
		const result = await verify({ pack, json: name => {
			const value = JSON.parse(readFileSync(join(directory, name), 'utf8'));
			if (name === 'package.json') value.devDependencies = { [ADAPTER]: VERSIONS[ADAPTER] };
			else delete value.packages['node_modules/' + ADAPTER];
			return value;
		} });
		expect(result.errors).toEqual(['package-lock.json does not contain the declared ' + ADAPTER + '@' + VERSIONS[ADAPTER] + ' development pin']);
	});

	it('refuses a candidates file that is unreadable or does not list this package', async () => {
		await expect(verify({}, join(set.directory, 'absent.json'))).rejects.toThrow('cannot read candidates file');
		await expect(verify({}, candidatesWith(value => { value.schemaVersion = 2; }))).rejects.toThrow('schemaVersion 2; this reader knows 1');
		const { directory } = repository('another-package', '1.0.0');
		await expect(verify({}, set.file, directory)).rejects.toThrow('another-package is not a package of ' + set.file);
	});

	it('takes the path from the command line or the environment and says so when neither names one', () => {
		const script = fileURLToPath(new URL('../scripts/verify-candidate.js', import.meta.url));
		const run = (args, env = {}) => spawnSync(process.execPath, [script, ...args], { cwd: root, encoding: 'utf8', windowsHide: true, env: { ...process.env, [CANDIDATES_ENV]: '', ...env } });
		const missing = run([]);
		expect(missing.status).toBe(1);
		expect(missing.stderr).toContain('no candidates file. Pass the candidates.json of the qualified set: node scripts/verify-candidate.js <path>, or set RELEASE_CANDIDATES=<path> before npm publish');
		const fromEnvironment = run([], { [CANDIDATES_ENV]: join(set.directory, 'absent.json') });
		expect(fromEnvironment.status).toBe(1);
		expect(fromEnvironment.stderr).toContain('cannot read candidates file ' + join(set.directory, 'absent.json'));
		const fromArgument = run([candidatesWith(value => { value.schemaVersion = 7; })], { [CANDIDATES_ENV]: join(set.directory, 'absent.json') });
		expect(fromArgument.status).toBe(1);
		expect(fromArgument.stderr).toContain('candidates file has schemaVersion 7; this reader knows 1');
	});

	it('runs last in prepublishOnly, so npm publish packs straight after it', () => {
		const steps = pkg.scripts.prepublishOnly.split(' && ');
		expect(steps.at(-1)).toBe('node scripts/verify-candidate.js');
		expect(steps).toContain('npm run check');
		expect(pkg.scripts['verify:candidate']).toBe('node scripts/verify-candidate.js');
		// No script may run between the verification and the pack.
		for (const hook of ['postprepublishOnly', 'prepack', 'prepare', 'postpack']) expect(pkg.scripts[hook]).toBeUndefined();
	});
});

it('freezes the adapter lock address from a verified partial candidates file', () => {
	const adapter = set.value.packages[0];
	const partial = candidatesWith((_value, packages) => packages.splice(1));
	const directory = temporary('extensions-adapter-lock-');
	const dependency = { [ADAPTER]: '>=' + adapter.version };
	const local = 'file:' + adapter.tarball;
	writeFileSync(join(directory, 'package.json'), JSON.stringify({
		name: EXTENSIONS, peerDependencies: dependency, devDependencies: { [ADAPTER]: adapter.version }
	}));
	const path = join(directory, 'package-lock.json');
	const entry = 'node_modules/' + ADAPTER;
	const lock = {
		packages: {
			'': { name: EXTENSIONS, peerDependencies: dependency, devDependencies: { [ADAPTER]: local } },
			[entry]: { version: adapter.version, resolved: local, integrity: adapter.integrity, dependencies: { example: '1.0.0' } },
			'node_modules/example': { version: '1.0.0' }
		}
	};
	writeFileSync(path, JSON.stringify(lock));
	const address = lockTrainAdapter(partial, directory);
	expect(address).toBe(registryTarballUrl(ADAPTER, adapter.version));
	expect(JSON.parse(readFileSync(path, 'utf8'))).toEqual({
		packages: {
			...lock.packages,
			'': { ...lock.packages[''], devDependencies: { [ADAPTER]: adapter.version } },
			[entry]: { ...lock.packages[entry], resolved: address }
		}
	});
	lock.packages[entry].integrity = tarballDigests(Buffer.from('other archive')).integrity;
	writeFileSync(path, JSON.stringify(lock));
	expect(() => lockTrainAdapter(partial, directory)).toThrow('Generate package-lock.json from the verified adapter tarball');
	expect(JSON.parse(readFileSync(path, 'utf8'))).toEqual(lock);
});

describe('registry reader', () => {
	const responder = (status, body) => {
		const calls = [];
		const fetch = async (url, init) => { calls.push({ url, accept: init.headers.accept, redirect: init.redirect, signal: init.signal }); return { status, ok: status >= 200 && status < 300, json: async () => body }; };
		return { fetch, calls };
	};

	it('reads one exact version and maps an unknown version to null', async () => {
		const found = responder(200, { name: ADAPTER, version: '0.6.0-next.901', dist: { integrity: 'sha512-a', shasum: 'b' }, gitHead: 'c' });
		expect(await readRegistryVersion(ADAPTER, '0.6.0-next.901', { fetch: found.fetch })).toEqual({ integrity: 'sha512-a', shasum: 'b', gitHead: 'c' });
		expect(found.calls[0].url).toBe('https://registry.npmjs.org/svelte-adapter-uws/0.6.0-next.901');
		expect(found.calls[0].redirect).toBe('error');
		expect(found.calls[0].signal).toBeInstanceOf(AbortSignal);
		expect(await readRegistryVersion(ADAPTER, '9.9.9', { fetch: responder(404, {}).fetch })).toBeNull();
		const bare = responder(200, { name: ADAPTER, version: '1.0.0' });
		expect(await readRegistryVersion(ADAPTER, '1.0.0', { fetch: bare.fetch, registry: 'https://registry.example' })).toEqual({ integrity: null, shasum: null, gitHead: undefined });
		expect(bare.calls[0].url).toBe('https://registry.example/svelte-adapter-uws/1.0.0');
	});

	it('fails on any other answer instead of reading it as unpublished', async () => {
		await expect(readRegistryVersion(ADAPTER, '1.0.0', { fetch: responder(503, {}).fetch })).rejects.toThrow('the registry answered 503 for svelte-adapter-uws@1.0.0');
		await expect(readRegistryVersion(ADAPTER, '1.0.0', { fetch: responder(200, { name: 'other', version: '1.0.0' }).fetch })).rejects.toThrow('another package');
		await expect(readRegistryVersion(ADAPTER, '1.0.0', { fetch: async () => { throw new Error('offline'); } })).rejects.toThrow('offline');
	});
});

describe('cross-repo gate with a candidates file', () => {
	const script = fileURLToPath(new URL('../scripts/cross-repo-gate.js', import.meta.url));
	const gate = (file, ...extra) => spawnSync(process.execPath, [
		script, '--candidates', file, '--rungs', 'pack', '--work-dir', temporary('extensions-gate-'),
		...PUBLISH_ORDER.flatMap(name => ['--repo', set.repos[name].directory]), '--repo', set.bunserve.directory, ...extra
	], { cwd: root, encoding: 'utf8', windowsHide: true });

	it('gates the recorded tarballs without packing a checkout', () => {
		const result = gate(set.file, '--require-clean');
		expect(result.status, result.stdout + result.stderr).toBe(0);
		expect(result.stdout).toContain('cross-repo gate: the candidate tarballs of ' + set.file + ', installed as one set');
		for (const entry of set.value.packages) {
			expect(result.stdout).toContain('candidate ' + entry.version + ' packed from ' + entry.commit);
			expect(result.stdout).toContain(entry.name + '@' + entry.version + ' ' + entry.integrity);
		}
		expect(result.stdout).toContain('[ok  ] pack: candidate tarballs carry their recorded integrity');
		expect(result.stdout).toContain('cross-repo gate: PASSED');
	}, 60_000);

	it('fails when a tarball is not the recorded bytes or packs another identity', () => {
		const tampered = Buffer.from(set.bytes[REALTIME]);
		tampered[tampered.length - 1] ^= 1;
		writeFileSync(join(set.directory, 'tampered.tgz'), tampered);
		const swapped = gate(candidatesWith((_value, packages) => { packages[2].tarball = 'tampered.tgz'; }));
		expect(swapped.status).toBe(1);
		expect(swapped.stdout).toContain('tampered.tgz has integrity');
		expect(swapped.stdout).toContain('the candidate of ' + REALTIME + ' has ' + set.value.packages[2].integrity);
		expect(swapped.stdout).toContain('cross-repo gate: FAILED');

		const absent = gate(candidatesWith((_value, packages) => { packages[0].tarball = 'absent.tgz'; }));
		expect(absent.status).toBe(1);
		expect(absent.stdout).toContain('absent.tgz: ');

		// The bytes of one package recorded as another version of it.
		const renamed = gate(candidatesWith((_value, packages) => { packages[1].version = '0.6.0-next.999'; }));
		expect(renamed.status).toBe(1);
		expect(renamed.stdout).toContain('packs ' + EXTENSIONS + '@' + VERSIONS[EXTENSIONS] + ', the candidates file records ' + EXTENSIONS + '@0.6.0-next.999');
	}, 60_000);

	it('cannot run on an unreadable candidates file, and names checkouts that are not at their candidate commit', () => {
		const unknown = gate(candidatesWith(value => { value.schemaVersion = 2; }));
		expect(unknown.status).toBe(2);
		expect(unknown.stderr).toContain('cross-repo-gate: candidates file has schemaVersion 2; this reader knows 1');

		const moved = candidatesWith((_value, packages) => { packages[0].commit = 'd'.repeat(40); });
		const noted = gate(moved);
		expect(noted.status, noted.stdout + noted.stderr).toBe(0);
		expect(noted.stdout).toContain('note: the own-tree rungs describe the checkouts, not the candidates: ' + ADAPTER + ' (checkout at ' + set.repos[ADAPTER].commit + ', candidate packed from ' + 'd'.repeat(40) + ')');
		const strict = gate(moved, '--require-clean');
		expect(strict.status).toBe(2);
		expect(strict.stderr).toContain('--require-clean, but not at the candidate commit: ' + ADAPTER);
	}, 60_000);
});

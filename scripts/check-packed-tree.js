#!/usr/bin/env node
/**
 * Prove that a packed tarball holds the committed tree: every file in it is
 * byte-for-byte the blob the commit records under the same path.
 *
 * `git status` reports a clean tree from its stat cache, so a file whose bytes
 * differ from its blob while its size and timestamps look unchanged passes as
 * clean; a checkout that still carries another line-ending convention is the
 * usual case. An ignored file inside a packed directory is invisible to
 * `git status` too. Both end up in the tarball. Reading the tarball and
 * hashing each entry against the commit sees them, whatever ran between the
 * last clean check and the pack.
 *
 *   node scripts/check-packed-tree.js <tarball> [--ref <commit>]
 *
 * The comparison is against `HEAD` unless `--ref` names another commit.
 *
 * Dependency-free: it runs in a fresh checkout before anything is installed.
 *
 * @module scripts/check-packed-tree
 */
import { spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { gunzipSync } from 'node:zlib';

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const BLOCK = 512;

function text(block, start, length) {
	const slice = block.subarray(start, start + length);
	const end = slice.indexOf(0);
	return slice.subarray(0, end < 0 ? slice.length : end).toString('utf8');
}

function octal(block, start, length) {
	const value = text(block, start, length).trim();
	if (!/^[0-7]*$/.test(value)) throw new Error('tarball header carries a non-octal number');
	return value ? parseInt(value, 8) : 0;
}

/** Records of a pax extended header: `<length> <key>=<value>\n`, repeated. */
function paxRecords(body) {
	const records = {};
	let offset = 0;
	while (offset < body.length) {
		const space = body.indexOf(0x20, offset);
		if (space < 0) break;
		const length = Number(body.subarray(offset, space).toString('latin1'));
		if (!Number.isInteger(length) || length <= 0 || offset + length > body.length) throw new Error('tarball carries a malformed pax header');
		const record = body.subarray(space + 1, offset + length - 1).toString('utf8');
		const equals = record.indexOf('=');
		if (equals > 0) records[record.slice(0, equals)] = record.slice(equals + 1);
		offset += length;
	}
	return records;
}

/**
 * The regular files of an npm tarball, by their path inside the package.
 * Directories are skipped; a link or device entry is refused, because a
 * published package holds none and nothing here could compare one.
 *
 * @param {Uint8Array} tarball gzip-compressed tar bytes
 * @returns {Map<string, Buffer>}
 */
export function readTarball(tarball) {
	let tar;
	try {
		tar = gunzipSync(tarball);
	} catch (error) {
		throw new Error('tarball is not gzip data: ' + error.message);
	}
	const files = new Map();
	let offset = 0, override = {}, longName = null;
	while (offset + BLOCK <= tar.length) {
		const header = tar.subarray(offset, offset + BLOCK);
		offset += BLOCK;
		if (header.every(byte => byte === 0)) continue;
		const size = octal(header, 124, 12);
		const type = String.fromCharCode(header[156] || 0x30);
		const body = tar.subarray(offset, offset + size);
		if (body.length !== size) throw new Error('tarball ends inside an entry');
		offset += Math.ceil(size / BLOCK) * BLOCK;
		if (type === 'x') { override = paxRecords(body); continue; }
		if (type === 'g') continue;
		if (type === 'L') { longName = text(body, 0, body.length); continue; }
		const prefix = text(header, 345, 155);
		const name = override.path ?? longName ?? (prefix ? prefix + '/' + text(header, 0, 100) : text(header, 0, 100));
		override = {};
		longName = null;
		if (type === '5') continue;
		if (type !== '0') throw new Error('tarball entry ' + name + ' is not a regular file (type ' + JSON.stringify(type) + ')');
		if (!name.startsWith('package/') || name.split('/').some(part => part === '..' || part === '')) throw new Error('tarball entry is outside package/: ' + name);
		const path = name.slice('package/'.length);
		if (files.has(path)) throw new Error('tarball holds ' + path + ' twice');
		files.set(path, Buffer.from(body));
	}
	if (files.size === 0) throw new Error('tarball holds no file');
	return files;
}

/** The object id git gives these bytes as a blob, in the repository's hash. */
export function blobId(bytes, algorithm = 'sha1') {
	return createHash(algorithm).update('blob ' + bytes.length + '\0').update(bytes).digest('hex');
}

/**
 * Parse `git ls-tree -r -z <commit>` into path -> blob id.
 *
 * @param {string} output
 * @returns {Map<string, string>}
 */
export function parseTree(output) {
	const tree = new Map();
	for (const record of output.split('\0')) {
		if (!record) continue;
		const match = /^(\d{6}) (\w+) ([0-9a-f]{40}|[0-9a-f]{64})\t([\s\S]+)$/.exec(record);
		if (!match) throw new Error('unreadable git ls-tree record: ' + record);
		if (match[2] === 'blob') tree.set(match[4], match[3]);
	}
	return tree;
}

/**
 * Compare packed files with a commit's tree.
 *
 * @param {Map<string, Uint8Array>} files packed path -> bytes
 * @param {Map<string, string>} tree committed path -> blob id
 * @returns {{ compared: number, untracked: string[], changed: string[] }}
 *   `untracked` are packed paths the commit does not hold, `changed` packed
 *   paths whose bytes are not the committed blob.
 */
export function comparePackedTree(files, tree) {
	const untracked = [], changed = [];
	for (const [path, bytes] of files) {
		const committed = tree.get(path);
		if (committed === undefined) untracked.push(path);
		else if (blobId(bytes, committed.length === 64 ? 'sha256' : 'sha1') !== committed) changed.push(path);
	}
	return { compared: files.size, untracked: untracked.sort(), changed: changed.sort() };
}

/**
 * Compare packed paths with npm pack's receipt. Unlike the Git tree, this
 * inventory knows which committed files npm's package rules include.
 *
 * @param {Map<string, Uint8Array>} files packed path -> bytes
 * @param {string[]} inventory paths from the npm pack receipt
 * @returns {{ compared: number, missing: string[], unexpected: string[] }}
 */
export function comparePackedInventory(files, inventory) {
	const expected = new Set(inventory);
	const missing = [], unexpected = [];
	for (const path of expected) if (!files.has(path)) missing.push(path);
	for (const path of files.keys()) if (!expected.has(path)) unexpected.push(path);
	return { compared: files.size, missing: missing.sort(), unexpected: unexpected.sort() };
}

function list(paths) {
	const shown = paths.slice(0, 12).join(', ');
	return paths.length > 12 ? shown + ' and ' + (paths.length - 12) + ' more' : shown;
}

/**
 * The reasons a tarball is not the packed form of a commit; empty when it is.
 *
 * @param {Uint8Array} tarball
 * @param {Map<string, string>} tree
 * @param {string} commit name of the commit, for the messages
 * @returns {{ compared: number, errors: string[] }}
 */
export function packedTreeErrors(tarball, tree, commit) {
	const result = comparePackedTree(readTarball(tarball), tree);
	const errors = [];
	if (result.untracked.length) {
		errors.push('the tarball packs ' + result.untracked.length + ' file(s) commit ' + commit + ' does not hold: ' + list(result.untracked) +
			'. An ignored or untracked file inside a packed directory does this.');
	}
	if (result.changed.length) {
		errors.push('the tarball packs ' + result.changed.length + ' file(s) whose bytes are not the blob of commit ' + commit + ': ' + list(result.changed) +
			'. A working tree that kept other line endings does this while git status stays clean; see git ls-files --eol.');
	}
	return { compared: result.compared, errors };
}

/**
 * The reasons a tarball's paths differ from the npm pack receipt; empty when
 * both inventories are identical.
 *
 * @param {Uint8Array} tarball
 * @param {string[]} inventory paths from the npm pack receipt
 * @returns {{ compared: number, errors: string[] }}
 */
export function packedInventoryErrors(tarball, inventory) {
	const result = comparePackedInventory(readTarball(tarball), inventory);
	const errors = [];
	if (result.missing.length) errors.push('the tarball is missing ' + result.missing.length + ' file(s) from the npm pack inventory: ' + list(result.missing));
	if (result.unexpected.length) errors.push('the tarball packs ' + result.unexpected.length + ' file(s) outside the npm pack inventory: ' + list(result.unexpected));
	return { compared: result.compared, errors };
}

/**
 * Read a commit's full id and tree from a repository.
 *
 * @param {string} directory
 * @param {string} [ref]
 * @returns {{ commit: string, tree: Map<string, string> }}
 */
export function readCommitTree(directory, ref = 'HEAD') {
	const git = args => {
		const result = spawnSync('git', args, { cwd: directory, encoding: 'utf8', maxBuffer: 256 * 1024 * 1024, windowsHide: true });
		if (result.error || result.status !== 0) throw new Error('git ' + args.join(' ') + ' failed: ' + (result.error?.message || result.stderr.trim()));
		return result.stdout;
	};
	const commit = git(['rev-parse', '--verify', ref + '^{commit}']).trim();
	return { commit, tree: parseTree(git(['ls-tree', '-r', '-z', commit])) };
}

function main(argv) {
	let tarball = null, ref = 'HEAD';
	for (let index = 0; index < argv.length; index++) {
		if (argv[index] === '--ref') {
			ref = argv[++index];
			if (!ref) throw new Error('--ref needs a commit');
		} else if (argv[index].startsWith('--')) throw new Error('unknown argument: ' + argv[index]);
		else if (tarball) throw new Error('expected one tarball');
		else tarball = argv[index];
	}
	if (!tarball) throw new Error('usage: node scripts/check-packed-tree.js <tarball> [--ref <commit>]');
	const { commit, tree } = readCommitTree(root, ref);
	const { compared, errors } = packedTreeErrors(readFileSync(resolve(tarball)), tree, commit);
	if (errors.length) throw new Error(errors.join('\n- '));
	console.log('check-packed-tree: ' + compared + ' packed files are the blobs of commit ' + commit);
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
	try {
		main(process.argv.slice(2));
	} catch (error) {
		console.error('check-packed-tree failed:\n- ' + error.message);
		process.exitCode = 1;
	}
}

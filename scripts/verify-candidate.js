#!/usr/bin/env node
/**
 * The step before `npm publish`: prove that this checkout publishes exactly
 * the bytes that were qualified.
 *
 *   node scripts/verify-candidate.js <path/to/candidates.json>
 *
 * `prepublishOnly` runs it last and without an argument; the path is then
 * read out of the RELEASE_CANDIDATES environment variable. `npm publish`
 * packs straight after it and refuses without it.
 *
 * It passes only when all of this holds:
 *
 *   - package.json states the candidate's version, and HEAD is the commit the
 *     candidate was packed from;
 *   - the working tree is clean, untracked files included;
 *   - `.git` is a directory: npm records the registry `gitHead` only then, so
 *     a linked worktree cannot publish;
 *   - `npm pack` of this checkout yields the candidate's integrity and shasum;
 *   - every packed file is the blob that commit holds (check-packed-tree);
 *   - a lockfile entry for a package published earlier in the set names the
 *     candidate's bytes when it names the candidate's version;
 *   - every package published earlier in the set is on the registry with its
 *     candidate integrity, and this version is not on the registry yet.
 *
 * Every failure is reported, not only the first.
 *
 * @module scripts/verify-candidate
 */
import { spawnSync } from 'node:child_process';
import { mkdtempSync, readFileSync, readdirSync, rmSync, statSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { digestMismatches, earlierMembers, readCandidates } from './candidates.js';
import { packedTreeErrors, readCommitTree } from './check-packed-tree.js';

const here = resolve(dirname(fileURLToPath(import.meta.url)), '..');
export const REGISTRY = 'https://registry.npmjs.org';
export const CANDIDATES_ENV = 'RELEASE_CANDIDATES';

function quote(argument) {
	const text = String(argument);
	return /[\s"^&|<>()]/.test(text) ? '"' + text.replace(/"/g, '\\"') + '"' : text;
}

/**
 * Run the npm that publishes. Under an npm lifecycle that is the invoking
 * CLI, reused directly. From a plain shell it is the npm on PATH, which on
 * Windows is a .cmd shim and has to go through the shell as one command line.
 */
function npm(args, cwd) {
	const cli = process.env.npm_execpath;
	const options = { cwd, encoding: 'utf8', maxBuffer: 64 * 1024 * 1024, timeout: 120_000, windowsHide: true };
	if (cli && /npm-cli\.js$/.test(cli)) return spawnSync(process.execPath, [cli, ...args], options);
	if (process.platform === 'win32') return spawnSync(['npm', ...args].map(quote).join(' '), { ...options, shell: true });
	return spawnSync('npm', args, options);
}

/**
 * Pack a checkout as `npm publish` would and return the tarball bytes.
 * `--dry-run=false` matters: `npm publish --dry-run` exports its dry-run
 * setting to lifecycle scripts, and a nested pack would then write nothing.
 *
 * @param {string} directory
 * @returns {Buffer}
 */
export function packCheckout(directory) {
	const destination = mkdtempSync(join(tmpdir(), 'extensions-candidate-'));
	try {
		const result = npm(['pack', '--ignore-scripts', '--dry-run=false', '--json', '--pack-destination', destination], directory);
		if (result.error || result.status !== 0) throw new Error('npm pack failed: ' + (result.error?.message || result.stderr || result.stdout || result.status));
		const tarballs = readdirSync(destination).filter(name => name.endsWith('.tgz'));
		if (tarballs.length !== 1) throw new Error('npm pack wrote ' + tarballs.length + ' tarballs, expected one');
		return readFileSync(join(destination, tarballs[0]));
	} finally {
		rmSync(destination, { recursive: true, force: true, maxRetries: 5, retryDelay: 100 });
	}
}

/**
 * Read one version's artifact identity from the registry, or `null` when the
 * registry does not hold that version.
 *
 * @param {string} name
 * @param {string} version
 * @param {{ fetch?: typeof fetch, registry?: string }} [options]
 * @returns {Promise<{ integrity: string | null, shasum: string | null, gitHead: string | null } | null>}
 */
export async function readRegistryVersion(name, version, { fetch = globalThis.fetch, registry = REGISTRY } = {}) {
	const response = await fetch(registry + '/' + name.replace('/', '%2f') + '/' + encodeURIComponent(version), {
		headers: { accept: 'application/json' },
		redirect: 'error',
		signal: AbortSignal.timeout(20_000)
	});
	if (response.status === 404) return null;
	if (!response.ok) throw new Error('the registry answered ' + response.status + ' for ' + name + '@' + version);
	const body = await response.json();
	if (body?.name !== name || body?.version !== version) throw new Error('the registry answered with another package for ' + name + '@' + version);
	return { integrity: body.dist?.integrity ?? null, shasum: body.dist?.shasum ?? null, gitHead: body.gitHead ?? null };
}

/** The readers `verifyCandidate` uses when none is injected. */
export function checkoutReaders(directory) {
	const git = args => {
		const result = spawnSync('git', args, { cwd: directory, encoding: 'utf8', maxBuffer: 64 * 1024 * 1024, windowsHide: true });
		if (result.error || result.status !== 0) throw new Error('git ' + args.join(' ') + ' failed: ' + (result.error?.message || result.stderr.trim()));
		return result.stdout;
	};
	return {
		head: () => git(['rev-parse', 'HEAD']).trim(),
		status: () => git(['status', '--porcelain=v1', '--untracked-files=all']),
		gitDirectory: () => { try { return statSync(join(directory, '.git')).isDirectory(); } catch { return false; } },
		tree: commit => readCommitTree(directory, commit).tree,
		pack: () => packCheckout(directory),
		registry: (name, version) => readRegistryVersion(name, version),
		json: name => JSON.parse(readFileSync(join(directory, name), 'utf8'))
	};
}

/**
 * Check a checkout against a candidates file.
 *
 * @param {{ directory?: string, candidatesPath: string, readers?: Partial<ReturnType<typeof checkoutReaders>> }} options
 * @returns {Promise<{ ok: boolean, name: string, version: string, commit: string, passed: string[], errors: string[] }>}
 */
export async function verifyCandidate({ directory = here, candidatesPath, readers = {} }) {
	const read = { ...checkoutReaders(directory), ...readers };
	const candidates = readCandidates(candidatesPath);
	const pkg = read.json('package.json');
	const own = candidates.find(pkg.name);
	if (!own) throw new Error(pkg.name + ' is not a package of ' + candidates.file);
	const earlier = earlierMembers(candidates.packages, own.name);
	const passed = [], errors = [];
	const attempt = async (what, run) => {
		try { await run(); } catch (error) { errors.push(what + ': ' + error.message); }
	};

	if (pkg.version === own.version) passed.push('package.json states the candidate version ' + own.version);
	else errors.push('package.json states version ' + pkg.version + ', the candidate is ' + own.version);

	let head = null;
	await attempt('cannot read HEAD', () => {
		head = read.head();
		if (head === own.commit) passed.push('HEAD is the candidate commit ' + own.commit);
		else errors.push('HEAD is ' + head + ', the candidate was packed from ' + own.commit);
	});
	await attempt('cannot read the working tree state', () => {
		const dirty = read.status().split(/\r?\n/).filter(Boolean);
		if (dirty.length === 0) passed.push('the working tree is clean');
		else errors.push('the working tree is not clean (' + dirty.length + ' path(s)): ' + dirty.slice(0, 8).map(line => line.trim()).join(', '));
	});
	if (read.gitDirectory()) passed.push('.git is a directory, so the publish records its gitHead');
	else errors.push('.git is not a directory: npm records the registry gitHead only for a publish from the main checkout, not from a linked worktree');

	await attempt('cannot read package-lock.json', () => {
		const locked = read.json('package-lock.json').packages ?? {};
		for (const member of earlier) {
			const entry = locked['node_modules/' + member.name];
			if (!entry || entry.version !== member.version) continue;
			if (entry.integrity === member.integrity) passed.push('package-lock.json names the candidate bytes of ' + member.name + '@' + member.version);
			else errors.push('package-lock.json names ' + member.name + '@' + member.version + ' with integrity ' + entry.integrity + ', the candidate has ' + member.integrity);
		}
	});

	let tarball = null;
	await attempt('cannot pack this checkout', () => {
		tarball = read.pack();
		const mismatches = digestMismatches(tarball, own, 'npm pack of this checkout');
		if (mismatches.length) errors.push(...mismatches);
		else passed.push('npm pack yields the candidate integrity ' + own.integrity);
	});
	if (tarball !== null && head !== null) {
		await attempt('cannot compare the packed files with commit ' + head, () => {
			const { compared, errors: differences } = packedTreeErrors(tarball, read.tree(head), head);
			if (differences.length) errors.push(...differences);
			else passed.push(compared + ' packed files are the blobs of commit ' + head);
		});
	}

	for (const member of earlier) {
		await attempt('cannot read ' + member.name + '@' + member.version + ' from the registry', async () => {
			const published = await read.registry(member.name, member.version);
			if (!published) errors.push(member.name + '@' + member.version + ' is not on the registry; it is published before ' + own.name);
			else if (published.integrity !== member.integrity) {
				errors.push('the registry holds ' + member.name + '@' + member.version + ' with integrity ' + published.integrity + ', the candidate has ' + member.integrity);
			} else if (published.shasum !== member.shasum) {
				errors.push('the registry holds ' + member.name + '@' + member.version + ' with shasum ' + published.shasum + ', the candidate has ' + member.shasum);
			} else passed.push(member.name + '@' + member.version + ' is on the registry with its candidate integrity');
		});
	}
	await attempt('cannot read ' + own.name + '@' + own.version + ' from the registry', async () => {
		const published = await read.registry(own.name, own.version);
		if (!published) passed.push(own.name + '@' + own.version + ' is not on the registry yet');
		else if (published.integrity === own.integrity) errors.push(own.name + '@' + own.version + ' is already on the registry with the candidate integrity; there is nothing to publish');
		else errors.push('the registry already holds ' + own.name + '@' + own.version + ' with integrity ' + published.integrity + ', not the candidate ' + own.integrity);
	});

	return { ok: errors.length === 0, name: own.name, version: own.version, commit: own.commit, passed, errors };
}

async function main() {
	const candidatesPath = process.argv[2] || process.env[CANDIDATES_ENV];
	if (!candidatesPath) {
		throw new Error('no candidates file. Pass the candidates.json of the qualified set: node scripts/verify-candidate.js <path>, ' +
			'or set ' + CANDIDATES_ENV + '=<path> before npm publish');
	}
	const result = await verifyCandidate({ candidatesPath });
	console.log('verify-candidate: ' + result.name + '@' + result.version);
	for (const line of result.passed) console.log('  ok    ' + line);
	if (!result.ok) throw new Error(result.errors.join('\n- '));
	console.log('verify-candidate: this checkout publishes the qualified bytes');
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
	main().catch(error => {
		console.error('verify-candidate failed:\n- ' + error.message);
		process.exitCode = 1;
	});
}

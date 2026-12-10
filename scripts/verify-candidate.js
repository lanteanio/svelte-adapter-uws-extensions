#!/usr/bin/env node
/**
 * The step before `npm publish`: prove that this checkout publishes exactly
 * the bytes that were qualified.
 *
 *   node scripts/verify-candidate.js <path/to/candidates.json> --report <report.json> [--report <report.json>] [--retained]
 *
 * `prepublishOnly` runs it last and without arguments; the candidates file is
 * then read out of the RELEASE_CANDIDATES environment variable and the
 * qualification reports out of RELEASE_QUALIFICATION (several paths joined
 * with the platform's path delimiter, `;` on Windows and `:` elsewhere).
 * `npm publish` packs straight after it and refuses without it.
 *
 * It passes only when all of this holds:
 *
 *   - package.json states the candidate's version, and HEAD is the commit the
 *     candidate was packed from;
 *   - the working tree is clean, untracked files included;
 *   - `.git` is a directory: npm records the registry `gitHead` only then, so
 *     a linked worktree cannot publish;
 *   - a lockfile entry that names the candidate version of a package
 *     published earlier in the set carries the candidate's integrity and
 *     resolves from that package's registry address;
 *   - every qualification report named is a passing joint qualification of
 *     the three candidates (version, commit and integrity of each), and at
 *     least one is named;
 *   - each retained tarball has the integrity and shasum in candidates.json,
 *     and `npm pack` of this checkout yields the same bytes as its tarball;
 *   - every packed file is the blob that commit holds (check-packed-tree),
 *     and the packed paths equal npm pack's receipt inventory;
 *   - every package published earlier in the set is on the registry with its
 *     candidate integrity, and this version is not on the registry yet.
 *
 * `--retained` compares the retained tarball with the frozen commit directly.
 * The primary-clone and fresh-pack checks apply to directory publication.
 *
 * Every failure is reported, not only the first.
 *
 * @module scripts/verify-candidate
 */
import { spawnSync } from 'node:child_process';
import { lstatSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, readlinkSync, realpathSync, rmSync, statSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { delimiter, dirname, isAbsolute, join, relative, resolve, sep } from 'node:path';
import { fileURLToPath } from 'node:url';
import { REGISTRY, digestMismatches, earlierMembers, readCandidates, readQualificationReports, registryTarballUrl } from './candidates.js';
import { packedInventoryErrors, packedTreeErrors, readCommitTree } from './check-packed-tree.js';

const here = resolve(dirname(fileURLToPath(import.meta.url)), '..');
export { REGISTRY };
export const CANDIDATES_ENV = 'RELEASE_CANDIDATES';
export const QUALIFICATION_ENV = 'RELEASE_QUALIFICATION';

function quote(argument) {
	const text = String(argument);
	return /[\s"^&|<>()]/.test(text) ? '"' + text.replace(/"/g, '\\"') + '"' : text;
}

/**
 * Run the npm that publishes. Under an npm lifecycle that is the invoking
 * CLI, reused directly. From a plain shell it is the npm on PATH, which on
 * Windows is a .cmd shim and has to go through the shell as one command line.
 *
 * @param {string[]} args
 * @param {string} cwd
 * @param {{ env?: NodeJS.ProcessEnv, timeout?: number }} [options]
 */
export function runNpm(args, cwd, { env = process.env, timeout = 120_000 } = {}) {
	const cli = env.npm_execpath;
	const options = { cwd, env, encoding: 'utf8', maxBuffer: 64 * 1024 * 1024, timeout, windowsHide: true };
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
		const result = runNpm(['pack', '--ignore-scripts', '--dry-run=false', '--json', '--pack-destination', destination], directory);
		if (result.error || result.status !== 0) throw new Error('npm pack failed: ' + (result.error?.message || result.stderr || result.stdout || result.status));
		const tarballs = readdirSync(destination).filter(name => name.endsWith('.tgz'));
		if (tarballs.length !== 1) throw new Error('npm pack wrote ' + tarballs.length + ' tarballs, expected one');
		return readFileSync(join(destination, tarballs[0]));
	} finally {
		rmSync(destination, { recursive: true, force: true, maxRetries: 5, retryDelay: 100 });
	}
}

function inside(root, path) {
	const relativePath = relative(root, path);
	return relativePath === '' || (relativePath !== '..' && !relativePath.startsWith('..' + sep) && !isAbsolute(relativePath));
}

/**
 * Reject links that can make npm read outside the frozen materialization.
 * Traversal uses lstat and never descends through a link. Lexical escapes are
 * refused before resolution; realpath also catches an internal link chain
 * whose intermediate directory points outside.
 *
 * @param {string} root
 * @param {{ lstat?: typeof lstatSync, readdir?: typeof readdirSync, readlink?: typeof readlinkSync, realpath?: typeof realpathSync.native }} [io]
 */
export function validateMaterializedLinks(root, io = {}) {
	const read = {
		lstat: io.lstat ?? lstatSync,
		readdir: io.readdir ?? readdirSync,
		readlink: io.readlink ?? readlinkSync,
		realpath: io.realpath ?? realpathSync.native
	};
	const rootReal = read.realpath(root);
	const invalid = path => new Error('frozen checkout symbolic link resolves outside the commit: ' + relative(root, path).split(sep).join('/'));
	const visit = directory => {
		for (const name of read.readdir(directory)) {
			const path = join(directory, name);
			const stat = read.lstat(path);
			if (stat.isSymbolicLink()) {
				const target = resolve(dirname(path), read.readlink(path));
				if (!inside(root, target)) throw invalid(path);
				let resolved;
				try { resolved = read.realpath(target); }
				catch { throw invalid(path); }
				if (!inside(rootReal, resolved)) throw invalid(path);
			} else if (stat.isDirectory()) visit(path);
		}
	};
	visit(root);
}

/**
 * Materialize a commit without changing the source checkout or its index.
 * checkout-index writes through a temporary index and prefix; no branch,
 * worktree or shared repository state is changed.
 *
 * @param {string} directory
 * @param {string} commit
 * @returns {{ checkout: string, destination: string }}
 */
function materializeCommit(directory, commit) {
	const destination = mkdtempSync(join(tmpdir(), 'extensions-frozen-inventory-'));
	const checkout = join(destination, 'checkout');
	try {
		mkdirSync(checkout);
		const env = { ...process.env, GIT_INDEX_FILE: join(destination, 'index') };
		const git = args => {
			const result = spawnSync('git', args, { cwd: directory, env, encoding: 'utf8', maxBuffer: 64 * 1024 * 1024, windowsHide: true });
			if (result.error || result.status !== 0) throw new Error('git ' + args.join(' ') + ' failed: ' + (result.error?.message || result.stderr.trim()));
		};
		git(['read-tree', commit]);
		git(['checkout-index', '--all', '--force', '--prefix=' + checkout + '/']);
		validateMaterializedLinks(checkout);
		return { checkout, destination };
	} catch (error) {
		rmSync(destination, { recursive: true, force: true, maxRetries: 5, retryDelay: 100 });
		throw error;
	}
}

/**
 * Read npm's expected package paths without writing a tarball or running
 * lifecycle scripts. With `commit`, npm reads an isolated materialization of
 * that commit so mutable ignore files and manifest selection cannot affect it.
 *
 * @param {string} directory
 * @param {string} [commit]
 * @returns {string[]}
 */
export function packInventory(directory, commit) {
	const frozen = commit === undefined ? null : materializeCommit(directory, commit);
	const checkout = frozen?.checkout ?? directory;
	try {
		const result = runNpm(['pack', '--dry-run=true', '--ignore-scripts', '--json'], checkout);
		if (result.error || result.status !== 0) throw new Error('npm pack inventory failed: ' + (result.error?.message || result.stderr || result.stdout || result.status));
		let records;
		try { records = JSON.parse(result.stdout); }
		catch (error) { throw new Error('npm pack inventory was not JSON: ' + error.message); }
		if (!Array.isArray(records) || records.length !== 1) throw new Error('npm pack inventory did not describe exactly one package');
		const files = records[0]?.files;
		if (!Array.isArray(files) || files.length === 0) throw new Error('npm pack inventory has no files');
		if (records[0].entryCount !== files.length) throw new Error('npm pack inventory entryCount does not match its files');
		const paths = files.map(file => {
			const path = file?.path;
			if (typeof path !== 'string' || path.length === 0 || /[\x00-\x1f\x7f]/.test(path) || path.split('/').some(part => part === '' || part === '.' || part === '..')) {
				throw new Error('npm pack inventory carries an invalid path: ' + JSON.stringify(path));
			}
			return path;
		});
		if (new Set(paths).size !== paths.length) throw new Error('npm pack inventory carries a duplicate path');
		return paths.sort();
	} finally {
		if (frozen !== null) rmSync(frozen.destination, { recursive: true, force: true, maxRetries: 5, retryDelay: 100 });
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
		inventory: commit => packInventory(directory, commit),
		registry: (name, version) => readRegistryVersion(name, version),
		json: name => JSON.parse(readFileSync(join(directory, name), 'utf8'))
	};
}

/**
 * Check a checkout against a candidates file and the reports of its joint
 * qualification.
 *
 * @param {{ directory?: string, candidatesPath: string, reportPaths?: string[], retained?: boolean, readers?: Partial<ReturnType<typeof checkoutReaders>> }} options
 * @returns {Promise<{ ok: boolean, name: string, version: string, commit: string, passed: string[], errors: string[] }>}
 */
export async function verifyCandidate({ directory = here, candidatesPath, reportPaths = [], retained = false, readers = {} }) {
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
	if (!retained) {
		if (read.gitDirectory()) passed.push('.git is a directory, so the publish records its gitHead');
		else errors.push('.git is not a directory: npm records the registry gitHead only for a publish from the main checkout, not from a linked worktree');
	}

	// `npm ci` installs a lock entry by its `resolved` address and checks the
	// bytes against its `integrity`. An entry for the candidate version of an
	// earlier member therefore installs exactly the qualified bytes only when
	// both name what that member publishes.
	await attempt('cannot read package-lock.json', () => {
		const locked = read.json('package-lock.json').packages ?? {};
		for (const member of earlier) {
			const entry = locked['node_modules/' + member.name];
			const pin = pkg.devDependencies?.[member.name];
			if (pin && entry?.version !== pin) {
				errors.push('package-lock.json does not contain the declared ' + member.name + '@' + pin + ' development pin');
				continue;
			}
			if (!entry || entry.version !== member.version) continue;
			const address = registryTarballUrl(member.name, member.version);
			let named = true;
			if (entry.integrity !== member.integrity) {
				errors.push('package-lock.json names ' + member.name + '@' + member.version + ' with integrity ' + entry.integrity + ', the candidate has ' + member.integrity);
				named = false;
			}
			if (entry.resolved !== address) {
				errors.push('package-lock.json resolves ' + member.name + '@' + member.version + ' from ' + entry.resolved + ', not from its registry address ' + address);
				named = false;
			}
			if (named) passed.push('package-lock.json names the candidate bytes of ' + member.name + '@' + member.version + ' at its registry address');
		}
	});

	const qualification = readQualificationReports(reportPaths, candidates.packages);
	errors.push(...qualification.errors);
	for (const report of qualification.reports) passed.push('qualification report ' + report.path + ' (' + report.platform + ') passed for the three candidates');

	let tarball = null;
	for (const entry of candidates.packages) {
		await attempt('cannot verify retained ' + entry.name + ' tarball', () => {
			const path = candidates.tarballPath(entry);
			const bytes = readFileSync(path);
			const mismatches = digestMismatches(bytes, entry, entry.tarball);
			if (mismatches.length) errors.push(...mismatches);
			else passed.push(entry.name + ' tarball matches its recorded integrity and shasum');
			if (retained && entry.name === own.name) tarball = bytes;
		});
	}

	if (!retained) {
		await attempt('cannot pack this checkout', () => {
			tarball = read.pack();
			const mismatches = digestMismatches(tarball, own, 'npm pack of this checkout');
			if (mismatches.length) errors.push(...mismatches);
			else passed.push('npm pack yields the candidate integrity ' + own.integrity);
		});
	}
	if (tarball !== null && head !== null) {
		await attempt('cannot compare the packed files with commit ' + head, () => {
			const { compared, errors: differences } = packedTreeErrors(tarball, read.tree(head), head);
			if (differences.length) errors.push(...differences);
			else passed.push(compared + ' packed files are the blobs of commit ' + head);
		});
	}
	if (tarball !== null) {
		await attempt('cannot compare the packed files with the npm pack inventory', () => {
			const { compared, errors: differences } = packedInventoryErrors(tarball, read.inventory(retained ? own.commit : undefined));
			if (differences.length) errors.push(...differences);
			else passed.push(compared + ' packed files match the npm pack inventory');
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
			} else if (published.gitHead != null && published.gitHead !== member.commit) {
				errors.push('the registry holds ' + member.name + '@' + member.version + ' with gitHead ' + published.gitHead + ', the candidate has ' + member.commit);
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

/**
 * The candidates file and qualification reports a run names: arguments
 * first, the environment otherwise.
 *
 * @param {string[]} argv
 * @param {NodeJS.ProcessEnv} env
 * @returns {{ candidatesPath: string, reportPaths: string[], retained: boolean }}
 */
export function parseArguments(argv, env = process.env) {
	let candidatesPath = null;
	let retained = false;
	const reportPaths = [];
	for (let index = 0; index < argv.length; index++) {
		const argument = argv[index];
		if (argument === '--report') {
			const path = argv[++index];
			if (!path || path.startsWith('-')) throw new Error('--report needs the path of a qualification report');
			reportPaths.push(path);
		} else if (argument === '--retained') retained = true;
		else if (argument.startsWith('-')) throw new Error('unknown argument: ' + argument);
		else if (candidatesPath !== null) throw new Error('expected one candidates file, got ' + candidatesPath + ' and ' + argument);
		else candidatesPath = argument;
	}
	candidatesPath ||= env[CANDIDATES_ENV] || null;
	if (!candidatesPath) {
		throw new Error('no candidates file. Pass the candidates.json of the qualified set: node scripts/verify-candidate.js <path>, ' +
			'or set ' + CANDIDATES_ENV + '=<path> before npm publish');
	}
	if (reportPaths.length === 0) reportPaths.push(...String(env[QUALIFICATION_ENV] || '').split(delimiter).filter(Boolean));
	return { candidatesPath, reportPaths, retained };
}

async function main() {
	const options = parseArguments(process.argv.slice(2));
	const result = await verifyCandidate(options);
	console.log('verify-candidate: ' + result.name + '@' + result.version);
	for (const line of result.passed) console.log('  ok    ' + line);
	if (!result.ok) {
		if (options.reportPaths.length === 0) {
			result.errors.push('name the reports of the joint qualification of this set: --report <path>, or ' + QUALIFICATION_ENV + '=<path>[' + delimiter + '<path>] before npm publish');
		}
		throw new Error(result.errors.join('\n- '));
	}
	console.log(options.retained
		? 'verify-candidate: the retained tarball matches the qualified bytes and frozen commit'
		: 'verify-candidate: this checkout publishes the qualified bytes');
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
	main().catch(error => {
		console.error('verify-candidate failed:\n- ' + error.message);
		process.exitCode = 1;
	});
}

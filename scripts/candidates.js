/**
 * Read a candidates.json: the record of one set of adapter, extensions and
 * realtime tarballs that were packed once and qualified together.
 *
 *   { "schemaVersion": 1,
 *     "packedWith": { "node": "...", "npm": "...", "platform": "..." },
 *     "packages": [ { "name", "version", "commit", "tarball", "integrity", "shasum" }, ... ] }
 *
 * `packages` lists the three packages in the order they are published. The
 * set is frozen and packed in that order, so while it is being packed the file
 * holds a prefix of the three; `allowPartial` reads such a file. `tarball` is
 * a relative `.tgz` path inside the directory that holds the file, `commit`
 * the full commit the tarball was packed from, `integrity` the npm sha512 SRI
 * string of the tarball bytes and `shasum` their sha1. `packedWith` says which
 * Node, npm and platform packed the set. Keys this module does not know are
 * ignored, and a schemaVersion it does not know is refused. These are the
 * rules the adapter's coordinator applies when it writes the file.
 *
 * The same module reads the report of a joint qualification: one run that
 * installed the three tarballs of a candidates file together. A report is
 * evidence for a set only when it passed and names the version, commit and
 * integrity of all three candidates.
 *
 * Dependency-free, so it loads in a checkout that has no node_modules.
 *
 * @module scripts/candidates
 */
import { createHash } from 'node:crypto';
import { lstatSync, readFileSync, realpathSync, statSync } from 'node:fs';
import { dirname, isAbsolute, posix, relative, resolve, sep } from 'node:path';

/** The packages of a set, in the order they are published. */
export const PUBLISH_ORDER = ['svelte-adapter-uws', 'svelte-adapter-uws-extensions', 'svelte-realtime'];

/** The candidates.json schema this module reads. */
export const CANDIDATES_SCHEMA_VERSION = 1;

/** The joint qualification report schema this module reads. */
export const QUALIFICATION_SCHEMA_VERSION = 1;

/** The registry every member of a set is published to. */
export const REGISTRY = 'https://registry.npmjs.org';

const IDENTIFIER = '(?:0|[1-9]\\d*|\\d*[A-Za-z-][0-9A-Za-z-]*)';
const NUMBER = '(0|[1-9]\\d*)';
const VERSION = new RegExp('^' + NUMBER + '\\.' + NUMBER + '\\.' + NUMBER + '(?:-' + IDENTIFIER + '(?:\\.' + IDENTIFIER + ')*)?$');
const COMMIT = /^[0-9a-f]{40}$/;
const INTEGRITY = /^sha512-[A-Za-z0-9+/]{86}==$/;
const SHASUM = /^[0-9a-f]{40}$/;
const PLATFORM = /^(?:linux|darwin|win32)-(?:x64|arm64)$/;
const CONTROL = new RegExp('[\\x00-\\x1f\\x7f' + String.fromCharCode(0x2028, 0x2029) + ']');

const plain = value => Object.prototype.toString.call(value) === '[object Object]';
const singleLine = value => typeof value === 'string' && value.trim() !== '' && value === value.trim() && !CONTROL.test(value);

/** Whether a string is one canonical SemVer version without build metadata. */
export function exactVersion(value) {
	if (typeof value !== 'string' || value.length > 256) return false;
	const match = VERSION.exec(value);
	return match !== null && match.slice(1, 4).every(part => Number.isSafeInteger(Number(part)));
}

/** Whether a string is an npm sha512 SRI string of 64 bytes. */
export function sha512Integrity(value) {
	return typeof value === 'string' && INTEGRITY.test(value) && Buffer.from(value.slice(7), 'base64').toString('base64') === value.slice(7);
}

/**
 * Whether `tarball` is a relative `.tgz` path a candidates file may name: no
 * backslash, no colon (a drive or a drive-relative path), not absolute, no
 * empty, `.` or `..` segment, and a file name besides the extension. With
 * `directory`, the path must also resolve inside it.
 *
 * @param {unknown} tarball
 * @param {string} [directory]
 */
export function isSafeRelativeTarball(tarball, directory) {
	if (!singleLine(tarball)) return false;
	if (tarball.includes('\\') || tarball.includes(':') || isAbsolute(tarball) || posix.isAbsolute(tarball)) return false;
	if (!tarball.endsWith('.tgz')) return false;
	const segments = tarball.split('/');
	if (segments.some(segment => segment === '' || segment === '.' || segment === '..')) return false;
	if (posix.basename(tarball) === '.tgz') return false;
	if (directory !== undefined) {
		const base = resolve(directory);
		const inside = relative(base, resolve(base, ...segments));
		if (inside === '' || inside === '..' || inside.startsWith('..' + sep) || isAbsolute(inside)) return false;
	}
	return true;
}

/**
 * Resolve a candidate tarball inside the directory of its candidates file.
 * Refuses a path that is not a safe relative `.tgz` path, a tarball or parent
 * directory that is a symbolic link or a junction, anything but a regular
 * file, and a target whose real path leaves the real directory.
 *
 * @param {string} directory
 * @param {string} tarball
 * @returns {string} the real path of the tarball
 */
export function resolveTarball(directory, tarball) {
	const base = resolve(directory);
	if (!isSafeRelativeTarball(tarball, base)) throw new Error('candidate tarball must be a relative .tgz path inside the directory of the candidates file: ' + JSON.stringify(tarball));
	let baseReal;
	try {
		if (!statSync(base).isDirectory()) throw new Error('not a directory');
		baseReal = realpathSync.native(base);
	} catch {
		throw new Error('the directory of the candidates file is unreadable: ' + base);
	}
	const segments = tarball.split('/');
	let cursor = base;
	for (let index = 0; index < segments.length; index++) {
		cursor = resolve(cursor, segments[index]);
		let stat;
		try {
			stat = lstatSync(cursor);
		} catch {
			throw new Error('candidate tarball is missing: ' + tarball);
		}
		if (stat.isSymbolicLink()) throw new Error('candidate tarball path names or passes a symbolic link or junction: ' + tarball);
		if (index < segments.length - 1 ? !stat.isDirectory() : !stat.isFile()) {
			throw new Error('candidate tarball must be a regular file below plain directories: ' + tarball);
		}
	}
	const target = realpathSync.native(cursor);
	const inside = relative(baseReal, target);
	if (inside === '' || inside === '..' || inside.startsWith('..' + sep) || isAbsolute(inside)) throw new Error('candidate tarball resolves outside the directory of the candidates file: ' + tarball);
	return target;
}

/**
 * Validate a parsed candidates.json and return its package entries, each
 * reduced to the fields this module knows. Without `allowPartial` the file
 * must hold all three packages; with it, the first one, two or three.
 *
 * @param {unknown} value
 * @param {{ allowPartial?: boolean }} [options]
 * @returns {{ name: string, version: string, commit: string, tarball: string, integrity: string, shasum: string }[]}
 */
export function parseCandidates(value, { allowPartial = false } = {}) {
	if (!plain(value)) throw new Error('candidates file is not a JSON object');
	if (value.schemaVersion !== CANDIDATES_SCHEMA_VERSION) throw new Error('candidates file has schemaVersion ' + JSON.stringify(value.schemaVersion) + '; this reader knows ' + CANDIDATES_SCHEMA_VERSION);
	if (!plain(value.packedWith)) throw new Error('candidates file has no packedWith object');
	for (const field of ['node', 'npm', 'platform']) {
		if (!singleLine(value.packedWith[field])) throw new Error('candidates packedWith.' + field + ' must be a non-empty single-line string');
	}
	if (!Array.isArray(value.packages)) throw new Error('candidates file has no packages array');
	const names = value.packages.map(entry => entry?.name);
	const expected = allowPartial ? PUBLISH_ORDER.slice(0, Math.max(1, Math.min(names.length, PUBLISH_ORDER.length))) : PUBLISH_ORDER;
	if (JSON.stringify(names) !== JSON.stringify(expected)) {
		throw new Error('candidates packages must be ' + (allowPartial ? 'the first one, two or three of ' : 'exactly ') + PUBLISH_ORDER.join(', ') + ' in that order, got ' + names.join(', '));
	}
	return value.packages.map(entry => {
		const { name, version, commit, tarball, integrity, shasum } = entry;
		if (!exactVersion(version)) throw new Error('candidate ' + name + ' has no exact version');
		if (typeof commit !== 'string' || !COMMIT.test(commit)) throw new Error('candidate ' + name + ' has no full 40-hex commit');
		if (!isSafeRelativeTarball(tarball)) throw new Error('candidate ' + name + ' tarball must be a relative .tgz path inside the directory of the candidates file');
		if (!sha512Integrity(integrity)) throw new Error('candidate ' + name + ' has no sha512 integrity');
		if (typeof shasum !== 'string' || !SHASUM.test(shasum)) throw new Error('candidate ' + name + ' has no sha1 shasum');
		return { name, version, commit, tarball, integrity, shasum };
	});
}

/**
 * Read and validate a candidates file. `tarballPath(entry)` resolves an
 * entry's tarball inside the directory the file sits in.
 *
 * @param {string} path
 * @param {{ allowPartial?: boolean }} [options]
 */
export function readCandidates(path, { allowPartial = false } = {}) {
	const file = resolve(path);
	let value;
	try {
		value = JSON.parse(readFileSync(file, 'utf8'));
	} catch (error) {
		throw new Error('cannot read candidates file ' + file + ': ' + error.message);
	}
	const packages = parseCandidates(value, { allowPartial });
	const directory = dirname(file);
	return {
		file,
		directory,
		packages,
		/** @param {string} name */
		find: name => packages.find(entry => entry.name === name),
		/** @param {{ tarball: string }} entry */
		tarballPath: entry => resolveTarball(directory, entry.tarball)
	};
}

/** The entries published before `name`, in publish order. */
export function earlierMembers(packages, name) {
	const index = packages.findIndex(entry => entry.name === name);
	if (index < 0) throw new Error(name + ' is not a package of the candidates file');
	return packages.slice(0, index);
}

/**
 * The address npm resolves a published version's tarball at:
 * `<registry>/<name>/-/<name without scope>-<version>.tgz`.
 *
 * @param {string} name
 * @param {string} version
 * @param {string} [registry]
 */
export function registryTarballUrl(name, version, registry = REGISTRY) {
	return registry.replace(/\/+$/, '') + '/' + name + '/-/' + name.slice(name.lastIndexOf('/') + 1) + '-' + version + '.tgz';
}

/**
 * The npm identity of tarball bytes: the sha512 SRI string the registry
 * stores as `dist.integrity` and the sha1 it stores as `dist.shasum`.
 *
 * @param {Uint8Array} bytes
 */
export function tarballDigests(bytes) {
	return {
		integrity: 'sha512-' + createHash('sha512').update(bytes).digest('base64'),
		shasum: createHash('sha1').update(bytes).digest('hex')
	};
}

/**
 * Compare tarball bytes with a candidate entry. Returns the reasons they are
 * not the candidate's bytes; an empty list means they are.
 *
 * @param {Uint8Array} bytes
 * @param {{ name: string, integrity: string, shasum: string }} entry
 * @param {string} what
 */
export function digestMismatches(bytes, entry, what) {
	const actual = tarballDigests(bytes);
	const errors = [];
	if (actual.integrity !== entry.integrity) errors.push(what + ' has integrity ' + actual.integrity + ', the candidate of ' + entry.name + ' has ' + entry.integrity);
	if (actual.shasum !== entry.shasum) errors.push(what + ' has shasum ' + actual.shasum + ', the candidate of ' + entry.name + ' has ' + entry.shasum);
	return errors;
}

/**
 * The reasons a joint qualification report is not evidence for a set; empty
 * when it is.
 *
 *   { "schemaVersion": 1, "ok": true, "platform": "linux-x64", "node": "...",
 *     "commit": "<the qualifying repository's commit>",
 *     "packages": [ { "name", "version", "commit", "integrity" }, ... ],
 *     "scenarios": [ { "name", "status", "passed", "failed", "skipped", "failedTitles" }, ... ] }
 *
 * It is evidence only when `ok` is true, every scenario passed with at least
 * one passing test and no failure or skip, and its three packages carry the
 * version, commit and integrity of the three candidates. Keys this function
 * does not know are ignored.
 *
 * @param {unknown} report
 * @param {{ name: string, version: string, commit: string, integrity: string }[]} packages the three candidates
 * @param {string} label names the report in the messages
 * @returns {string[]}
 */
export function qualificationReportErrors(report, packages, label) {
	if (!plain(report)) return [label + ' is not a qualification report object'];
	if (report.schemaVersion !== QUALIFICATION_SCHEMA_VERSION) return [label + ' has schemaVersion ' + JSON.stringify(report.schemaVersion) + '; this reader knows ' + QUALIFICATION_SCHEMA_VERSION];
	const errors = [];
	if (typeof report.ok !== 'boolean') errors.push(label + ': ok must be a boolean');
	if (typeof report.platform !== 'string' || !PLATFORM.test(report.platform)) errors.push(label + ': unknown platform ' + JSON.stringify(report.platform));
	if (!singleLine(report.node)) errors.push(label + ': node must be a non-empty string');
	if (typeof report.commit !== 'string' || !COMMIT.test(report.commit)) errors.push(label + ': commit must be a full 40-hex commit');
	if (!Array.isArray(report.packages) || report.packages.length !== PUBLISH_ORDER.length) {
		errors.push(label + ': packages must list the three packages of the set');
	} else {
		const expected = new Map(packages.map(entry => [entry.name, entry]));
		const seen = new Set();
		for (const entry of report.packages) {
			if (!plain(entry) || !PUBLISH_ORDER.includes(entry.name)) {
				errors.push(label + ': a package entry names none of ' + PUBLISH_ORDER.join(', '));
				continue;
			}
			if (seen.has(entry.name)) {
				errors.push(label + ': ' + entry.name + ' is listed twice');
				continue;
			}
			seen.add(entry.name);
			const candidate = expected.get(entry.name);
			if (!candidate) {
				errors.push(label + ': the candidates file has no ' + entry.name);
				continue;
			}
			if (entry.version !== candidate.version) errors.push(label + ': ' + entry.name + ' ran at version ' + entry.version + ', the candidate is ' + candidate.version);
			if (entry.commit !== candidate.commit) errors.push(label + ': ' + entry.name + ' ran at commit ' + entry.commit + ', the candidate was packed from ' + candidate.commit);
			if (entry.integrity !== candidate.integrity) errors.push(label + ': ' + entry.name + ' ran with integrity ' + entry.integrity + ', the candidate has ' + candidate.integrity);
		}
		for (const name of PUBLISH_ORDER) if (!seen.has(name)) errors.push(label + ': ' + name + ' is missing');
	}
	let passed = true;
	if (!Array.isArray(report.scenarios) || report.scenarios.length === 0) {
		errors.push(label + ': scenarios must be a non-empty array');
		passed = false;
	} else {
		report.scenarios.forEach((scenario, index) => {
			const where = label + ' scenario ' + index;
			if (!plain(scenario)) {
				errors.push(where + ' is not an object');
				passed = false;
				return;
			}
			const name = singleLine(scenario.name) ? scenario.name : null;
			if (!name) errors.push(where + ': name must be a non-empty string');
			if (!['passed', 'failed', 'skipped'].includes(scenario.status)) errors.push(where + ': unknown status ' + JSON.stringify(scenario.status));
			for (const count of ['passed', 'failed', 'skipped']) {
				if (!Number.isInteger(scenario[count]) || scenario[count] < 0) errors.push(where + ': ' + count + ' must be a non-negative integer');
			}
			if (!Array.isArray(scenario.failedTitles) || !scenario.failedTitles.every(title => typeof title === 'string')) errors.push(where + ': failedTitles must be an array of strings');
			else if ((scenario.failed === 0) !== (scenario.failedTitles.length === 0)) errors.push(where + ': failedTitles must list exactly the failed tests');
			if (scenario.status !== 'passed' || !(scenario.passed >= 1) || scenario.failed !== 0 || scenario.skipped !== 0) {
				errors.push(where + (name ? ' (' + name + ')' : '') + ' did not pass cleanly');
				passed = false;
			}
		});
	}
	if (report.ok !== true || !passed) errors.push(label + ' did not pass');
	return errors;
}

/**
 * Read joint qualification reports and check each against the three
 * candidates. Every report named must be evidence for the set; at least one
 * must be named.
 *
 * @param {string[]} paths
 * @param {{ name: string, version: string, commit: string, integrity: string }[]} packages
 * @returns {{ reports: { path: string, platform: string }[], errors: string[] }}
 */
export function readQualificationReports(paths, packages) {
	if (!Array.isArray(paths) || paths.length === 0) return { reports: [], errors: ['no joint qualification report is named'] };
	const reports = [], errors = [];
	for (const path of paths) {
		const file = resolve(path);
		let report;
		try {
			report = JSON.parse(readFileSync(file, 'utf8'));
		} catch (error) {
			errors.push('cannot read qualification report ' + file + ': ' + error.message);
			continue;
		}
		const problems = qualificationReportErrors(report, packages, 'qualification report ' + file);
		if (problems.length) errors.push(...problems);
		else reports.push({ path: file, platform: report.platform });
	}
	return { reports, errors };
}

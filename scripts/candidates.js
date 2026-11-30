/**
 * Read a candidates.json: the record of one set of adapter, extensions and
 * realtime tarballs that were packed once and qualified together.
 *
 *   { "schemaVersion": 1,
 *     "packedWith": { "node": "...", "npm": "...", "platform": "..." },
 *     "packages": [ { "name", "version", "commit", "tarball", "integrity", "shasum" }, ... ] }
 *
 * `packages` lists the three packages in the order they are published.
 * `tarball` is a path relative to the directory that holds the file, `commit`
 * the full commit the tarball was packed from, `integrity` the npm sha512 SRI
 * string of the tarball bytes and `shasum` their sha1. `packedWith` explains a
 * byte difference after a repack under another npm or platform; nothing here
 * reads it. Keys this module does not know are ignored, and a schemaVersion it
 * does not know is refused.
 *
 * Dependency-free, so it loads in a checkout that has no node_modules.
 *
 * @module scripts/candidates
 */
import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { dirname, isAbsolute, relative, resolve } from 'node:path';

/** The packages of a set, in the order they are published. */
export const PUBLISH_ORDER = ['svelte-adapter-uws', 'svelte-adapter-uws-extensions', 'svelte-realtime'];

const VERSION = /^(?:0|[1-9]\d*)\.(?:0|[1-9]\d*)\.(?:0|[1-9]\d*)(?:-[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?$/;
const COMMIT = /^[0-9a-f]{40}$/;
const INTEGRITY = /^sha512-[A-Za-z0-9+/]{86}==$/;
const SHASUM = /^[0-9a-f]{40}$/;

/**
 * Validate a parsed candidates.json and return its three package entries,
 * each reduced to the fields this module knows.
 *
 * @param {unknown} value
 * @returns {{ name: string, version: string, commit: string, tarball: string, integrity: string, shasum: string }[]}
 */
export function parseCandidates(value) {
	if (!value || typeof value !== 'object' || Array.isArray(value)) throw new Error('candidates file is not a JSON object');
	if (value.schemaVersion !== 1) throw new Error('candidates file has schemaVersion ' + JSON.stringify(value.schemaVersion) + '; this reader knows 1');
	if (!Array.isArray(value.packages)) throw new Error('candidates file has no packages array');
	const names = value.packages.map(entry => entry?.name);
	if (JSON.stringify(names) !== JSON.stringify(PUBLISH_ORDER)) {
		throw new Error('candidates packages must be exactly ' + PUBLISH_ORDER.join(', ') + ' in that order, got ' + names.join(', '));
	}
	return value.packages.map(entry => {
		const { name, version, commit, tarball, integrity, shasum } = entry;
		if (typeof version !== 'string' || !VERSION.test(version)) throw new Error('candidate ' + name + ' has no exact version');
		if (typeof commit !== 'string' || !COMMIT.test(commit)) throw new Error('candidate ' + name + ' has no full 40-hex commit');
		if (typeof tarball !== 'string' || !tarball || isAbsolute(tarball) || /^[A-Za-z]:/.test(tarball) || tarball.split(/[\\/]/).includes('..')) {
			throw new Error('candidate ' + name + ' tarball must be a path inside the directory of the candidates file');
		}
		if (typeof integrity !== 'string' || !INTEGRITY.test(integrity) || Buffer.from(integrity.slice(7), 'base64').toString('base64') !== integrity.slice(7)) {
			throw new Error('candidate ' + name + ' has no sha512 integrity');
		}
		if (typeof shasum !== 'string' || !SHASUM.test(shasum)) throw new Error('candidate ' + name + ' has no sha1 shasum');
		return { name, version, commit, tarball, integrity, shasum };
	});
}

/**
 * Read and validate a candidates file. `tarballPath(entry)` resolves an
 * entry's tarball against the directory the file sits in.
 *
 * @param {string} path
 */
export function readCandidates(path) {
	const file = resolve(path);
	let value;
	try {
		value = JSON.parse(readFileSync(file, 'utf8'));
	} catch (error) {
		throw new Error('cannot read candidates file ' + file + ': ' + error.message);
	}
	const packages = parseCandidates(value);
	const directory = dirname(file);
	return {
		file,
		directory,
		packages,
		/** @param {string} name */
		find: name => packages.find(entry => entry.name === name),
		/** @param {{ tarball: string }} entry */
		tarballPath: entry => {
			const target = resolve(directory, entry.tarball);
			const inside = relative(directory, target);
			if (!inside || inside.startsWith('..') || isAbsolute(inside)) throw new Error('candidate tarball leaves the directory of the candidates file: ' + entry.tarball);
			return target;
		}
	};
}

/** The entries published before `name`, in publish order. */
export function earlierMembers(packages, name) {
	const index = packages.findIndex(entry => entry.name === name);
	if (index < 0) throw new Error(name + ' is not a package of the candidates file');
	return packages.slice(0, index);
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

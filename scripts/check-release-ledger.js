import { readFileSync } from 'node:fs';
import { pathToFileURL } from 'node:url';
import { valid } from 'semver';
import { channelForVersion, eventTime, validateCandidateLifecycles, validateRoutingEvents } from './release-policy.js';

const PACKAGE = 'svelte-adapter-uws-extensions';
const REGISTRY_DOCUMENT = 'https://registry.npmjs.org/' + PACKAGE;
export const SUPERSEDED_MARKER = '*Not published to npm; superseded before release.*';
const HEADERS = {
	'Candidate event log': ['Candidate', 'Event', 'Event UTC', 'Git head', 'Planned tag', 'Target channel', 'Evidence'],
	'Published releases': ['Package', 'Version', 'Target channel', 'Git head', 'Git tag', 'npm integrity', 'npm shasum', 'Published UTC', 'Notes'],
	'Routing, corrections and rollback events': ['Event ID', 'Event UTC', 'Event', 'Corrected event', 'Corrected UTC', 'Package', 'Channel', 'From version', 'To version', 'Corrects event', 'Evidence', 'Notes']
};

export function manifestTable(manifest, heading) {
	const lines = manifest.replaceAll('\r\n', '\n').split('\n');
	const start = lines.indexOf('## ' + heading);
	if (start < 0 || lines.lastIndexOf('## ' + heading) !== start) throw new Error('missing or duplicate manifest section: ' + heading);
	const end = lines.findIndex((line, index) => index > start && line.startsWith('## '));
	const table = lines.slice(start + 1, end < 0 ? lines.length : end).filter(line => line.startsWith('|'));
	const cells = line => line.split('|').slice(1, -1).map(cell => cell.trim());
	const headers = HEADERS[heading];
	if (table.length < 2 || JSON.stringify(cells(table[0])) !== JSON.stringify(headers) || cells(table[1]).length !== headers.length || !cells(table[1]).every(cell => /^:?-{3,}:?$/.test(cell))) throw new Error('invalid manifest table headers: ' + heading);
	return table.slice(2).map(line => {
		const values = cells(line);
		if (!line.endsWith('|') || values.length !== headers.length) throw new Error('invalid manifest row width: ' + heading);
		return Object.fromEntries(headers.map((header, index) => [header, values[index]]));
	});
}

export function changelogHeadings(changelog) {
	const lines = changelog.replaceAll('\r\n', '\n').split('\n');
	const headings = new Map();
	let unreleased = 0;
	for (let index = 0; index < lines.length; index++) {
		const line = lines[index];
		if (!line.startsWith('## [')) continue;
		if (line === '## [Unreleased]') { unreleased++; continue; }
		const match = /^## \[([^\]]+)\] - (\d{4}-\d{2}-\d{2})$/.exec(line);
		if (!match || valid(match[1]) !== match[1] || match[1].includes('+') || !Number.isFinite(Date.parse(match[2])) || new Date(match[2]).toISOString().slice(0, 10) !== match[2]) throw new Error('invalid release heading: ' + line);
		if (headings.has(match[1])) throw new Error('duplicate release heading: ' + match[1]);
		let body = index + 1;
		while (lines[body]?.trim() === '') body++;
		const marker = lines[body]?.trim() === SUPERSEDED_MARKER ? SUPERSEDED_MARKER : null;
		headings.set(match[1], { marker });
	}
	if (unreleased !== 1) throw new Error('CHANGELOG must have exactly one Unreleased heading');
	return headings;
}

/**
 * Reconcile the ledger, the changelog and the identity baseline offline.
 *
 * Every published row needs its dated changelog heading, and every heading
 * needs a published row or the superseded marker. The one exception is the
 * heading of `currentVersion`, the version package.json states: it is being
 * prepared, or it is published and its row has not been appended yet. As soon
 * as the package version moves on, that heading has to be settled, so a
 * publication cannot stay unrecorded past the next version.
 *
 * A `legacy-none` row is a publication without a version tag: a historical
 * one, or one made with npm publish from the main checkout. Its cells must
 * equal the identity baseline, which is a copy of what the registry showed at
 * `observedUTC`; an identity published after that time cannot be in it.
 */
export function validateReleaseLedger(manifest, changelog, baseline, currentVersion, { publishing = false } = {}) {
	if (typeof currentVersion !== 'string' || valid(currentVersion) !== currentVersion) throw new Error('invalid current package version: ' + currentVersion);
	const releases = manifestTable(manifest, 'Published releases');
	const headings = changelogHeadings(changelog);
	if (publishing && (!headings.has(currentVersion) || headings.get(currentVersion).marker)) {
		throw new Error('publishing requires a dated, active changelog heading for ' + currentVersion);
	}
	if (baseline.source !== REGISTRY_DOCUMENT) throw new Error('invalid registry source for the historical identity baseline');
	if (baseline.schemaVersion !== 1 || baseline.package !== PACKAGE || !Array.isArray(baseline.releases)) throw new Error('invalid historical identity baseline');
	const observed = eventTime(baseline.observedUTC, 'baseline observation');
	const historical = new Map(baseline.releases.map(row => [row.Version, row]));
	if (historical.size !== baseline.releases.length) throw new Error('duplicate historical baseline identity');
	for (const row of baseline.releases) {
		if (eventTime(row['Published UTC'], 'baseline identity ' + row.Version) > observed) throw new Error('baseline identity was published after the registry was observed: ' + row.Version);
	}
	const versions = new Set();
	for (const row of releases) {
		const version = row.Version;
		if (row.Package !== PACKAGE || valid(version) !== version || version.includes('+')) throw new Error('invalid published package/version: ' + version);
		if (versions.has(version)) throw new Error('duplicate published identity: ' + version);
		versions.add(version);
		if (row['Target channel'] !== channelForVersion(version)) throw new Error('invalid target channel: ' + version);
		if (!/^[0-9a-f]{40}$/.test(row['Git head']) || !/^[0-9a-f]{40}$/.test(row['npm shasum'])) throw new Error('invalid source or artifact digest: ' + version);
		const integrity = row['npm integrity'];
		if (!/^sha512-[A-Za-z0-9+/]{86}==$/.test(integrity) || Buffer.from(integrity.slice(7), 'base64').toString('base64') !== integrity.slice(7)) throw new Error('invalid npm integrity: ' + version);
		eventTime(row['Published UTC'], 'published ' + version);
		if (!row.Notes) throw new Error('missing identity evidence notes: ' + version);
		if (row['Git tag'] === 'legacy-none') {
			const original = historical.get(version);
			if (!original || HEADERS['Published releases'].some(field => original[field] !== row[field])) throw new Error('historical identity changed or fabricated: ' + version);
		} else if (row['Git tag'] !== PACKAGE + '@' + version || historical.has(version)) throw new Error('invalid immutable tag: ' + version);
		if (!headings.has(version)) throw new Error('published version has no changelog heading: ' + version);
		if (headings.get(version).marker) throw new Error('published version is marked unpublished: ' + version);
	}
	for (const version of historical.keys()) if (!versions.has(version)) throw new Error('historical published identity removed: ' + version);
	let open = 0;
	for (const [version, heading] of headings) {
		if (versions.has(version) || heading.marker) continue;
		if (version !== currentVersion) throw new Error('release heading has neither a published row nor the superseded marker: ' + version);
		open++;
	}
	const events = manifestTable(manifest, 'Candidate event log');
	const lifecycle = validateCandidateLifecycles(events, releases);
	validateRoutingEvents(manifestTable(manifest, 'Routing, corrections and rollback events'), releases, lifecycle);
	return { releases: releases.length, headings: headings.size, unpublished: headings.size - releases.length, open };
}

/**
 * Read every version the registry holds for this package, with the identity
 * the ledger records for it.
 *
 * @param {string} source the registry document of the package
 * @param {{ fetch?: typeof fetch }} [options]
 * @returns {Promise<Map<string, { integrity: string | null, shasum: string | null, gitHead: string | null, published: string | null }>>}
 */
export async function readRegistryReleases(source, { fetch = globalThis.fetch } = {}) {
	const response = await fetch(source, { headers: { accept: 'application/json' }, redirect: 'error', signal: AbortSignal.timeout(60_000) });
	if (!response.ok) throw new Error('the registry answered ' + response.status + ' for ' + source);
	const body = await response.json();
	if (body?.name !== PACKAGE || !body.versions || typeof body.versions !== 'object') throw new Error('the registry answered with another document for ' + source);
	return new Map(Object.entries(body.versions).map(([version, manifest]) => [version, {
		integrity: manifest?.dist?.integrity ?? null,
		shasum: manifest?.dist?.shasum ?? null,
		gitHead: manifest?.gitHead ?? null,
		published: body.time?.[version] ?? null
	}]));
}

/**
 * The ways the Published releases rows and the registry disagree; empty when
 * the registry holds exactly the recorded identities. Version 0.5.11 was
 * published from a tarball file. Its rebuilt bytes identify its source.
 *
 * @param {Record<string, string>[]} releases rows of the Published releases table
 * @param {Awaited<ReturnType<typeof readRegistryReleases>>} registry
 * @returns {string[]}
 */
export function registryDifferences(releases, registry) {
	const differences = [];
	const recorded = new Map(releases.map(row => [row.Version, row]));
	for (const [version, identity] of registry) {
		const row = recorded.get(version);
		if (!row) {
			differences.push('the registry holds ' + version + ', which has no Published releases row');
			continue;
		}
		for (const [field, actual] of [['npm integrity', identity.integrity], ['npm shasum', identity.shasum], ['Published UTC', identity.published]]) {
			if (row[field] !== actual) differences.push(version + ' is recorded with ' + field + ' ' + row[field] + ', the registry has ' + actual);
		}
		const rebuiltTarball = version === '0.5.11' && identity.gitHead === null &&
			row['Git head'] === 'e5a28e8f2074014dd82043c1721853635acc59e6' &&
			identity.integrity === 'sha512-DvEJjTpSTgdaw9k3WO+eb1HjsHII5Eubkw+BSWX4YGUdUNoVTOPsuULxgKV0tHJmsmm+qU8YFkpzXTxG00AQ/w==';
		if (!rebuiltTarball && row['Git head'] !== identity.gitHead) differences.push(version + ' is recorded with Git head ' + row['Git head'] + ', the registry has ' + identity.gitHead);
	}
	for (const version of recorded.keys()) if (!registry.has(version)) differences.push('Published releases records ' + version + ', which the registry does not hold');
	return differences;
}

async function main() {
	const read = path => readFileSync(new URL('../' + path, import.meta.url), 'utf8');
	const manifest = read('docs/release-manifest.md'), baseline = JSON.parse(read('docs/release-identities.v1.json'));
	const version = JSON.parse(read('package.json')).version;
	const publishing = process.argv.includes('--registry');
	const result = validateReleaseLedger(manifest, read('CHANGELOG.md'), baseline, version, { publishing });
	console.log(`check-release-ledger: ${result.releases} immutable registry identities, ${result.headings} individual headings, ${result.unpublished - result.open} superseded before release` + (result.open ? `; ${version} has no published row yet` : ''));
	if (!publishing) return;
	const differences = registryDifferences(manifestTable(manifest, 'Published releases'), await readRegistryReleases(REGISTRY_DOCUMENT));
	if (differences.length) throw new Error('the ledger and the registry disagree:\n- ' + differences.join('\n- '));
	console.log('check-release-ledger: the registry holds exactly the recorded identities');
}
if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
	main().catch(error => { console.error('check-release-ledger: ' + error.message); process.exitCode = 1; });
}

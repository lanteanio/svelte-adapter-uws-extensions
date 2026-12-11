import { describe, it, expect } from 'vitest';
import { validateCandidateLifecycles } from '../scripts/release-policy.js';
import { readFileSync } from 'node:fs';
import { SUPERSEDED_MARKER, manifestTable, readRegistryReleases, registryDifferences, validateReleaseLedger } from '../scripts/check-release-ledger.js';
const read = path => readFileSync(new URL('../' + path, import.meta.url), 'utf8');
const manifest = read('docs/release-manifest.md');
const changelog = read('CHANGELOG.md');
const baseline = JSON.parse(read('docs/release-identities.v1.json'));
const pkg = JSON.parse(read('package.json'));
const validate = (m = manifest, c = changelog, b = baseline, version = pkg.version) => validateReleaseLedger(m, c, b, version);
const rows = manifestTable(manifest, 'Published releases');
const lineOf = identity => manifest.split('\n').find(line => line.startsWith('| ' + identity.Package + ' | ' + identity.Version + ' |'));
const historical = baseline.releases[0];
const identityLine = lineOf(historical);
// The identity recorded last, with its row and baseline entry taken out
// again: the state between a publication and its record.
const latest = baseline.releases.at(-1);
const unrecorded = { manifest: manifest.replace(lineOf(latest) + '\n', ''), baseline: { ...baseline, releases: baseline.releases.slice(0, -1) } };
// The changelog without the heading of a version being prepared (package.json
// states it, no row records it yet). Cases that name another current version
// start from this, so they hold between a version commit and its record.
const settled = rows.some(row => row.Version === pkg.version) ? changelog
	: changelog.split('\n').filter(line => !line.startsWith('## [' + pkg.version + '] - ')).join('\n');

describe('offline release ledger', () => {
	it('reconciles every recorded identity with its changelog heading', () => {
		const result = validate();
		expect(result.releases).toBeGreaterThanOrEqual(102);
		expect(result.releases).toBe(rows.length);
		expect(result.headings).toBe(result.releases + result.unpublished);
		const recorded = rows.some(row => row.Version === pkg.version);
		const headed = changelog.split('\n').some(line => line.startsWith('## [' + pkg.version + '] - '));
		expect(result.open).toBe(headed && !recorded ? 1 : 0);
	});
	it('records the releases that were published with npm publish, without a version tag', () => {
		const byVersion = new Map(rows.map(row => [row.Version, row]));
		for (const [version, channel] of [['0.6.0-next.64', 'next'], ['0.5.11', 'latest'], ['0.6.0-next.65', 'next']]) {
			const row = byVersion.get(version);
			expect(row, version).toBeDefined();
			expect(row['Git tag'], version).toBe('legacy-none');
			expect(row['Target channel'], version).toBe(channel);
			expect(/no version tag was created/i.test(row.Notes), version).toBe(true);
			expect(changelog.split('\n').filter(line => line.startsWith('## [' + version + '] - ')), version).toHaveLength(1);
		}
		// A tarball publication has no registry gitHead, and its row says
		// where its commit comes from instead.
		expect(byVersion.get('0.5.11').Notes).toContain('the registry records no gitHead');
		expect(changelog.includes('development candidate')).toBe(false);
	});
	it('rejects deletion of a published identity even if its changelog still exists', () => {
		expect(() => validate(manifest.replace(identityLine + '\n', ''))).toThrow('historical published identity removed');
	});
	it('rejects source, artifact and publication-time rewriting', () => {
		for (const field of ['Git head', 'npm shasum', 'npm integrity', 'Published UTC']) {
			const replacement = field === 'Published UTC' ? '2020-01-01T00:00:00.000Z' : field === 'npm integrity' ? 'sha512-' + Buffer.alloc(64).toString('base64') : 'a'.repeat(40);
			expect(() => validate(manifest.replace(identityLine, identityLine.replace(historical[field], replacement)))).toThrow('historical identity changed');
		}
	});
	it('rejects fabricated entries without a version tag', () => {
		const invented = identityLine.replace('| ' + historical.Version + ' |', '| 8.8.8 |');
		expect(() => validate(manifest.replace(identityLine, identityLine + '\n' + invented))).toThrow('historical identity changed or fabricated');
	});
	it('rejects duplicate published rows', () => {
		expect(() => validate(manifest.replace(identityLine, identityLine + '\n' + identityLine))).toThrow('duplicate published identity');
	});
	it('rejects missing and duplicate individual release headings', () => {
		const heading = changelog.split('\n').find(line => line.startsWith('## [' + historical.Version + ']'));
		expect(() => validate(manifest, changelog.replace(heading, '### Historical entry'))).toThrow('published version has no changelog heading');
		expect(() => validate(manifest, changelog + '\n' + heading + '\n')).toThrow('duplicate release heading');
	});
	it('rejects historical archive coverage instead of a distinct heading', () => {
		expect(() => validate(manifest, changelog.replace('## [0.1.9] -', '## [0.1.9] and earlier -'))).toThrow('invalid release heading');
	});
	it('requires a heading to have a published row, the superseded marker, or the current package version', () => {
		const heading = '\n## [8.8.8] - 2026-10-10\n\n';
		const added = settled + heading + 'Entry of the ledger test.\n';
		expect(() => validate(manifest, added)).toThrow('release heading has neither a published row nor the superseded marker: 8.8.8');
		expect(() => validate(manifest, settled + heading + SUPERSEDED_MARKER + '\n')).not.toThrow();
		// Any other line under the heading is body text, not a status.
		expect(() => validate(manifest, settled + heading + '*Not published to npm; development candidate.*\n')).toThrow('neither a published row nor the superseded marker: 8.8.8');
		// The version package.json states is the one being prepared.
		expect(validate(manifest, added, baseline, '8.8.8').open).toBe(1);
		expect(() => validateReleaseLedger(manifest, added, baseline, 'not a version')).toThrow('invalid current package version');
		expect(() => validateReleaseLedger(manifest, added, baseline, undefined)).toThrow('invalid current package version');
	});
	it('lets a publication stay unrecorded only until the package version moves on', () => {
		// Published, row not appended yet: the package still states that version.
		expect(validate(unrecorded.manifest, settled, unrecorded.baseline, latest.Version).open).toBe(1);
		// The next version commit cannot pass while that row is missing.
		const next = settled.replace('## [Unreleased]\n', '## [Unreleased]\n\n## [9.9.9-next.1] - 2026-12-01\n\nNext changes.\n');
		expect(next === settled).toBe(false);
		expect(() => validate(unrecorded.manifest, next, unrecorded.baseline, '9.9.9-next.1')).toThrow('release heading has neither a published row nor the superseded marker: ' + latest.Version);
		expect(() => validate(unrecorded.manifest, settled, unrecorded.baseline, '9.9.9-next.1')).toThrow(latest.Version);
		// With the row appended it does.
		expect(validate(manifest, next, baseline, '9.9.9-next.1').open).toBe(1);
	});
	it('rejects published headings marked as unpublished', () => {
		const heading = changelog.split('\n').find(line => line.startsWith('## [' + historical.Version + ']'));
		expect(() => validate(manifest, changelog.replace(heading, heading + '\n\n' + SUPERSEDED_MARKER))).toThrow('published version is marked unpublished');
	});
	it('rejects malformed integrity, timestamps and table structure', () => {
		expect(() => validate(manifest.replace(historical['npm integrity'], 'sha512-YQ=='))).toThrow('invalid npm integrity');
		expect(() => validate(manifest.replace(historical['Published UTC'], '2026-02-30T00:00:00.000Z'))).toThrow('invalid published');
		expect(() => validate(manifest.replace('| npm shasum |', '| shasum |'))).toThrow('table headers');
		expect(() => validate(manifest.replace(identityLine, identityLine.replace(' | Historical npm', ' | extra | Historical npm')))).toThrow('row width');
	});
	it('rejects build metadata in unpublished headings and candidate identities', () => {
		const candidate = 'svelte-adapter-uws-extensions@8.8.8-next.1+build';
		const event = { Candidate: candidate, Event: 'proposed', 'Event UTC': '2026-10-10T00:00:00.000Z', 'Git head': 'a'.repeat(40), 'Planned tag': candidate, 'Target channel': 'next', Evidence: 'record' };
		expect(() => validateCandidateLifecycles([event], [])).toThrow('invalid candidate identity');
		expect(() => validate(manifest, changelog + '\n## [8.8.8-next.1+build] - 2026-10-10\n\n' + SUPERSEDED_MARKER + '\n')).toThrow('invalid release heading');
	});
	it('requires one Unreleased heading', () => {
		expect(() => validate(manifest, changelog.replace('## [Unreleased]', ''))).toThrow('exactly one Unreleased');
	});
	it('holds the identity baseline to the time the registry was observed', () => {
		const newest = baseline.releases.reduce((a, b) => (a['Published UTC'] > b['Published UTC'] ? a : b));
		expect(baseline.observedUTC >= newest['Published UTC']).toBe(true);
		// An identity cannot be in a baseline that was observed before it
		// existed: adding a row means observing the registry again.
		expect(() => validate(manifest, changelog, { ...baseline, observedUTC: '2026-07-30T18:05:38.656Z' })).toThrow('baseline identity was published after the registry was observed: ');
		expect(() => validate(manifest, changelog, { ...baseline, observedUTC: 'yesterday' })).toThrow('invalid baseline observation UTC');
		expect(() => validate(manifest, changelog, { ...baseline, observedUTC: undefined })).toThrow('invalid baseline observation UTC');
	});
});

describe('release ledger against the registry', () => {
	const registryOf = entries => new Map(entries.map(row => [row.Version, { integrity: row['npm integrity'], shasum: row['npm shasum'], gitHead: row['Git head'], published: row['Published UTC'] }]));
	const sample = rows.at(-1);

	it('finds no difference when the registry holds exactly the recorded identities', () => {
		expect(registryDifferences(rows, registryOf(rows))).toEqual([]);
	});
	it('names a version the registry holds and the ledger does not record', () => {
		const registry = registryOf(rows);
		registry.set('9.9.9-next.1', { integrity: 'sha512-a', shasum: 'b', gitHead: null, published: '2026-12-01T00:00:00.000Z' });
		expect(registryDifferences(rows, registry)).toEqual(['the registry holds 9.9.9-next.1, which has no Published releases row']);
		// The state between a publication and its record.
		expect(registryDifferences(manifestTable(unrecorded.manifest, 'Published releases'), registryOf(rows))).toEqual(['the registry holds ' + latest.Version + ', which has no Published releases row']);
	});
	it('names a recorded identity the registry holds with other bytes, another time or another commit', () => {
		const changed = (edit) => { const registry = registryOf(rows); const identity = { ...registry.get(sample.Version) }; edit(identity); registry.set(sample.Version, identity); return registryDifferences(rows, registry); };
		expect(changed(identity => { identity.integrity = 'sha512-other'; })).toEqual([sample.Version + ' is recorded with npm integrity ' + sample['npm integrity'] + ', the registry has sha512-other']);
		expect(changed(identity => { identity.shasum = 'f'.repeat(40); })).toEqual([sample.Version + ' is recorded with npm shasum ' + sample['npm shasum'] + ', the registry has ' + 'f'.repeat(40)]);
		expect(changed(identity => { identity.published = '2020-01-01T00:00:00.000Z'; })).toEqual([sample.Version + ' is recorded with Published UTC ' + sample['Published UTC'] + ', the registry has 2020-01-01T00:00:00.000Z']);
		expect(changed(identity => { identity.gitHead = 'e'.repeat(40); })).toEqual([sample.Version + ' is recorded with Git head ' + sample['Git head'] + ', the registry has ' + 'e'.repeat(40)]);
		expect(changed(identity => { identity.gitHead = null; })).toEqual([sample.Version + ' is recorded with Git head ' + sample['Git head'] + ', the registry has null']);
	});
	it('accepts a missing gitHead only for the historical rebuilt tarball', () => {
		const registry = registryOf(rows);
		const stable = registry.get('0.5.11');
		stable.gitHead = null;
		expect(registryDifferences(rows, registry)).toEqual([]);
		stable.integrity = registry.get(sample.Version).integrity;
		expect(registryDifferences(rows, registry).some(issue => issue.includes('Git head'))).toBe(true);
	});
	it('requires the publication candidate to have active release notes and the canonical registry source', () => {
		const version = '9.9.9';
		const check = text => validateReleaseLedger(manifest, text, baseline, version, { publishing: true });
		expect(() => check(settled)).toThrow('active changelog heading');
		const withHeading = settled + '\n## [9.9.9] - 2026-11-30\n\n';
		expect(() => check(withHeading + SUPERSEDED_MARKER)).toThrow('active changelog heading');
		expect(() => check(withHeading + 'Changes.')).not.toThrow();
		expect(() => validate(manifest, changelog, { ...baseline, source: 'https://registry.example' })).toThrow('registry source');
	});
	it('names a recorded identity the registry does not hold', () => {
		const registry = registryOf(rows);
		registry.delete(sample.Version);
		expect(registryDifferences(rows, registry)).toEqual(['Published releases records ' + sample.Version + ', which the registry does not hold']);
	});
	it('reads every version of the registry document with the identity the ledger records', async () => {
		const body = {
			name: 'svelte-adapter-uws-extensions',
			versions: { '1.0.0': { dist: { integrity: 'sha512-a', shasum: 'b' }, gitHead: 'c' }, '1.0.1': { dist: {} } },
			time: { created: '2026-01-01T00:00:00.000Z', '1.0.0': '2026-01-02T00:00:00.000Z' }
		};
		const calls = [];
		const answer = (status, value) => async (url, init) => { calls.push({ url, accept: init.headers.accept, signal: init.signal }); return { ok: status === 200, status, json: async () => value }; };
		const releases = await readRegistryReleases('https://registry.example/package', { fetch: answer(200, body) });
		expect(calls).toHaveLength(1);
		expect(calls[0].url).toBe('https://registry.example/package');
		expect(calls[0].signal).toBeInstanceOf(AbortSignal);
		expect([...releases.keys()]).toEqual(['1.0.0', '1.0.1']);
		expect(releases.get('1.0.0')).toEqual({ integrity: 'sha512-a', shasum: 'b', gitHead: 'c', published: '2026-01-02T00:00:00.000Z' });
		expect(releases.get('1.0.1')).toEqual({ integrity: null, shasum: null, gitHead: null, published: null });
		await expect(readRegistryReleases('https://registry.example/package', { fetch: answer(503, {}) })).rejects.toThrow('the registry answered 503 for https://registry.example/package');
		await expect(readRegistryReleases('https://registry.example/package', { fetch: answer(200, { name: 'other', versions: {} }) })).rejects.toThrow('another document');
		await expect(readRegistryReleases('https://registry.example/package', { fetch: answer(200, { name: 'svelte-adapter-uws-extensions' }) })).rejects.toThrow('another document');
		expect(baseline.source).toBe('https://registry.npmjs.org/svelte-adapter-uws-extensions');
	});
	it('runs offline in npm run check, and against the registry only on demand', () => {
		expect(pkg.scripts.check.split(' && ')).toContain('node scripts/check-release-ledger.js');
		expect(pkg.scripts.prepublishOnly.split(' && ')).not.toContain('node scripts/check-release-ledger.js --registry');
	});
});

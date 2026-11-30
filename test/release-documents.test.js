import { readFileSync } from 'node:fs';
import { describe, expect, it } from 'vitest';

const read = (path) => readFileSync(new URL('../' + path, import.meta.url), 'utf8');
const releasing = read('docs/releasing.md');
const oracle = read('docs/real-cluster-oracle.md');
const readme = read('README.md');
const block = (name) => {
	const start = '<!-- compatibility-' + name + ':start -->', end = '<!-- compatibility-' + name + ':end -->';
	return readme.slice(readme.indexOf(start) + start.length, readme.indexOf(end));
};

// The packages of a set are published in the order adapter, extensions,
// realtime. A document that ships with this package is written before
// realtime is published, so it cannot name the version that will exist.
describe('release documents', () => {
	it('describe the procedure without an exact version of any of the three packages', () => {
		expect(/\b0\.\d+\.\d+/.test(releasing)).toBe(false);
		expect(/--(?:adapter|extensions|realtime)\s+\d/.test(oracle)).toBe(false);
	});

	it('name no commit', () => {
		expect(/\b[0-9a-f]{40}\b/.test(releasing)).toBe(false);
		expect(/\b[0-9a-f]{40}\b/.test(oracle)).toBe(false);
	});

	it('state the realtime series, never a realtime version, in the generated README blocks', () => {
		for (const name of ['table', 'install', 'floor']) {
			const text = block(name);
			expect(text.length, name).toBeGreaterThan(0);
			expect(/\b[0-9a-f]{40}\b/.test(text), name).toBe(false);
			expect(/realtime@|svelte-realtime[^\n|]*\d+\.\d+\.\d+-next\.\d+/.test(text), name).toBe(false);
		}
		// The table has one column per package; the realtime cell of every row
		// is a series (`0.5.x`, `0.6.0-next`), which has no release number
		// after the prerelease name.
		const rows = block('table').split('\n').filter((line) => /^\| `\d/.test(line));
		expect(rows.length).toBeGreaterThan(0);
		for (const row of rows) {
			const realtime = row.split('|')[2].trim();
			expect(/^`\d+\.\d+\.(?:x|\d+-[a-z]+)`$/.test(realtime), row).toBe(true);
		}
	});

	it('point the reader at the steps of the procedure', () => {
		for (const heading of ['## Release scope and acceptance', '## Publication', '## Hosted publication', '## Manifest maintenance']) {
			expect(releasing.split('\n').includes(heading), heading).toBe(true);
		}
		for (const phrase of ['RELEASE_CANDIDATES', 'candidates.json', 'verify-candidate', 'npm pack --ignore-scripts', 'gate:cross-repo -- --candidates']) {
			expect(releasing.includes(phrase), phrase).toBe(true);
		}
	});
});

import { spawnSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import semver from 'semver';
import { support, pkg } from './check-ci-support.js';

export function clientSpecs(profile, table, manifest, published = {}) {
	if (!['floor', 'latest'].includes(profile)) throw new Error('Expected floor or latest client profile');
	return Object.entries(table.clients).map(([name, policy]) => {
		const range = manifest[policy.section][name];
		let version = semver.minVersion(range)?.version;
		if (profile === 'latest') {
			version = policy.latest === 'latest' ? 'latest' : semver.maxSatisfying(published[name] ?? [], range, { includePrerelease: true });
		}
		if (!version) throw new Error('Cannot resolve client version for ' + name);
		return name + '@' + version;
	});
}

function npm(args) {
	const result = spawnSync(process.platform === 'win32' ? 'npm.cmd' : 'npm', args, { encoding: 'utf8', windowsHide: true });
	if (result.error || result.status !== 0) throw result.error ?? new Error(result.stderr || result.stdout || 'npm failed');
	return result.stdout;
}
function main() {
	const profile = process.argv[2];
	const published = {};
	if (profile === 'latest') for (const [name, policy] of Object.entries(support.clients)) {
		if (policy.latest === 'range') published[name] = JSON.parse(npm(['view', name, 'versions', '--json']));
	}
	const specs = clientSpecs(profile, support, pkg, published);
	console.log('Client profile ' + profile + ': ' + specs.join(' '));
	if (process.argv.includes('--install')) {
		// The profile varies the drivers and adapter. Keep the adapter's Kit peer
		// on the locked version so installing a profile cannot change its TS peer.
		const lockUrl = new URL('../package-lock.json', import.meta.url);
		const originalLock = readFileSync(lockUrl, 'utf8');
		const kitVersion = JSON.parse(originalLock).packages['node_modules/@sveltejs/kit'].version;
		console.log(npm(['install', '--no-save', '--no-audit', '--no-fund', ...specs, '@sveltejs/kit@' + kitVersion]));
		if (readFileSync(lockUrl, 'utf8') !== originalLock) throw new Error('The CI client profile changed package-lock.json');
	}
}
if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
	try { main(); } catch (error) { console.error(error.message); process.exitCode = 1; }
}

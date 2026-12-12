import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { describe, expect, it } from 'vitest';
import { adapterFloor, installedCompatibility } from '../scripts/check-compatibility.js';
import { bundlesNative, nativeIdentity } from '../scripts/native-identity.js';

const root = resolve(import.meta.dirname, '..');
const read = (path) => readFileSync(resolve(root, path), 'utf8');
const readme = read('README.md');
const pkg = JSON.parse(read('package.json'));
// The installed adapter declares the release series; each package states its
// own version.
const adapter = JSON.parse(read('node_modules/svelte-adapter-uws/package.json'));
const current = installedCompatibility().rows.find(row => row.current === 'true');

describe('newcomer prerequisite route', () => {
	it('installs this version beside the minimum adapter and that adapter\'s own uWebSockets.js build', () => {
		expect(readme).toContain(`npm install svelte-adapter-uws@${adapterFloor(pkg)} svelte-adapter-uws-extensions@${pkg.version} ioredis`);
		// An adapter that bundles its native addon needs no install line for it;
		// yarn users are sent to the adapter's package manager table instead.
		if (bundlesNative(adapter)) {
			expect(readme).not.toContain(`npm install ${nativeIdentity(adapter)}`);
			expect(readme).toContain('svelte-adapter-uws/blob/dev/docs/native-security.md#package-managers');
		} else {
			expect(readme).toContain(`npm install ${nativeIdentity(adapter)}`);
		}
	});

	it('lists the current release series of all three packages in the version table', () => {
		const row = readme.split('\n').find((line) => line.includes('| Series of this version;'));
		expect(row).toBeDefined();
		expect(row.startsWith('| `' + current.adapter + '` | `' + current.realtime + '` | `' + current.extensions + '` |')).toBe(true);
	});

	it('requires the public adapter preflight before backend setup', () => {
		const preflight = readme.indexOf('npm exec -- svelte-adapter-uws-preflight');
		const postgres = readme.indexOf('Postgres support is optional:');
		expect(preflight).toBeGreaterThan(0);
		expect(postgres).toBeGreaterThan(preflight);
		expect(readme).toContain('Continue only after `preflight OK`');
	});
});

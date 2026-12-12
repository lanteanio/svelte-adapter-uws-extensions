import { readFileSync } from 'node:fs';
import { describe, expect, it } from 'vitest';
import { installedCompatibility, validateCompatibility } from '../scripts/check-compatibility.js';
import { nativeIdentity } from '../scripts/native-identity.js';

const pkg = JSON.parse(readFileSync(new URL('../package.json', import.meta.url), 'utf8'));
const { adapter, current } = installedCompatibility();

describe('installed adapter compatibility', () => {
	it('accepts the installed adapter and rejects an incompatible peer', () => {
		validateCompatibility(pkg, adapter, current);
		expect(() => validateCompatibility(pkg, { ...adapter, version: '0.0.0' }, current)).toThrow(/peer range/);
	});

	it('accepts any installed version in range without rewriting docs', () => {
		const peerDependencies = { [adapter.name]: '^1.0.0-next.1' };
		validateCompatibility({ ...pkg, peerDependencies }, { ...adapter, version: '1.0.0-next.2' });
	});

	it('detects an incompatible runtime, native addon or protocol', () => {
		expect(() => validateCompatibility(pkg, { ...adapter, engines: { node: '<1' } })).toThrow(/requires Node/);
		expect(() => validateCompatibility(pkg, { ...adapter, optionalDependencies: {}, dependencies: {} })).toThrow(/native addon/);
		expect(() => validateCompatibility(pkg, adapter, { uwebsockets: nativeIdentity(adapter) + '.invalid' })).toThrow(/Native addon/);
		expect(() => validateCompatibility(pkg, adapter, { wire_protocol: 'unsupported' })).toThrow(/wire protocol/);
	});
});

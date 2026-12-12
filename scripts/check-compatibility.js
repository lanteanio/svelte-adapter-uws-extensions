import { existsSync, readFileSync } from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { satisfies } from 'semver';
import { nativeArchiveVersion, nativeIdentity } from './native-identity.js';

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const ADAPTER = 'svelte-adapter-uws';
export const WIRE_PROTOCOL = '1';

function readCompatibility(directory) {
	for (const name of ['compatibility.v2.csv', 'compatibility.v1.csv']) {
		const file = join(directory, 'docs', name);
		if (!existsSync(file)) continue;
		const [header, ...lines] = readFileSync(file, 'utf8').trim().split(/\r?\n/);
		const columns = header.split(',');
		const rows = lines.map(line => {
			const values = line.split(',');
			return Object.fromEntries(columns.map((key, index) => [key, values[index]]));
		});
		return rows.find(row => row.current === 'true');
	}
}

export function validateCompatibility(pkg, adapter, current) {
	const range = pkg.peerDependencies?.[ADAPTER];
	if (!range || !satisfies(adapter.version, range)) throw new Error('Installed adapter ' + adapter.version + ' does not satisfy the svelte-adapter-uws peer range ' + range);
	for (const manifest of [pkg, adapter]) {
		if (manifest.engines?.node && !satisfies(process.versions.node, manifest.engines.node)) throw new Error(manifest.name + ' requires Node ' + manifest.engines.node);
	}
	const native = nativeIdentity(adapter);
	if (nativeArchiveVersion(native) === null) throw new Error('Invalid native addon install source');
	if (current?.uwebsockets && current.uwebsockets !== native) throw new Error('Native addon pin disagrees with the installed adapter');
	if (current?.wire_protocol && current.wire_protocol !== WIRE_PROTOCOL) throw new Error('Installed adapter declares wire protocol revision ' + current.wire_protocol + ', expected ' + WIRE_PROTOCOL);
}

/** The installed adapter's package.json and its declared wire and native compatibility (when supplied). */
export function installedCompatibility() {
	let directory = dirname(fileURLToPath(import.meta.resolve('svelte-adapter-uws/testing')));
	for (let depth = 0; depth < 12; depth++) {
		const path = join(directory, 'package.json');
		if (existsSync(path)) {
			const adapter = JSON.parse(readFileSync(path, 'utf8'));
			if (adapter.name === ADAPTER) return { adapter, current: readCompatibility(directory) };
		}
		const parent = dirname(directory);
		if (parent === directory) break;
		directory = parent;
	}
	throw new Error('Cannot locate the installed adapter compatibility manifest');
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
	const pkg = JSON.parse(readFileSync(join(root, 'package.json'), 'utf8'));
	const { adapter, current } = installedCompatibility();
	validateCompatibility(pkg, adapter, current);
	console.log('check-compatibility: installed adapter ' + adapter.version + ' satisfies ' + pkg.peerDependencies[ADAPTER]);
}

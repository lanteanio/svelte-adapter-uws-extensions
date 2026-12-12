import { existsSync, readFileSync, writeFileSync } from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { minVersion, satisfies, validRange } from 'semver';
import { bundlesNative, nativeArchiveVersion, nativeIdentity } from './native-identity.js';

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const ADAPTER = 'svelte-adapter-uws';
const SERIES = ['adapter', 'realtime', 'extensions'];

/**
 * The adapter's compatibility files this script can read, newest first. The
 * first one the installed adapter ships is the one read.
 */
export const COMPATIBILITY_FILES = [
	{ path: 'docs/compatibility.v2.csv', schema: '2' },
	{ path: 'docs/compatibility.v1.csv', schema: '1' }
];

/**
 * The only columns read from either file. `schema_version`, `owner` and
 * `current` identify the file and select the row; the others are the facts
 * this package holds itself to. A parsed row carries nothing else, so no
 * other column of the adapter's file can reach a check or a rendered block.
 */
export const COMPATIBILITY_COLUMNS = ['schema_version', 'owner', 'current', ...SERIES, 'node', 'uwebsockets', 'wire_protocol'];

/** The revision of the adapter's wire protocol this package's codecs implement. */
export const WIRE_PROTOCOL = '1';

export function parseCompatibility(source, name = 'the compatibility file') {
	const lines = source.trim().split(/\r?\n/);
	const headers = lines.shift().split(',');
	if (new Set(headers).size !== headers.length) throw new Error('Duplicate column in the headers of ' + name);
	const missing = COMPATIBILITY_COLUMNS.filter(column => !headers.includes(column));
	if (missing.length) throw new Error(name + ' has no ' + missing.join(', ') + ' column; this check reads ' + COMPATIBILITY_COLUMNS.join(', '));
	return lines.map((line, index) => {
		const values = line.split(',');
		if (values.length !== headers.length) throw new Error('Invalid compatibility row ' + (index + 2) + ' in ' + name);
		return Object.fromEntries(COMPATIBILITY_COLUMNS.map(column => [column, values[headers.indexOf(column)]]));
	});
}

/** Whether an exact version belongs to a series such as `0.5.x` or `0.6.0-next`. */
export function inSeries(version, series) {
	if (typeof version !== 'string' || typeof series !== 'string' || !series) return false;
	if (series.endsWith('.x')) return version.startsWith(series.slice(0, -1));
	return version === series || version.startsWith(series + '.');
}

export function adapterFloor(pkg) {
	const range = pkg.peerDependencies?.[ADAPTER];
	const floor = typeof range === 'string' && validRange(range) && minVersion(range);
	if (!floor) throw new Error('Invalid svelte-adapter-uws peer range: ' + range);
	return floor.version;
}

export function validateCompatibility(rows, pkg, adapter, { release = false, schema = '1' } = {}) {
	if (!rows.length || rows.some(row => row.schema_version !== schema || row.owner !== ADAPTER)) throw new Error('Unsupported compatibility schema or owner');
	if (rows.some(row => !['true', 'false'].includes(row.current)) || rows.filter(row => row.current === 'true').length !== 1) throw new Error('Expected exactly one current compatibility row');
	for (const row of rows) {
		for (const key of SERIES) if (!row[key] || !validRange(row[key])) throw new Error('Invalid package series: ' + key);
		for (const value of Object.values(row)) if (/[\u0000-\u001f\u007f`|<]/.test(value)) throw new Error('Unsafe compatibility cell');
	}
	const current = rows.find(row => row.current === 'true');
	const range = pkg.peerDependencies?.[ADAPTER];
	if (!range || !satisfies(adapter.version, range)) throw new Error('Installed adapter ' + adapter.version + ' does not satisfy the svelte-adapter-uws peer range ' + range);
	if (!validRange(current.node)) throw new Error('Invalid Node prerequisite');
	if (pkg.engines?.node !== current.node) throw new Error('Node engine disagrees with the installed adapter');
	if (release && !inSeries(pkg.version, current.extensions)) throw new Error('Publication version ' + pkg.version + ' is outside the extensions series ' + current.extensions + ' of the installed adapter');
	if (current.uwebsockets !== nativeIdentity(adapter)) throw new Error('Native addon pin disagrees with the installed adapter');
	if (nativeArchiveVersion(current.uwebsockets) === null) throw new Error('Invalid native addon install source');
	if (current.wire_protocol !== WIRE_PROTOCOL) throw new Error('Installed adapter declares wire protocol revision ' + (current.wire_protocol || '(none)') + '; this package implements revision ' + WIRE_PROTOCOL);
	return current;
}

/**
 * The README blocks for the installed adapter. An adapter that bundles its
 * native addon needs no separate install line; an earlier one does.
 */
export function renderBlocks(rows, pkg, adapter) {
	const current = rows.find(row => row.current === 'true');
	const table = ['| `svelte-adapter-uws` | `svelte-realtime` | `svelte-adapter-uws-extensions` | Notes |', '|---|---|---|---|'];
	for (const row of rows) {
		const node = row.node ? 'Node ' + row.node : 'No Node range declared';
		const note = row.current === 'true' ? 'Series of this version; ' + node + '. Redis 7+ / Valkey 7.2+ for sharded pub/sub and functions; Redis 7.4+ / Valkey 9.0+ for presence.' : node;
		table.push('| ' + SERIES.map(key => '`' + row[key] + '`').join(' | ') + ' | ' + note + ' |');
	}
	table.push('', 'Each row is one release series, read from the installed adapter\'s compatibility file. Within a series the three packages are published together: install the versions one dist-tag (`next` or `latest`) names, and npm checks this package\'s peer range on `svelte-adapter-uws`.');
	return {
		table: table.join('\n'),
		install: ['```bash', 'npm install svelte-adapter-uws@' + adapterFloor(pkg) + ' svelte-adapter-uws-extensions@' + pkg.version + ' ioredis', ...(bundlesNative(adapter) ? [] : ['npm install ' + current.uwebsockets]), 'npm exec -- svelte-adapter-uws-preflight', '```'].join('\n'),
		floor: 'Requires `svelte-adapter-uws@' + pkg.peerDependencies[ADAPTER] + '` as a peer dependency.'
	};
}

export function replaceBlocks(source, blocks) {
	for (const [name, body] of Object.entries(blocks)) {
		const start = '<!-- compatibility-' + name + ':start -->', end = '<!-- compatibility-' + name + ':end -->';
		if (source.split(start).length !== 2 || source.split(end).length !== 2 || source.indexOf(end) < source.indexOf(start)) throw new Error('Expected one ordered compatibility ' + name + ' block');
		const first = source.indexOf(start), last = source.indexOf(end);
		source = source.slice(0, first + start.length) + '\n' + body + '\n' + source.slice(last);
	}
	return source;
}

export function renderMigrationBlocks(pkg) {
	const floor = adapterFloor(pkg);
	return {
		'migration-floor': '### The adapter peer range is `svelte-adapter-uws@' + pkg.peerDependencies[ADAPTER] + '`',
		'migration-action': '**Action.** Bump `svelte-adapter-uws` to `' + floor + '` or a compatible 0.6 release in the same\nupgrade. The ecosystem packages move together (see the version table in the\nREADME).'
	};
}

/**
 * Prose and workflow lines that state the supported Node floor. Each pattern
 * must match exactly once in its file, with the stated version in group 1, so
 * a reworded or deleted statement fails the gate instead of silently escaping
 * it. `major` is the floor's major (`22`), `minimum` the exact lowest
 * version the manifest range admits (`22.0.0`).
 */
export const NODE_FLOOR_STATEMENTS = [
	{ file: 'MIGRATION.md', pattern: /Use Node\.js (\d+) or later/g, value: 'major' },
	{ file: 'docs/getting-started.md', pattern: /Use Node (\d+) or newer/g, value: 'major' },
	{ file: 'docs/getting-started.md', pattern: /minimum CI route uses Node (\d+\.\d+\.\d+) /g, value: 'minimum' },
	{ file: 'CONTRIBUTING.md', pattern: /Install Node (\d+) or newer/g, value: 'major' },
	{ file: 'CONTRIBUTING.md', pattern: /Onboarding runs preflight and\s+smoke on Node (\d+\.\d+\.\d+)\./g, value: 'minimum' },
	{ file: 'CONTRIBUTING.md', pattern: /supported runtime minimum\s+remains Node (\d+)\./g, value: 'major' },
	{ file: '.github/workflows/verify.yml', pattern: /onboarding:[\s\S]*?node-version: '(\d+\.\d+\.\d+)'/g, value: 'minimum' },
	{ file: '.github/workflows/docs-links.yml', pattern: /node-version: '(\d+)'/g, value: 'major' }
];

export function nodeFloor(range) {
	const minimum = validRange(range) ? minVersion(range) : null;
	if (!minimum) throw new Error('Invalid Node prerequisite');
	return { major: String(minimum.major), minimum: minimum.version };
}

/** Rewrite every Node floor statement in one file to the manifest floor. */
export function replaceNodeFloor(file, source, floor) {
	for (const statement of NODE_FLOOR_STATEMENTS) {
		if (statement.file !== file) continue;
		const count = [...source.matchAll(statement.pattern)].length;
		if (count !== 1) throw new Error('Expected one Node floor statement matching ' + statement.pattern + ' in ' + file + ', found ' + count);
		source = source.replace(statement.pattern, (match, stated) => match.replace(stated, floor[statement.value]));
	}
	return source;
}

/** Read the newest compatibility file an adapter package directory ships. */
export function readCompatibility(directory) {
	const file = COMPATIBILITY_FILES.find(candidate => existsSync(join(directory, candidate.path)));
	if (!file) throw new Error('The installed adapter ships none of ' + COMPATIBILITY_FILES.map(candidate => candidate.path).join(', '));
	return { rows: parseCompatibility(readFileSync(join(directory, file.path), 'utf8'), 'the installed adapter\'s ' + file.path), source: file.path, schema: file.schema };
}

/** The installed adapter's package.json and the rows of its compatibility file. */
export function installedCompatibility() {
	let directory = dirname(fileURLToPath(import.meta.resolve('svelte-adapter-uws/testing')));
	for (let depth = 0; depth < 12; depth++) {
		const path = join(directory, 'package.json');
		if (existsSync(path)) {
			const adapter = JSON.parse(readFileSync(path, 'utf8'));
			if (adapter.name === ADAPTER) return { adapter, ...readCompatibility(directory) };
		}
		const parent = dirname(directory);
		if (parent === directory) break;
		directory = parent;
	}
	throw new Error('Cannot locate the installed adapter compatibility manifest');
}

function main() {
	const pkg = JSON.parse(readFileSync(join(root, 'package.json'), 'utf8'));
	const { adapter, rows, schema } = installedCompatibility();
	const release = process.argv.includes('--release');
	const current = validateCompatibility(rows, pkg, adapter, { release, schema });
	const floor = nodeFloor(current.node);
	const blocks = new Map([['README.md', renderBlocks(rows, pkg, adapter)], ['MIGRATION.md', renderMigrationBlocks(pkg)]]);
	const files = new Set([...blocks.keys(), ...NODE_FLOOR_STATEMENTS.map(statement => statement.file)]);
	// Render every file before writing any, so a missing or duplicated marker
	// or statement leaves the tree untouched instead of half rewritten.
	const stale = [];
	for (const name of files) {
		const path = join(root, ...name.split('/')), source = readFileSync(path, 'utf8');
		let expected = blocks.has(name) ? replaceBlocks(source, blocks.get(name)) : source;
		expected = replaceNodeFloor(name, expected, floor);
		if (source !== expected) stale.push({ name, path, expected });
	}
	if (process.argv.includes('--write')) for (const { path, expected } of stale) writeFileSync(path, expected);
	else if (stale.length) throw new Error(stale.map(({ name }) => name).join(', ') + ' compatibility blocks or Node floor statements are stale; run node scripts/check-compatibility.js --write');
	console.log('check-compatibility: adapter series, Node engine and stated Node floor, native pin, wire protocol revision and adapter peer floor match the installed adapter' + (release ? '; publication version is inside its series' : ''));
}
if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
	try { main(); } catch (error) { console.error(error.message); process.exitCode = 1; }
}

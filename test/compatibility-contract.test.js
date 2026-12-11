import { copyFileSync, mkdirSync, mkdtempSync, readFileSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { spawnSync } from 'node:child_process';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { describe, expect, it } from 'vitest';
import { COMPATIBILITY_COLUMNS, NODE_FLOOR_STATEMENTS, WIRE_PROTOCOL, adapterFloor, inSeries, installedCompatibility, nodeFloor, parseCompatibility, readCompatibility, renderBlocks, renderMigrationBlocks, replaceBlocks, replaceNodeFloor, validateCompatibility } from '../scripts/check-compatibility.js';
import { nativeIdentity } from '../scripts/native-identity.js';

const pkg = JSON.parse(readFileSync(new URL('../package.json', import.meta.url), 'utf8'));
const readme = readFileSync(new URL('../README.md', import.meta.url), 'utf8');
const migration = readFileSync(new URL('../MIGRATION.md', import.meta.url), 'utf8');
const { adapter, rows, schema, source } = installedCompatibility();
const currentIndex = rows.findIndex(row => row.current === 'true');
const floorFiles = [...new Set(NODE_FLOOR_STATEMENTS.map(statement => statement.file))];
const readRepo = name => readFileSync(new URL('../' + name, import.meta.url), 'utf8');
const change = edit => { const next = structuredClone(rows); edit(next[currentIndex], next); return next; };
// Whole files are compared as one boolean. An equality assertion on two
// documents of several thousand lines diffs them line by line when it fails.
const identical = (actual, expected) => actual === expected;
const validate = (nextRows, nextPkg = pkg, nextAdapter = adapter, options = {}) => validateCompatibility(nextRows, nextPkg, nextAdapter, { schema, ...options });

// The header the adapter gives its second compatibility file. It has none of
// the sibling version, sibling commit or sibling floor columns of the first.
const V2_HEADERS = ['schema_version', 'owner', 'current', 'channel', 'dist_tag', 'adapter_version', 'provenance', 'adapter', 'realtime', 'extensions', 'node', 'uwebsockets', 'train', 'wire_protocol', 'procedure', 'sveltekit'];
const native = nativeIdentity(adapter);
const V2_ROWS = [
	['2', 'svelte-adapter-uws', 'false', 'legacy', '', '', '', '0.4.x', '0.4.x', '0.4.x', '', '', '0.4', '', '', ''],
	['2', 'svelte-adapter-uws', 'false', 'stable', 'latest', '0.5.12', 'npm:svelte-adapter-uws@0.5.12', '0.5.x', '0.5.x', '0.5.x', '>=22.0.0', 'github:uNetworking/uWebSockets.js#v20.69.0', '0.5', '', '', ''],
	['2', 'svelte-adapter-uws', 'true', 'prerelease', 'next', adapter.version, 'workspace', '0.6.0-next', '0.6.0-next', '0.6.0-next', '>=22.0.0', native, '0.6', '1', 'docs/releasing.md#publication', '2.70.2 3.0.1']
];
// The first schema, with the sibling columns the second one drops. The sibling
// values are placeholders no real release carries.
const V1_HEADERS = ['schema_version', 'owner', 'current', 'channel', 'dist_tag', 'adapter_version', 'provenance', 'adapter', 'realtime', 'extensions', 'node', 'uwebsockets', 'train', 'realtime_version', 'extensions_version', 'realtime_head', 'extensions_head', 'wire_protocol', 'procedure', 'sveltekit', 'realtime_adapter_floor', 'extensions_adapter_floor'];
const V1_SIBLINGS = { realtime_version: '0.6.0-next.901', extensions_version: '0.6.0-next.902', realtime_head: 'a'.repeat(40), extensions_head: 'b'.repeat(40), realtime_adapter_floor: '0.6.0-next.903', extensions_adapter_floor: '0.6.0-next.904' };
const V1_ROWS = [
	['1', 'svelte-adapter-uws', 'false', 'legacy', '', '', '', '0.4.x', '0.4.x', '0.4.x', '', '', '0.4', '', '', '', '', '', '', '', '', ''],
	['1', 'svelte-adapter-uws', 'true', 'prerelease', 'next', adapter.version, 'workspace', '0.6.0-next', '0.6.0-next', '0.6.0-next', '>=22.0.0', native, '0.6', V1_SIBLINGS.realtime_version, V1_SIBLINGS.extensions_version, V1_SIBLINGS.realtime_head, V1_SIBLINGS.extensions_head, '1', 'docs/releasing.md#prerelease-publication', '2.70.2', V1_SIBLINGS.realtime_adapter_floor, V1_SIBLINGS.extensions_adapter_floor]
];
const csv = (headers, table) => [headers.join(','), ...table.map(cells => cells.join(','))].join('\n') + '\n';
const withoutColumn = name => { const at = V2_HEADERS.indexOf(name); return csv(V2_HEADERS.filter(header => header !== name), V2_ROWS.map(cells => cells.filter((_cell, index) => index !== at))); };

function adapterDirectory(files) {
	const directory = mkdtempSync(join(tmpdir(), 'extensions-adapter-'));
	mkdirSync(join(directory, 'docs'));
	for (const [name, text] of Object.entries(files)) writeFileSync(join(directory, name), text);
	return directory;
}

describe('installed adapter compatibility declaration', () => {
	it('pins the series, installation and peer floor before tests and publication', () => {
		expect(validate(rows)).toEqual(rows[currentIndex]);
		expect(identical(replaceBlocks(readme, renderBlocks(rows, pkg, adapter)), readme), 'README.md compatibility blocks are stale').toBe(true);
		expect(identical(replaceBlocks(migration, renderMigrationBlocks(pkg)), migration), 'MIGRATION.md compatibility blocks are stale').toBe(true);
		expect(pkg.scripts.check.split(' && ')).toContain('node scripts/check-compatibility.js');
		expect(pkg.scripts.pretest).toBe('npm run check');
		expect(pkg.scripts.prepublishOnly.split(' && ').slice(0, 2)).toEqual(['node scripts/check-compatibility.js --release', 'npm run check']);
	});

	it('reads only the columns it names, whatever else the file carries', () => {
		expect(['docs/compatibility.v1.csv', 'docs/compatibility.v2.csv']).toContain(source);
		for (const row of rows) expect(Object.keys(row)).toEqual(COMPATIBILITY_COLUMNS);
		expect(COMPATIBILITY_COLUMNS).toEqual(['schema_version', 'owner', 'current', 'adapter', 'realtime', 'extensions', 'node', 'uwebsockets', 'wire_protocol']);
		const parsed = parseCompatibility(csv(V2_HEADERS, V2_ROWS));
		for (const row of parsed) expect(Object.keys(row)).toEqual(COMPATIBILITY_COLUMNS);
		expect(parsed[2]).toEqual({ schema_version: '2', owner: 'svelte-adapter-uws', current: 'true', adapter: '0.6.0-next', realtime: '0.6.0-next', extensions: '0.6.0-next', node: '>=22.0.0', uwebsockets: native, wire_protocol: '1' });
	});

	it('passes a second-schema file that has no sibling version, commit or floor column', () => {
		const parsed = parseCompatibility(csv(V2_HEADERS, V2_ROWS));
		expect(validateCompatibility(parsed, pkg, adapter, { schema: '2' })).toEqual(parsed[2]);
		expect(validateCompatibility(parsed, pkg, adapter, { schema: '2', release: true })).toEqual(parsed[2]);
		const blocks = renderBlocks(parsed, pkg, adapter);
		expect(blocks.table).toContain('| `0.6.0-next` | `0.6.0-next` | `0.6.0-next` | Series of this version; Node >=22.0.0.');
		expect(blocks.table).toContain('| `0.5.x` | `0.5.x` | `0.5.x` | Node >=22.0.0 |');
		expect(blocks.install).toContain('npm install svelte-adapter-uws@' + adapter.version + ' svelte-adapter-uws-extensions@' + pkg.version + ' ioredis');
		// A file read under the wrong schema is refused rather than guessed at.
		expect(() => validateCompatibility(parsed, pkg, adapter, { schema: '1' })).toThrow('Unsupported compatibility schema');
	});

	it.each(['schema_version', 'owner', 'current', 'adapter', 'realtime', 'extensions', 'node', 'uwebsockets', 'wire_protocol'])('names the missing column when a second-schema file has no %s', name => {
		expect(() => parseCompatibility(withoutColumn(name), 'the installed adapter\'s docs/compatibility.v2.csv'))
			.toThrow('the installed adapter\'s docs/compatibility.v2.csv has no ' + name + ' column; this check reads ');
	});

	it('reads the second file when the adapter ships it and the first one otherwise', () => {
		const v1 = csv(V1_HEADERS, V1_ROWS);
		const both = adapterDirectory({ 'docs/compatibility.v1.csv': v1, 'docs/compatibility.v2.csv': csv(V2_HEADERS, V2_ROWS) });
		const first = adapterDirectory({ 'docs/compatibility.v1.csv': v1 });
		const neither = adapterDirectory({});
		try {
			expect(readCompatibility(both)).toMatchObject({ source: 'docs/compatibility.v2.csv', schema: '2' });
			expect(readCompatibility(both).rows[0].schema_version).toBe('2');
			expect(readCompatibility(first)).toMatchObject({ source: 'docs/compatibility.v1.csv', schema: '1' });
			expect(readCompatibility(first).rows).toEqual(parseCompatibility(v1));
			expect(() => readCompatibility(neither)).toThrow('ships none of docs/compatibility.v2.csv, docs/compatibility.v1.csv');
		} finally { for (const directory of [both, first, neither]) rmSync(directory, { recursive: true, force: true }); }
	});

	it('carries no sibling version, commit or floor of the first schema into a row or a generated block', () => {
		const parsed = parseCompatibility(csv(V1_HEADERS, V1_ROWS));
		expect(validateCompatibility(parsed, pkg, adapter, { schema: '1', release: true })).toEqual(parsed[1]);
		const blocks = renderBlocks(parsed, pkg, adapter);
		const visible = JSON.stringify(parsed) + [blocks.table, blocks.install, blocks.floor, ...Object.values(renderMigrationBlocks(pkg))].join('\n');
		for (const [column, value] of Object.entries(V1_SIBLINGS)) {
			expect(visible, column).not.toContain(column);
			expect(visible, column).not.toContain(value);
		}
		// A row that names an exact version of this package does not gate
		// publication: any version of the series passes.
		expect(pkg.version).not.toBe(V1_SIBLINGS.extensions_version);
	});

	// The same package with its adapter floor moved: peer range and
	// development pin together, as a floor bump commits them.
	const floored = version => ({ ...pkg, peerDependencies: { ...pkg.peerDependencies, 'svelte-adapter-uws': '>=' + version }, devDependencies: { ...pkg.devDependencies, 'svelte-adapter-uws': version } });

	it('takes the adapter floor from the package\'s own peer range in every generated block', () => {
		expect(adapterFloor(pkg)).toBe(pkg.devDependencies['svelte-adapter-uws']);
		const next = floored('0.6.0-next.999');
		const expected = replaceBlocks(migration, renderMigrationBlocks(next));
		expect(expected).toContain('### The adapter peer floor is `svelte-adapter-uws >= 0.6.0-next.999`');
		expect(expected).toContain('**Action.** Bump `svelte-adapter-uws` to `0.6.0-next.999`');
		const blocks = renderBlocks(rows, next, adapter);
		expect(blocks.floor).toBe('Requires `svelte-adapter-uws >= 0.6.0-next.999` as a peer dependency.');
		expect(blocks.install).toContain('npm install svelte-adapter-uws@0.6.0-next.999 svelte-adapter-uws-extensions@' + pkg.version + ' ioredis');
		// The installed adapter then has to be that version, or the suite
		// would run against something other than the stated floor.
		expect(() => validate(rows, next)).toThrow('Installed adapter and development pin disagree');
		expect(validate(rows, next, { ...adapter, version: '0.6.0-next.999' })).toEqual(rows[currentIndex]);
	});

	it.each(['^0.6.0-next.97', '>=0.6', '>= 0.6.0-next.97', '0.6.0-next.97', '>=0.6.0-next.97 <0.7.0', undefined])('refuses a peer range that states no single exact floor: %s', range => {
		const next = { ...pkg, peerDependencies: { ...pkg.peerDependencies, 'svelte-adapter-uws': range } };
		expect(() => adapterFloor(next)).toThrow('The svelte-adapter-uws peer range must be >= one exact version, got ' + range);
		expect(() => validate(rows, next)).toThrow('must be >= one exact version');
		expect(() => renderBlocks(rows, next, adapter)).toThrow('must be >= one exact version');
	});

	it.each(['table', 'install', 'floor'])('detects hand-edited %s content and refuses duplicate or missing ownership markers', name => {
		const marker = '<!-- compatibility-' + name + ':start -->';
		const drift = readme.replace(marker, marker + '\nIncorrect hand-maintained version');
		expect(identical(replaceBlocks(drift, renderBlocks(rows, pkg, adapter)), drift)).toBe(false);
		expect(() => replaceBlocks(readme + marker, renderBlocks(rows, pkg, adapter))).toThrow('one ordered');
		expect(() => replaceBlocks(readme.replace(marker, ''), renderBlocks(rows, pkg, adapter))).toThrow('one ordered');
	});

	it('refuses mismatched peer floor, development pin, installed version and native build', () => {
		for (const mutate of [
			value => { value.peerDependencies['svelte-adapter-uws'] = '>=0.6.0-next.1'; },
			value => { value.devDependencies['svelte-adapter-uws'] = '^0.6.0-next.95'; }
		]) {
			const next = structuredClone(pkg); mutate(next);
			expect(() => validate(rows, next)).toThrow('Adapter peer floor and development pin disagree');
		}
		expect(() => validate(rows, pkg, { ...adapter, version: '0.6.0-next.1' })).toThrow('Installed adapter and development pin disagree');
		expect(() => validate(rows, pkg, { ...adapter, optionalDependencies: { 'uWebSockets.js': 'different' } })).toThrow(/disagree/);
	});

	it('maps an exact native version to its release archive and installs the archive only for an adapter that does not bundle it', () => {
		const archive = 'https://github.com/uNetworking/uWebSockets.js/archive/refs/tags/v20.69.0.tar.gz';
		const exact = { ...adapter, optionalDependencies: { 'uWebSockets.js': '20.69.0' }, bundleDependencies: ['uWebSockets.js'] };
		const declared = { ...adapter, optionalDependencies: { 'uWebSockets.js': archive }, bundleDependencies: undefined };
		const pinned = rows.map(row => row.current === 'true' ? { ...row, uwebsockets: archive } : row);
		expect(nativeIdentity(exact)).toBe(archive);
		expect(nativeIdentity(declared)).toBe(archive);
		expect(validate(pinned, pkg, exact)).toEqual(pinned[currentIndex]);
		expect(validate(pinned, pkg, declared)).toEqual(pinned[currentIndex]);
		expect(() => validate(pinned, pkg, { ...exact, optionalDependencies: { 'uWebSockets.js': '20.69.1' } })).toThrow(/disagree/);
		expect(() => validate(pinned, pkg, { ...exact, optionalDependencies: { 'uWebSockets.js': 'github:uNetworking/uWebSockets.js#v20.69.0' } })).toThrow(/disagree/);
		expect(renderBlocks(pinned, pkg, exact).install).not.toContain('uWebSockets.js');
		expect(renderBlocks(pinned, pkg, declared).install).toContain('npm install ' + archive);
	});

	it('holds the installed adapter and the publication version to their series', () => {
		expect(inSeries('0.6.0-next.97', '0.6.0-next')).toBe(true);
		expect(inSeries('0.6.0-next', '0.6.0-next')).toBe(true);
		expect(inSeries('0.6.0-nextish.1', '0.6.0-next')).toBe(false);
		expect(inSeries('0.6.1', '0.6.0-next')).toBe(false);
		expect(inSeries('0.5.12', '0.5.x')).toBe(true);
		expect(inSeries('0.50.1', '0.5.x')).toBe(false);
		expect(inSeries('0.5.12', '')).toBe(false);
		expect(() => validate(rows, pkg, { ...adapter, version: '0.7.0-next.1' })).toThrow('Installed adapter 0.7.0-next.1 is outside its current series ' + rows[currentIndex].adapter);
		expect(() => validate(rows, pkg, { ...adapter, version: '^0.6.0-next.97' })).toThrow('outside its current series');
		expect(() => validate(change(row => { row.extensions = '0.7.0-next'; }), pkg, adapter, { release: true })).toThrow('Publication version ' + pkg.version + ' is outside the extensions series 0.7.0-next');
	});

	it('refuses an adapter that speaks another wire protocol revision', () => {
		expect(rows[currentIndex].wire_protocol).toBe(WIRE_PROTOCOL);
		expect(() => validate(change(row => { row.wire_protocol = '2'; }))).toThrow('Installed adapter declares wire protocol revision 2; this package implements revision ' + WIRE_PROTOCOL);
		expect(() => validate(change(row => { row.wire_protocol = ''; }))).toThrow('wire protocol revision (none)');
	});

	it('checks the Node engine in development and publication, and the own version at publication', () => {
		const future = { ...pkg, version: '0.0.0' };
		expect(() => validate(rows, future)).not.toThrow();
		expect(() => validate(rows, future, adapter, { release: true })).toThrow('Publication version 0.0.0 is outside the extensions series');
		// Any version of the series can be published: the adapter names no
		// exact version of this package.
		expect(() => validate(rows, { ...pkg, version: rows[currentIndex].extensions + '.999' }, adapter, { release: true })).not.toThrow();
		const wrongNode = { ...pkg, engines: { ...pkg.engines, node: '>=24.0.0' } };
		for (const release of [false, true]) expect(() => validate(rows, wrongNode, adapter, { release })).toThrow('Node engine');
	});

	it('states the manifest Node floor in every prose and workflow line that names it', () => {
		const floor = nodeFloor(rows[currentIndex].node);
		expect(floor).toEqual({ major: '22', minimum: '22.0.0' });
		for (const name of floorFiles) expect(identical(replaceNodeFloor(name, readRepo(name), floor), readRepo(name)), name + ' states another Node floor').toBe(true);
		// A manifest floor bump rewrites every statement, including the
		// minimum-profile CI job and the scheduled crawler's runtime.
		const bumped = nodeFloor('>=24.0.0');
		const statements = [];
		for (const name of floorFiles) {
			const next = replaceNodeFloor(name, readRepo(name), bumped);
			for (const statement of NODE_FLOOR_STATEMENTS.filter(entry => entry.file === name)) {
				statements.push([...next.matchAll(statement.pattern)].map(match => match[1]));
			}
		}
		expect(statements).toEqual(NODE_FLOOR_STATEMENTS.map(statement => [statement.value === 'major' ? '24' : '24.0.0']));
		expect(replaceNodeFloor('.github/workflows/verify.yml', readRepo('.github/workflows/verify.yml'), bumped)).toContain("node-version: '24.0.0'");
	});

	it('refuses a missing or duplicated Node floor statement', () => {
		const floor = nodeFloor(rows[currentIndex].node);
		const contributing = readRepo('CONTRIBUTING.md');
		expect(() => replaceNodeFloor('CONTRIBUTING.md', contributing.replace('Install Node 22 or newer', 'Install a recent Node'), floor)).toThrow('found 0');
		expect(() => replaceNodeFloor('CONTRIBUTING.md', contributing + '\nInstall Node 22 or newer\n', floor)).toThrow('found 2');
		expect(() => nodeFloor('not a range')).toThrow('Invalid Node prerequisite');
	});

	// A checkout with its own copy of the script, the governed files and a
	// node_modules: the real one, or one whose adapter ships another file.
	function checkout(run, modules) {
		const fixture = mkdtempSync(join(tmpdir(), 'extensions-compatibility-'));
		try {
			mkdirSync(join(fixture, 'scripts'));
			copyFileSync(new URL('../scripts/check-compatibility.js', import.meta.url), join(fixture, 'scripts/check-compatibility.js'));
			copyFileSync(new URL('../scripts/native-identity.js', import.meta.url), join(fixture, 'scripts/native-identity.js'));
			writeFileSync(join(fixture, 'README.md'), readme);
			writeFileSync(join(fixture, 'MIGRATION.md'), migration);
			for (const name of floorFiles) {
				mkdirSync(join(fixture, dirname(name)), { recursive: true });
				writeFileSync(join(fixture, name), readRepo(name));
			}
			writeFileSync(join(fixture, 'package.json'), JSON.stringify(pkg));
			if (modules) modules(join(fixture, 'node_modules'));
			else symlinkSync(fileURLToPath(new URL('../node_modules', import.meta.url)), join(fixture, 'node_modules'), 'junction');
			return run(fixture, args => spawnSync(process.execPath, [join(fixture, 'scripts/check-compatibility.js'), ...args], { encoding: 'utf8', timeout: 15000, windowsHide: true }));
		} finally { rmSync(fixture, { recursive: true, force: true }); }
	}

	it('rejects a publication version outside the series through the actual release CLI', () => checkout((fixture, run) => {
		// The install block states the package's own version, so a version
		// change makes it stale until it is regenerated.
		const stamped = { ...pkg, version: '0.0.0' };
		writeFileSync(join(fixture, 'package.json'), JSON.stringify(stamped));
		const unstamped = run([]);
		expect(unstamped.status).toBe(1);
		expect(unstamped.stderr).toContain('README.md compatibility blocks or Node floor statements are stale');
		writeFileSync(join(fixture, 'README.md'), replaceBlocks(readme, renderBlocks(rows, stamped, adapter)));
		const development = run([]), release = run(['--release']);
		expect(development.status, development.stderr).toBe(0);
		expect(release.status).toBe(1);
		expect(release.stderr).toContain('Publication version 0.0.0 is outside the extensions series');
		writeFileSync(join(fixture, 'package.json'), JSON.stringify(pkg));
		writeFileSync(join(fixture, 'README.md'), readme);
		const matched = run(['--release']);
		expect(matched.status, matched.stderr).toBe(0);
		writeFileSync(join(fixture, 'MIGRATION.md'), migration.replace(renderMigrationBlocks(pkg)['migration-action'], 'Incorrect minimum version'));
		const drift = run([]);
		expect(drift.status).toBe(1);
		expect(drift.stderr).toContain('MIGRATION.md compatibility blocks or Node floor statements are stale');
		expect(run(['--write']).status).toBe(0);
		expect(identical(readFileSync(join(fixture, 'MIGRATION.md'), 'utf8'), migration)).toBe(true);
		const contributing = readRepo('CONTRIBUTING.md');
		writeFileSync(join(fixture, 'CONTRIBUTING.md'), contributing.replace('Install Node 22 or newer', 'Install Node 20 or newer'));
		const nodeDrift = run([]);
		expect(nodeDrift.status).toBe(1);
		expect(nodeDrift.stderr).toContain('CONTRIBUTING.md compatibility blocks or Node floor statements are stale');
		// A missing marker anywhere refuses the whole write: the stale
		// statement in another file stays as it was.
		writeFileSync(join(fixture, 'README.md'), readme.replace('<!-- compatibility-floor:start -->', ''));
		const partial = run(['--write']);
		expect(partial.status).toBe(1);
		expect(partial.stderr).toContain('one ordered compatibility floor block');
		expect(readFileSync(join(fixture, 'CONTRIBUTING.md'), 'utf8')).toContain('Install Node 20 or newer');
		writeFileSync(join(fixture, 'README.md'), readme);
		expect(run(['--write']).status).toBe(0);
		expect(identical(readFileSync(join(fixture, 'CONTRIBUTING.md'), 'utf8'), contributing)).toBe(true);
	}), 30000);

	// An adapter package that ships the given compatibility files and nothing
	// of the first schema's sibling data, beside the real semver.
	const adapterShipping = files => modules => {
		const directory = join(modules, 'svelte-adapter-uws');
		mkdirSync(join(directory, 'docs'), { recursive: true });
		writeFileSync(join(directory, 'package.json'), JSON.stringify({ name: 'svelte-adapter-uws', version: adapter.version, type: 'module', exports: { './testing': './testing.js' }, optionalDependencies: adapter.optionalDependencies, bundleDependencies: adapter.bundleDependencies }));
		writeFileSync(join(directory, 'testing.js'), 'export {};\n');
		for (const [name, text] of Object.entries(files)) writeFileSync(join(directory, name), text);
		symlinkSync(fileURLToPath(new URL('../node_modules/semver', import.meta.url)), join(modules, 'semver'), 'junction');
	};

	it('passes through the actual CLI against an adapter that ships only the second file', () => checkout((_fixture, run) => {
		const development = run([]), release = run(['--release']);
		expect(development.status, development.stderr).toBe(0);
		expect(development.stdout).toContain('match the installed adapter');
		expect(release.status, release.stderr).toBe(0);
	}, adapterShipping({ 'docs/compatibility.v2.csv': csv(V2_HEADERS, V2_ROWS) })), 30000);

	it('names the missing column through the actual CLI', () => checkout((_fixture, run) => {
		const result = run([]);
		expect(result.status).toBe(1);
		expect(result.stderr).toContain('the installed adapter\'s docs/compatibility.v2.csv has no wire_protocol column');
	}, adapterShipping({ 'docs/compatibility.v2.csv': withoutColumn('wire_protocol') })), 30000);

	it('refuses unowned or ambiguous declarations and unsafe cells', () => {
		for (const mutate of [
			row => { row.schema_version = '9'; }, row => { row.owner = 'other'; },
			row => { row.current = 'false'; }, (_row, all) => { all[0].current = 'true'; },
			row => { row.extensions = ''; }, row => { row.realtime = 'not a series'; },
			row => { row.node = '<script>'; }
		]) expect(() => validate(change(mutate))).toThrow();
	});

	it('rejects duplicate headers and truncated CSV rows rather than guessing fields', () => {
		expect(() => parseCompatibility('owner,owner\na,b')).toThrow('Duplicate column');
		expect(() => parseCompatibility(COMPATIBILITY_COLUMNS.join(',') + '\n1,owner')).toThrow('Invalid compatibility row 2');
		const text = [COMPATIBILITY_COLUMNS.join(','), ...rows.map(row => COMPATIBILITY_COLUMNS.map(name => row[name]).join(','))].join('\n');
		expect(parseCompatibility(text)).toEqual(rows);
	});
});

// Production modules stay off the adapter's testing entry. That entry is the
// adapter's test server: resolving it loads the whole server module graph in
// every process that loads the importing module. Only src/testing (the mocks
// and their pass-throughs), src/sim.js (the simulator, which runs that
// server) and the modules behind the ./testing and ./sim exports may load it.
//
// What it checks, on the parsed source: no other module under src imports the
// entry, statically, through require() or through a literal dynamic import, and
// none reaches a module that does through relative imports. No other export
// points at one of these modules. And, on a real adapter
// connection, that the connection registry still reads the session id the
// adapter stamped now that it reads it through the adapter's accessor.

import { describe, it, expect, afterEach } from 'vitest';
import { readFileSync, readdirSync, statSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import * as acorn from 'acorn';
import { createTestServer, WS_SESSION_ID } from 'svelte-adapter-uws/testing';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { createConnectionRegistry } from '../../src/redis/registry.js';

const srcDir = fileURLToPath(new URL('../../src', import.meta.url));
const TESTING_ENTRY = /^(?:svelte-adapter-(?:uws|ws|bunserve)|#adapter)\/testing(?:\/|$)/;
const entryDir = path.join(srcDir, 'shared', 'adapter-entries');
const MAY_LOAD_IT = [path.join(srcDir, 'testing'), path.join(srcDir, 'sim.js'), path.join(entryDir, 'testing.js'), path.join(entryDir, 'sim.js')];
/** The loaders that take the name of an adapter entry. */
const LOADERS = ['adapterModule', 'preload', 'nativeModule', 'bundledModule'];
const mayLoadIt = (file) => MAY_LOAD_IT.some((allowed) => file === allowed || file.startsWith(allowed + path.sep));
const shown = (file) => path.relative(srcDir, file).split(path.sep).join('/');

function sourceFiles(dir) {
	const out = [];
	for (const name of readdirSync(dir)) {
		const full = path.join(dir, name);
		if (statSync(full).isDirectory()) out.push(...sourceFiles(full));
		else if (name.endsWith('.js')) out.push(full);
	}
	return out;
}

function walk(node, visit) {
	if (!node || typeof node.type !== 'string') return;
	visit(node);
	for (const key in node) {
		const value = node[key];
		if (Array.isArray(value)) for (const child of value) walk(child, visit);
		else if (value && typeof value.type === 'string') walk(value, visit);
	}
}

/** Every module specifier a source text loads: imports, re-exports and literal dynamic imports. */
function specifiers(text) {
	if (!/import|from|require|adapterModule|preload|nativeModule|bundledModule|\\u/.test(text)) return [];
	const found = [];
	walk(acorn.parse(text, { ecmaVersion: 'latest', sourceType: 'module' }), (node) => {
		if ((node.type === 'ImportDeclaration' || node.type === 'ExportNamedDeclaration' || node.type === 'ExportAllDeclaration') && node.source) {
			found.push(node.source.value);
		} else if (node.type === 'ImportExpression' && node.source.type === 'Literal') {
			found.push(node.source.value);
		} else if (node.type === 'CallExpression' && (node.callee.name === 'require' || LOADERS.includes(node.callee.name))) {
			const prefix = node.callee.name === 'require' ? '' : '#adapter/';
			for (const argument of node.arguments) if (argument.type === 'Literal') found.push(prefix + argument.value);
		}
	});
	return found.map((specifier) => specifier.replace(/^#adapter-module\//, '#adapter/'));
}

/** file -> { direct: loads the entry itself, local: the src files it imports }. */
function importGraph() {
	const graph = new Map();
	for (const file of sourceFiles(srcDir)) {
		const loads = specifiers(readFileSync(file, 'utf8'));
		graph.set(file, {
			direct: loads.some((specifier) => TESTING_ENTRY.test(specifier)),
			adapter: loads.filter((specifier) => specifier.startsWith('#adapter/')),
			local: loads.filter((specifier) => specifier.startsWith('.')).map((specifier) => path.resolve(path.dirname(file), specifier))
		});
	}
	return graph;
}

/** The chain of src files from `file` to one that loads the entry, or null. */
function pathToEntry(graph, file, seen = new Set()) {
	if (seen.has(file)) return null;
	seen.add(file);
	const node = graph.get(file);
	if (!node) return null;
	if (node.direct) return [file];
	for (const next of node.local) {
		const rest = pathToEntry(graph, next, seen);
		if (rest) return [file, ...rest];
	}
	return null;
}

describe('the adapter testing entry and production modules', () => {
	it('reads specifiers from imports, re-exports and literal dynamic imports', () => {
		expect(specifiers("await \\u0061dapterModule('testing');")).toEqual(['#adapter/testing']);
		expect(specifiers("export *\nfrom\n'other';")).toEqual(['other']);
		expect(specifiers([
			"import a from 'one';",
			"import 'two';",
			"export { b } from 'three';",
			"export * from 'four';",
			"const c = await import('five');",
			"await adapterModule('testing');",
			"await preload('subscriptions', 'testing');",
			"import e from '#adapter-module/testing';",
			"const f = require('svelte-adapter-uws/testing');",
			'const d = await import(name);',
			"// import e from 'six';"
		].join('\n'))).toEqual(['one', 'two', 'three', 'four', 'five', '#adapter/testing', '#adapter/subscriptions', '#adapter/testing', '#adapter/testing', 'svelte-adapter-uws/testing']);
	});

	it('is loaded by the mocks and simulator and unreachable from production imports', () => {
		const graph = importGraph();
		const loaders = [...graph].filter(([, node]) => node.direct).map(([file]) => shown(file)).sort();
		expect(loaders).toEqual(['sim.js', 'testing/index.js']);
		const offenders = [];
		for (const file of graph.keys()) {
			if (mayLoadIt(file)) continue;
			const chain = pathToEntry(graph, file);
			if (chain) offenders.push(chain.map(shown).join(' -> '));
		}
		expect(offenders).toEqual([]);
		const { exports: entries } = JSON.parse(readFileSync(new URL('../../package.json', import.meta.url), 'utf8'));
		const targets = (value) => typeof value === 'string' ? [value] : Object.values(value).flatMap(targets);
		const pointing = Object.keys(entries).filter((entry) => targets(entries[entry]).some((target) => mayLoadIt(path.resolve(srcDir, '..', target)) && !target.endsWith('.d.ts')));
		expect(pointing.sort()).toEqual(['./sim', './testing']);
	}, 30_000);

	it('finishes every adapter import before a public entry loads its implementation', () => {
		const graph = importGraph();
		/** The adapter entries the modules reached from `file` read while they load. */
		const read = (file, seen = new Set(), names = new Set()) => {
			if (seen.has(file)) return names;
			seen.add(file);
			for (const next of graph.get(file)?.local ?? []) read(next, seen, names);
			for (const specifier of specifiers(readFileSync(file, 'utf8').replace(/adapterModule\(/g, 'other('))) if (specifier.startsWith('#adapter/')) names.add(specifier);
			return names;
		};
		for (const file of graph.keys()) {
			if (path.dirname(file) !== entryDir) continue;
			const { adapter, local } = graph.get(file);
			const needed = new Set(local.flatMap((next) => [...read(next)]));
			expect(adapter.toSorted(), shown(file)).toEqual([...needed].sort());
		}
	}, 30_000);
});

let uWS;
try {
	uWS = (await import('svelte-adapter-uws/internal/native')).default;
} catch {
	uWS = null;
}

(uWS ? describe : describe.skip)('the connection registry on a real adapter connection', () => {
	/** @type {Array<() => unknown>} */
	const cleanups = [];
	afterEach(async () => {
		for (const fn of cleanups.splice(0).reverse()) {
			try { await fn(); } catch { /* already closed */ }
		}
	});

	it('registers the session id the adapter stamped on the connection', async () => {
		const { WebSocket } = await import('ws');
		const client = mockRedisClient('entry:');
		const registry = createConnectionRegistry(client, { identify: () => 'user-a', heartbeat: 60000, ttlSeconds: 90 });
		/** Settles with the stamped id once the registry has taken the connection, or with its failure. */
		let settleOpen;
		const registered = new Promise((resolve, reject) => { settleOpen = { resolve, reject }; });
		let released;
		const closed = new Promise((resolve) => { released = resolve; });
		const server = await createTestServer({
			handler: {
				open: async (ws, ctx) => {
					// Read while the socket is certainly open, before anything is awaited.
					const stamped = ws.getUserData()[WS_SESSION_ID];
					try {
						await registry.hooks.open(ws, ctx);
						settleOpen.resolve(stamped);
					} catch (error) {
						settleOpen.reject(error);
					}
				},
				close: async (ws, ctx) => {
					try { await registry.hooks.close(ws, ctx); } finally { released(); }
				}
			}
		});
		// Last resort for a failed run; the passing path lets the connection go
		// below. Run in reverse: the server closes, and its connections with it,
		// before the registry is destroyed.
		cleanups.push(() => registry.destroy(), () => server.close());
		const socket = new WebSocket(server.wsUrl);
		socket.on('error', () => {});
		await new Promise((resolve, reject) => {
			socket.once('open', resolve);
			socket.once('error', reject);
		});

		const stamped = await registered;
		expect(typeof stamped).toBe('string');
		expect(stamped.length).toBeGreaterThan(0);
		const entry = await registry.lookup('user-a');
		expect(entry).toMatchObject({ instanceId: registry.instanceId, sessionId: stamped });

		// The registry lets the connection go before it is destroyed, and the
		// server closes with no connection left.
		socket.close();
		await closed;
		expect(await registry.lookup('user-a')).toBeNull();
	});
});

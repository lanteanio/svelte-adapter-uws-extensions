import { readdirSync, readFileSync } from 'node:fs';
import { dirname, join, relative, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { parse } from 'acorn';
import { EXTENSIONS_ERROR_IDS, EXTENSIONS_ERROR_REGISTRY } from '../src/error-registry.js';

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const sourceRoot = join(root, 'src');

/** Console methods that print a failure. */
const FAILURE_METHODS = new Set(['warn', 'error']);

const ENTRY_BY_ID = new Map(EXTENSIONS_ERROR_REGISTRY.map((entry) => [entry.id, entry]));

function jsFiles(dir) {
	return readdirSync(dir, { withFileTypes: true }).flatMap((entry) => {
		const path = join(dir, entry.name);
		return entry.isDirectory() ? jsFiles(path) : entry.name.endsWith('.js') ? [path] : [];
	});
}

/** Path under `src`, in the one spelling both maps are keyed by. */
function relPath(path) {
	return relative(sourceRoot, path).split(String.fromCharCode(92)).join('/');
}

function walk(node, visit) {
	if (!node || typeof node !== 'object') return;
	visit(node);
	for (const value of Object.values(node)) {
		if (Array.isArray(value)) for (const child of value) walk(child, visit);
		else if (value && typeof value === 'object' && typeof value.type === 'string') walk(value, visit);
	}
}

/** A console failure method, under any spelling this gate follows. */
const SOLE_CONSOLE = new Set(['console']);

function consoleMethod(node, consoleObjectNames = SOLE_CONSOLE) {
	if (node?.type !== 'MemberExpression') return null;
	const object = node.object;
	// `console.error`, and `globalThis.console.error` / `globalThis['console'].error`.
	const isConsole = (object?.type === 'Identifier' && consoleObjectNames.has(object.name)) ||
		(object?.type === 'MemberExpression' &&
			(object.property?.name === 'console' ||
				(object.computed && object.property?.type === 'Literal' && object.property.value === 'console')));
	if (!isConsole) return null;
	const method = node.computed
		? (node.property?.type === 'Literal' ? node.property.value : null)
		: node.property?.name;
	return typeof method === 'string' && FAILURE_METHODS.has(method) ? method : null;
}

/** The id an `extensionsConsoleLine(...)` call names, or null when it is not that call. */
function consoleLineId(node) {
	if (node?.type !== 'CallExpression' || node.callee?.type !== 'Identifier' ||
		node.callee.name !== 'extensionsConsoleLine') return null;
	const first = node.arguments[0];
	if (first?.type === 'MemberExpression' && first.object?.name === 'EXTENSIONS_ERROR_IDS' && !first.computed) {
		return { key: first.property?.name, id: EXTENSIONS_ERROR_IDS[first.property?.name] };
	}
	if (first?.type === 'Literal' && typeof first.value === 'string') return { key: first.value, id: first.value };
	return { key: null, id: null };
}

export function auditConsoleFailures(source, rel) {
	const ast = parse(source, { ecmaVersion: 'latest', sourceType: 'module', locations: true });
	const failures = [];
	let indexed = 0;

	// Printers that ARE a console failure method under another name. A module
	// that takes `log = console.error` as an injectable default, so a test can
	// capture its output, prints through a call this walk would otherwise not
	// recognise. The bindings are
	// collected first, then their calls are classified exactly like a direct
	// one, so the indirection buys testability and not an exemption.
	/** @type {Map<string, string>} name -> method */
	const aliases = new Map();
	/** `console.error`, and `console.error.bind(console)` - the same printer. */
	const boundConsoleMethod = (node, objects) => consoleMethod(node, objects) ??
		(node?.type === 'CallExpression' && node.callee?.type === 'MemberExpression' &&
			node.callee.property?.name === 'bind' ? consoleMethod(node.callee.object, objects) : null);
	// Bindings of the console OBJECT, so `const c = console; c.error(...)` is
	// the same call under another name.
	const consoleObjects = new Set(['console']);
	walk(ast, (node) => {
		if (node.type === 'VariableDeclarator' && node.id?.type === 'Identifier' &&
			(node.init?.name === 'console' || consoleObjects.has(node.init?.name))) {
			consoleObjects.add(node.id.name);
		}
	});
	walk(ast, (node) => {
		if (node.type === 'VariableDeclarator' && node.id?.type === 'Identifier') {
			const method = boundConsoleMethod(node.init, consoleObjects);
			if (method) aliases.set(node.id.name, method);
		}
		// `const { error } = console` / `const { error: fail } = console`
		if (node.type === 'VariableDeclarator' && node.id?.type === 'ObjectPattern' &&
			consoleObjects.has(node.init?.name)) {
			for (const prop of node.id.properties) {
				const from = prop.key?.name;
				const to = prop.value?.type === 'Identifier' ? prop.value.name : null;
				if (to !== null && FAILURE_METHODS.has(from)) aliases.set(to, from);
			}
		}
		// A default: `{ log = console.error } = options`, or a parameter default.
		if (node.type === 'AssignmentPattern' && node.left?.type === 'Identifier') {
			const method = boundConsoleMethod(node.right, consoleObjects);
			if (method) aliases.set(node.left.name, method);
		}
		// A later assignment to an already-declared binding.
		if (node.type === 'AssignmentExpression' && node.left?.type === 'Identifier') {
			const method = boundConsoleMethod(node.right, consoleObjects);
			if (method) aliases.set(node.left.name, method);
		}
	});

	walk(ast, (node) => {
		if (node.type !== 'CallExpression') return;
		const method = consoleMethod(node.callee, consoleObjects) ?? aliases.get(node.callee?.name);
		if (!method) return;
		const printer = node.callee?.type === 'Identifier' ? node.callee.name + '() (console.' + method + ' alias)' : 'console.' + method;
		const first = node.arguments[0];

		const named = consoleLineId(first);
		if (named !== null) {
			// The call SHAPE is not the contract; the id is. A dangling id makes
			// extensionsConsoleLine throw at the moment the failure it was meant to
			// report happens - inside a catch block, where the throw replaces the
			// recovery that catch was performing.
			const entry = named.id === null ? undefined : ENTRY_BY_ID.get(named.id);
			if (entry === undefined) {
				failures.push(`src/${rel}:${node.loc.start.line}: ${printer} prints through extensionsConsoleLine with ` +
					`${named.key === null ? 'a computed id' : 'EXTENSIONS_ERROR_IDS.' + named.key}, which is not a registry entry.\n` +
					'    extensionsConsoleLine throws on an unknown id, so this would replace the failure with a TypeError.');
				return;
			}
			if (entry.emission !== 'console') {
				failures.push(`src/${rel}:${node.loc.start.line}: ${printer} prints ${entry.id}, whose emission is ` +
					`"${entry.emission}" rather than "console"; extensionsConsoleLine refuses it at runtime.`);
				return;
			}
			// A warn-level line indexed as an error (or the reverse) misfiles
			// wherever severity routes, and the reference then describes the
			// failure at an urgency the log does not carry.
			const expected = method === 'warn' ? 'warn' : 'error';
			if (entry.severity !== expected && !(method === 'error' && entry.severity === 'fatal')) {
				failures.push(`src/${rel}:${node.loc.start.line}: ${printer} prints ${entry.id}, whose registry severity is ` +
					`"${entry.severity}"; a console.${method} line is severity "${expected}".`);
				return;
			}
			indexed++;
		}
	});
	return { indexed, failures };
}

export function auditRuntimeConsoleFailures() {
	const failures = [];
	let indexed = 0;
	for (const path of jsFiles(sourceRoot)) {
		const result = auditConsoleFailures(readFileSync(path, 'utf8'), relPath(path));
		indexed += result.indexed;
		failures.push(...result.failures);
	}
	return { indexed, failures };
}

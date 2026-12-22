// Internal circuit-breaker admissions go through guardBreaker() so every call
// site has a release function for early returns, validation errors and
// cancellations. This scan flags member access and destructuring with a
// literal guard name outside shared/breaker-admission.js. The view in
// shared/breaker-containment.js only forwards the call.

import { describe, it, expect } from 'vitest';
import { readFileSync, readdirSync, statSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import * as acorn from 'acorn';

const srcDir = fileURLToPath(new URL('../../src', import.meta.url));
const ALLOWED = new Set([
	path.join(srcDir, 'shared', 'breaker-admission.js'),
	path.join(srcDir, 'shared', 'breaker-containment.js')
]);
const EXCLUDED = [
	path.join(srcDir, 'testing'),
	path.join(srcDir, 'sim.js')
];

function sourceFiles(dir) {
	const out = [];
	for (const name of readdirSync(dir)) {
		const full = path.join(dir, name);
		if (EXCLUDED.some((x) => full === x || full.startsWith(x + path.sep))) continue;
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

function isStaticGuardKey(node, computed) {
	if (node.type === 'Literal') return node.value === 'guard';
	if (!computed) return node.type === 'Identifier' && node.name === 'guard';
	if (node.type === 'TemplateLiteral' && node.expressions.length === 0) {
		return node.quasis[0]?.value?.cooked === 'guard';
	}
	return false;
}

function failuresIn(source, label) {
	// A string or template key can contain an escape or line continuation.
	if (!source.includes('guard') && !source.includes('\\')) return [];
	const ast = acorn.parse(source, { ecmaVersion: 'latest', sourceType: 'module', allowHashBang: true, locations: true });
	const failures = [];
	const report = (node, reason) => {
		const snippet = source.slice(node.start, node.end).replace(/\s+/g, ' ').slice(0, 110);
		failures.push(`${label}:${node.loc.start.line} ${reason}: ${snippet}`);
	};
	walk(ast, (node) => {
		if (node.type === 'MemberExpression' && isStaticGuardKey(node.property, node.computed)) {
			report(node, 'direct guard member access');
		} else if (node.type === 'ObjectPattern') {
			for (const prop of node.properties) {
				if (prop.type === 'Property' && isStaticGuardKey(prop.key, prop.computed)) {
					report(prop, 'direct guard destructuring');
				}
			}
		}
	});
	return failures;
}

describe('breaker guard sites in src', () => {
	it('uses guardBreaker() everywhere outside shared/breaker-admission.js', () => {
		const failures = [];
		let files = 0;
		for (const file of sourceFiles(srcDir)) {
			if (ALLOWED.has(file)) continue;
			files++;
			failures.push(...failuresIn(readFileSync(file, 'utf8'), path.relative(srcDir, file)));
		}
		expect(files).toBeGreaterThan(90);
		expect(failures).toEqual([]);
	}, 30_000);

	it('the scan itself catches direct guard() forms, aliases, and destructuring while allowing guardBreaker()', () => {
		const bad = (code) => failuresIn(code, 'synthetic').length;
		expect(bad('b.guard();')).toBe(1);
		expect(bad('b.\\u0067uard();')).toBe(1);
		expect(bad("b['g\\x75ard']();")).toBe(1);
		expect(bad("b['gu\\\nard']();")).toBe(1);
		expect(bad('b?.guard();')).toBe(1);
		expect(bad('(b?.guard)();')).toBe(1);
		expect(bad('breaker.guard(key);')).toBe(1);
		expect(bad('this.breaker?.guard(k);')).toBe(1);
		expect(bad("b['guard']();")).toBe(1);
		expect(bad('b[`guard`]();')).toBe(1);
		expect(bad('b.guard.call(b);')).toBe(1);
		expect(bad('b.guard.apply(b, []);')).toBe(1);
		expect(bad('b.guard.bind(b);')).toBe(1);
		expect(bad('const g = b.guard; g();')).toBe(1);
		expect(bad('const { guard } = b; guard();')).toBe(1);
		expect(bad('const { guard: g } = b; g();')).toBe(1);
		expect(bad("const { 'guard': g } = b; g();")).toBe(1);
		expect(bad('const { "guard": g } = b; g();')).toBe(1);
		expect(bad('function f({ guard }) { guard(); }')).toBe(1);
		expect(bad('const release = guardBreaker(b); release();')).toBe(0);
		expect(bad('const obj = { guard(key) { return () => {}; } };')).toBe(0);
	});
});

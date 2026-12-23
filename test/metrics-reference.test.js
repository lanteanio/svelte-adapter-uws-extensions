// The metrics that src/ registers and the ones the guides name are the same.
import { readFileSync, readdirSync } from 'node:fs';
import { parse } from 'acorn';
import { describe, expect, it } from 'vitest';
import { BACKGROUND_METRICS } from '../src/shared/background-metrics.js';

const ROOT = new URL('../', import.meta.url);
const files = (dir, ending) => readdirSync(new URL(dir, ROOT), { recursive: true })
	.map(name => dir + String(name).replaceAll('\\', '/')).filter(name => name.endsWith(ending)).sort();
const read = path => readFileSync(new URL(path, ROOT), 'utf8');

// Files that put the name together at run time, with every name they register.
const BUSES = ['pubsub', 'sharded_pubsub'];
const buses = (type, suffix, ...labels) => BUSES.map(bus => [bus + suffix, type, labels]);
const COMPOSED = {
	'src/redis/_relay-metrics.js': [...buses('counter', '_relay_attempts_total', 'outcome'), ...buses('counter', '_messages_local_only_total', 'reason'), ...buses('histogram', '_relay_duration_seconds')],
	'src/redis/_relay-queue.js': [...buses('gauge', '_relay_queue_envelopes', 'state'), ...buses('gauge', '_relay_queue_bytes', 'state'), ...buses('gauge', '_relay_oldest_age_seconds')],
	'src/shared/input-drops.js': ['replay', 'cursor'].map(prefix => [prefix + '_input_dropped_total', 'counter', ['reason', 'stage']]),
	'src/shared/background-metrics.js': Object.values(BACKGROUND_METRICS).map(({ name, type, labelNames }) => [name, type, [...labelNames]])
};
// Labels that depend on an option.
const OPTIONAL_LABELS = {
	ws_connection_duration_seconds: ['outcome'],
	ratelimit_allowed_total: ['tenant_id'],
	ratelimit_denied_total: ['tenant_id'],
	ratelimit_bans_total: ['tenant_id']
};

function* nodes(node) {
	if (!node || typeof node !== 'object') return;
	if (Array.isArray(node)) { for (const entry of node) yield* nodes(entry); return; }
	if (typeof node.type === 'string') yield node;
	for (const key in node) if (key !== 'type') yield* nodes(node[key]);
}

/** Every name with its type and labels. Labels are null when they are no literal. */
function registered() {
	const metrics = new Map(), composed = new Set();
	const add = (name, type, labels, path) => {
		const known = metrics.get(name);
		if (known) expect({ type, labels }, path + ' registers ' + name + ' in another way').toEqual(known);
		else metrics.set(name, { type, labels });
	};
	for (const path of files('src/', '.js')) {
		const tree = parse(read(path), { ecmaVersion: 'latest', sourceType: 'module' });
		const constants = new Map();
		for (const node of nodes(tree)) if (node.type === 'VariableDeclarator' && node.init?.type === 'Literal') constants.set(node.id.name, node.init.value);
		const text = node => node?.type === 'Literal' ? node.value : node?.type === 'Identifier' ? constants.get(node.name) : undefined;
		for (const node of nodes(tree)) {
			if (node.type !== 'CallExpression' || node.callee.type !== 'MemberExpression' || !['counter', 'gauge', 'histogram'].includes(node.callee.property.name)) continue;
			// A registry that forwards to another one passes on what it was given.
			if (path.startsWith('src/prometheus/index.js') && text(node.arguments[0]) === undefined) continue;
			const name = text(node.arguments[0]);
			if (typeof name !== 'string') { composed.add(path); continue; }
			const labels = node.arguments[2];
			add(name, node.callee.property.name, !labels ? [] : labels.type === 'ArrayExpression' ? labels.elements.map(text) : null, path);
		}
	}
	expect([...composed].sort()).toEqual(Object.keys(COMPOSED).sort());
	for (const [path, list] of Object.entries(COMPOSED)) for (const [name, type, labels] of list) add(name, type, labels, path);
	return metrics;
}

/** The rows of every table that starts with a metric. */
function* documented() {
	for (const path of files('docs/', '.md')) {
		let columns = null;
		for (const line of read(path).split(/\r?\n/)) {
			if (!line.startsWith('|')) { columns = null; continue; }
			// A label value can hold a |, inside backticks.
			const cells = line.replace(/`[^`]*`/g, code => code.replaceAll('|', '/')).split('|').slice(1, -1).map(cell => cell.trim());
			if (columns === null) { columns = cells; continue; }
			if (!/^(Metric|Counter)$/.test(columns[0]) || /^:?-+/.test(cells[0])) continue;
			const cell = /^`([a-z_<>]+)(?:\{([^}]*)\})?`$/.exec(cells[0]);
			expect(cell, path + ': ' + line).not.toBeNull();
			const row = {
				path,
				type: cells[columns.indexOf('Type')]?.toLowerCase(),
				labels: cell[2]?.split(',').map(label => label.split('=')[0].trim())
			};
			const column = cells[columns.indexOf('Labels')];
			if (column !== undefined) row.labels = [...column.split(':')[0].matchAll(/`([a-z_]+)`/g)].map(match => match[1]);
			for (const name of cell[1].startsWith('<bus>') ? BUSES.map(bus => cell[1].replace('<bus>', bus)) : [cell[1]]) yield { ...row, name };
		}
	}
}

describe('metrics in the guides', () => {
	const metrics = registered();

	it('names every metric the package registers', () => {
		const pages = files('docs/', '.md').map(read).join('\n').replace(/<bus>_\w+/g, name => BUSES.map(bus => name.replace('<bus>', bus)).join(' '));
		expect(metrics.size).toBeGreaterThan(130);
		expect([...metrics.keys()].filter(name => !new RegExp('\\b' + name + '\\b').test(pages))).toEqual([]);
	});

	it('shows type and labels as they are registered, and no metric that does not exist', () => {
		const rows = [...documented()];
		expect(rows.length).toBeGreaterThan(100);
		for (const { path, name, type, labels } of rows) {
			const metric = metrics.get(name), where = path + ': ' + name;
			expect(metric, where + ' is not registered').toBeDefined();
			if (type !== undefined) expect(type, where).toBe(metric.type);
			if (metric.labels !== null) expect((labels ?? []).toSorted().join(), where).toBe(metric.labels.toSorted().join());
		}
		expect([...metrics].filter(([, { labels }]) => labels === null).map(([name]) => name).sort()).toEqual(Object.keys(OPTIONAL_LABELS).sort());
		for (const [name, labels] of Object.entries(OPTIONAL_LABELS)) {
			for (const row of rows) if (row.name === name) expect((row.labels ?? []).filter(label => !labels.includes(label)), name).toEqual([]);
		}
	});

	it('links every page with a table of metrics from the reference', () => {
		const reference = read('docs/reference/metrics.md');
		const pages = new Set([...documented()].map(row => row.path).filter(path => path !== 'docs/reference/metrics.md'));
		expect(pages.size).toBeGreaterThan(8);
		expect([...pages].filter(path => !reference.includes('(' + path.replace('docs/', '../')))).toEqual([]);
	});
});

import { isMain } from './is-main.js';
import { appendFileSync, readFileSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import semver from 'semver';

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const read = path => readFileSync(resolve(root, path), 'utf8');
export const support = JSON.parse(read('test/support-matrix.json'));
export const pkg = JSON.parse(read('package.json'));
const SERVICES = ['redis', 'valkey', 'postgres', 'pgbouncer'];

export function nodeVersions(table, manifest) {
	const floor = semver.minVersion(manifest.engines.node)?.major;
	const majors = new Set(table.node.lines.map(line => line.major));
	const newest = Math.max(...majors);
	// Include any additional supported releases recorded alongside the even lines.
	for (let major = floor + floor % 2; major <= newest; major += 2) majors.add(major);
	return [...majors].sort((a, b) => a - b).map(major => major + '.x');
}

export function unitMatrix(table, manifest) {
	return { include: [{ node: table.baselineNode }, ...nodeVersions(table, manifest).map(node => ({ node }))] };
}

export function integrationMatrix(table, manifest, nightly = false) {
	const nodes = nightly ? nodeVersions(table, manifest) : [table.baselineNode];
	const profiles = nightly ? ['locked', 'floor', 'latest'] : ['locked'];
	const include = [];
	for (const node of nodes) for (const client of profiles) {
		for (const service of SERVICES) for (const version of table.services[service].lines) {
			const postgres = service === 'pgbouncer' ? table.services.postgres.lines.filter(line => Number(line.line) >= 16) : [null];
			for (const upstream of postgres) include.push({
				node, client, service, line: version.line, image: version.image,
				postgresImage: upstream?.image ?? '', postgresLine: upstream?.line ?? '',
				mode: service === 'postgres' && Number(version.line) < 16 ? 'reject' : 'full'
			});
		}
	}
	return { include };
}

export function validateSupport(table, manifest) {
	const errors = [];
	if (!semver.valid(table.baselineNode) || !semver.satisfies(table.baselineNode, manifest.engines.node) || !table.node.lines.some(line => line.major === semver.major(table.baselineNode))) errors.push('pinned baseline does not satisfy engines.node');
	const nodes = table.node.lines.map(line => line.major + '.x');
	if (JSON.stringify(nodes) !== JSON.stringify(nodeVersions(table, manifest))) errors.push('Node lines do not cover every supported even major from engines.node');
	if (JSON.stringify(Object.keys(table.services).sort()) !== JSON.stringify([...SERVICES].sort())) errors.push('service inventory must cover Redis, Valkey, PostgreSQL and PgBouncer');
	for (const [service, policy] of Object.entries(table.services)) {
		if (!/^https:\/\//.test(policy.source)) errors.push(service + ' needs an upstream source');
		if (!policy.lines.length) errors.push(service + ' has no supported lines');
		const seen = new Set();
		for (const line of policy.lines) {
			if (seen.has(line.line)) errors.push(service + ' has duplicate line ' + line.line);
			seen.add(line.line);
			if (!/^[a-z0-9/.-]+:[a-z0-9.-]+@sha256:[a-f0-9]{64}$/.test(line.image)) errors.push(service + ' ' + line.line + ' image is not digest-pinned');
			const tag = line.image.split(':')[1]?.replace(/^v/, '').split('-')[0];
			if (!(tag === line.line || tag?.startsWith(line.line + '.'))) errors.push(service + ' image does not match line ' + line.line);
		}
	}
	for (const [name, client] of Object.entries(table.clients)) {
		if (!semver.minVersion(manifest[client.section]?.[name] ?? '')) errors.push(name + ' has no declared range floor');
		if (!['latest', 'range'].includes(client.latest)) errors.push(name + ' has no latest policy');
	}
	if (JSON.stringify(Object.keys(table.clients).sort()) !== JSON.stringify(['ioredis', 'pg', 'svelte-adapter-uws'])) errors.push('client inventory is incomplete');
	return errors;
}

export function validateCoverage(table, manifest, unit, integration, nightly = true) {
	const errors = [];
	const unitNodes = unit.include.map(row => row.node);
	const expectedUnit = [table.baselineNode, ...nodeVersions(table, manifest)];
	if (unitNodes.length !== expectedUnit.length || unitNodes.some(node => !expectedUnit.includes(node)) || new Set(unitNodes).size !== unitNodes.length) errors.push('unit matrix contains unrecorded or duplicate Node versions');
	for (const node of [table.baselineNode, ...nodeVersions(table, manifest)]) if (!unitNodes.includes(node)) errors.push('missing unit Node ' + node);
	const nodes = nightly ? nodeVersions(table, manifest) : [table.baselineNode];
	const profiles = nightly ? ['locked', 'floor', 'latest'] : ['locked'];
	const covered = new Set();
	for (const [service, policy] of Object.entries(table.services)) for (const line of policy.lines) {
		const mode = service === 'postgres' && Number(line.line) < 16 ? 'reject' : 'full';
		const postgres = service === 'pgbouncer' ? table.services.postgres.lines.filter(version => Number(version.line) >= 16) : [null];
		for (const node of nodes) for (const client of profiles) {
			const rows = integration.include.filter(row => row.service === service && row.line === line.line && row.node === node && row.client === client && row.image === line.image);
			for (const version of postgres) {
				const matches = rows.filter(row => row.postgresImage === (version?.image ?? '') && row.postgresLine === (version?.line ?? '') && row.mode === mode);
				if (matches.length !== 1) errors.push('missing or duplicate service combination: ' + [service, line.line, node, client, version?.line].join('/'));
				for (const row of matches) covered.add(row);
			}
		}
	}
	if (integration.include.some(row => !covered.has(row))) errors.push('unrecorded service combination');
	if (integration.include.length > 256) errors.push('service matrix exceeds GitHub job limit');
	return errors;
}

function main() {
	const unit = unitMatrix(support, pkg);
	const push = integrationMatrix(support, pkg);
	const nightly = integrationMatrix(support, pkg, true);
	const errors = [
		...validateSupport(support, pkg),
		...validateCoverage(support, pkg, unit, push, false),
		...validateCoverage(support, pkg, unit, nightly)
	];
	if (errors.length) throw new Error(errors.join('\n'));
	if (process.argv.includes('--outputs')) {
		if (!process.env.GITHUB_OUTPUT) throw new Error('GITHUB_OUTPUT is required');
		const integration = ['schedule', 'workflow_dispatch'].includes(process.env.GITHUB_EVENT_NAME) ? nightly : push;
		appendFileSync(process.env.GITHUB_OUTPUT, 'unit=' + JSON.stringify(unit) + '\nintegration=' + JSON.stringify(integration) + '\n');
	}
	console.log('check-ci-support: Node/client/service coverage and digest pins verified');
}
if (isMain(import.meta)) {
	try { main(); } catch (error) { console.error(error.message); process.exitCode = 1; }
}

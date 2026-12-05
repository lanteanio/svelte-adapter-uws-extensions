import { appendFileSync, readFileSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import semver from 'semver';
import { parse } from 'yaml';

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const read = path => readFileSync(resolve(root, path), 'utf8');
export const support = JSON.parse(read('test/support-matrix.json'));
export const pkg = JSON.parse(read('package.json'));
const SERVICES = ['redis', 'valkey', 'postgres', 'pgbouncer'];
export const LANES = {
	redis: 'npm run verify:redis && npm run verify:cluster',
	valkey: 'npm run verify:valkey && npm run verify:valkey-cluster',
	postgres: 'npm run verify:postgres',
	pgbouncer: 'npm run verify:pgbouncer'
};

export function nodeVersions(table, manifest) {
	const floor = semver.minVersion(manifest.engines.node)?.major;
	const newest = Math.max(...table.node.lines.map(line => line.major));
	const versions = [];
	for (let major = floor + floor % 2; major <= newest; major += 2) versions.push(major + '.x');
	return versions;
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

export function validateSupport(table, manifest, now = new Date()) {
	const errors = [];
	const today = now.toISOString().slice(0, 10);
	const date = value => typeof value === 'string' && /^\d{4}-\d{2}-\d{2}$/.test(value) && !Number.isNaN(Date.parse(value));
	if (!date(table.reviewedOn) || !date(table.reviewBy) || table.reviewBy < table.reviewedOn || table.reviewedOn > today || today > table.reviewBy) errors.push('support table is stale or has invalid review dates');
	if (Date.parse(table.reviewBy) - Date.parse(table.reviewedOn) > 32 * 86400000) errors.push('support table review interval exceeds 32 days');
	if (!semver.valid(table.baselineNode) || !semver.satisfies(table.baselineNode, manifest.engines.node) || !table.node.lines.some(line => line.major === semver.major(table.baselineNode))) errors.push('pinned baseline does not satisfy engines.node');
	const nodes = table.node.lines.map(line => line.major + '.x');
	if (JSON.stringify(nodes) !== JSON.stringify(nodeVersions(table, manifest))) errors.push('Node lines do not cover every supported even major from engines.node');
	for (const line of table.node.lines) if (!date(line.eol) || today >= line.eol) errors.push('Node ' + line.major + ' is EOL or has no EOL date');
	if (JSON.stringify(Object.keys(table.services).sort()) !== JSON.stringify([...SERVICES].sort())) errors.push('service inventory must cover Redis, Valkey, PostgreSQL and PgBouncer');
	for (const [service, policy] of Object.entries(table.services)) {
		if (!/^https:\/\//.test(policy.source)) errors.push(service + ' needs an upstream source');
		if (!policy.lines.length) errors.push(service + ' has no supported lines');
		const seen = new Set();
		for (const line of policy.lines) {
			if (seen.has(line.line)) errors.push(service + ' has duplicate line ' + line.line);
			seen.add(line.line);
			if (line.eol === null) {
				if (!policy.undatedEol) errors.push(service + ' ' + line.line + ' needs an explicit undated EOL policy');
			} else if (!date(line.eol) || today >= line.eol) errors.push(service + ' ' + line.line + ' is EOL or has an invalid EOL');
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

export function supportDocBlocks(table, manifest) {
	return {
		floors: 'CI tests the declared client floors ' + Object.entries(table.clients).map(([name, policy]) =>
			name + '@' + semver.minVersion(manifest[policy.section][name]).version).join(', ') + '.',
		nodes: ['| Node | Upstream EOL |', '| --- | --- |', ...table.node.lines.map(line => '| ' + line.major + ' | ' + line.eol + ' |')].join('\n'),
		servers: ['| Service | Upstream-supported line | Upstream EOL |', '| --- | --- | --- |', ...Object.entries(table.services).flatMap(([name, policy]) => policy.lines.map(line => '| ' + name + ' | ' + line.line + ' | ' + (line.eol ?? 'Not announced') + ' |'))].join('\n'),
		coverage: 'Review: ' + table.reviewedOn + '; due: ' + table.reviewBy + '. Pinned Node: ' + table.baselineNode + '. Pull-request service jobs: ' + integrationMatrix(table, manifest).include.length + '; scheduled service jobs: ' + integrationMatrix(table, manifest, true).include.length + '.'
	};
}

export function validateSupportDocs(table, manifest, source) {
	const errors = [];
	for (const [name, body] of Object.entries(supportDocBlocks(table, manifest))) {
		const expected = '<!-- ci-' + name + ':start -->\n' + body + '\n<!-- ci-' + name + ':end -->';
		if (!source.includes(expected)) errors.push('CI support documentation is stale: ' + name);
	}
	return errors;
}

export function validateWorkflows(verify, integration) {
	const errors = [];
	for (const [name, workflow] of [['verify', verify], ['integration', integration]]) {
		const producer = workflow.jobs?.support;
		if (Object.hasOwn(producer ?? {}, 'if') || Object.hasOwn(producer ?? {}, 'continue-on-error')) errors.push(name + ' support producer must be required');
		if (!producer?.steps?.some(step => step.id === 'matrix' && step.run === 'node scripts/check-ci-support.js --outputs' && !Object.hasOwn(step, 'if') && !Object.hasOwn(step, 'continue-on-error'))) errors.push(name + ' has no required support guard and matrix producer');
		if (producer?.outputs?.unit !== '${{ steps.matrix.outputs.unit }}' || producer?.outputs?.integration !== '${{ steps.matrix.outputs.integration }}') errors.push(name + ' does not expose generated matrices');
		if (!Object.hasOwn(workflow.on ?? {}, 'push') || !Object.hasOwn(workflow.on ?? {}, 'pull_request')) errors.push(name + ' must run on push and pull_request');
	}
	const suite = verify.jobs?.suite;
	if (suite?.needs !== 'support' || suite?.strategy?.matrix !== '${{ fromJSON(needs.support.outputs.unit) }}' || suite?.strategy?.['fail-fast'] !== false) errors.push('unit suite must use the generated Node matrix without canceling other versions');
	if (!suite?.steps?.some(step => step.run === 'npm run verify:pr' && !Object.hasOwn(step, 'if') && !Object.hasOwn(step, 'continue-on-error'))) errors.push('unit matrix must run the full suite');
	const ntp = integration.jobs?.ntp;
	if (ntp?.needs !== 'support' || ntp?.strategy?.matrix !== '${{ fromJSON(needs.support.outputs.unit) }}' || ntp?.strategy?.['fail-fast'] !== false) errors.push('NTP must use the generated Node matrix');
	if (!ntp?.steps?.some(step => step.run === 'npm run verify:ntp' && !Object.hasOwn(step, 'if') && !Object.hasOwn(step, 'continue-on-error'))) errors.push('NTP matrix must run the loopback integration suite');
	const backend = integration.jobs?.backend;
	if (backend?.needs !== 'support' || backend?.strategy?.matrix !== '${{ fromJSON(needs.support.outputs.integration) }}') errors.push('backend job must use the generated service matrix');
	if (backend?.strategy?.['fail-fast'] !== false) errors.push('backend jobs must not cancel other combinations');
	if (!integration.on?.schedule?.length || !Object.hasOwn(integration.on ?? {}, 'workflow_dispatch')) errors.push('service cross-product needs scheduled and manual triggers');
	for (const job of [suite, backend, ntp]) {
		if (job?.['runs-on'] !== 'ubuntu-24.04' || Object.hasOwn(job ?? {}, 'if') || Object.hasOwn(job ?? {}, 'continue-on-error')) errors.push('matrix jobs must be required on Linux');
		if (!job?.steps?.some(step => step.uses?.startsWith('actions/setup-node@') &&
			step.with?.['node-version'] === '${{ matrix.node }}' && step.with['check-latest'] === "${{ endsWith(matrix.node, '.x') }}" &&
			!Object.hasOwn(step, 'if') && !Object.hasOwn(step, 'continue-on-error'))) errors.push('matrix must install pinned Node versions and resolve major ranges to the latest patch');
	}
	for (const [service, command] of Object.entries(LANES)) {
		if (!backend?.steps?.some(step => step.if === "matrix.service == '" + service + "' && matrix.mode == 'full'" && step.run === command && !Object.hasOwn(step, 'continue-on-error'))) errors.push('missing real-service lane for ' + service);
	}
	if (!backend?.steps?.some(step => step.if === "matrix.mode == 'reject'" && step.run === 'node scripts/check-postgres-floor.js' && !Object.hasOwn(step, 'continue-on-error'))) errors.push('missing real PostgreSQL floor refusal lane');
	if (!backend?.steps?.some(step => step.if === "matrix.client != 'locked'" && step.env?.CLIENT_PROFILE === '${{ matrix.client }}' && step.run === 'node scripts/ci-clients.js "$CLIENT_PROFILE" --install' && !Object.hasOwn(step, 'continue-on-error'))) errors.push('missing floor/latest client install');
	for (const [key, value] of Object.entries({
		INTEGRATION_SERVICE: '${{ matrix.service }}', INTEGRATION_SERVER_LINE: '${{ matrix.line }}',
		INTEGRATION_REDIS_IMAGE: '${{ matrix.image }}', INTEGRATION_VALKEY_IMAGE: '${{ matrix.image }}',
		INTEGRATION_POSTGRES_LINE: '${{ matrix.postgresLine || matrix.line }}', INTEGRATION_POSTGRES_IMAGE: '${{ matrix.postgresImage || matrix.image }}', INTEGRATION_PGBOUNCER_IMAGE: '${{ matrix.image }}'
	})) if (backend?.env?.[key] !== value) errors.push('backend image/version is not wired: ' + key);
	return errors;
}

function main() {
	const unit = unitMatrix(support, pkg);
	const push = integrationMatrix(support, pkg);
	const nightly = integrationMatrix(support, pkg, true);
	const errors = [
		...validateSupport(support, pkg),
		...validateSupportDocs(support, pkg, read('docs/ci-support.md')),
		...validateCoverage(support, pkg, unit, push, false),
		...validateCoverage(support, pkg, unit, nightly),
		...validateWorkflows(parse(read('.github/workflows/verify.yml')), parse(read('.github/workflows/integration.yml')))
	];
	if (errors.length) throw new Error(errors.join('\n'));
	if (process.argv.includes('--outputs')) {
		if (!process.env.GITHUB_OUTPUT) throw new Error('GITHUB_OUTPUT is required');
		const integration = ['schedule', 'workflow_dispatch'].includes(process.env.GITHUB_EVENT_NAME) ? nightly : push;
		appendFileSync(process.env.GITHUB_OUTPUT, 'unit=' + JSON.stringify(unit) + '\nintegration=' + JSON.stringify(integration) + '\n');
	}
	console.log('check-ci-support: current support table, Node/client/service coverage and digest pins verified');
}
if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
	try { main(); } catch (error) { console.error(error.message); process.exitCode = 1; }
}

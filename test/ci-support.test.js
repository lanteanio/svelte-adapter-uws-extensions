import { readFileSync } from 'node:fs';
import { describe, expect, it } from 'vitest';
import { parse } from 'yaml';
import { support, pkg, unitMatrix, integrationMatrix, validateCoverage, validateSupport, validateWorkflows } from '../scripts/check-ci-support.js';
import { clientSpecs } from '../scripts/ci-clients.js';
const read = path => readFileSync(new URL('../' + path, import.meta.url), 'utf8');
const verify = parse(read('.github/workflows/verify.yml'));
const integration = parse(read('.github/workflows/integration.yml'));
const copy = value => structuredClone(value);

describe('supported CI combinations', () => {
	it('covers every declared line and the Node engine floor', () => {
		expect(validateSupport(support, pkg)).toEqual([]);
		expect(validateWorkflows(verify, integration)).toEqual([]);
		const unit = unitMatrix(support, pkg);
		expect(unit.include.map(row => row.node)).toEqual([support.baselineNode, ...support.node.lines.map(line => line.major + '.x')]);
		for (const nightly of [false, true]) expect(validateCoverage(support, pkg, unit, integrationMatrix(support, pkg, nightly), nightly)).toEqual([]);
	});

	it('refuses a removed Node or service combination, even when another profile covers it', () => {
		const unit = unitMatrix(support, pkg);
		const matrix = integrationMatrix(support, pkg, true);
		const obsolete = copy(unit); obsolete.include.push({ node: '20.x' });
		expect(validateCoverage(support, pkg, obsolete, matrix)).toContain('unit matrix contains unrecorded or duplicate Node versions');
		const omitted = unit.include.pop().node;
		expect(validateCoverage(support, pkg, unit, matrix)).toContain('missing unit Node ' + omitted);
		for (let index = 0; index < matrix.include.length; index++) {
			const missing = copy(matrix);
			missing.include.splice(index, 1);
			expect(validateCoverage(support, pkg, unitMatrix(support, pkg), missing).some(error => error.startsWith('missing or duplicate service combination:'))).toBe(true);
		}
	});

	it('refuses missing and unrecorded PgBouncer upstream coordinates', () => {
		const unit = unitMatrix(support, pkg);
		const matrix = integrationMatrix(support, pkg);
		const row = matrix.include.find(candidate => candidate.service === 'pgbouncer');
		const invalid = { ...row, postgresLine: '', postgresImage: row.image };
		expect(validateCoverage(support, pkg, unit, { include: [...matrix.include, invalid] }, false)).toContain('unrecorded service combination');
		row.postgresLine = invalid.postgresLine;
		expect(validateCoverage(support, pkg, unit, matrix, false).some(error => error.startsWith('missing or duplicate service combination:'))).toBe(true);
	});

	it('refuses image substitution and an absent Node major', () => {
		const unpinned = copy(support); unpinned.services.redis.lines[0].image = 'redis:latest';
		expect(validateSupport(unpinned, pkg).some(error => error.includes('not digest-pinned'))).toBe(true);
		const missing = copy(support); missing.node.lines.splice(1, 1);
		expect(validateSupport(missing, pkg).some(error => error.includes('every supported even major'))).toBe(true);
	});

	it('runs declared odd Node lines in both unit and nightly integration jobs', () => {
		const table = copy(support);
		const major = table.node.lines.at(-1).major + 1;
		table.node.lines.push({ major });
		expect(unitMatrix(table, pkg).include.some(row => row.node === major + '.x')).toBe(true);
		expect(integrationMatrix(table, pkg, true).include.some(row => row.node === major + '.x')).toBe(true);
	});

	it('refuses workflows that stop installing or running a generated combination', () => {
		const mutate = fn => { const v = copy(verify), i = copy(integration); fn(v, i); expect(validateWorkflows(v, i).length).toBeGreaterThan(0); };
		mutate(v => { v.on.push = { branches: ['release'] }; });
		mutate((_, i) => { i.on.pull_request = { 'paths-ignore': ['src/**'] }; });
		mutate(v => { v.jobs.suite.strategy.matrix = { node: ['22'] }; });
		mutate((_v, i) => { delete i.on.schedule; });
		mutate((_v, i) => { delete i.jobs.ntp.strategy.matrix; });
		mutate((_v, i) => { i.jobs.ntp.if = false; });
		mutate((_v, i) => { i.jobs.ntp.steps.find(step => step.run === 'npm run verify:ntp').if = false; });
		mutate((_v, i) => { i.jobs.backend.strategy['fail-fast'] = true; });
		mutate(v => { v.jobs.suite.strategy['fail-fast'] = true; });
		mutate(v => { delete v.jobs.suite.steps.find(step => step.uses?.startsWith('actions/setup-node@')).with['check-latest']; });
		mutate((_v, i) => { i.jobs.backend.steps.find(step => step.uses?.startsWith('actions/setup-node@')).with['check-latest'] = false; });
		mutate((_v, i) => { delete i.jobs.ntp.steps.find(step => step.uses?.startsWith('actions/setup-node@')).with['check-latest']; });
		mutate((_v, i) => { delete i.jobs.backend.env.INTEGRATION_REDIS_IMAGE; });
		mutate((_v, i) => { i.jobs.backend.steps = i.jobs.backend.steps.filter(step => !step.run?.includes('ci-clients')); });
		mutate((_v, i) => { i.jobs.backend.steps.find(step => step.run?.includes('verify:valkey-cluster')).run = 'npm run verify:valkey'; });
		mutate((_v, i) => { i.jobs.support.steps.find(step => step.id === 'matrix').if = 'false'; });
		mutate(v => { v.jobs.suite['continue-on-error'] = true; });
		mutate((_v, i) => { i.jobs.support.if = 'false'; });
		mutate((_v, i) => { i.jobs.support.if = false; });
		mutate((_v, i) => { i.jobs.backend.steps.find(step => step.uses?.startsWith('actions/setup-node@')).if = false; });
		mutate((_v, i) => { i.jobs.backend.steps.find(step => step.run === 'node scripts/check-postgres-floor.js')['continue-on-error'] = true; });
		mutate((_v, i) => { i.jobs.backend.steps.find(step => step.run?.includes('ci-clients'))['continue-on-error'] = true; });
		mutate((_v, i) => { i.jobs.backend.steps.find(step => step.uses?.startsWith('actions/setup-node@')).if = 'false'; });
	});

	it('derives client floors from package ranges and tracks current stable clients', () => {
		const fixture = { ...pkg, peerDependencies: { ...pkg.peerDependencies, 'svelte-adapter-uws': '>=0.6.0-next.96' } };
		expect(clientSpecs('floor', support, fixture)).toEqual(['ioredis@5.10.1', 'pg@8.3.0', 'svelte-adapter-uws@0.6.0-next.96']);
		expect(clientSpecs('latest', support, fixture, { 'svelte-adapter-uws': ['0.5.11', '0.6.0-next.96', '0.6.0-next.97', '0.6.1-next.1'] })).toEqual(['ioredis@latest', 'pg@latest', 'svelte-adapter-uws@0.6.0-next.97']);
		expect(() => clientSpecs('latest', support, fixture, { 'svelte-adapter-uws': ['0.5.11'] })).toThrow('Cannot resolve');
	});
});

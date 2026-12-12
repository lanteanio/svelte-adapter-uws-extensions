import { readFileSync } from 'node:fs';
import { describe, expect, it } from 'vitest';
import { parse } from 'yaml';
import { support, pkg, unitMatrix, integrationMatrix, validateCoverage, validateSupport, validateSupportDocs, validateWorkflows } from '../scripts/check-ci-support.js';
import { clientSpecs } from '../scripts/ci-clients.js';
const read = path => readFileSync(new URL('../' + path, import.meta.url), 'utf8');
const verify = parse(read('.github/workflows/verify.yml'));
const integration = parse(read('.github/workflows/integration.yml'));
const date = new Date(support.reviewedOn + 'T12:00:00Z');
const copy = value => structuredClone(value);

describe('supported CI combinations', () => {
	it('covers every declared line and the Node engine floor', () => {
		expect(validateSupport(support, pkg, date)).toEqual([]);
		expect(validateWorkflows(verify, integration)).toEqual([]);
		expect(validateSupportDocs(support, pkg, read('docs/ci-support.md'))).toEqual([]);
		expect(validateSupportDocs(support, pkg, read('docs/ci-support.md').replace('| 26 |', '| 28 |'))).toContain('CI support documentation is stale: nodes');
		expect(validateSupportDocs(support, pkg, read('docs/ci-support.md').replace('| redis | 7.2 |', '| redis | 7.0 |'))).toContain('CI support documentation is stale: servers');
		expect(validateSupportDocs(support, pkg, read('docs/ci-support.md').replace('CI tests the declared client floors', 'Stale ranges'))).toContain('CI support documentation is stale: floors');
		const unit = unitMatrix(support, pkg);
		expect(unit.include.map(row => row.node)).toEqual(['24.13.1', '22.x', '24.x', '26.x']);
		for (const nightly of [false, true]) expect(validateCoverage(support, pkg, unit, integrationMatrix(support, pkg, nightly), nightly)).toEqual([]);
	});

	it('refuses a removed Node or service combination, even when another profile covers it', () => {
		const unit = unitMatrix(support, pkg);
		const matrix = integrationMatrix(support, pkg, true);
		const obsolete = copy(unit); obsolete.include.push({ node: '20.x' });
		expect(validateCoverage(support, pkg, obsolete, matrix)).toContain('unit matrix contains unrecorded or duplicate Node versions');
		unit.include = unit.include.filter(row => row.node !== '24.x');
		expect(validateCoverage(support, pkg, unit, matrix)).toContain('missing unit Node 24.x');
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

	it('refuses stale dates, EOL legs, image substitution and an absent Node major', () => {
		expect(validateSupport(support, pkg, new Date(Date.parse(support.reviewBy + 'T00:00:00Z') + 86400000))).toContain('support table is stale or has invalid review dates');
		const eol = copy(support); eol.services.postgres.lines[0].eol = '2026-10-31';
		expect(validateSupport(eol, pkg, date).some(error => error.includes('is EOL'))).toBe(true);
		const unpinned = copy(support); unpinned.services.redis.lines[0].image = 'redis:latest';
		expect(validateSupport(unpinned, pkg, date).some(error => error.includes('not digest-pinned'))).toBe(true);
		const missing = copy(support); missing.node.lines = missing.node.lines.filter(line => line.major !== 24);
		expect(validateSupport(missing, pkg, date).some(error => error.includes('every supported even major'))).toBe(true);
		const unidentified = copy(support); unidentified.services.redis.lines[0].eol = null;
		delete unidentified.services.redis.undatedEol;
		expect(validateSupport(unidentified, pkg, date).some(error => error.includes('explicit undated EOL policy'))).toBe(true);
	});

	it('refuses workflows that stop installing or running a generated combination', () => {
		const mutate = fn => { const v = copy(verify), i = copy(integration); fn(v, i); expect(validateWorkflows(v, i).length).toBeGreaterThan(0); };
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

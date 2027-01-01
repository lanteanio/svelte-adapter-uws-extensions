import { describe, expect, it } from 'vitest';
import { support, pkg, unitMatrix, integrationMatrix, validateCoverage, validateSupport } from '../scripts/check-ci-support.js';
import { clientSpecs } from '../scripts/ci-clients.js';
const copy = value => structuredClone(value);

describe('supported CI combinations', () => {
	it('covers every declared line and the Node engine floor', () => {
		expect(validateSupport(support, pkg)).toEqual([]);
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

	it('takes the oldest and the newest client from the package ranges', () => {
		const fixture = {
			dependencies: { ioredis: '^5.2.1' },
			optionalDependencies: { pg: '~8.1.2' },
			peerDependencies: { 'svelte-adapter-uws': '>=1.0.0-beta.1' }
		};
		expect(clientSpecs('floor', support, fixture)).toEqual(['ioredis@5.2.1', 'pg@8.1.2', 'svelte-adapter-uws@1.0.0-beta.1']);
		const published = {
			ioredis: ['5.2.0', '5.3.0', '6.0.0'], pg: ['8.1.1', '8.1.9', '8.2.0', '9.0.0'],
			'svelte-adapter-uws': ['0.9.9', '1.0.0-beta.1', '1.0.0-beta.2', '1.0.1-beta.1']
		};
		expect(clientSpecs('latest', support, fixture, published)).toEqual(['ioredis@5.3.0', 'pg@8.1.9', 'svelte-adapter-uws@1.0.0-beta.2']);
		for (const name of Object.keys(published)) expect(() => clientSpecs('latest', support, fixture, { ...published, [name]: [] })).toThrow('Cannot resolve client version for ' + name);
	});
});

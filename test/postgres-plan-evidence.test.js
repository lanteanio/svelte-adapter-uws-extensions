import { describe, expect, it } from 'vitest';
import { collectPostgresPlans, normalizePlan } from '../scripts/collect-postgres-plans.js';
import { taskClaimPlanErrors } from './helpers/task-claim-plan.js';
describe('PostgreSQL plan evidence', () => {
	it('keeps structural, row and I/O facts without timing noise or bound values', () => {
		const plan = normalizePlan({ 'Node Type': 'Index Scan', 'Relation Name': 'plan_replay', 'Index Name': 'idx_plan_replay_topic_seq', 'Actual Rows': 25, 'Actual Loops': 1, 'Shared Hit Blocks': 3, 'Actual Total Time': 123, 'Index Cond': "topic='private'", Plans: [{ 'Node Type': 'Result', 'Plan Rows': 1 }] });
		expect(plan).toEqual({ node: 'Index Scan', relation: 'plan_replay', index: 'idx_plan_replay_topic_seq', actualRows: 25, loops: 1, sharedHits: 3, children: [{ node: 'Result', estimatedRows: 1 }] });
		expect(JSON.stringify(plan)).not.toContain('private');
		expect(JSON.stringify(plan)).not.toContain('123');
	});
	it('rejects malformed plan roots and out-of-budget fixtures before opening a connection', async () => {
		expect(() => normalizePlan({})).toThrow('Missing');
		for (const rows of [0, 999, 250001, Infinity, 1000.5])
			await expect(collectPostgresPlans({ connectionString: 'unused', rows })).rejects.toThrow('rows must');
		await expect(collectPostgresPlans()).rejects.toThrow('isolated');
	});
});

describe('PostgreSQL registered task claim plans', () => {
	const table = 'identity_tasks';
	const scope = { 'Node Type': 'Index Scan', 'Relation Name': table, 'Index Name': `idx_${table}_pending_scope`, Alias: 'p' };
	const primary = { 'Node Type': 'Index Scan', 'Relation Name': table, 'Index Name': `${table}_pkey`, Alias: 't' };
	const bitmap = {
		'Node Type': 'Bitmap Heap Scan',
		'Relation Name': table,
		Alias: 'p',
		Plans: [{ 'Node Type': 'Bitmap Index Scan', 'Index Name': `idx_${table}_pending_scope` }]
	};
	const statusRecheck = {
		'Node Type': 'Bitmap Heap Scan',
		'Relation Name': table,
		Alias: 't',
		'Recheck Cond': "(status = 'pending')",
		Plans: [{ 'Node Type': 'Bitmap Index Scan', 'Index Name': `idx_${table}_pending_age` }]
	};

	it('accepts scoped candidates and row rechecks without inspecting unrelated nodes', () => {
		const plan = {
			'Node Type': 'Update',
			Plans: [
				scope,
				bitmap,
				primary,
				statusRecheck,
				{ 'Node Type': 'Seq Scan', 'Relation Name': 'another_table', 'Rows Removed by Filter': 300 },
				{ 'Node Type': 'Hash Join', 'Rows Removed by Filter': 50 }
			]
		};
		expect(taskClaimPlanErrors(plan, table)).toEqual([]);
	});

	it('rejects a filtered sequential scan beside a valid pending-scope read', () => {
		const plan = {
			'Node Type': 'Append',
			Plans: [scope, { 'Node Type': 'Seq Scan', 'Relation Name': table, 'Rows Removed by Filter': 200 }]
		};
		expect(taskClaimPlanErrors(plan, table)).toEqual([
			'Seq Scan on identity_tasks had 200 rows removed by filter'
		]);
	});

	it('rejects another index for candidate selection', () => {
		const candidate = { ...scope, 'Index Name': `idx_${table}_pending_age` };
		expect(taskClaimPlanErrors({ 'Node Type': 'Result', Plans: [candidate] }, table)).toEqual([
			'unexpected candidate Index Scan using idx_identity_tasks_pending_age on identity_tasks',
			'missing idx_identity_tasks_pending_scope read'
		]);
	});

	it('still requires the pending-scope index', () => {
		expect(taskClaimPlanErrors({ 'Node Type': 'Result', Plans: [primary] }, table)).toEqual([
			'missing idx_identity_tasks_pending_scope read'
		]);
	});
});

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
		'Recheck Cond': "(status = 'pending'::text)",
		'Rows Removed by Index Recheck': 0,
		Plans: [{ 'Node Type': 'Bitmap Index Scan', 'Index Name': `idx_${table}_pending_scope` }]
	};
	const statusRecheck = {
		'Node Type': 'Bitmap Heap Scan',
		'Relation Name': table,
		Alias: 't',
		'Recheck Cond': "(status = 'pending')",
		Plans: [{ 'Node Type': 'Bitmap Index Scan', 'Index Name': `idx_${table}_pending_age` }]
	};
	const scopeBitmap = { 'Node Type': 'Bitmap Index Scan', 'Index Name': `idx_${table}_pending_scope` };
	const identityBitmap = { 'Node Type': 'Bitmap Index Scan', 'Index Name': `idx_${table}_identity` };
	const bitmapAnd = (...Plans) => ({ 'Node Type': 'BitmapAnd', Plans });
	const bitmapOr = (...Plans) => ({ 'Node Type': 'BitmapOr', Plans });
	const bitmapCandidate = source => ({ ...bitmap, Plans: [source] });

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

	it('rejects a candidate name recheck even without removals', () => {
		const candidate = { ...bitmap, 'Recheck Cond': "(name = 'job'::text)" };
		expect(taskClaimPlanErrors({ 'Node Type': 'Result', Plans: [candidate] }, table)).toEqual([
			"candidate Bitmap Heap Scan on identity_tasks rechecked (name = 'job'::text)"
		]);
	});

	it('rejects an aliased candidate name recheck and its index-recheck removals', () => {
		const candidate = { ...bitmap, Alias: 'p_1', 'Recheck Cond': "(name = 'job'::text)", 'Rows Removed by Index Recheck': 200 };
		expect(taskClaimPlanErrors({ 'Node Type': 'Result', Plans: [candidate] }, table)).toEqual([
			"candidate Bitmap Heap Scan on identity_tasks rechecked (name = 'job'::text)",
			'candidate Bitmap Heap Scan on identity_tasks had 200 rows removed by index recheck'
		]);
	});

	it('rejects positive candidate index-recheck removals without a recheck condition', () => {
		const candidate = { ...scope, 'Rows Removed by Index Recheck': 200 };
		expect(taskClaimPlanErrors({ 'Node Type': 'Result', Plans: [candidate] }, table)).toEqual([
			'candidate Index Scan on identity_tasks had 200 rows removed by index recheck'
		]);
	});

	it('accepts a BitmapAnd with scoped and identity inputs', () => {
		const candidate = bitmapCandidate(bitmapAnd(identityBitmap, scopeBitmap));
		expect(taskClaimPlanErrors({ 'Node Type': 'Result', Plans: [candidate] }, table)).toEqual([]);
	});

	it('accepts nested bitmap combinations when every BitmapOr alternative is scoped', () => {
		const scopedUnion = bitmapOr(scopeBitmap, bitmapAnd(scopeBitmap, identityBitmap));
		const candidate = bitmapCandidate(bitmapAnd(identityBitmap, scopedUnion));
		expect(taskClaimPlanErrors({ 'Node Type': 'Result', Plans: [candidate] }, table)).toEqual([]);
	});

	it('rejects a BitmapOr with an unscoped alternative', () => {
		const candidate = bitmapCandidate(bitmapOr(scopeBitmap, identityBitmap));
		expect(taskClaimPlanErrors({ 'Node Type': 'Result', Plans: [candidate] }, table)).toEqual([
			'unexpected candidate Bitmap Heap Scan using no index on identity_tasks',
			'missing idx_identity_tasks_pending_scope read'
		]);
	});

	it('rejects a nested scoped branch beside an unscoped BitmapOr alternative', () => {
		const scopedIntersection = bitmapAnd(scopeBitmap, identityBitmap);
		const candidate = bitmapCandidate(bitmapOr(scopedIntersection, bitmapAnd(identityBitmap)));
		expect(taskClaimPlanErrors({ 'Node Type': 'Result', Plans: [candidate] }, table)).toEqual([
			'unexpected candidate Bitmap Heap Scan using no index on identity_tasks',
			'missing idx_identity_tasks_pending_scope read'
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

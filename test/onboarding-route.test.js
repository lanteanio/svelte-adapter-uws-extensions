import { resolve } from 'node:path';
import { spawnSync } from 'node:child_process';
import { describe, it, expect } from 'vitest';

const root = resolve(import.meta.dirname, '..');
describe('first-success route', () => {
	it('refuses an invalid Redis smoke endpoint without printing its credentials', () => {
		const result = spawnSync(process.execPath, ['scripts/smoke.js'], {
			cwd: root, encoding: 'utf8', timeout: 15000,
			env: { ...process.env, SMOKE_REDIS_URL: 'https://test:private-smoke-value@localhost' }
		});
		expect(result.status).toBe(1);
		expect(result.stderr).toContain('SMOKE_REDIS_URL');
		expect(result.stdout + result.stderr).not.toContain('private-smoke-value');
	});
});

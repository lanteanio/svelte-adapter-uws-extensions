import { spawnSync } from 'node:child_process';
import { mkdtempSync, mkdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { dirname, join, resolve, sep } from 'node:path';
import { fileURLToPath } from 'node:url';
import { afterEach, describe, expect, it, vi } from 'vitest';
import { parse } from 'yaml';
import { runDependencyAudit, validateDependencyAudit } from '../scripts/check-dependency-audit.js';

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const auditText = readFileSync(join(root, 'test/fixtures/dependency-audit.json'), 'utf8');
const cleanReport = {
	auditReportVersion: 2, vulnerabilities: {},
	metadata: { vulnerabilities: { info: 0, low: 0, moderate: 0, high: 0, critical: 0, total: 0 } }
};
const cleanInput = () => ({ auditText: JSON.stringify(cleanReport), auditStatus: 0 });
const directories = [];
const workRoot = join(root, 'source');

afterEach(() => {
	vi.unstubAllEnvs();
	for (const directory of directories.splice(0)) {
		expect(directory.startsWith(workRoot + sep)).toBe(true);
		rmSync(directory, { recursive: true, force: true });
	}
});

describe('dependency audit', () => {
	it('refuses even a low finding and keeps the raw report', () => {
		const directory = temporaryRoot();
		const run = vi.fn().mockReturnValue({ status: 1, stdout: auditText });
		expect(() => runDependencyAudit(directory, run)).toThrow('vulnerabilities reported for');
		expect(run).toHaveBeenCalledTimes(1);
		expect(readFileSync(join(directory, 'source/dependency-audit.json'), 'utf8')).toBe(auditText);
	});

	it.each([
		value => { delete value.metadata; },
		value => { delete value.metadata.vulnerabilities.low; },
		value => { value.metadata.vulnerabilities.total = 1; },
		value => { value.metadata.vulnerabilities.low = 1; },
		value => { value.metadata.vulnerabilities.unknown = 0; },
		value => { value.metadata.vulnerabilities.low = '0'; },
		value => { value.metadata.vulnerabilities.high = -1; },
		value => { value.auditReportVersion = 1; },
		value => { value.vulnerabilities = []; },
		value => { value.error = { code: 'ENOTFOUND' }; }
	])('refuses a malformed or inconsistent zero-finding report', mutate => {
		const value = structuredClone(cleanReport);
		mutate(value);
		expect(() => validateDependencyAudit({ ...cleanInput(), auditText: JSON.stringify(value) })).toThrow();
	});

	it.each([
		{ auditStatus: 1 }, { auditStatus: 2 }, { auditStatus: null }, { auditFailure: true }
	])('refuses a zero-finding report with a failed or inconsistent command: %j', altered => {
		expect(() => validateDependencyAudit({ ...cleanInput(), ...altered })).toThrow();
	});

	function temporaryRoot() {
		mkdirSync(workRoot, { recursive: true });
		const directory = mkdtempSync(join(workRoot, 'dependency-policy-test-'));
		directories.push(directory);
		return directory;
	}

	it.each([
		{ status: 1, stdout: JSON.stringify(cleanReport), stderr: '' },
		{ status: 0, stdout: auditText, stderr: '' },
		{ status: 0, stdout: JSON.stringify(cleanReport), stderr: 'network failure' },
		{ status: 0, stdout: '{"auditReportVersion":2,"vulnerabilities":{}}', stderr: '' }
	])('refuses malformed or inconsistent reports before requesting registry data', audit => {
		const directory = temporaryRoot();
		const run = vi.fn().mockReturnValueOnce(audit);
		expect(() => runDependencyAudit(directory, run)).toThrow();
		expect(run).toHaveBeenCalledTimes(1);
		expect(readFileSync(join(directory, 'source/dependency-audit.json'), 'utf8')).toBe(audit.stdout);
	});

	it.each(['dev', 'optional', 'peer'])('includes %s findings despite ambient omit and severity settings in the real subprocess argv', kind => {
		const directory = temporaryRoot();
		const additional = JSON.parse(auditText);
		additional.vulnerabilities.extra = {
			name: 'extra', severity: 'low', isDirect: false, via: [{
				source: 999999, name: 'extra', dependency: 'extra', severity: 'low',
				url: 'https://github.com/advisories/GHSA-aaaa-bbbb-cccc', range: '*'
			}], effects: [], nodes: ['node_modules/extra']
		};
		additional.metadata.vulnerabilities.low++;
		additional.metadata.vulnerabilities.total++;
		writeFileSync(join(directory, 'complete.json'), JSON.stringify(additional));
		writeFileSync(join(directory, 'omitted.json'), auditText);
		const npm = join(directory, 'npm-cli.js');
		writeFileSync(npm, `
import { appendFileSync, readFileSync } from 'node:fs';
const args = process.argv.slice(2);
appendFileSync(new URL('./argv.jsonl', import.meta.url), JSON.stringify(args) + '\\n');
if (args[0] === 'audit') {
	const included = args.includes('--include=' + process.env.npm_config_omit);
	process.stdout.write(readFileSync(new URL(included ? './complete.json' : './omitted.json', import.meta.url), 'utf8'));
	process.exitCode = args.includes('--audit-level=low') ? 1 : 0;
}
else throw new Error('unexpected command');
`);
		vi.stubEnv('npm_execpath', npm);
		vi.stubEnv('NODE_ENV', 'production');
		vi.stubEnv('npm_config_omit', kind);
		vi.stubEnv('npm_config_audit_level', 'critical');
		expect(() => runDependencyAudit(directory)).toThrow('vulnerabilities reported for');
		const argv = JSON.parse(readFileSync(join(directory, 'argv.jsonl'), 'utf8').split('\n')[0]);
		expect(argv).toEqual(expect.arrayContaining([
			'--include=dev', '--include=optional', '--include=peer', '--audit-level=low'
		]));
		expect(JSON.parse(readFileSync(join(directory, 'source/dependency-audit.json'), 'utf8')).vulnerabilities).toHaveProperty('extra');
	});

	it('prints a clean verdict without exception wording or a registry request', () => {
		const directory = temporaryRoot();
		const scripts = join(directory, 'scripts');
		mkdirSync(scripts);
		const script = join(scripts, 'check-dependency-audit.js');
		writeFileSync(join(scripts, 'is-main.js'), readFileSync(join(root, 'scripts/is-main.js')));
		writeFileSync(script, readFileSync(join(root, 'scripts/check-dependency-audit.js')));
		writeFileSync(join(directory, 'clean.json'), JSON.stringify(cleanReport));
		const npm = join(directory, 'npm-cli.js');
		writeFileSync(npm, `
import { readFileSync } from 'node:fs';
if (process.argv[2] !== 'audit') throw new Error('registry must not be requested');
process.stdout.write(readFileSync(new URL('./clean.json', import.meta.url), 'utf8'));
`);
		const fixtureEnv = Object.fromEntries(Object.entries(process.env)
			.filter(([key]) => key.toLowerCase() !== 'npm_execpath'));
		fixtureEnv.npm_execpath = npm;
		const result = spawnSync(process.execPath, [script], {
			cwd: directory, env: fixtureEnv,
			encoding: 'utf8', timeout: 10000, windowsHide: true
		});
		expect(result.error).toBeUndefined();
		expect(result.status).toBe(0);
		expect(result.stderr).toBe('');
		expect(result.stdout).toBe('dependency audit: no reported vulnerabilities; full raw report: source/dependency-audit.json\n');
		expect(result.stdout).not.toMatch(/low development findings|exception|expires/);
	});

	it.each([
		{ status: 1, stdout: '{"error":{"code":"ENOTFOUND"}}', stderr: '' },
		{ status: null, stdout: 'partial output', error: new Error('spawn failed'), stderr: '' },
		{ status: 1, stdout: auditText, stderr: 'network failure' },
		{ status: 1, stdout: auditText, signal: 'SIGTERM', stderr: '' }
	])('retains failed audit output without converting it to clean evidence', audit => {
		const directory = temporaryRoot();
		const run = vi.fn().mockReturnValueOnce(audit);
		expect(() => runDependencyAudit(directory, run)).toThrow();
		expect(readFileSync(join(directory, 'source/dependency-audit.json'), 'utf8')).toBe(audit.stdout);
	});

	it('keeps npm ci and retains raw audit evidence even when verification fails', () => {
		const workflow = parse(readFileSync(join(root, '.github/workflows/dependencies.yml'), 'utf8'));
		const steps = workflow.jobs.dependencies.steps;
		const install = steps.findIndex(step => step.run === 'npm ci');
		const verify = steps.findIndex(step => step.run === 'npm run verify:dependencies');
		expect(install).toBeGreaterThan(-1);
		expect(verify).toBeGreaterThan(install);
		const retain = steps.find(step => step.with?.name === 'dependency-audit');
		expect(retain).toMatchObject({
			if: 'always()', uses: expect.stringMatching(/^actions\/upload-artifact@/),
			with: { path: 'source/dependency-audit.json', 'if-no-files-found': 'error' }
		});
		expect(workflow.permissions).toEqual({ contents: 'read' });
		const pkg = JSON.parse(readFileSync(join(root, 'package.json'), 'utf8'));
		expect(pkg.scripts['verify:dependencies']).toBe('npm run check:lockfile && npm ls --all && node scripts/check-dependency-audit.js');
	});
});

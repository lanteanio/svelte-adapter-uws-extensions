import { spawnSync } from 'node:child_process';
import { copyFileSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { describe, expect, it } from 'vitest';
import { checkWorkflows, workflowExpressions } from '../scripts/check-workflow-expressions.js';

const root = fileURLToPath(new URL('..', import.meta.url));
const pkg = JSON.parse(readFileSync(new URL('../package.json', import.meta.url), 'utf8'));
// Assembled, so this file does not itself hold the text the gate refuses.
const open = '$' + '{{', close = '}}';
const expression = (text) => open + ' ' + text + ' ' + close;

// A workflow that pastes a job output and a matrix value into scripts.
const violating = [
	'name: fixture',
	'on: push',
	'jobs:',
	'  build:',
	'    runs-on: ubuntu-latest',
	'    outputs:',
	'      artifact: ' + expression('steps.pack.outputs.artifact'),
	'    steps:',
	'      - id: pack',
	'        run: echo "artifact=package.tgz" >> "$GITHUB_OUTPUT"',
	'  publish:',
	'    needs: build',
	'    runs-on: ubuntu-latest',
	'    strategy:',
	'      matrix:',
	'        tier: [one, two]',
	'    steps:',
	'      - name: Publish the artifact',
	'        run: npm publish "' + expression('needs.build.outputs.artifact') + '"',
	'      - run: |',
	'          echo "tier"',
	'          echo "' + expression('matrix.tier') + '"',
	''
].join('\n');

// The same workflow with both values passed through the environment.
const conforming = violating
	.replace('        run: npm publish "' + expression('needs.build.outputs.artifact') + '"',
		'        env:\n          ARTIFACT: ' + expression('needs.build.outputs.artifact') + '\n        run: npm publish "$ARTIFACT"')
	.replace('      - run: |\n          echo "tier"\n          echo "' + expression('matrix.tier') + '"',
		'      - if: ' + expression('always()') + '\n        env:\n          TIER: ' + expression('matrix.tier') + '\n        run: |\n          echo "tier"\n          echo "$TIER"');

describe('workflow expressions in run scripts', () => {
	it('finds none in the workflows of this repository', () => {
		const result = checkWorkflows(root);
		expect(result.errors).toEqual([]);
		expect(result.workflows).toBe(readdirSync(new URL('../.github/workflows', import.meta.url)).filter((name) => /\.ya?ml$/.test(name)).length);
		expect(result.scripts).toBeGreaterThan(20);
	});

	it('refuses a job output and a matrix value pasted into a script, and names the step', () => {
		const result = workflowExpressions(violating, '.github/workflows/fixture.yml');
		expect(result.scripts).toBe(3);
		expect(result.errors).toEqual([
			'.github/workflows/fixture.yml: jobs.publish.steps[0] "Publish the artifact" pastes a workflow expression into its run script; pass the value through env: and read it from the environment',
			'.github/workflows/fixture.yml: jobs.publish.steps[1] pastes a workflow expression into its run script; pass the value through env: and read it from the environment'
		]);
	});

	it('accepts the same values passed through env, and expressions everywhere but a script', () => {
		expect(conforming === violating).toBe(false);
		expect(workflowExpressions(conforming)).toEqual({ scripts: 3, errors: [] });
		// A Go template in a script is not a workflow expression.
		const template = "jobs:\n  a:\n    steps:\n      - run: docker image inspect --format '{{join .RepoDigests \" \"}}' image\n";
		expect(workflowExpressions(template)).toEqual({ scripts: 1, errors: [] });
	});

	it('reads every document and nested step, and reports YAML it cannot parse', () => {
		const nested = 'runs:\n  using: composite\n  steps:\n    - name: Nested\n      run: echo ' + expression('inputs.value') + '\n---\njobs:\n  b:\n    steps:\n      - run: echo ' + expression('github.ref_name') + '\n';
		const result = workflowExpressions(nested, 'action.yml');
		expect(result.scripts).toBe(2);
		expect(result.errors).toHaveLength(2);
		expect(result.errors[0]).toContain('action.yml: runs.steps[0] "Nested" pastes a workflow expression');
		expect(result.errors[1]).toContain('action.yml: jobs.b.steps[0] pastes a workflow expression');
		const broken = workflowExpressions('jobs:\n  a: [unclosed\n', 'broken.yml');
		expect(broken.errors).toHaveLength(1);
		expect(broken.errors[0]).toContain('broken.yml is not valid YAML');
	});

	it('fails as a real process on a violating workflow and passes once the value moves to env', () => {
		const fixture = mkdtempSync(join(tmpdir(), 'extensions-workflow-expressions-'));
		try {
			mkdirSync(join(fixture, 'scripts'));
			mkdirSync(join(fixture, '.github', 'workflows'), { recursive: true });
			copyFileSync(new URL('../scripts/is-main.js', import.meta.url), join(fixture, 'scripts', 'is-main.js'));
			copyFileSync(new URL('../scripts/check-workflow-expressions.js', import.meta.url), join(fixture, 'scripts', 'check-workflow-expressions.js'));
			symlinkSync(join(root, 'node_modules'), join(fixture, 'node_modules'), 'junction');
			const run = () => spawnSync(process.execPath, [join(fixture, 'scripts', 'check-workflow-expressions.js')], { cwd: fixture, encoding: 'utf8', timeout: 15000, windowsHide: true });
			const empty = run();
			expect(empty.status).toBe(1);
			expect(empty.stderr).toContain('no workflow found under .github/workflows');
			writeFileSync(join(fixture, '.github', 'workflows', 'fixture.yml'), violating);
			const refused = run();
			expect(refused.status).toBe(1);
			expect(refused.stderr).toContain('check-workflow-expressions failed:');
			expect(refused.stderr).toContain('.github/workflows/fixture.yml: jobs.publish.steps[0] "Publish the artifact" pastes a workflow expression into its run script');
			writeFileSync(join(fixture, '.github', 'workflows', 'fixture.yml'), conforming);
			const accepted = run();
			expect(accepted.status, accepted.stderr).toBe(0);
			expect(accepted.stdout).toContain('check-workflow-expressions: 3 run scripts in 1 workflows contain no workflow expression');
		} finally { rmSync(fixture, { recursive: true, force: true }); }
	}, 30000);

	it('runs in npm run check', () => {
		expect(pkg.scripts.check.split(' && ')).toContain('node scripts/check-workflow-expressions.js');
	});
});

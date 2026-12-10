#!/usr/bin/env node
import { readFileSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { parse } from 'yaml';

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const workflowPath = resolve(root, '.github', 'workflows', 'release.yml');
const packagePath = resolve(root, 'package.json');
const policyPath = resolve(root, 'docs/releasing.md');

const CHECKOUT = 'actions/checkout@11d5960a326750d5838078e36cf38b85af677262';
const SETUP_NODE = 'actions/setup-node@49933ea5288caeca8642d1e84afbd3f7d6820020';
const UPLOAD_ARTIFACT = 'actions/upload-artifact@ea165f8d65b6e75b540449e92b4886f43607fa02';
const ARTIFACT_NAME = 'npm-candidate-${{ github.run_attempt }}';

function keys(value) {
	return Object.keys(value || {}).slice().sort();
}

function same(value, expected) {
	return JSON.stringify(value) === JSON.stringify(expected);
}

function sameKeys(value, expected) {
	return same(keys(value), expected.slice().sort());
}

function normalized(value) {
	return typeof value === 'string' ? value.replace(/\r\n/g, '\n').replace(/\n$/, '') : '';
}

// The script that produces the candidate. It runs before any dependency is
// installed and its outputs are what the later jobs compare against, so a
// single interior edit (an added download, an extra Copy-Item over the
// tarball, another integrity written to the output) changes what is
// published. Substring checks cannot see an ADDED line; only whole-body
// equality closes that class.
const PACK_RUN = [
	"$ErrorActionPreference = 'Stop'",
	'New-Item -ItemType Directory -Force release-artifacts | Out-Null',
	'$packJson = npm pack --ignore-scripts --json --pack-destination release-artifacts',
	"if ($LASTEXITCODE -ne 0) { throw 'npm pack failed' }",
	'$records = @($packJson | ConvertFrom-Json)',
	"if ($records.Count -ne 1) { throw 'npm pack did not return exactly one artifact' }",
	'$filename = [IO.Path]::GetFileName([string]$records[0].filename)',
	"if ($filename -cnotmatch '^[a-z0-9._-]+\\.tgz$') { throw 'npm pack returned an unsafe artifact name' }",
	"$tarball = 'release-artifacts/' + $filename",
	"if (-not (Test-Path -LiteralPath $tarball -PathType Leaf)) { throw 'retained tarball is missing' }",
	'$integrity = [string]$records[0].integrity',
	"if ($integrity -cnotmatch '^sha512-[A-Za-z0-9+/]{86}==$') { throw 'npm pack reported no sha512 integrity' }",
	"'tarball=' + $tarball >> $env:GITHUB_OUTPUT",
	"'filename=' + $filename >> $env:GITHUB_OUTPUT",
	"'integrity=' + $integrity >> $env:GITHUB_OUTPUT"
].join('\n');

// The comparison a checkout must pass to count as the candidate: in `verify`
// after the suite ran, and in `publish` straight before npm publishes that
// checkout. The integrity arrives through the environment and is validated
// here, and the comparison is case-sensitive because an SRI string is base64.
// Whole-body equality again: an added line could change the tree after the
// comparison and before the publish.
const INTEGRITY_RUN = [
	"$ErrorActionPreference = 'Stop'",
	'$expected = $env:CANDIDATE_INTEGRITY',
	"if ($expected -cnotmatch '^sha512-[A-Za-z0-9+/]{86}==$') { throw 'the pack job produced no usable integrity' }",
	'$packJson = npm pack --dry-run --ignore-scripts --json',
	"if ($LASTEXITCODE -ne 0) { throw 'npm pack failed' }",
	'$records = @($packJson | ConvertFrom-Json)',
	"if ($records.Count -ne 1) { throw 'npm pack did not describe exactly one artifact' }",
	'$actual = [string]$records[0].integrity',
	"if ($actual -cne $expected) { throw 'this checkout does not pack to the candidate bytes' }",
	"'candidate integrity ' + $actual"
].join('\n');

// A job output reaches a script through `env:`, never as an expression pasted
// into its text, and this is the only environment those two steps may carry.
const CANDIDATE_INTEGRITY_ENV = { CANDIDATE_INTEGRITY: '${{ needs.pack.outputs.integrity }}' };

const SETUP_NODE_STEP = { name: 'Set up pinned Node and npm registry', uses: SETUP_NODE, with: { 'node-version': '24.13.1', 'registry-url': 'https://registry.npmjs.org' } };

// Each entry is the COMPLETE step: its key inventory is closed to exactly the
// keys named here. A step-level `if:` skips the verifier, `continue-on-error:`
// makes its refusal advisory, another `env:` entry (NODE_OPTIONS,
// npm_config_registry) preloads code into an exact-matched command, and
// `shell:` replaces the interpreter with an arbitrary command template - none
// of which touch a name, an order, or a body. Only the pwsh steps carry
// `shell`, only `Pack the candidate` carries `id`, and `env:` appears only
// where a step output or job output has to reach a script.
const PACK_STEPS = [
	{ name: 'Check out immutable tag', uses: CHECKOUT, with: { ref: '${{ github.sha }}', 'fetch-depth': 1, 'persist-credentials': false } },
	SETUP_NODE_STEP,
	// npm is the only code that runs in this job before the pack: no
	// dependency is installed here, so no lifecycle script has touched the
	// tree whose bytes become the candidate.
	{ name: 'Install pinned npm', run: 'npm install --global npm@11.8.0' },
	{ name: 'Pack the candidate', id: 'pack', shell: 'pwsh', run: PACK_RUN },
	{
		name: 'Compare the packed files with the tagged tree',
		env: { CANDIDATE_TARBALL: '${{ steps.pack.outputs.tarball }}' },
		run: 'node scripts/check-packed-tree.js "$CANDIDATE_TARBALL"'
	},
	{
		name: 'Retain the candidate',
		uses: UPLOAD_ARTIFACT,
		with: { name: ARTIFACT_NAME, path: '${{ steps.pack.outputs.tarball }}', 'if-no-files-found': 'error', 'retention-days': 90 }
	}
];

const VERIFY_STEPS = [
	{ name: 'Check out immutable tag', uses: CHECKOUT, with: { ref: '${{ github.sha }}', 'fetch-depth': 0, 'persist-credentials': false } },
	SETUP_NODE_STEP,
	{ name: 'Install pinned npm', run: 'npm install --global npm@11.8.0' },
	{ name: 'Install locked root dependencies', run: 'npm ci' },
	// The verifier imports installed dependencies at module load, so it must
	// run AFTER npm ci - an earlier order killed every tag push with
	// ERR_MODULE_NOT_FOUND before any check could refuse.
	{ name: 'Verify tag, package, and source identity', run: 'node scripts/prepare-release.js' },
	{ name: 'Reconcile release notes and the public npm registry', run: 'node scripts/check-release-ledger.js --registry' },
	{ name: 'Run the complete release verification contract', run: 'npm run verify:release' },
	{ name: 'Hold the publication version to its series', run: 'node scripts/check-compatibility.js --release' },
	{ name: 'Confirm the verified tree packs to the candidate bytes', shell: 'pwsh', env: CANDIDATE_INTEGRITY_ENV, run: INTEGRITY_RUN }
];

const PUBLISH_STEPS = [
	{ name: 'Check out immutable tag', uses: CHECKOUT, with: { ref: '${{ github.sha }}', 'fetch-depth': 1, 'persist-credentials': false } },
	SETUP_NODE_STEP,
	{ name: 'Install OIDC-capable npm', run: 'npm install --global npm@11.8.0' },
	{ name: 'Refuse to publish anything but the candidate bytes', shell: 'pwsh', env: CANDIDATE_INTEGRITY_ENV, run: INTEGRITY_RUN },
	// The checkout itself is published, with scripts disabled: npm records
	// the registry gitHead for a directory and not for a tarball file.
	{ name: 'Publish the tagged tree to quarantine with trusted OIDC', run: 'npm publish --tag candidate --provenance --ignore-scripts' }
];

// The closed inventory of package scripts, pinned to their exact bodies.
// npm implicitly executes the pre<name>/post<name> companion of every script
// it runs, so the name SPACE is one attack surface - see the scripts check
// in validateReleaseWorkflow - and a body is the other half: the release
// path runs several of these by name, so an edited body (a check reduced to
// a no-op) would weaken the verification the workflow claims to run while
// every name pin stayed green. Presence AND content are therefore both
// closed. Editing a script is a deliberate change to this inventory in the
// same commit, where the diff of the gate shows exactly what the release
// path will now run - the protocol, not a workaround. pretest and
// postinstall are themselves implicit companions and belong here because
// they run BEFORE the verification steps, where their effects are still
// tested.
const EXPECTED_SCRIPTS = {
	"check": "node scripts/check-release-ledger.js && node scripts/check-compatibility.js && npm run check:documentation && node scripts/check-doc-code.js && npm run check:links && npm run check:format && npm run check:contributor-map && node scripts/generate-error-reference.js --check && node scripts/check-types.js && node scripts/check-diagnostic-attribution.js && node scripts/check-console-index.js && node scripts/check-determinism.js && node scripts/check-slugs.js && node scripts/check-vocabulary.js && node --no-warnings --experimental-vm-modules scripts/check-syntax.js && node scripts/check-undeclared.js && node scripts/check-release-workflow.js && node scripts/check-workflow-expressions.js && node scripts/check-compose-ports.js && node scripts/check-ci-support.js && npm run check:publish",
	"check:errors": "node scripts/generate-error-reference.js --check",
	"pretest": "npm run check",
	"test": "vitest run",
	"test:watch": "vitest",
	"gate:cross-repo": "node scripts/cross-repo-gate.js",
	"oracle:real-cluster": "node scripts/real-cluster-oracle.js",
	"test:integration": "npm run test:integration:ntp && npm run test:integration:redis && npm run test:integration:postgres && npm run test:integration:pgbouncer && npm run test:integration:valkey && npm run test:integration:cluster && npm run test:integration:cluster-mirror && npm run test:integration:valkey-cluster && npm run test:integration:valkey-cluster-mirror",
	"test:integration:ntp": "vitest run --config vitest.config.integration.ntp.js",
	"test:integration:redis": "vitest run --config vitest.config.integration.redis.js",
	"test:integration:postgres": "vitest run --config vitest.config.integration.postgres.js",
	"test:integration:pgbouncer": "vitest run --config vitest.config.integration.pgbouncer.js",
	"test:integration:valkey": "vitest run --config vitest.config.integration.valkey.js",
	"test:integration:cluster": "vitest run --config vitest.config.integration.cluster.js",
	"test:integration:cluster-mirror": "vitest run --config vitest.config.integration.cluster-mirror.js",
	"test:integration:valkey-cluster": "vitest run --config vitest.config.integration.valkey-cluster.js",
	"test:integration:valkey-cluster-mirror": "vitest run --config vitest.config.integration.valkey-cluster-mirror.js",
	"test:leak": "node scripts/leak-lane.js",
	"test:leak:cluster": "node scripts/leak-lane.js --backend cluster",
	"smoke": "node scripts/smoke.js",
	"siblings": "node scripts/siblings.js",
	"check:format": "node scripts/check-formatting.js",
	"check:contributor-map": "node scripts/check-contributor-map.js",
	"verify:fast": "npm run check",
	"verify:docs": "npm run check:documentation && npm run check:links && npm run check:format && npm run check:contributor-map && node scripts/check-doc-code.js && node node_modules/vitest/vitest.mjs run test/contribution-tooling.test.js test/check-links.test.js test/documentation-contract.test.js test/external-links.test.js test/onboarding-contract.test.js test/onboarding-route.test.js test/doc-code-contract.test.js test/packed-readme-examples.test.js --no-cache",
	"verify:unit": "npm test -- --no-cache",
	"verify:pr": "npm run preflight && npm run verify:fast && npm run verify:unit && npm run smoke",
	"verify:redis": "npm run test:integration:redis",
	"verify:ntp": "npm run test:integration:ntp",
	"verify:postgres": "npm run test:integration:postgres",
	"verify:pgbouncer": "npm run test:integration:pgbouncer",
	"verify:valkey": "npm run test:integration:valkey",
	"verify:cluster": "npm run test:integration:cluster && npm run test:integration:cluster-mirror",
	"verify:valkey-cluster": "npm run test:integration:valkey-cluster && npm run test:integration:valkey-cluster-mirror",
	"verify:leak": "npm run test:leak && npm run test:leak:cluster",
	"verify:full": "npm run verify:pr && npm run test:integration",
	"check:links": "node scripts/check-links.js",
	"check:links:external": "node scripts/check-external-links.js --concurrency=4 --timeout-ms=15000 --max-redirects=6",
	"check:documentation": "node scripts/check-documentation-contract.js",
	"preflight": "svelte-adapter-uws-preflight",
	"check:lockfile": "node scripts/check-lockfile.js",
	"verify:dependencies": "npm run check:lockfile && npm ls --all && node scripts/check-dependency-audit.js",
	"prepublishOnly": "node scripts/check-compatibility.js --release && npm run check && node scripts/check-release-ledger.js --registry && node scripts/verify-candidate.js",
	"verify:candidate": "node scripts/verify-candidate.js",
	"verify:release": "npm run verify:dependencies && npm run verify:pr && npm run test:integration",
	"check:publish": "publint && attw --pack . --profile esm-only",
	"preflight:postgres": "node scripts/check-postgres-support.js",
	"check:docs-code": "node scripts/check-doc-code.js"
};

function checkSteps(errors, jobName, job, expected) {
	const steps = Array.isArray(job.steps) ? job.steps : [];
	const actualNames = steps.map((step) => step?.name);
	const expectedNames = expected.map((step) => step.name);
	if (!same(actualNames, expectedNames)) {
		errors.push(
			jobName + ' steps must be exactly, in order: ' + expectedNames.join(' -> ') +
			' - got: ' + actualNames.join(' -> ')
		);
		return;
	}
	for (const [index, step] of expected.entries()) {
		const actual = steps[index];
		const label = jobName + ' step "' + step.name + '"';
		const extra = keys(actual).filter((key) => !(key in step));
		if (extra.length > 0) errors.push(label + ' carries disallowed keys: ' + extra.join(', '));
		for (const [key, value] of Object.entries(step)) {
			const got = actual[key];
			const ok = key === 'run' ? normalized(got) === normalized(value) : same(got, value);
			if (!ok) errors.push(label + ' has a non-exact ' + key);
		}
	}
}

export function validateReleaseWorkflow(source, pkg, policy) {
	const errors = [];
	let workflow;
	try {
		workflow = parse(source);
	} catch (error) {
		return ['release workflow is not valid YAML: ' + error.message];
	}
	// Closed key inventories at EVERY level, not just steps: a job-level or
	// workflow-level `env:` (NODE_OPTIONS, npm_config_registry) is inherited
	// by every exact-matched run command, `defaults.run.shell` wraps them in
	// an attacker template, and `container:` swaps the whole execution image
	// - each without touching any pinned name, order, or body.
	if (!sameKeys(workflow, ['name', 'on', 'permissions', 'concurrency', 'jobs'])) {
		errors.push('release workflow key inventory is not exact: ' + keys(workflow).join(', '));
	}
	if (!same(keys(workflow.on), ['push'])) errors.push('release workflow must have only a push trigger');
	if (!same(workflow.on?.push?.tags, ['svelte-adapter-uws-extensions@*'])) {
		errors.push('release workflow must trigger only on package version tags');
	}
	// The trigger filter is a closed inventory too. Defining only `tags` is
	// what keeps branch pushes out; adding `branches-ignore` re-admits every
	// branch, and the verify job would then run npm ci - which executes that
	// branch's lifecycle scripts - before the identity verifier runs.
	if (!same(keys(workflow.on?.push), ['tags'])) {
		errors.push('release workflow push trigger must carry exactly the tags filter');
	}
	if (source.includes('workflow_dispatch')) {
		errors.push('release workflow must not have a branch or manual-dispatch path');
	}
	if (!same(workflow.permissions, { contents: 'read' })) errors.push('workflow default permission must be contents read');
	if (!same(Object.keys(workflow.jobs || {}), ['pack', 'verify', 'publish'])) {
		errors.push('release workflow must have exactly the pack, verify and publish jobs, in that order');
	}
	const pack = workflow.jobs?.pack, verify = workflow.jobs?.verify, publish = workflow.jobs?.publish;
	if (!pack || !verify || !publish) return errors;

	// The candidate is packed in its own job, from a fresh checkout, before
	// any dependency is installed. Its integrity is an output, not a file
	// beside the tarball: an output is written by this job and read by the
	// later ones through the run context, so it does not travel inside the
	// artifact it identifies and no later job can rewrite it.
	if (!sameKeys(pack, ['name', 'runs-on', 'timeout-minutes', 'permissions', 'outputs', 'steps'])) {
		errors.push('pack job key inventory is not exact: ' + keys(pack).join(', '));
	}
	if (pack['runs-on'] !== 'ubuntu-latest') errors.push('pack job must use a GitHub-hosted runner');
	if (!same(pack.permissions, { contents: 'read' })) {
		errors.push('pack job permissions must be exactly contents read - it must never hold a publication identity');
	}
	if (!same(pack.outputs, {
		filename: '${{ steps.pack.outputs.filename }}',
		integrity: '${{ steps.pack.outputs.integrity }}'
	})) {
		errors.push('pack job must publish exactly the packed filename and its integrity as outputs');
	}
	checkSteps(errors, 'pack job', pack, PACK_STEPS);

	// `id-token: write` is a JOB-scoped grant. Splitting the workflow is what
	// keeps the publication identity away from `npm ci` and the suite, where
	// any third-party lifecycle script would otherwise be able to mint an OIDC
	// token and publish. The split is only real while `verify` cannot mint one
	// and `publish` never installs a dependency tree.
	if (!sameKeys(verify, ['name', 'needs', 'runs-on', 'timeout-minutes', 'permissions', 'steps'])) {
		errors.push('verify job key inventory is not exact: ' + keys(verify).join(', '));
	}
	if (verify['runs-on'] !== 'ubuntu-latest') errors.push('verify job must use a GitHub-hosted runner');
	if (verify.needs !== 'pack' && !same(verify.needs, ['pack'])) {
		errors.push('verify job must depend on the pack job');
	}
	if (!same(verify.permissions, { contents: 'read' })) {
		errors.push('verify job permissions must be exactly contents read - it must never hold a publication identity');
	}
	checkSteps(errors, 'verify job', verify, VERIFY_STEPS);

	if (!sameKeys(publish, ['name', 'needs', 'runs-on', 'timeout-minutes', 'environment', 'permissions', 'steps'])) {
		errors.push('publish job key inventory is not exact: ' + keys(publish).join(', '));
	}
	if (publish['runs-on'] !== 'ubuntu-latest') errors.push('trusted publishing must use a GitHub-hosted runner');
	if (!same(publish.needs, ['pack', 'verify'])) {
		errors.push('publish job must depend on the pack and verify jobs');
	}
	if (publish.environment !== 'npm-release') errors.push('publish job must use the protected npm-release environment');
	if (!same(publish.permissions, { contents: 'read', 'id-token': 'write' })) {
		errors.push('publish job permissions must be exactly contents read and id-token write');
	}
	checkSteps(errors, 'publish job', publish, PUBLISH_STEPS);

	const steps = [pack, verify, publish].flatMap((job) => (Array.isArray(job.steps) ? job.steps : []));
	const actionRefs = steps.filter((step) => step?.uses).map((step) => step.uses);
	if (actionRefs.length !== 7 || actionRefs.some((ref) => !/@[0-9a-f]{40}$/.test(ref))) {
		errors.push('release workflow must use exactly seven fully pinned actions');
	}
	if (source.includes('NODE_AUTH_TOKEN') || source.includes('secrets.')) {
		errors.push('release workflow must not contain a token fallback');
	}
	// One publication, and only of the checkout the comparison just passed: a
	// path or tarball argument would publish other bytes than the ones compared.
	const publications = steps.filter((step) => typeof step?.run === 'string' && /\bnpm\s+publish\b/.test(step.run));
	if (publications.length !== 1 || /\bnpm\s+publish\s+[^-\s]/.test(publications[0].run)) {
		errors.push('release workflow must publish once, and only the checked-out tree');
	}
	// A local npm publish runs prepublishOnly, prepack, prepare and postpack
	// around tarball creation - prepublishOnly ends with the candidate
	// comparison, the others would run AFTER it - and npm run implicitly
	// executes the pre<name> and post<name> companions of every script it
	// runs, so ANY unexpected script name can put code inside the window
	// between the last check and the bytes that are published: a
	// postprepublishOnly lands exactly there, and postpack can swap the
	// finished tarball on disk before npm uploads it. That namespace
	// cannot be enumerated by a blocklist, so the scripts object is a closed
	// inventory like every other level of this file: a name outside the list
	// does not exist yet, and adding one is a deliberate review of where npm
	// will implicitly run it. Removals are refused too - the release path
	// runs several of these by name, and a silent removal would move that
	// failure from this gate to the middle of a tag build. BODIES are pinned
	// beside the names, because presence alone leaves the other half open: an
	// edited body turns a check the workflow claims to run into whatever the
	// edit says, without moving a single pinned name - so a body change must
	// move this inventory in the same commit, where the gate's own diff shows
	// what the release path will now run.
	// Object.hasOwn, not `in`: a manifest script named after a prototype key
	// (constructor, toString, __proto__ arrives as an own property from
	// JSON.parse) must be refused as OUTSIDE the inventory, not as a body
	// mismatch against a pin that never existed.
	const scripts = pkg.scripts ?? {};
	for (const [name, body] of Object.entries(scripts)) {
		if (!Object.hasOwn(EXPECTED_SCRIPTS, name)) {
			errors.push('package script is outside the closed inventory: ' + name);
		} else if (body !== EXPECTED_SCRIPTS[name]) {
			errors.push(
				'package script "' + name + '" does not match its pinned body - an edit here changes what ' +
				'the release path runs, so it must move the pin in scripts/check-release-workflow.js in the same change'
			);
		}
	}
	for (const name of Object.keys(EXPECTED_SCRIPTS)) {
		if (!Object.hasOwn(scripts, name)) {
			errors.push('package script is missing from the closed inventory: ' + name);
		}
	}
	for (const phrase of [
		'npm trusted publisher',
		'release.yml',
		'npm-release',
		'required reviewers',
		'candidate',
		'no token fallback'
	]) {
		if (!policy.includes(phrase)) errors.push('release policy is missing trusted-publisher setup: ' + phrase);
	}
	return errors;
}

function main() {
	const source = readFileSync(workflowPath, 'utf8');
	const pkg = JSON.parse(readFileSync(packagePath, 'utf8'));
	const policy = readFileSync(policyPath, 'utf8');
	const errors = validateReleaseWorkflow(source, pkg, policy);
	if (errors.length > 0) throw new Error(errors.join('\n- '));
	console.log('check-release-workflow: tag-only trusted OIDC publication path is structurally closed');
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
	try {
		main();
	} catch (error) {
		console.error('check-release-workflow failed:\n- ' + error.message);
		process.exitCode = 1;
	}
}

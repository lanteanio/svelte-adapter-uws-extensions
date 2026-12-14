// Deterministic simulation golden-set regression gate.
//
// Usage:
//   node scripts/sim-golden.js            verify HEAD against committed corpora (exit 1 on drift)
//   node scripts/sim-golden.js --update   regenerate corpora (refuses to write if any seed fails or drifts)

import { readFileSync, writeFileSync, mkdirSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import process from 'node:process';
import { runRedisSimSwarm, runPgSimSwarm } from '../src/sim.js';
import { isMain } from './is-main.js';

const ROOT = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const SURVIVABLE = { reorder: 0.6, duplicate: 0.3, maxJitterMs: 30 };

export const GOLDEN_CONFIGS = [
	{
		name: 'extensions-redis',
		backend: 'redis',
		file: 'test/dst-goldens/extensions-redis.golden.json',
		swarm: { count: 12, startSeed: 1, faultMode: 'random', faultProbability: 0.5, faultProfile: SURVIVABLE, base: { instances: 3 } }
	},
	{
		name: 'extensions-pg',
		backend: 'postgres',
		file: 'test/dst-goldens/extensions-pg.golden.json',
		swarm: { count: 12, startSeed: 1, faultMode: 'random', faultProbability: 0.5, faultProfile: SURVIVABLE, base: { instances: 3 } }
	}
];

function runnerFor(backend) {
	if (backend === 'redis') return runRedisSimSwarm;
	if (backend === 'postgres') return runPgSimSwarm;
	throw new Error(`sim-golden: unknown backend "${backend}"`);
}

export function buildGoldenCorpus(backend, swarmCfg, { summary, runs }) {
	return {
		version: 1,
		backend,
		swarm: {
			faultMode: swarmCfg.faultMode,
			faultProbability: swarmCfg.faultProbability,
			faultProfile: swarmCfg.faultProfile,
			base: swarmCfg.base
		},
		entries: runs.map((r) => ({
			seed: r.seed,
			faulted: r.faulted,
			fingerprint: r.fingerprint,
			violations: r.violations ?? 0
		})),
		summary: {
			total: summary.total,
			passed: summary.passed,
			failed: summary.failed,
			faulted: summary.faulted
		}
	};
}

export function checkGoldenCorpus(corpus, { summary, runs }) {
	const bySeed = new Map(runs.map((r) => [r.seed, r]));
	const drifts = [];
	let matched = 0;
	for (const expected of corpus.entries) {
		const actual = bySeed.get(expected.seed);
		if (!actual) {
			drifts.push({ kind: 'missing', seed: expected.seed, expected });
			continue;
		}
		if (actual.fingerprint !== expected.fingerprint || actual.faulted !== expected.faulted || (actual.violations ?? 0) !== expected.violations) {
			drifts.push({ kind: 'changed', seed: expected.seed, expected, actual });
			continue;
		}
		matched++;
	}
	return {
		ok: summary.ok && drifts.length === 0,
		matched,
		total: corpus.entries.length,
		drifts
	};
}

export async function verifyGoldenConfig(cfg, rootDir = ROOT) {
	const abs = resolve(rootDir, cfg.file);
	const corpus = JSON.parse(readFileSync(abs, 'utf8'));
	const swarm = corpus.swarm || {};
	const runSwarm = runnerFor(corpus.backend ?? cfg.backend);
	const result = await runSwarm({
		seeds: corpus.entries.map((e) => e.seed),
		faultMode: swarm.faultMode,
		faultProbability: swarm.faultProbability,
		faultProfile: swarm.faultProfile,
		base: swarm.base
	});
	return checkGoldenCorpus(corpus, result);
}

async function runCli() {
	const update = process.argv.includes('--update');
	if (update) {
		const built = [];
		for (const cfg of GOLDEN_CONFIGS) {
			const runSwarm = runnerFor(cfg.backend);
			const result = await runSwarm({ ...cfg.swarm, checkRatio: 1 });
			if (!result.summary.ok) {
				console.error(`sim-golden --update ${cfg.name}: swarm is not clean (${result.summary.failed} failing, ${result.summary.determinismFailures} nondeterministic).`);
				process.exit(1);
			}
			built.push({ cfg, corpus: buildGoldenCorpus(cfg.backend, cfg.swarm, result) });
		}
		for (const { cfg, corpus } of built) {
			const abs = resolve(ROOT, cfg.file);
			mkdirSync(dirname(abs), { recursive: true });
			writeFileSync(abs, JSON.stringify(corpus, null, '\t') + '\n', 'utf8');
			console.log(`sim-golden --update ${cfg.name}: wrote ${corpus.entries.length} golden(s) to ${cfg.file}`);
		}
		return;
	}

	let allOk = true;
	for (const cfg of GOLDEN_CONFIGS) {
		let report;
		try {
			report = await verifyGoldenConfig(cfg);
		} catch (err) {
			console.error(`sim-golden ${cfg.name}: cannot read corpus ${cfg.file} (${err.message}). Run \`npm run sim:golden -- --update\`.`);
			allOk = false;
			continue;
		}
		if (report.ok) {
			console.log(`sim-golden ${cfg.name}: OK - ${report.matched}/${report.total} fingerprints match.`);
			continue;
		}
		allOk = false;
		console.error(`sim-golden ${cfg.name}: DRIFT - ${report.drifts.length} seed(s) drifted.`);
		for (const d of report.drifts.slice(0, 10)) {
			if (d.kind === 'missing') console.error(`  seed ${d.seed}: MISSING`);
			else console.error(`  seed ${d.seed}: ${d.expected.fingerprint} -> ${d.actual.fingerprint}`);
		}
	}
	if (!allOk) process.exit(1);
	console.log('sim-golden: all corpora match HEAD.');
}

if (isMain(import.meta)) {
	await runCli();
}

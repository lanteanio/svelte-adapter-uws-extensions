#!/usr/bin/env node
import { randomUUID } from 'node:crypto';
import { readFileSync, renameSync, writeFileSync, unlinkSync } from 'node:fs';
import { resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { satisfies } from 'semver';
import { digestMismatches, PUBLISH_ORDER, readCandidates, registryTarballUrl } from './candidates.js';

const [ADAPTER, EXTENSIONS] = PUBLISH_ORDER;
const root = fileURLToPath(new URL('../', import.meta.url));

/**
 * Keep the graph npm generated from the local adapter archive. Once the
 * manifest pins that version, replace the archive address with its registry
 * address so the frozen lock can be installed after the adapter publishes.
 */
export function lockTrainAdapter(candidatesPath, directory = root) {
	const candidates = readCandidates(candidatesPath, { allowPartial: true });
	const candidate = candidates.find(ADAPTER);
	const bytes = readFileSync(candidates.tarballPath(candidate));
	const differences = digestMismatches(bytes, candidate, candidate.tarball);
	if (differences.length) throw new Error(differences.join('\n'));

	const pkg = JSON.parse(readFileSync(resolve(directory, 'package.json'), 'utf8'));
	if (pkg.name !== EXTENSIONS || pkg.devDependencies?.[ADAPTER] !== candidate.version ||
		!satisfies(candidate.version, pkg.peerDependencies?.[ADAPTER])) {
		throw new Error('The adapter development pin must be ' + candidate.version + ' and satisfy the peer range in package.json');
	}

	const path = resolve(directory, 'package-lock.json');
	const lock = JSON.parse(readFileSync(path, 'utf8'));
	const declared = lock.packages?.[''];
	const installed = lock.packages?.['node_modules/' + ADAPTER];
	if (declared?.name !== EXTENSIONS || declared.peerDependencies?.[ADAPTER] !== pkg.peerDependencies[ADAPTER] ||
		!declared.devDependencies?.[ADAPTER] || installed?.version !== candidate.version ||
		installed.integrity !== candidate.integrity) {
		throw new Error('Generate package-lock.json from the verified adapter tarball before setting the registry address');
	}

	declared.devDependencies[ADAPTER] = candidate.version;
	installed.resolved = registryTarballUrl(ADAPTER, candidate.version);
	const temporary = path + '.' + randomUUID();
	try {
		writeFileSync(temporary, JSON.stringify(lock, null, '\t') + '\n', { flag: 'wx' });
		renameSync(temporary, path);
	} catch (error) {
		try { unlinkSync(temporary); } catch { /* Preserve the rename failure. */ }
		throw error;
	}
	return installed.resolved;
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
	try {
		if (process.argv.length !== 3) throw new Error('Pass the path to candidates.json');
		const address = lockTrainAdapter(process.argv[2]);
		console.log('lock-train-adapter: frozen lock resolves the verified adapter at ' + address);
	} catch (error) {
		console.error('lock-train-adapter: ' + error.message);
		process.exitCode = 1;
	}
}

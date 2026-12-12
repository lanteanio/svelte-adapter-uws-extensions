#!/usr/bin/env node
import { spawnSync } from 'node:child_process';
import { existsSync, mkdirSync, writeFileSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

function refuse(message) {
	throw new Error('dependency audit: ' + message);
}

function record(value) {
	return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function sameStrings(actual, expected) {
	return Array.isArray(actual) && actual.every(value => typeof value === 'string') &&
		JSON.stringify(actual.slice().sort()) === JSON.stringify(expected.slice().sort());
}

function parseJson(text, label) {
	if (typeof text !== 'string' || text.trim() === '') refuse(label + ' is empty');
	try { return JSON.parse(text); }
	catch { refuse(label + ' is not valid JSON'); }
}

function auditReport(input) {
	if (!record(input)) refuse('missing verification input');
	if (input.auditFailure || ![0, 1].includes(input.auditStatus)) refuse('npm audit failed');
	const audit = parseJson(input.auditText, 'audit report');
	if (!record(audit) || Object.hasOwn(audit, 'error') || audit.auditReportVersion !== 2 || !record(audit.vulnerabilities)) {
		refuse('npm returned a malformed report or a command error');
	}
	const counts = audit.metadata?.vulnerabilities;
	const levels = ['info', 'low', 'moderate', 'high', 'critical'];
	if (!record(counts) || !sameStrings(Object.keys(counts), [...levels, 'total']) ||
		Object.values(counts).some(count => !Number.isSafeInteger(count) || count < 0)) refuse('malformed advisory totals');
	const actual = Object.fromEntries(levels.map(level => [level, 0]));
	for (const finding of Object.values(audit.vulnerabilities)) {
		if (!record(finding) || !Object.hasOwn(actual, finding.severity)) refuse('malformed finding severity');
		actual[finding.severity]++;
	}
	if (levels.some(level => counts[level] !== actual[level]) ||
		counts.total !== Object.keys(audit.vulnerabilities).length) refuse('inconsistent advisory totals');
	if (input.auditStatus !== (counts.total === 0 ? 0 : 1)) refuse('npm audit returned an inconsistent findings status');
	return audit;
}

export function validateDependencyAudit(input) {
	const findings = Object.keys(auditReport(input).vulnerabilities);
	if (findings.length) refuse('vulnerabilities reported for ' + findings.join(', '));
	return { findings: 0 };
}

function npmCommand(args, root, timeout) {
	const configured = process.env.npm_execpath;
	const npm = configured?.endsWith('npm-cli.js') && existsSync(configured)
		? configured : [
			resolve(dirname(process.execPath), 'node_modules/npm/bin/npm-cli.js'),
			resolve(dirname(process.execPath), '../lib/node_modules/npm/bin/npm-cli.js')
		].find(path => existsSync(path));
	if (!npm) refuse('cannot locate npm; run npm run verify:dependencies');
	return spawnSync(process.execPath, [npm, ...args], {
		cwd: root, encoding: 'utf8', timeout, windowsHide: true, maxBuffer: 8 * 1024 * 1024
	});
}

function failed(command) {
	return Boolean(command.error || command.signal || command.stderr?.trim());
}

export function runDependencyAudit(root, run = npmCommand) {
	const report = resolve(root, 'source/dependency-audit.json');
	mkdirSync(dirname(report), { recursive: true });
	writeFileSync(report, '');
	const audit = run(['audit', '--json', '--include=dev', '--include=optional', '--include=peer',
		'--audit-level=low', '--registry=https://registry.npmjs.org',
		'--fetch-retries=0', '--fetch-timeout=15000'], root, 60000);
	// Retain the complete stdout before judging exit status or parsing it.
	writeFileSync(report, audit.stdout ?? '');
	const captured = { auditText: audit.stdout ?? '', auditStatus: audit.status, auditFailure: failed(audit) };
	return validateDependencyAudit(captured);
}

function main() {
	runDependencyAudit(resolve(dirname(fileURLToPath(import.meta.url)), '..'));
	console.log('dependency audit: no reported vulnerabilities; full raw report: source/dependency-audit.json');
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
	try { main(); }
	catch (error) {
		console.error(error.message);
		console.error('dependency audit: verification failed; raw output retained at source/dependency-audit.json');
		process.exitCode = 1;
	}
}

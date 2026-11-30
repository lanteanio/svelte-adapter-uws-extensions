#!/usr/bin/env node
/**
 * Refuse a workflow whose `run:` script contains a workflow expression.
 *
 * GitHub substitutes an expression into the script text before the shell
 * reads it, so a value that reaches a script that way is code: a job output,
 * a ref name or a matrix value that holds a quote or a command separator runs
 * as part of the script. A value passed through `env:` stays data. The script
 * reads it from its environment and can validate it before using it.
 *
 * Every `run:` of every workflow under .github/workflows is read, at any
 * depth. Expressions in `env:`, `with:`, `if:` and names are untouched.
 *
 * @module scripts/check-workflow-expressions
 */
import { readFileSync, readdirSync } from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { parseAllDocuments } from 'yaml';

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const EXPRESSION = '${' + '{';

/**
 * Read one workflow source.
 *
 * @param {string} source
 * @param {string} [file] name used in the messages
 * @returns {{ scripts: number, errors: string[] }} the number of `run:`
 *   scripts read and one message per script that contains an expression
 */
export function workflowExpressions(source, file = 'workflow') {
	const errors = [];
	let scripts = 0;
	const visit = (value, path) => {
		if (Array.isArray(value)) {
			value.forEach((child, index) => visit(child, path + '[' + index + ']'));
			return;
		}
		if (!value || typeof value !== 'object') return;
		if (typeof value.run === 'string') {
			scripts++;
			if (value.run.includes(EXPRESSION)) {
				const name = typeof value.name === 'string' ? ' "' + value.name + '"' : '';
				errors.push(file + ': ' + path + name + ' pastes a workflow expression into its run script; pass the value through env: and read it from the environment');
			}
		}
		for (const [key, child] of Object.entries(value)) visit(child, path ? path + '.' + key : key);
	};
	for (const document of parseAllDocuments(source)) {
		if (document.errors.length) return { scripts, errors: [file + ' is not valid YAML: ' + document.errors[0].message] };
		visit(document.toJS(), '');
	}
	return { scripts, errors };
}

/**
 * Read every workflow of a repository.
 *
 * @param {string} [directory] repository root
 * @returns {{ workflows: number, scripts: number, errors: string[] }}
 */
export function checkWorkflows(directory = root) {
	const folder = join(directory, '.github', 'workflows');
	const files = readdirSync(folder).filter((name) => /\.ya?ml$/.test(name)).sort();
	let scripts = 0;
	const errors = [];
	for (const name of files) {
		const result = workflowExpressions(readFileSync(join(folder, name), 'utf8'), '.github/workflows/' + name);
		scripts += result.scripts;
		errors.push(...result.errors);
	}
	if (files.length === 0) errors.push('no workflow found under .github/workflows');
	return { workflows: files.length, scripts, errors };
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
	try {
		const { workflows, scripts, errors } = checkWorkflows();
		if (errors.length) throw new Error(errors.join('\n- '));
		console.log('check-workflow-expressions: ' + scripts + ' run scripts in ' + workflows + ' workflows contain no workflow expression');
	} catch (error) {
		console.error('check-workflow-expressions failed:\n- ' + error.message);
		process.exitCode = 1;
	}
}

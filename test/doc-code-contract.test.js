import { beforeAll, describe, expect, it } from 'vitest';
import {
	checkExamples,
	packageImportProblems,
	memberSurfaceProblems,
	syntaxProblem
} from '../scripts/check-doc-code.js';

describe('documentation examples', () => {
	// Build the shared TypeScript program once, outside the per-example deadline.
	beforeAll(() => {
		expect(packageImportProblems({
			language: 'js',
			content: "import { migrate } from 'svelte-adapter-uws-extensions/postgres';"
		})).toEqual([]);
	}, 90_000);

	it('refuses a missing import even when the example still parses', () => {
		const body = '```js\nconst breaker = createCircuitBreaker();\n```';
		expect(() => checkExamples({ 'README.md': body })).toThrow('missing import or declaration for createCircuitBreaker');
		const marked = '<!-- doc-code: ambient names="other" -->\n' + body;
		expect(() => checkExamples({ 'README.md': marked })).toThrow('createCircuitBreaker');
	});

	it('compiles reference examples without running database setup commands', () => {
		const reference = '```js\nimport { migrate } from \'svelte-adapter-uws-extensions/postgres\';\nawait migrate();\n```';
		expect(checkExamples({ 'docs/setup.md': reference })[0].classification).toBe('syntax');
		expect(() => checkExamples({ 'docs/setup.md': '```svelte\n<script>$: name = value;</script>\n```' })).toThrow(/runes/);
	});

	it('distinguishes standalone syntax, intentional fragments, and manual commands', () => {
		const marker = '<!-- doc-code: fragment reason="deliberate excerpt" -->';
		const source = [
			'# Samples',
			'<!-- doc-code: ambient names="config" -->',
			'```js',
			'export const valid = config.value;',
			'```',
			marker,
			'```js',
			'const = broken;',
			'```',
			'```bash',
			'npm test',
			'```'
		].join('\n');
		const examples = checkExamples({ 'README.md': source });
		expect(examples.map((block) => block.classification))
			.toEqual(['syntax', 'fragment', 'command']);
		// An unmarked parse failure fails closed instead of inventing a fragment.
		const unmarked = source.replace(marker + '\n', '');
		expect(() => checkExamples({ 'README.md': unmarked }))
			.toThrow(/deliberate excerpt needs <!-- doc-code: fragment/);
	});

	it('uses the language compiler rather than accepting malformed code as metadata', () => {
		expect(syntaxProblem({ language: 'js', content: 'export const ok = 1;' })).toBeNull();
		expect(syntaxProblem({ language: 'js', content: 'export const = 1;' })).not.toBeNull();
		expect(syntaxProblem({ language: 'ts', content: 'const value: number = 1;' })).toBeNull();
		expect(syntaxProblem({ language: 'svelte', content: '<button>{label}</button>' })).toBeNull();
		expect(syntaxProblem({ language: 'json', content: '{"ok":true}' })).toBeNull();
		expect(syntaxProblem({ language: 'yaml', content: 'ok: true\n' })).toBeNull();
		for (const block of [
			{ language: 'ts', content: 'const value: = 1;' },
			{ language: 'svelte', content: '<button>{broken</button>' },
			{ language: 'json', content: '{broken}' },
			{ language: 'yaml', content: 'key: true\nkey: false' }
		]) expect(syntaxProblem(block)).not.toBeNull();
	});

	it('rejects README imports that are not present on the packaged declaration', () => {
		expect(packageImportProblems({
			language: 'js',
			content: "import { createDistributedLock } from 'svelte-adapter-uws-extensions/redis/lock';\n"
		})).toEqual([]);
		expect(packageImportProblems({
			language: 'js',
			content: "import { withLock } from 'svelte-adapter-uws-extensions/redis/lock';\n"
		})).toContain('svelte-adapter-uws-extensions/redis/lock has no declared export withLock');
	});


	it('resolves barrel exports and native members without accepting nonexistent APIs', () => {
		const block = content => ({ language: 'js', content });
		expect(packageImportProblems(block("import { isSafeUrl } from 'svelte-adapter-uws-extensions/safe-url';"))).toEqual([]);
		const prefix = "import { PRESSURE_REASONS } from 'svelte-adapter-uws-extensions/admission';\n";
		expect(memberSurfaceProblems(block(prefix + 'PRESSURE_REASONS.filter(Boolean);'))).toEqual([]);
		expect(memberSurfaceProblems(block(prefix + 'PRESSURE_REASONS.missingMethod();'))).toHaveLength(1);
		expect(memberSurfaceProblems(block(prefix + 'PRESSURE_REASONS.then();'))).toHaveLength(1);
		expect(memberSurfaceProblems(block(prefix + 'const { missingMethod } = PRESSURE_REASONS;'))).toHaveLength(1);
	});

	it('keeps application imports contextual and rejects unexplained exceptions', () => {
		const fenced = content => '# Sample\n\n' + '```js\n' + content + '\n```\n';
		const tutorial = checkExamples({ 'README.md': fenced("import { config } from '$lib/config';\nexport const value = config.value;") });
		expect(tutorial[0].classification).toBe('tutorial');
		expect(() => checkExamples({ 'README.md': '<!-- doc-code: fragment -->\n```js\nreturn;\n```' })).toThrow();
		const badReason = '<!-- doc-code: no-run reason="skip it" -->\n```js\nexport const value = 1;\n```';
		expect(() => checkExamples({ 'README.md': badReason })).toThrow(/no-run reason/);
	});

	it('accepts browser globals without running client snippets under Node', () => {
		const browserJs = [
			'```js',
			"const chat = new WebSocket('ws://' + location.host + '/ws');",
			'chat.onmessage = event => console.log(event.data);',
			'```'
		].join('\n');
		const jsBlocks = checkExamples({ 'README.md': browserJs });
		expect(jsBlocks[0]).toMatchObject({ classification: 'syntax', reason: 'not runnable: requires-browser' });

		const browserTs = [
			'```ts',
			"const chat = new WebSocket('ws://' + location.host + '/ws');",
			'chat.onmessage = (event: MessageEvent) => console.log(event.data);',
			'```'
		].join('\n');
		const tsBlocks = checkExamples({ 'README.md': browserTs });
		expect(tsBlocks[0]).toMatchObject({ classification: 'syntax', reason: 'not runnable: requires-browser' });

		expect(() => checkExamples({ 'README.md': browserTs.replace('MessageEvent', 'number') }))
			.toThrow(/not assignable|does not exist/);

		const broken = [
			'```js',
			"const chat = new WebSocket('ws://' + location.host + '/ws');",
			'missingHelper(chat);',
			'```'
		].join('\n');
		expect(() => checkExamples({ 'README.md': broken })).toThrow('missing import or declaration for missingHelper');
	}, 90_000);
});

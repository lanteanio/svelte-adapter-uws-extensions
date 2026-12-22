import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { join } from 'node:path';
import { rolldown } from 'rolldown';

// Keep the installed peers in reach of the output, as in a deployed server.
export async function withCommonJsBundle(entry, run) {
	const root = mkdtempSync(join(process.cwd(), 'extensions-cjs-'));
	try {
		const input = join(root, 'consumer.mjs');
		const specifier = 'svelte-adapter-uws-extensions/' + entry;
		writeFileSync(input, `export * from '${specifier}';`);
		const bundle = await rolldown({ input, platform: 'node', logLevel: 'silent' });
		try {
			const { output } = await bundle.write({
				dir: root, format: 'cjs', entryFileNames: 'entry.cjs', chunkFileNames: '[hash].cjs'
			});
			if (output.some(chunk => chunk.type === 'chunk' && chunk.imports.includes(specifier))) {
				throw new Error('Unexpected external dependency on ' + specifier);
			}
		} finally {
			await bundle.close();
		}
		await run(createRequire(import.meta.url)(join(root, 'entry.cjs')));
	} finally {
		rmSync(root, { recursive: true, force: true });
	}
}

// Run the code a documentation page prints, so its tests cannot drift from it.
import { readFileSync } from 'node:fs';
import { inventoryMarkdown } from '../../scripts/check-doc-code.js';

const AsyncFunction = (async () => {}).constructor;

/** The one block of a page in `language` that contains `marker`. */
export function docExample(page, marker, language = 'js') {
	const source = readFileSync(new URL('../../' + page, import.meta.url), 'utf8');
	const blocks = inventoryMarkdown(source, page).filter(block => block.language === language && block.content.includes(marker));
	if (blocks.length !== 1) throw new Error(`${page}: ${blocks.length} ${language} blocks contain ${marker}`);
	return blocks[0].content;
}

/**
 * Load the one js block of a page that contains `marker` and return what it
 * exports. Each import resolves from `modules` by its specifier; `globals`
 * supplies the names the surrounding application would define.
 *
 * @param {string} page path from the repository root
 * @param {string} marker
 * @param {{ modules?: Record<string, object>, globals?: Record<string, unknown> }} [context]
 */
export async function loadDocExample(page, marker, { modules = {}, globals = {} } = {}) {
	const exported = [];
	const body = docExample(page, marker)
		.replace(/^import \{([^}]+)\} from '([^']+)';$/gm, (_line, names, from) => {
			if (!modules[from]) throw new Error(`${page}: no module given for ${from}`);
			return `const {${names.replaceAll(' as ', ': ')}} = modules[${JSON.stringify(from)}];`;
		})
		.replace(/^export const \{([^}]+)\}/gm, (_line, names) => {
			exported.push(...names.split(',').map(name => name.split(':').at(-1).trim()));
			return `const {${names}}`;
		})
		.replace(/^export ((?:async )?function|const|let) (\w+)/gm, (_line, kind, name) => {
			exported.push(name);
			return `${kind} ${name}`;
		})
		.replace(/^export const \{([\w, ]+)\}/gm, (_line, names) => {
			exported.push(...names.split(',').map(name => name.trim()));
			return `const {${names}}`;
		});
	return new AsyncFunction('modules', ...Object.keys(globals), `'use strict';\n${body}\nreturn { ${exported.join(', ')} };`)(modules, ...Object.values(globals));
}

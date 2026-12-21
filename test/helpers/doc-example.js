// Run the code a documentation page prints, so its tests cannot drift from it.
import { readFileSync } from 'node:fs';
import { inventoryMarkdown } from '../../scripts/check-doc-code.js';

const AsyncFunction = (async () => {}).constructor;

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
	const source = readFileSync(new URL('../../' + page, import.meta.url), 'utf8');
	const blocks = inventoryMarkdown(source, page).filter(block => block.language === 'js' && block.content.includes(marker));
	if (blocks.length !== 1) throw new Error(`${page}: ${blocks.length} js blocks contain ${marker}`);
	const exported = [];
	const body = blocks[0].content
		.replace(/^import \{([^}]+)\} from '([^']+)';$/gm, (_line, names, from) => {
			if (!modules[from]) throw new Error(`${page}: no module given for ${from}`);
			return `const {${names.replaceAll(' as ', ': ')}} = modules[${JSON.stringify(from)}];`;
		})
		.replace(/^export ((?:async )?function|const|let) (\w+)/gm, (_line, kind, name) => {
			exported.push(name);
			return `${kind} ${name}`;
		});
	return new AsyncFunction('modules', ...Object.keys(globals), `${body}\nreturn { ${exported.join(', ')} };`)(modules, ...Object.values(globals));
}

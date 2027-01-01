// Node parses the exports and imports of the nearest package.json for every
// module it loads, so the modules in src have a small one of their own.

import { readFileSync } from 'node:fs';
import { expect, it } from 'vitest';

const read = (path) => JSON.parse(readFileSync(new URL(path, import.meta.url), 'utf8'));
const inSource = (target) => typeof target === 'string'
	? target.replace(/^\.\/src\//, './')
	: Object.fromEntries(Object.entries(target).map(([condition, value]) => [condition, inSource(value)]));

it('gives the modules in src the imports of the package and no exports', () => {
	const own = read('../package.json');
	expect(read('../src/package.json')).toEqual({ type: own.type, imports: inSource(own.imports) });
});

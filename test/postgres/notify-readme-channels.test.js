// Every LISTEN channel name the README shows for createNotifyBridge is a name
// the bridge accepts. The bridge refuses anything but letters, digits and
// underscores at construction, so an example with a dash or a colon is one a
// reader cannot run.

import { describe, it, expect } from 'vitest';
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { mockPgClient } from '../helpers/mock-pg.js';
import { createNotifyBridge } from '../../src/postgres/notify.js';

const readme = readFileSync(fileURLToPath(new URL('../../README.md', import.meta.url)), 'utf8');

/** The text of a README section: from its heading line to the next heading of the same or a higher level. */
function section(heading) {
	const start = readme.indexOf('\n' + heading + '\n');
	if (start === -1) throw new Error('README has no section ' + heading);
	const level = heading.match(/^#+/)[0].length;
	const rest = readme.slice(start + heading.length + 2);
	const end = rest.search(new RegExp('^#{1,' + level + '} ', 'm'));
	return end === -1 ? rest : rest.slice(0, end);
}

/** Channel names written as `channel: '...'` or as a template literal, with each `${...}` filled by a sample key. */
function channelExamples(text) {
	const names = [];
	for (const match of text.matchAll(/channel: (?:'([^']*)'|\\?`([^`\\]*)\\?`)/g)) {
		const name = (match[1] ?? match[2]).replace(/\$\{[^}]*\}/g, 'acme_1');
		// `'...'` stands for "your channel name" in running text.
		if (name !== '...') names.push(name);
	}
	return names;
}

describe('README LISTEN channel examples', () => {
	it.each([
		['## LISTEN/NOTIFY bridge', 'table_changes'],
		['### Postgres LISTEN/NOTIFY', 'tenant_acme_1_changes']
	])('%s shows channel names createNotifyBridge accepts', (heading, shown) => {
		const names = channelExamples(section(heading));
		expect(names).toContain(shown);
		for (const name of names) {
			expect(() => createNotifyBridge(mockPgClient(), { channel: name }), name).not.toThrow();
		}
	});

	it('reads a template-literal example the way a reader would fill it in', () => {
		expect(channelExamples('(`channel: \\`tenant-${tenantId}:table_changes\\``) and { channel: \'...\' }')).toEqual(['tenant-acme_1:table_changes']);
		expect(() => createNotifyBridge(mockPgClient(), { channel: 'tenant-acme_1:table_changes' })).toThrow(/must match/);
	});
});

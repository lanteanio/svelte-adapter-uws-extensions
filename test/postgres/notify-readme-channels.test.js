// Every LISTEN channel name the guides show for createNotifyBridge is a name
// the bridge accepts. The bridge refuses anything but letters, digits and
// underscores at construction, so an example with a dash or a colon is one a
// reader cannot run.

import { describe, it, expect } from 'vitest';
import { readFileSync } from 'node:fs';
import { mockPgClient } from '../helpers/mock-pg.js';
import { createNotifyBridge } from '../../src/postgres/notify.js';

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

describe('LISTEN channel examples', () => {
	it.each([
		['extensions/notify.md', 'table_changes'],
		['operations/multi-tenant.md', 'tenant_acme_1_changes']
	])('%s shows channel names createNotifyBridge accepts', (path, shown) => {
		const guide = readFileSync(new URL('../../docs/' + path, import.meta.url), 'utf8');
		// The tenancy page also configures Redis channels, which allow colons.
		const names = channelExamples(path === 'extensions/notify.md' ? guide :
			guide.split(/^## /m).find(section => section.startsWith('Postgres LISTEN/NOTIFY')) ?? '');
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

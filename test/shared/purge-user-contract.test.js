// The erasure questions every store with purgeUser answers, on the in-memory
// stand-ins, and a scan of the source for a store that nobody asked.
import { readFileSync, readdirSync } from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import * as acorn from 'acorn';
import { describe, expect, it } from 'vitest';
import { mockPgClient } from '../helpers/mock-pg.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { fakeDeadLetterPg } from '../helpers/fake-pg-dead-letter.js';
import { POSTGRES_STORES, REDIS_STORES, purgeUserContract } from '../helpers/purge-user-contract.js';

for (const entry of REDIS_STORES) purgeUserContract(entry, () => mockRedisClient('erase:'));
for (const entry of POSTGRES_STORES) {
	if (entry.module === 'postgres/dead-letter.js') purgeUserContract(entry, () => fakeDeadLetterPg(), { cleanupInterval: 0, autoMigrate: false });
	else purgeUserContract(entry, () => mockPgClient(), { cleanupInterval: 0 });
}

const root = fileURLToPath(new URL('../..', import.meta.url));
const ENTRIES = [...REDIS_STORES, ...POSTGRES_STORES];

// Modules without purgeUser. DOCUMENTED ones keep application data, and the
// guide names each by this name. The others keep none, for the reason given.
const DOCUMENTED = {
	'postgres/alarm-store': 'postgres/alarm-store',
	'postgres/forget-jobs': 'postgres/forget-jobs',
	'postgres/jobs': 'postgres/jobs',
	'redis/alarm-store': 'redis/alarm-store',
	'redis/composite-ratelimit': 'createCompositeRateLimit',
	'redis/crdt': 'redis/crdt',
	'redis/forget-jobs': 'redis/forget-jobs',
	'redis/groups': 'redis/groups',
	'redis/revocation': 'redis/revocation',
	'redis/smooth-cluster': 'redis/smooth',
	'redis/upgrade-bucket': 'redis/upgrade-bucket'
};
const NO_USER_DATA = {
	'postgres/aggregate-generations': 'numbers per aggregate topic',
	'postgres/index': 'the client',
	'postgres/migrations': 'the schema history',
	'postgres/notify': 'relays notifications and stores nothing',
	'redis/aggregate-generations': 'numbers per aggregate topic',
	'redis/clock': 'reads the server clock',
	'redis/cluster-lifecycle': 'opens and ends the cluster client',
	'redis/clock-skew': 'compares clocks and stores nothing',
	'redis/dead-letter-page': 'scripts of the dead-letter store',
	'redis/emergency-scale': 'one factor for the fleet',
	'redis/fence': 'a counter per task or lock name',
	'redis/functions': 'loads the function library',
	'redis/index': 'the client',
	'redis/leader': 'a lease with the instance id',
	'redis/lease-scripts': 'scripts',
	'redis/lock': 'a lease with a random token',
	'redis/ntp-source': 'asks a time server',
	'redis/publish-rate': 'relays counts per topic and stores nothing',
	'redis/pubsub': 'relays messages and stores nothing',
	'redis/registry-history': 'the open tabs of one instance, which the registry erases with the user',
	'redis/replay-migrate': 'copies one replay buffer into the other, and both have purgeUser',
	'redis/sharded-pubsub': 'relays messages and stores nothing',
	'redis/token-bucket-script': 'scripts',
	'redis/topic-broadcast': 'relays messages and stores nothing',
	'redis/webhook-controls': 'counters per webhook endpoint'
};

function definesPurgeUser(source) {
	let found = false;
	const named = (key, computed) => (!computed && key?.name === 'purgeUser') || key?.value === 'purgeUser';
	(function walk(node) {
		if (found || !node || typeof node !== 'object') return;
		if (Array.isArray(node)) return node.forEach(walk);
		if (node.type === 'Property' || node.type === 'MethodDefinition' || node.type === 'PropertyDefinition') found = named(node.key, node.computed);
		else if (node.type === 'AssignmentExpression' && node.left.type === 'MemberExpression') found = named(node.left.property, node.left.computed);
		else if (node.type === 'FunctionDeclaration' || node.type === 'VariableDeclarator') found = named(node.id, false);
		if (!found) for (const key in node) walk(node[key]);
	})(acorn.parse(source, { ecmaVersion: 'latest', sourceType: 'module' }));
	return found;
}

const modules = ['redis', 'postgres'].flatMap(backend => readdirSync(path.join(root, 'src', backend), { recursive: true })
	.map(file => backend + '/' + file.replaceAll('\\', '/')).filter(file => file.endsWith('.js')));

describe('stores that keep application data', () => {
	it('asks every module with a purgeUser method', () => {
		const found = modules.filter(file => definesPurgeUser(readFileSync(path.join(root, 'src', file), 'utf8')));
		expect(found.sort()).toEqual(ENTRIES.map(entry => entry.module).sort());
		expect(found).toHaveLength(13);
	});

	it.each([
		'export const a = () => ({ async purgeUser() {} })', 'export class A { purgeUser() {} }', 'export class A { purgeUser = () => 0 }',
		"export const a = { ['purgeUser']: b }", 'a.purgeUser = b', 'export function purgeUser() {}', 'const purgeUser = b; export const a = { purgeUser }'
	])('sees the method in: %s', source => expect(definesPurgeUser(source)).toBe(true));
	it.each(['a.purgeUser(null, id)', '// purgeUser\nexport const a = "purgeUser"', 'export const a = { [purgeUser]: b }'])(
		'sees none in: %s', source => expect(definesPurgeUser(source)).toBe(false));

	it('gives a reason for every deliberate difference', () => {
		for (const { module, tenants, noBigint, ignoresTenant, openPlain } of ENTRIES) {
			if (tenants.exact || tenants.untenanted) expect(tenants.reason, module).toMatch(/\w/);
			if (noBigint !== undefined) expect(noBigint, module).toMatch(/\w/);
			if (openPlain) expect(ignoresTenant.reason, module).toMatch(/\w/);
		}
	});

	it('names every other module that keeps application data in the erasure guide', () => {
		const others = modules.filter(file => !/^\w+\/(_|.*\/)/.test(file)).map(file => file.slice(0, -3))
			.filter(name => !ENTRIES.some(entry => entry.module === name + '.js'));
		expect([...Object.keys(DOCUMENTED), ...Object.keys(NO_USER_DATA)].sort()).toEqual(others.sort());
		const guide = readFileSync(path.join(root, 'docs/extensions/erasure.md'), 'utf8').replaceAll('\r\n', '\n');
		const section = guide.split('\n### Stores without `purgeUser`\n')[1]?.split(/\n##+ /)[0] ?? '';
		expect(Object.values(DOCUMENTED).filter(name => !section.includes('`' + name + '`'))).toEqual([]);
	});
});

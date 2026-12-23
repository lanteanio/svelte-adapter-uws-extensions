// Members who join and leave on two servers at the same moment. Every client
// must end with the member list that the roster in Redis holds.
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { mockWs } from '../../helpers/mock-ws.js';
import { createGroup } from '../../../src/redis/groups.js';
import { knowsPageJoins } from '../../../src/shared/ws-subscriptions.js';

const ROLES = ['member', 'admin', 'viewer'];
const wait = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
let client;
const groups = [];

beforeEach(async () => {
	client = createBackendClient({ keyPrefix: 'inttest-groups-lists:' });
	await resetBackendKeys(client);
});
afterEach(async () => {
	for (const { group } of groups.splice(0)) group.destroy();
	await client.quit();
});

/** One server: frames reach its subscribed sockets, whose lists follow the adapter's group client. */
function server(name) {
	const members = new Map();
	const apply = (member, event, data) => {
		if (event === 'members') { member.list = data.map(({ role }) => role); member.lists++; }
		else if (event === 'join') member.list.push(data.role);
		else if (event === 'leave' && member.list.includes(data.role)) member.list.splice(member.list.indexOf(data.role), 1);
	};
	const platform = {
		publish(topic, event, data) {
			for (const [ws, member] of members) if (ws.isSubscribed(topic)) apply(member, event, data);
			return true;
		},
		send(ws, _topic, event, data) { apply(members.get(ws), event, data); return 1; }
	};
	const self = {
		group: createGroup(client, name),
		members,
		platform,
		async join(role) {
			const member = { ws: mockWs(), role, list: [], lists: 0 };
			members.set(member.ws, member);
			await self.group.join(member.ws, platform, role);
			return member;
		},
		async leave(member) {
			await self.group.leave(member.ws, platform);
			members.delete(member.ws);
		}
	};
	groups.push(self);
	return self;
}
const lists = (...servers) => servers.flatMap(({ members }) => [...members.values()].map(({ list }) => list.toSorted()));
const roles = (...servers) => servers.flatMap(({ members }) => [...members.values()].map(({ role }) => role)).toSorted();
async function settled(...servers) {
	const expected = roles(...servers);
	await expect.poll(() => lists(...servers), { timeout: 5000 }).toEqual(expected.map(() => expected));
}

describe('group member lists across servers', () => {
	it.each([0, 2])('150 pairs of joins %i ms apart, then a join against a leave', async (gap) => {
		const pairs = await Promise.all(Array.from({ length: 150 }, async (_, i) => {
			const a = server(gap + ':' + i), b = server(gap + ':' + i);
			await a.join('viewer');
			const leaving = await b.join('viewer');
			const first = a.join('member');
			if (gap) await wait(gap);
			await Promise.all([first, b.join('admin')]);
			return { a, b, leaving };
		}));
		await Promise.all(pairs.map(({ a, b }) => settled(a, b)));
		await Promise.all(pairs.map(async ({ a, b, leaving }) => {
			await Promise.all([b.leave(leaving), a.join('viewer')]);
			await settled(a, b);
		}));
	}, 60000);

	it('settles after a crowd reconnects to three servers', async () => {
		const servers = [server('crowd'), server('crowd'), server('crowd')];
		await Promise.all(servers.map((s) => s.join('viewer')));
		await Promise.all(Array.from({ length: 150 }, async (_, i) => {
			await wait(Math.random() * 300);
			const s = servers[i % 3];
			const member = await s.join(ROLES[i % 3]);
			if (i % 5 === 0) await s.leave(member);
		}));
		await settled(...servers);
	}, 30000);

	it('forgets a member whose socket closed before the join was announced', async () => {
		const near = server('cancelled'), far = server('cancelled');
		await near.join('member');
		await far.join('member');
		const ws = mockWs(), hgetall = client.redis.hgetall;
		let late;
		client.redis.hgetall = async (...args) => {
			client.redis.hgetall = hgetall;
			late = await far.join('viewer');
			void near.group.leave(ws);
			return hgetall.apply(client.redis, args);
		};
		expect(await near.group.join(ws, near.platform, 'admin')).toBe(false);
		expect(late.lists).toBe(1);
		await settled(near, far);
		expect(late.lists).toBe(2);
	});

	it('settles in 25 rooms where a fifth of the joins is cancelled at random', async () => {
		await Promise.all(Array.from({ length: 25 }, async (_, room) => {
			const servers = [0, 1, 2].map(() => server('random:' + room));
			await Promise.all(Array.from({ length: 60 }, async (_, i) => {
				await wait(Math.random() * 200);
				const s = servers[i % 3];
				const member = { ws: mockWs(), role: ROLES[Math.floor(Math.random() * 3)], list: [], lists: 0 };
				s.members.set(member.ws, member);
				const joining = s.group.join(member.ws, s.platform, member.role);
				if (i % 5 === 0) {
					await wait(Math.random() * 3);
					await s.leave(member);
					await joining;
				} else {
					await joining;
					if (i % 5 === 1) await s.leave(member);
				}
			}));
			await settled(...servers);
		}));
	}, 30000);

	it.runIf(knowsPageJoins)('150 pairs of a role change against a join on the other server', async () => {
		await Promise.all(Array.from({ length: 150 }, async (_, i) => {
			const a = server('role:' + i), b = server('role:' + i);
			const member = await a.join('viewer');
			await b.join('viewer');
			const changing = a.group.join(member.ws, a.platform, 'admin');
			member.role = 'admin';
			await Promise.all([changing, b.join('member')]);
			await settled(a, b);
			expect(await a.group.count()).toBe(3);
		}));
	}, 60000);

	it('reads the roster once for a join that nothing overlaps and never for publish()', async () => {
		const a = server('quiet'), b = server('quiet');
		let reads = 0;
		const hgetall = client.redis.hgetall.bind(client.redis);
		client.redis.hgetall = (...args) => { reads++; return hgetall(...args); };
		const joined = [];
		for (const s of [a, b, a, b]) { joined.push(await s.join('member')); await wait(150); }
		await a.group.publish({ publish: () => true }, 'news', { text: 'hello' });
		await b.leave(joined[1]);
		await wait(300);
		expect(reads).toBe(4);
		expect(joined.map(({ lists }) => lists)).toEqual([1, 1, 1, 1]);
		await settled(a, b);
	});
});

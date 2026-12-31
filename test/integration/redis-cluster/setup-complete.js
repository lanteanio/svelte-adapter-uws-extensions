// A test file may promote a replica or move slots. For about three seconds
// after a failover the servers leave the demoted node out of CLUSTER SLOTS,
// although its replication link is up. Each file starts when every server
// lists all three masters and three replicas. No slot may still be marked as
// moving: a server that keeps such a mark answers ASK once it is the master.
import Redis from 'ioredis';
import { beforeAll, expect, vi } from 'vitest';

beforeAll(async () => {
	const ports = new Set(Object.values(JSON.parse(process.env.INTEGRATION_REDIS_CLUSTER_NAT_MAP)).map(({ port }) => port));
	const nodes = [...ports].map(port => new Redis(port, '127.0.0.1'));
	const listed = async node => {
		const ranges = (await node.cluster('SLOTS')).map(([, , ...members]) => members.map(member => member[2]));
		const moving = (await node.cluster('NODES')).match(/\[\d+-[<>]-/g) ?? [];
		return [new Set(ranges.map(([master]) => master)).size, new Set(ranges.flat()).size, moving];
	};
	try {
		await vi.waitFor(async () => expect(await Promise.all(nodes.map(listed))).toEqual(nodes.map(() => [3, 6, []])), { timeout: 60_000 });
	} finally { for (const node of nodes) node.disconnect(); }
});

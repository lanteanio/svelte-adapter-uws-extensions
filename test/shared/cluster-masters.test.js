// Work that has to reach every master of a Cluster, while ioredis lists only those it is connected to.
import { EventEmitter } from 'node:events';
import { afterEach, beforeEach, expect, it, vi } from 'vitest';
import { allMasters, allNodes, followSlotOwners, visitMasters } from '../../src/shared/cluster.js';
import { scanAndUnlink, scanEach, scanKeys } from '../../src/shared/redis-scan.js';
import { resetRuntimeEnv, setRuntimeEnv } from '../../src/shared/runtime.js';

beforeEach(() => {
	vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'performance'] });
	setRuntimeEnv({ clock: { monotonic: () => performance.now() } });
});
afterEach(() => { resetRuntimeEnv(); vi.useRealTimers(); });

const node = (port) => ({
	options: { host: '10.0.0.1', port }, status: 'ready', connect: async () => {},
	scan: vi.fn(async () => ['0', ['key:' + port]]), unlink: vi.fn(async () => 1),
	pipeline: () => { const pipe = { unlink: () => pipe, exec: async () => [[null, 1]] }; return pipe; }
});
const at = (...ports) => ports.map(port => '10.0.0.1:' + port);

/** Masters 1 to 3 with their replicas 11 to 13. \`read\` is what the next read of the slot map does. */
function cluster({ listed = [1, 2, 3], ranges = [at(1, 11), at(2, 12), at(3, 13)] } = {}) {
	const pool = new Map([1, 2, 3, 11, 12, 13].map(port => [port, node(port)]));
	/** What CLUSTER NODES says on `port`. `moving` maps a master to what follows its slots there. */
	const view = port => redis.listed.map(other => {
		const own = redis.slots.flatMap((range, slot) => range?.[0] === '10.0.0.1:' + other ? [slot] : []);
		const flags = other === port ? 'myself,master' : 'master';
		return ['id' + other, '10.0.0.1:' + other + '@1' + other, flags, '-', '0', '0', '1', 'connected',
			...own.length ? [own[0] + '-' + own.at(-1)] : [], ...other === port && redis.moving[port] ? [redis.moving[port]] : []].join(' ');
	}).join('\n');
	for (const [port, instance] of pool) instance.cluster = vi.fn(async () => view(port));
	const redis = Object.assign(new EventEmitter(), {
		moving: {},
		status: 'ready', listed,
		slots: Array.from({ length: 16384 }, (_, slot) => ranges[Math.floor(slot / 5462)]),
		nodes: role => (role === 'all' ? [...redis.listed, 11, 12, 13] : redis.listed).filter(port => pool.has(port)).map(port => pool.get(port)),
		ping: vi.fn(async () => {}), sendCommand() {}, pool,
		read: () => { redis.listed = [1, 2, 3]; },
		refreshSlotsCache: vi.fn(callback => queueMicrotask(() => { let error; try { redis.read(); } catch (cause) { error = cause; } callback(error); }))
	});
	return redis;
}
const ports = nodes => nodes.map(({ options }) => options.port);

it.each([['is missing', [1, 3]], ['is not', [1, 2, 3]]])('reads the slot map once for a job, whether a master %s', async (_label, listed) => {
	const redis = cluster({ listed });
	expect(await scanKeys(redis, 'key:*')).toEqual(['key:1', 'key:2', 'key:3']);
	expect(redis.refreshSlotsCache).toHaveBeenCalledTimes(1);
	for (const port of [1, 2, 3]) expect(redis.pool.get(port).scan).toHaveBeenCalledTimes(1);
});

it('finds a shard that was added since the client read the slot map', async () => {
	const redis = cluster({ listed: [1, 2], ranges: [at(1, 11), at(2, 12), at(2, 12)] });
	const added = () => { redis.slots = redis.slots.map((range, slot) => slot > 12000 ? at(3, 13) : range); redis.listed = [1, 2, 3]; };
	redis.read = added;
	expect(await scanKeys(redis, 'key:*')).toEqual(['key:1', 'key:2', 'key:3']);
});

it('shares the read among jobs that start together, but not one that began before the job', async () => {
	const redis = cluster(), answers = [];
	redis.refreshSlotsCache = vi.fn(callback => { answers.push(callback); });
	const jobs = [allMasters(redis), allMasters(redis)];
	await vi.advanceTimersByTimeAsync(0);
	expect(answers).toHaveLength(1);
	const later = [allMasters(redis), allMasters(redis)];
	await vi.advanceTimersByTimeAsync(0);
	expect(answers).toHaveLength(2);
	const done = vi.fn();
	later[0].then(done);
	answers[0]();
	await Promise.all(jobs);
	expect(done).not.toHaveBeenCalled();
	answers[1]();
	await Promise.all(later);
	expect(redis.refreshSlotsCache).toHaveBeenCalledTimes(2);
});

it('starts its own read after one of ioredis that is under way', async () => {
	const redis = cluster(), waiting = [];
	redis.isRefreshing = true;
	redis.refreshSlotsCache = vi.fn(callback => {
		if (redis.isRefreshing) waiting.push(callback);
		else { redis.listed = [1, 2, 3]; callback(); }
	});
	redis.listed = [1, 2];
	const job = allMasters(redis);
	await vi.advanceTimersByTimeAsync(0);
	expect(waiting).toHaveLength(1);
	redis.isRefreshing = false;
	for (const callback of waiting) callback();
	expect(ports(await job)).toEqual([1, 2, 3]);
	expect(redis.refreshSlotsCache).toHaveBeenCalledTimes(2);
});

it.each(['reconnecting', 'close', 'end'])('counts a node that ioredis lists as %s as missing', async (status) => {
	const redis = cluster();
	redis.pool.get(2).status = status;
	await expect(allMasters(redis)).rejects.toMatchObject({ code: 'CONNECTION_FAILED', message: expect.stringContaining('10.0.0.1:2') });
	expect(allNodes(redis)).toBeNull();
	// The replica takes over. ioredis goes on dialling the old master, as a replica.
	redis.read = () => { redis.slots = redis.slots.map(range => range[0] === '10.0.0.1:2' ? at(12, 2) : range); redis.listed = [1, 12, 3]; };
	const job = scanKeys(redis, 'key:*');
	await vi.advanceTimersByTimeAsync(1000);
	expect(await job).toEqual(['key:1', 'key:12', 'key:3']);
});

it('names the successor after a failover', async () => {
	const redis = cluster({ listed: [1, 3] });
	redis.read = () => { redis.slots = redis.slots.map(range => range[0] === '10.0.0.1:2' ? at(12) : range); redis.listed = [1, 12, 3]; };
	expect(ports(await allMasters(redis))).toEqual([1, 12, 3]);
});

it.each([
	['the map still names it', () => {}],
	['the map cannot be read', () => { throw new Error('no node answered'); }]
])('rejects before anything is deleted when a master stays missing because %s', async (_label, read) => {
	const redis = cluster({ listed: [1, 3] });
	redis.read = read;
	await expect(scanAndUnlink(redis, 'key:*')).rejects.toMatchObject({ code: 'CONNECTION_FAILED', message: expect.stringContaining('10.0.0.1:2') });
	for (const { scan } of redis.pool.values()) expect(scan).not.toHaveBeenCalled();
	const visited = [], partial = visitMasters(redis, ({ options }) => { visited.push(options.port); }, { partial: true });
	const failed = expect(partial).rejects.toMatchObject({ code: 'CONNECTION_FAILED' });
	await vi.advanceTimersByTimeAsync(1000);
	await failed;
	expect(visited).toEqual([1, 3]);
});

it('rejects when the slot map cannot be read although every known master is there', async () => {
	const redis = cluster();
	redis.read = () => { throw new Error('no node answered'); };
	await expect(scanAndUnlink(redis, 'key:*')).rejects.toMatchObject({ code: 'CONNECTION_FAILED', cause: { message: 'no node answered' } });
	for (const { scan } of redis.pool.values()) expect(scan).not.toHaveBeenCalled();
});

const give = (redis, from, to) => { redis.slots = redis.slots.map((range, slot) => slot >= from && slot < from + 10 ? at(to) : range); };
it('visits every master again when a slot moved meanwhile, and names a key once', async () => {
	const redis = cluster();
	const { scan } = redis.pool.get(1);
	// The slot of key:moved goes from the last master to the first, which was scanned already.
	redis.pool.get(2).scan.mockImplementationOnce(async () => {
		give(redis, 10924, 1);
		scan.mockImplementation(async () => ['0', ['key:1', 'key:moved']]);
		return ['0', ['key:2']];
	});
	expect((await scanKeys(redis, 'key:*')).sort()).toEqual(['key:1', 'key:2', 'key:3', 'key:moved']);
	expect(scan).toHaveBeenCalledTimes(2);
	expect(redis.refreshSlotsCache).toHaveBeenCalledTimes(2);
});

it.each([
	['a slot is only partly moved', redis => { redis.moving = { 3: '[10924->-id1]', 1: '[10924-<-id3]' }; }],
	['the user may not run CLUSTER NODES', redis => { for (const node of redis.pool.values()) node.cluster = async () => { throw Object.assign(new Error('NOPERM'), { name: 'ReplyError' }); }; }]
])('visits every master twice while %s', async (_label, change) => {
	const redis = cluster(), visited = [];
	change(redis);
	await scanEach(redis, 'key:*', ([key]) => { visited.push(key); });
	expect(visited).toEqual(['key:1', 'key:2', 'key:3', 'key:1', 'key:2', 'key:3']);
});

it('waits for a master that receives its first slot, and rejects if it takes too long', async () => {
	const redis = cluster({ listed: [1, 2], ranges: [at(1, 11), at(2, 12), at(2, 12)] });
	redis.read = () => {};
	redis.moving = { 2: '[12000->-id3]' };
	let failed = expect(scanAndUnlink(redis, 'key:*')).rejects.toMatchObject({ code: 'CONNECTION_FAILED' });
	await vi.advanceTimersByTimeAsync(4000);
	await failed;
	for (const { scan } of redis.pool.values()) expect(scan).not.toHaveBeenCalled();
	const job = scanKeys(redis, 'key:*');
	await vi.advanceTimersByTimeAsync(1500);
	redis.moving = {};
	redis.listed = [1, 2, 3];
	give(redis, 12000, 3);
	await vi.advanceTimersByTimeAsync(1000);
	expect(await job).toEqual(['key:1', 'key:2', 'key:3']);
});

it('reads the map at most once a second, together with the client that follows its slot owners', async () => {
	const redis = cluster({ listed: [1, 3] });
	redis.read = () => {};
	followSlotOwners(redis);
	const failed = vi.fn();
	const ask = () => { allMasters(redis).catch(failed); };
	redis.emit('-node', { options: { host: '10.0.0.1', port: 2 } });
	for (let ms = 0; ms < 5000; ms += 50) { ask(); await vi.advanceTimersByTimeAsync(50); }
	expect(redis.refreshSlotsCache.mock.calls.length).toBeGreaterThanOrEqual(5);
	expect(redis.refreshSlotsCache.mock.calls.length).toBeLessThanOrEqual(6);
	await vi.advanceTimersByTimeAsync(1000);
	expect(failed).toHaveBeenCalledTimes(100);
	redis.emit('disconnecting');
});

it('counts no subscribers while a replica is missing, and reads the map for the next time', async () => {
	const redis = cluster();
	const replica = redis.pool.get(12);
	redis.pool.delete(12);
	redis.read = () => { redis.pool.set(12, replica); };
	expect(allNodes(redis)).toBeNull();
	await vi.advanceTimersByTimeAsync(1);
	expect(allNodes(redis)).toHaveLength(6);
	expect(redis.refreshSlotsCache).toHaveBeenCalledTimes(1);
});

it('keeps the list of ioredis with a master that has no slots, and without a slot map', async () => {
	const keep = redis => Object.assign(redis, { read() {} });
	const empty = keep(cluster({ ranges: [at(1, 11), at(1, 11), at(3, 13)] }));
	expect(ports(await allMasters(empty))).toEqual([1, 2, 3]);
	const uncovered = keep(cluster({ listed: [1, 3], ranges: [at(1, 11), undefined, at(3, 13)] }));
	expect(ports(await allMasters(uncovered))).toEqual([1, 3]);
	for (const slots of [undefined, []]) {
		const bare = Object.assign(keep(cluster({ listed: [1] })), { slots });
		expect(ports(await allMasters(bare))).toEqual([1]);
	}
	const single = { scan() {} };
	expect(await allMasters(single)).toEqual([single]);
});

it('waits for the first discovery of a new Cluster and rejects without any master', async () => {
	const redis = Object.assign(cluster({ listed: [] }), { status: 'connecting' });
	redis.ping.mockImplementation(async () => { redis.status = 'ready'; redis.listed = [1, 2, 3]; });
	expect(ports(await allMasters(redis))).toEqual([1, 2, 3]);
	const none = Object.assign(cluster({ listed: [] }), { slots: [], read() {} });
	await expect(allMasters(none)).rejects.toMatchObject({ code: 'CONNECTION_FAILED' });
});

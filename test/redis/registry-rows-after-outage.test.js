import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { WS_SESSION_ID } from 'svelte-adapter-uws/testing';
import { createConnectionRegistry } from '../../src/redis/registry.js';
import { createCircuitBreaker } from '../../src/shared/breaker.js';
import { SUBSCRIBER_RESTORED } from '../../src/shared/redis-subscriber.js';
import { setRuntimeEnv, resetRuntimeEnv } from '../../src/shared/runtime.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { mockWs } from '../helpers/mock-ws.js';
import { aroundOpens } from '../helpers/registry-open.js';

const flush = async () => { for (let i = 0; i < 5; i++) await new Promise(resolve => setImmediate(resolve)); };
const KEY = 'conns:user';
let client, servers, starting, time;
beforeEach(() => {
	servers = [];
	time = Date.UTC(2026, 0, 1);
	client = mockRedisClient('rows-after-outage:');
	// The first open starts the heartbeat of its server.
	setRuntimeEnv({ clock: { now: () => time, monotonic: () => time, wallEpoch: () => time }, timers: {
		setInterval(cb) { starting.tick = async () => { cb(); await flush(); }; return { unref() {} }; },
		clearInterval() {}
	} });
});
afterEach(async () => { for (const s of servers) await s.registry.destroy(); resetRuntimeEnv(); });

function server(options = {}) {
	const s = { platform: mockPlatform(), subscribers: [] };
	const own = Object.create(client);
	let down = false, loseReplies = false;
	const offline = async () => { throw new Error('offline'); };
	const replaced = {};
	own.redis = new Proxy(client.redis, { get(target, name) {
		if (down && typeof name === 'string') {
			if (name.startsWith('ecmd_')) return offline;
			if (name === 'multi' || name === 'pipeline') return () => { throw new Error('offline'); };
		}
		if (loseReplies && typeof name === 'string') {
			const lost = async (run) => { await run(); throw new Error('no reply'); };
			if (name.startsWith('ecmd_')) return (...args) => lost(() => target[name](...args));
			if (name === 'multi' || name === 'pipeline') return () => {
				const pipe = target[name]();
				return new Proxy(pipe, { get: (_, key) => key === 'exec' ? () => lost(() => pipe.exec()) : pipe[key].bind(pipe) });
			};
		}
		return replaced[name] ?? target[name];
	} });
	own.duplicate = (...args) => {
		const sub = client.duplicate(...args), { on } = sub;
		// As over a real connection, no message arrives inside the call that sends it.
		sub.on = (event, fn) => on(event, event === 'message' ? (...message) => { setImmediate(fn, ...message); } : fn);
		s.subscribers.push(sub);
		return sub;
	};
	s.client = own;
	s.registry = createConnectionRegistry(own, {
		identify: ws => ws.getUserData().userId,
		attributes: ws => ({ room: 'r', tab: ws.getUserData()[WS_SESSION_ID] }),
		...options
	});
	s.open = async (ws) => { starting = s; await s.registry.hooks.open(ws, { platform: s.platform }); };
	s.close = async (ws) => { await s.registry.hooks.close(ws, { platform: s.platform }); await flush(); };
	s.down = () => { down = true; };
	s.up = () => { down = loseReplies = false; };
	s.loseReplies = () => { loseReplies = true; };
	// The server misses what the others send until it is connected again.
	s.deaf = () => {
		const kept = s.subscribers.map(sub => [sub, [...sub._subscribedChannels]]);
		for (const [sub] of kept) sub._subscribedChannels.clear();
		return async () => {
			for (const [sub, channels] of kept) {
				for (const channel of channels) sub._subscribedChannels.add(channel);
				sub._listeners.get(SUBSCRIBER_RESTORED)();
			}
			await flush();
		};
	};
	s.replace = (name, fn) => { replaced[name] = fn; };
	servers.push(s);
	return s;
}
const tab = (sessionId, userId = 'user') => mockWs(userId ? { userId, [WS_SESSION_ID]: sessionId } : {});
/** Watch the refresh commands of a server: the number of arguments behind the key, or of rows that one renews. */
function refreshes(s) {
	const seen = [], pipeline = client.redis.pipeline.bind(client.redis), run = client.redis.eval;
	client.redis.eval = (script, keys, ...args) => {
		if (script.includes('REGISTRY_RENEW')) seen.push('renews ' + keys);
		return run.call(client.redis, script, keys, ...args);
	};
	s.replace('pipeline', () => {
		const pipe = pipeline();
		return new Proxy(pipe, { get(target, name) {
			const value = target[name];
			if (typeof value !== 'function' || name === 'exec') return typeof value === 'function' ? value.bind(target) : value;
			return (...args) => { seen.push(args.filter(arg => typeof arg !== 'string' || !arg.includes('REGISTRY_REFRESH')).length); return value.apply(target, args); };
		} });
	});
	return seen;
}
async function reaches(from, owner, ws) {
	const event = 'e' + Math.random();
	await from.registry.request('user', event);
	expect(owner.platform.requested.at(-1)).toMatchObject({ ws, event });
	expect(await from.registry.sendTo({ room: 'r' }, 't', event, 1)).toBe(1);
	await flush();
	expect(owner.platform.sent.filter(frame => frame.event === event)).toMatchObject([{ ws }]);
}

const outages = {
	'the page is reloaded': async (s, first) => {
		s.down();
		await s.close(first);
		const next = tab('next');
		await s.open(next);
		return next;
	},
	'the new page connects before the old one closes': async (s, first) => {
		s.down();
		const next = tab('next');
		await s.open(next);
		await s.close(first);
		return next;
	},
	'a second tab is opened': async (s) => {
		s.down();
		const second = tab('second');
		await s.open(second);
		return second;
	},
	'the second tab is closed': async (s, first) => {
		const second = tab('second');
		await s.open(second);
		s.down();
		await s.close(second);
		return first;
	},
	'a second tab is opened and closed': async (s, first) => {
		s.down();
		const second = tab('second');
		await s.open(second);
		await s.close(second);
		return first;
	}
};
it.each(Object.entries(outages))('reaches the open page with the next heartbeat when %s without Redis', async (_label, change) => {
	const home = server(), peer = server();
	await peer.open(tab('none', null));
	const first = tab('first');
	await home.open(first);
	await reaches(peer, home, first);
	const open = await change(home, first);
	home.up();
	await home.tick();
	await reaches(peer, home, open);
	await reaches(home, home, open);
	// The peers match the attributes of the page that is open.
	expect(await peer.registry.sendTo({ tab: open.getUserData()[WS_SESSION_ID] }, 't', 'own', 1)).toBe(1);

	// From here on the heartbeat sends what it always sends.
	const seen = refreshes(home);
	await home.tick();
	expect(seen).toEqual(['renews 1']);
});

it('leaves the row of a newer connection on another server alone', async () => {
	const home = server(), other = server();
	const first = tab('first'), newer = tab('newer');
	await home.open(first);
	await other.open(newer);
	home.down();
	await home.close(first);
	await home.open(tab('next'));
	home.up();
	await home.tick();
	await home.tick();
	expect(await home.registry.lookup('user')).toMatchObject({ instanceId: other.registry.instanceId, sessionId: 'newer' });
});

it('takes nothing over for an open that waits for its reply', async () => {
	const home = server(), first = tab('first'), next = tab('next');
	await home.open(first);
	const reply = Promise.withResolvers();
	const back = aroundOpens(client.redis, async (send) => { await reply.promise; return send(); });
	const opening = home.open(next);
	// The heartbeat finds the new tab registered.
	await flush();
	await home.tick();
	expect(await home.registry.lookup('user')).toMatchObject({ sessionId: 'first' });
	reply.resolve();
	await opening;
	back();
	expect(await home.registry.lookup('user')).toMatchObject({ sessionId: 'next' });
});

it.each([
	// The close finds no row of its own to delete.
	['its only tab closes', false],
	// The close brings the older tab back, which Redis refuses.
	['its newer tab closes', true]
])('finds a person on another server again after an open here failed and %s', async (_label, older) => {
	const home = server(), other = server();
	const first = tab('first'), there = tab('there'), failed = tab('failed');
	if (older) await home.open(first);
	else await home.open(tab('none', null));
	await other.open(there);
	await flush();
	home.down();
	await home.open(failed);
	home.up();
	await home.close(failed);
	await home.tick();
	await reaches(home, other, there);
});

it('finds the owner of a row after an open breaker refused to restore an older tab', async () => {
	const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 60000 });
	const home = server({ breaker, maxEnvelopeBytes: 400 }), other = server({ maxEnvelopeBytes: 400 });
	// Its attributes do not fit into a message, so nobody hears of its tab.
	const silent = server({ maxEnvelopeBytes: 400, attributes: () => ({ room: 'r', about: 'x'.repeat(400) }) });
	try {
		await home.open(tab('first'));
		const newer = tab('newer'), there = tab('there');
		await other.open(newer);
		await silent.open(there);
		await flush();
		breaker.failure(new Error('down'));
		await other.close(newer);
		breaker.reset();
		await home.tick();
		await home.tick();
		await reaches(home, silent, there);
	} finally { breaker.destroy(); }
});

it('does not bring an erased user back', async () => {
	const home = server(), peer = server(), first = tab('first');
	await peer.open(tab('none', null));
	await home.open(first);
	// The server misses the message of the erasure.
	home.deaf();
	await peer.registry.purgeUser(null, 'user');
	home.down();
	await home.close(first);
	await home.open(tab('next'));
	home.up();
	await home.tick();
	await home.tick();
	expect(await peer.registry.lookup('user')).toBeNull();
	expect(await client.redis.hgetall(client.key(KEY))).not.toHaveProperty('attrs');
	expect(home.registry.size()).toBe(0);
});

it('keeps a person in the index whose row survived a restore that failed', async () => {
	const home = server(), peer = server(), first = tab('first'), second = tab('second');
	await peer.open(tab('none', null));
	await home.open(first);
	// Only the master of the row is away: the close message still arrives.
	home.down();
	await home.open(second);
	await home.close(second);
	await client.redis.publish(client.key('__registry-events'), JSON.stringify({ type: 'close', userId: 'user', instanceId: home.registry.instanceId }));
	await flush();
	home.up();
	expect(await peer.registry.sendTo({ room: 'r' }, 't', 'gone', 1)).toBe(0);
	expect(await client.redis.hget(client.key(KEY), 'sessionId')).toBe('first');
	const seen = refreshes(home);
	await home.tick();
	await reaches(peer, home, first);
	await reaches(home, home, first);
	await home.tick();
	expect(seen).toEqual([12, 'renews 1']);
});

it.each([
	['in the first scan', false],
	['in the scan after a reconnect', true]
])('a close from another server discards only a row of that server %s', async (_label, again) => {
	const home = server(), other = server(), late = server();
	await other.open(tab('none', null));
	let restored;
	if (again) {
		await late.open(tab('none', null));
		restored = late.deaf();
	}
	await home.open(tab('first'));
	const { pipeline } = client.redis;
	let closer = other.registry.instanceId;
	late.replace('pipeline', () => {
		const pipe = pipeline.call(client.redis);
		return new Proxy(pipe, { get: (_, name) => name !== 'exec' ? pipe[name].bind(pipe) : async () => {
			await client.redis.publish(client.key('__registry-events'), JSON.stringify({ type: 'close', userId: 'user', instanceId: closer }));
			await flush();
			return pipe.exec();
		} });
	});
	const scan = async () => {
		if (again) await restored();
		else await late.open(tab('none', null));
		await flush();
		await flush();
	};
	await scan();
	expect(await late.registry.sendTo({ room: 'r' }, 't', 'hello', 1)).toBe(1);
	if (!again) return;
	closer = home.registry.instanceId;
	await scan();
	expect(await late.registry.sendTo({ room: 'r' }, 't', 'hello', 1)).toBe(0);
});

function randomFrom(seed) {
	return () => {
		seed = (seed + 0x6d2b79f5) | 0;
		let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
		t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
		return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
	};
}
it.each(Array.from({ length: Number(process.env.ROWS_SEEDS || 40) }, (_, i) => [i + 1]))('reaches every connected user and nobody else after ttlSeconds and one heartbeat (seed %i)', async (seed) => {
	const random = randomFrom(seed), pick = list => list[Math.floor(random() * list.length)];
	const all = [server(), server(), server()], users = ['u1', 'u2', 'u3', 'u4'], log = [];
	const tabs = new Map(all.map(s => [s, []]));
	for (const s of all) await s.open(tab('none', null));
	const back = new Map();
	for (let step = 0, n = 0; step < 60; step++) {
		const s = pick(all), i = all.indexOf(s), what = random();
		if (what < 0.4) {
			const user = pick(users), ws = tab('t' + ++n, user);
			log.push(`${i} open ${user} t${n}`);
			tabs.get(s).push(ws);
			await s.open(ws);
		} else if (what < 0.7) {
			const open = tabs.get(s);
			if (!open.length) continue;
			const ws = open.splice(Math.floor(random() * open.length), 1)[0];
			log.push(`${i} close ${ws.getUserData().userId} ${ws.getUserData()[WS_SESSION_ID]}`);
			await s.close(ws);
		} else if (what < 0.78) { log.push(`${i} down`); s.down(); }
		else if (what < 0.84) { log.push(`${i} loses replies`); s.loseReplies(); }
		else if (what < 0.92) { log.push(`${i} up`); s.up(); await back.get(s)?.(); back.delete(s); }
		else if (what < 0.95) { if (!back.has(s)) { log.push(`${i} deaf`); back.set(s, s.deaf()); } }
		else { log.push(`${i} tick`); time += 30000; await s.tick(); }
	}
	for (const s of all) { s.up(); await back.get(s)?.(); }
	for (let i = 0; i < 4; i++) { time += 30000; for (const s of all) await s.tick(); }
	const connected = users.filter(user => all.some(s => tabs.get(s).some(ws => ws.getUserData().userId === user)));
	for (const from of all) {
		for (const s of all) { s.platform.sent.length = 0; s.platform.requested.length = 0; }
		await from.registry.sendTo({ room: 'r' }, 't', 'all', 1);
		await flush();
		const sent = new Set();
		for (const s of all) {
			// Never two tabs on one server.
			const here = s.platform.sent.map(frame => frame.ws.getUserData().userId);
			expect(new Set(here).size, log.join('\n')).toBe(here.length);
			for (const user of here) sent.add(user);
		}
		const online = [];
		for (const user of users) {
			try { await from.registry.request(user, 'ping'); online.push(user); } catch { /* offline */ }
		}
		expect({ sent: [...sent].sort(), online }, log.join('\n')).toEqual({ sent: connected, online: connected });
	}
});

describe('a Cluster that lacks a master while a server reads its index', () => {
	/** Two masters that share the double and own the users 'a...' and 'b...'. */
	function clustered(s) {
		const master = (port, first) => new Proxy(client.redis, { get(target, name) {
			if (name === 'options') return { host: '10.0.0.1', port };
			if (name === 'cluster') return async () => state.owners.map((slots, i) => 'id' + (i + 1) + ' 10.0.0.1:' + (i + 1) + '@1 ' + (i + 1 === port ? 'myself,' : '') + 'master - 0 0 1 connected ' + slots).join('\n');
			if (name !== 'scan') return target[name];
			return async (...args) => { const [cursor, keys] = await target.scan(...args); return [cursor, keys.filter(key => key.includes('conns:' + first))]; };
		} });
		const masters = [master(1, 'a'), master(2, 'b')];
		const state = { listed: masters, reads: 0, refresh: () => {}, owners: ['0-8191', '8192-16383'] };
		s.replace('nodes', () => state.listed);
		s.replace('status', 'ready');
		s.replace('slots', Array.from({ length: 16384 }, (_, slot) => ['10.0.0.1:' + (slot < 8192 ? 1 : 2)]));
		s.replace('refreshSlotsCache', (callback) => { state.reads++; state.refresh(); callback(); });
		return Object.assign(state, { masters });
	}
	async function people(...users) {
		const home = server();
		for (const userId of users) await home.open(tab('of ' + userId, userId));
		return home;
	}
	const reached = async (s) => s.registry.sendTo({ room: 'r' }, 't', 'hello', 1);

	it('keeps everybody after its subscriber came back, and reads again with the next heartbeat', async () => {
		await people('a1', 'b1');
		const s = server(), state = clustered(s);
		await s.open(tab('none', null));
		await flush();
		expect(await reached(s)).toBe(2);
		const restored = s.deaf();
		await people('a2', 'b2');
		state.listed = state.masters.slice(0, 1);
		time += 1000;
		await restored();
		// 'a2' was read, 'b1' was not dropped.
		expect(await reached(s)).toBe(3);
		state.refresh = () => { state.listed = state.masters; };
		time += 1000;
		await s.tick();
		await flush();
		expect(await reached(s)).toBe(4);
		// One for each scan.
		expect(state.reads).toBe(3);
	});

	it.each([['starts', false], ['reconnects', true]])('finds a person whose slot moves to a master it has read when it %s', async (_label, again) => {
		const s = server(), state = clustered(s);
		await s.open(tab('none', null));
		const restored = again && s.deaf();
		await people('a1', 'b1');
		const { scan } = state.masters[0];
		let moved = false;
		state.listed = state.masters.map((node, i) => new Proxy(node, { get(target, name) {
			if (name !== 'scan') return target[name];
			return async (...args) => {
				if (i === 0) return moved ? client.redis.scan(...args) : scan(...args);
				moved = true;
				state.owners = ['0-8192', '8193-16383'];
				return ['0', []];
			};
		} }));
		const other = again ? s : server();
		if (again) await restored();
		else {
			Object.assign(clustered(other), { listed: state.listed });
			await other.open(tab('none', null));
		}
		await flush();
		await flush();
		expect(await reached(other)).toBe(2);
	});

	it('starts with everybody it can read', async () => {
		await people('a1', 'b1');
		const s = server(), state = clustered(s);
		state.listed = state.masters.slice(0, 1);
		await s.open(tab('none', null));
		await flush();
		expect(await reached(s)).toBe(1);
		state.listed = state.masters;
		await s.tick();
		await flush();
		expect(await reached(s)).toBe(2);
	});

	it('goes on with the other masters when one does not answer', async () => {
		await people('a1', 'b1');
		const s = server(), state = clustered(s);
		const closed = async () => { throw new Error('Connection is closed.'); };
		const dead = { options: state.masters[0].options, scan: closed, cluster: closed };
		state.listed = [dead, state.masters[1]];
		await s.open(tab('none', null));
		await flush();
		expect(await reached(s)).toBe(1);
		state.listed = state.masters;
		await s.tick();
		await flush();
		expect(await reached(s)).toBe(2);
	});
});

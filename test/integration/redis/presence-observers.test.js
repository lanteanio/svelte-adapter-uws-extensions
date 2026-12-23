import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { beforeAll, describe, expect, it, onTestFinished, vi } from 'vitest';
import { WebSocket } from 'ws';
import { createRedisClient } from '../../../src/redis/index.js';
import { FINALIZE_JOIN_SCRIPT } from '../../../src/redis/presence/lua.js';
import { createCircuitBreaker } from '../../../src/shared/breaker.js';
import { evalCachedName } from '../../../src/shared/eval-cached.js';
import { createBackendClient, isClusterBackend, resetBackendKeys } from '../helpers/backend.js';
import { hashFieldTtl, nativeTestServer } from '../helpers/capabilities.js';
import { pubsubServers } from '../helpers/named-pubsub.js';
import { outageProxy } from '../helpers/outage-proxy.js';

const tap = '__presence:a';
const poll = read => expect.poll(read, { timeout: 5000, interval: 20 });

// Let Redis execute the command. Only the return of its reply is delayed.
function holdReply(target, method) {
	const original = target[method];
	const arrived = Promise.withResolvers(), resume = Promise.withResolvers();
	target[method] = async function (...args) {
		target[method] = original;
		const reply = await original.apply(this, args);
		arrived.resolve();
		await resume.promise;
		return reply;
	};
	onTestFinished(() => resume.resolve());
	return { arrived: arrived.promise, release: resume.resolve };
}

describe.runIf(nativeTestServer && hashFieldTtl)('Redis presence observers over native WebSockets', () => {
	let createTestServer, trackedSubscribe, createPresence;
	beforeAll(async () => {
		({ createTestServer } = await import('svelte-adapter-uws/testing'));
		({ trackedSubscribe } = await import('svelte-adapter-uws/subscriptions'));
		({ createPresence } = await import('../../../src/redis/presence.js'));
	});

	async function start({ authorize, breaker, hooks = all => all, connection } = {}) {
		const keyPrefix = 'observe:' + randomUUID() + ':';
		const client = connection ? createRedisClient({ ...connection, keyPrefix, autoShutdown: false }) : createBackendClient({ keyPrefix });
		const nodes = pubsubServers(client);
		onTestFinished(async () => {
			for (const node of nodes) if (node !== client.redis) node.disconnect();
			try { await resetBackendKeys(client); } finally { await client.quit(); }
		});
		const duplicate = client.duplicate.bind(client);
		let subscriber;
		client.duplicate = (...args) => (subscriber = duplicate(...args));
		const presence = createPresence(client, { binary: false, key: 'id', breaker });
		onTestFinished(() => presence.destroy());
		const handler = {
			...hooks(presence.hooks),
			upgrade: ({ headers }) => ({ id: headers['x-id'] })
		};
		if (authorize) {
			handler.subscribe = (ws, topic, ctx) => {
				const denial = authorize(ws, topic);
				if (denial) return denial;
				return presence.hooks.subscribe(ws, topic, ctx);
			};
		}
		// Clients pick their rooms here; the tests arm the grant gate where they need it.
		const server = await createTestServer({ handler, authorizeWireSubscribe: false });
		onTestFinished(() => server.close());
		const { platform } = server;

		async function connect(id) {
			const socket = server.track(new WebSocket(server.wsUrl, { headers: { 'x-id': id } }));
			const frames = [];
			const receive = frame => frame.type === 'batch' ? frame.events.forEach(receive) : frames.push(frame);
			socket.on('message', data => receive(JSON.parse(data.toString())));
			await once(socket, 'open');
			const ws = [...server.wsConnections].find(ws => ws.getUserData().id === id);
			function send(type, topic) {
				const ref = randomUUID();
				socket.send(JSON.stringify({ type, topic, ref }));
				return ref;
			}
			async function subscribe(topic) {
				const ref = send('subscribe', topic);
				await poll(() => frames.find(f => f.ref === ref)).toMatchObject({ type: 'subscribed', topic });
			}
			async function flush() {
				const ref = randomUUID();
				platform.send(ws, 'control', 'marker', { ref });
				await poll(() => frames.some(f => f.data?.ref === ref)).toBe(true);
			}
			const states = () => frames.filter(f => f.topic === tap && f.event === 'state').map(f => f.data);
			return { ws, socket, frames, send, subscribe, flush, states };
		}

		async function subscriptions(topic = 'a') {
			// NUMSUB reports only this node's subscribers, even on a cluster.
			const channel = client.key('presence:events:' + topic);
			const replies = await Promise.all(nodes.map(node => node.pubsub('NUMSUB', channel)));
			return replies.reduce((sum, reply) => sum + Number(reply[1]), 0);
		}
		return { connect, platform, presence, subscriptions, client, holdSubscribe: () => holdReply(subscriber, 'subscribe') };
	}

	it('checks a grant without joining, opening a channel or emitting a roster', async () => {
		const { connect, platform, presence, subscriptions } = await start();
		platform.authorizeWireSubscribe();
		const viewer = await connect('viewer');
		const check = () => platform.checkSubscribe(viewer.ws, 'a', { requireGrant: true });
		expect(await check()).toBe('FORBIDDEN');
		expect(await platform.subscribe(viewer.ws, tap)).toBe('FORBIDDEN');
		const other = await connect('other');
		expect(trackedSubscribe(other.ws, tap)).toBe(true);
		expect(await platform.checkSubscribe(other.ws, tap, { requireGrant: true })).toBe('FORBIDDEN');
		expect(trackedSubscribe(viewer.ws, 'a')).toBe(true);
		expect(await check()).toBeNull();
		await viewer.flush();
		expect(viewer.states()).toEqual([]);
		expect(viewer.ws.isSubscribed(tap)).toBe(false);
		expect(await subscriptions()).toBe(0);
		expect(await presence.count('a')).toBe(0);

		expect(await platform.subscribe(viewer.ws, tap)).toBeNull();
		expect(await platform.checkSubscribe(viewer.ws, tap, { requireGrant: true })).toBeNull();
		await viewer.flush();
		expect(viewer.states()).toEqual([{}]);
		expect(await presence.count('a')).toBe(0);
		viewer.send('unsubscribe', tap);
		await poll(subscriptions).toBe(0);
		expect(viewer.ws.isSubscribed('a')).toBe(true);
	});

	it.each(['the server takes the tap', 'the server takes the room', 'the client gives the tap back', 'the client leaves the room'])('forgets an observer when %s, without the unsubscribe hook', async how => {
		const { connect, platform, presence, subscriptions } = await start({ hooks: ({ message, close }) => ({ message, close }) });
		const viewer = await connect('viewer');
		for (const topic of ['a', 'b']) {
			await viewer.subscribe(topic);
			viewer.send('presence-snapshot', topic);
			await poll(() => viewer.ws.isSubscribed('__presence:' + topic)).toBe(true);
		}
		const topic = how.endsWith('room') ? 'a' : tap;
		if (how.startsWith('the server')) platform.unsubscribe(viewer.ws, topic);
		else viewer.send('unsubscribe', topic);
		await poll(subscriptions).toBe(0);
		expect(await subscriptions('b')).toBe(1);
		expect(viewer.ws.isSubscribed('__presence:b')).toBe(true);

		// The same connection can be a member afterwards, and its leave gives the tap back.
		await presence.join(viewer.ws, 'a', platform);
		expect(viewer.ws.isSubscribed(tap)).toBe(true);
		await presence.leave(viewer.ws, platform, 'a');
		expect(viewer.ws.isSubscribed(tap)).toBe(false);
		await poll(subscriptions).toBe(0);
		viewer.frames.length = 0;
		const other = await connect('other');
		await presence.join(other.ws, 'a', platform);
		presence.flushDiffs();
		await viewer.flush();
		expect(viewer.frames.filter(frame => frame.topic === tap)).toEqual([]);
		// And it can ask for the list again.
		await viewer.subscribe('a');
		viewer.send('presence-snapshot', 'a');
		await poll(viewer.states).toEqual([{ other: { id: 'other' } }]);
	});

	it('keeps a member whose tap the server took, and the list of a page whose member left', async () => {
		const { connect, platform, presence, subscriptions } = await start({ hooks: ({ message, close }) => ({ message, close }) });
		const viewer = await connect('viewer');
		await viewer.subscribe('a');
		viewer.send('presence-snapshot', 'a');
		await poll(() => viewer.states().length).toBe(1);
		await presence.join(viewer.ws, 'a', platform);
		await presence.leave(viewer.ws, platform, 'a');
		expect(viewer.ws.isSubscribed(tap)).toBe(true);
		await presence.join(viewer.ws, 'a', platform);
		platform.unsubscribe(viewer.ws, tap);
		await viewer.flush();
		expect(await presence.count('a')).toBe(1);
		expect(await subscriptions()).toBe(1);
		await presence.leave(viewer.ws, platform, 'a');
		await poll(subscriptions).toBe(0);
	});

	it('drops an unfinished reconnect snapshot when leaving one of two rooms', async () => {
		const { connect, platform, presence, subscriptions } = await start();
		const member = await connect('member');
		await member.subscribe('a');
		await member.subscribe('b');
		member.frames.length = 0;
		const grant = holdReply(platform, 'checkSubscribe');
		member.send('presence-snapshot', 'a');
		member.send('unsubscribe', 'a');
		await grant.arrived;
		await poll(() => presence.count('a')).toBe(0);
		grant.release();
		member.send('presence-snapshot', 'b');
		await poll(() => member.frames.some(f => f.topic === '__presence:b' && f.event === 'state' && f.data.member)).toBe(true);
		expect(member.states()).toEqual([]);
		expect(member.ws.isSubscribed(tap)).toBe(false);
		expect(await subscriptions()).toBe(0);
		expect(await subscriptions('b')).toBe(1);
	});

	it('forwards authorizationOnly through a custom subscribe wrapper without joining', async () => {
		const { connect, platform, presence, subscriptions } = await start({
			authorize: (ws, topic) => {
				if (topic.startsWith('__presence:')) return undefined;
				return (ws.getUserData().id === 'allowed' && topic === 'a') ? undefined : 'PRIVATE';
			}
		});
		const allowed = await connect('allowed');
		const blocked = await connect('blocked');
		expect(trackedSubscribe(allowed.ws, 'a')).toBe(true);
		expect(trackedSubscribe(blocked.ws, 'a')).toBe(true);
		expect(await platform.checkSubscribe(allowed.ws, 'a', { requireGrant: true })).toBeNull();
		expect(await platform.checkSubscribe(blocked.ws, 'a', { requireGrant: true })).toBe('PRIVATE');
		expect(trackedSubscribe(allowed.ws, tap)).toBe(true);
		expect(trackedSubscribe(blocked.ws, tap)).toBe(true);
		expect(await platform.checkSubscribe(allowed.ws, tap, { requireGrant: true })).toBeNull();
		expect(await platform.checkSubscribe(blocked.ws, tap, { requireGrant: true })).toBe('PRIVATE');
		await Promise.all([allowed.flush(), blocked.flush()]);
		expect(allowed.states()).toEqual([]);
		expect(blocked.states()).toEqual([]);
		expect(await presence.count('a')).toBe(0);
		expect(await subscriptions()).toBe(0);
	});

	it('keeps the roster for a client store when only its participant leaves, and for other sockets on a room unsubscribe', async () => {
		const { connect, platform, presence, subscriptions, client } = await start();
		const member = await connect('member'), observer = await connect('observer'), peer = await connect('peer');
		await member.subscribe('a');
		expect(trackedSubscribe(observer.ws, 'a')).toBe(true);
		await presence.sync(observer.ws, 'a', platform);
		await Promise.all([member.flush(), observer.flush()]);
		member.frames.length = 0;
		const read = holdReply(client.redis, 'hgetall');
		member.send('presence-snapshot', 'a');
		await read.arrived;
		await presence.leave(member.ws, platform, 'a');
		await poll(() => presence.count('a')).toBe(0);
		read.release();
		await poll(() => member.states().length).toBe(1);
		await peer.subscribe('a');
		await poll(() => member.frames.some(f => f.topic === tap && f.data?.joins?.peer)).toBe(true);
		await poll(() => observer.frames.some(f => f.topic === tap && f.data?.joins?.peer)).toBe(true);
		member.send('unsubscribe', 'a');
		await poll(() => member.ws.isSubscribed(tap)).toBe(false);
		expect(observer.ws.isSubscribed(tap)).toBe(true);
		peer.send('unsubscribe', 'a');
		await poll(() => observer.frames.some(f => f.topic === tap && f.data?.leaves?.peer)).toBe(true);
		expect(await subscriptions()).toBe(1);
		observer.send('unsubscribe', tap);
		await poll(subscriptions).toBe(0);
	});

	it('releases the tap and the Redis channel when a room is left or revoked after a wire snapshot', async () => {
		const { connect, platform, presence, subscriptions } = await start();
		const member = await connect('member'), peer = await connect('peer');
		await member.subscribe('a');
		await member.flush();
		member.frames.length = 0;
		member.send('presence-snapshot', 'a');
		await poll(() => member.states().length).toBe(1);
		member.send('unsubscribe', 'a');
		await poll(() => presence.count('a')).toBe(0);
		expect(member.ws.isSubscribed(tap)).toBe(false);
		await poll(subscriptions).toBe(0);

		// Server-side revocation via platform.unsubscribe must revoke an admitted observer too.
		await member.subscribe('a');
		await presence.sync(member.ws, 'a', platform);
		await member.flush();
		member.frames.length = 0;
		platform.unsubscribe(member.ws, 'a');
		await poll(() => presence.count('a')).toBe(0);
		expect(member.ws.isSubscribed(tap)).toBe(false);
		await poll(subscriptions).toBe(0);
		await peer.subscribe('a');
		await member.flush();
		expect(member.frames.filter(f => f.topic === tap)).toEqual([]);
		peer.send('unsubscribe', 'a');
		await poll(subscriptions).toBe(0);
	});

	it('cancels a tap before the grant check returns and refuses the pending subscribe', async () => {
		const { connect, platform, subscriptions } = await start();
		const viewer = await connect('viewer');
		expect(trackedSubscribe(viewer.ws, 'a')).toBe(true);
		const grant = holdReply(platform, 'checkSubscribe');
		const pending = platform.subscribe(viewer.ws, tap);
		await grant.arrived;
		viewer.send('unsubscribe', tap);
		await viewer.subscribe('b');
		grant.release();
		expect(await pending).toBe('FORBIDDEN');
		await viewer.flush();
		expect(viewer.states()).toEqual([]);
		expect(viewer.ws.isSubscribed(tap)).toBe(false);
		expect(await subscriptions()).toBe(0);
	});

	it('does not let an old SUBSCRIBE reply undo a rapid resubscribe', async () => {
		const { connect, platform, subscriptions, holdSubscribe } = await start();
		const viewer = await connect('viewer');
		await viewer.subscribe('b');
		expect(trackedSubscribe(viewer.ws, 'a')).toBe(true);
		const reply = holdSubscribe();
		const first = platform.subscribe(viewer.ws, tap);
		await reply.arrived;
		viewer.send('unsubscribe', tap);
		await poll(subscriptions).toBe(0);
		expect(await platform.subscribe(viewer.ws, tap)).toBeNull();
		reply.release();
		expect(await first).toBe('FORBIDDEN');
		await viewer.flush();
		expect(viewer.states()).toEqual([{}]);
		expect(viewer.ws.isSubscribed(tap)).toBe(true);
		expect(await subscriptions()).toBe(1);
		viewer.send('unsubscribe', tap);
		await poll(subscriptions).toBe(0);
	});

	it('cancels only one reader and lets it resubscribe before the old roster arrives', async () => {
		const { connect, client, platform, presence, subscriptions } = await start();
		const viewer = await connect('viewer'), other = await connect('other');
		for (const { ws } of [viewer, other]) expect(trackedSubscribe(ws, 'a')).toBe(true);
		const read = holdReply(client.redis, 'hgetall');
		const first = presence.sync(viewer.ws, 'a', platform);
		const second = presence.sync(other.ws, 'a', platform);
		await read.arrived;
		viewer.send('unsubscribe', tap);
		await viewer.subscribe('b');
		expect(await subscriptions()).toBe(1);
		expect(await platform.subscribe(viewer.ws, tap)).toBeNull();
		await viewer.flush();
		expect(viewer.states()).toEqual([{}]);
		expect(other.states()).toEqual([]);
		read.release();
		await Promise.all([first, second]);
		await Promise.all([viewer.flush(), other.flush()]);
		expect(viewer.states()).toEqual([{}]);
		expect(other.states()).toEqual([{}]);
		viewer.send('unsubscribe', tap);
		await poll(() => viewer.ws.isSubscribed(tap)).toBe(false);
		expect(await subscriptions()).toBe(1);
		other.send('unsubscribe', tap);
		await poll(subscriptions).toBe(0);
	});

	it('releases the channel on a failed roster read and allows a retry', async () => {
		const { connect, client, platform, presence, subscriptions } = await start();
		const viewer = await connect('viewer');
		expect(trackedSubscribe(viewer.ws, 'a')).toBe(true);
		const key = client.key('presence:topic:{a}');
		await client.redis.set(key, 'invalid');
		await expect(presence.sync(viewer.ws, 'a', platform)).rejects.toThrow(/WRONGTYPE/);
		expect(await subscriptions()).toBe(0);
		expect(viewer.ws.isSubscribed(tap)).toBe(false);
		await client.redis.del(key);
		await presence.sync(viewer.ws, 'a', platform);
		await viewer.flush();
		expect(viewer.states()).toEqual([{}]);
		await presence.leave(viewer.ws, platform, 'a');
		expect(await subscriptions()).toBe(0);
	});

	it('keeps a withdrawn tap closed for a participant until the client asks for the roster again', async () => {
		const { connect, client, platform, presence, subscriptions } = await start();
		const member = await connect('member');
		await member.subscribe('a');
		await member.flush();
		member.frames.length = 0;
		const read = holdReply(client.redis, 'hgetall');
		const pending = presence.sync(member.ws, 'a', platform);
		await read.arrived;
		expect(platform.unsubscribe(member.ws, tap)).toBe(true);
		read.release();
		await pending;
		await member.flush();
		expect(member.states()).toEqual([]);
		expect(member.ws.isSubscribed(tap)).toBe(false);
		expect(await presence.count('a')).toBe(1);
		member.send('presence-snapshot', 'a');
		await poll(() => member.states()).toEqual([{ member: { id: 'member' } }]);
		member.send('unsubscribe', 'a');
		await poll(subscriptions).toBe(0);
	});

	// An app can export only the hooks it needs, or do work of its own first.
	const withoutUnsubscribe = ({ message, close }) => ({ message, close });
	const lateUnsubscribe = all => ({
		...all,
		async unsubscribe(ws, topic, ctx) {
			await new Promise(resolve => setTimeout(resolve, 50));
			await all.unsubscribe(ws, topic, ctx);
		}
	});
	const withdrawals = [
		['the server revokes the room', (platform, viewer) => platform.unsubscribe(viewer.ws, 'a')],
		['the client leaves the room', (_, viewer) => viewer.send('unsubscribe', 'a')],
		['the server withdraws the tap', (platform, viewer) => platform.unsubscribe(viewer.ws, tap)],
		['the client leaves the tap', (_, viewer) => viewer.send('unsubscribe', tap)]
	];
	it.each([
		['no unsubscribe hook', withoutUnsubscribe], ['a slow unsubscribe hook', lateUnsubscribe], ['every hook', all => all]
	].flatMap(([wiring, hooks]) => withdrawals.map(([action, withdraw]) => [action, wiring, hooks, withdraw])))(
		'sends no roster when %s during the read (%s)', async (_action, _wiring, hooks, withdraw) => {
			const { connect, client, platform, presence, subscriptions } = await start({ hooks });
			platform.authorizeWireSubscribe();
			const viewer = await connect('viewer'), member = await connect('member'), late = await connect('late');
			await presence.join(member.ws, 'a', platform);
			// Granted without the subscribe hook, so the viewer only observes.
			expect(trackedSubscribe(viewer.ws, 'a')).toBe(true);
			const read = holdReply(client.redis, 'hgetall');
			viewer.send('presence-snapshot', 'a');
			await read.arrived;
			withdraw(platform, viewer);
			// A client frame reaches the server before the reply is released.
			const seen = viewer.frames.length;
			viewer.send('presence-snapshot', 'b');
			await viewer.flush();
			read.release();
			await presence.join(late.ws, 'a', platform);
			await presence.flushDiffs();
			await viewer.flush();
			expect(viewer.frames.slice(seen).filter(f => f.topic === tap)).toEqual([]);
			expect(viewer.ws.isSubscribed(tap)).toBe(false);
			await presence.leave(member.ws, platform, 'a');
			await presence.leave(late.ws, platform, 'a');
			await poll(subscriptions).toBe(0);
		});

	const givesUp = [
		['the client', (platform, member) => member.send('unsubscribe', tap)],
		['the server', (platform, member) => platform.unsubscribe(member.ws, tap)]
	];
	it.each(givesUp.flatMap(([who, giveUp]) => ['roster', 'confirmation'].flatMap(step => [
		[who, step, 'every hook', all => all, giveUp], [who, step, 'no unsubscribe hook', withoutUnsubscribe, giveUp]
	])))('keeps the roster closed when %s gives it up while the %s of a join waits (%s)', async (_who, step, _wiring, hooks, giveUp) => {
		const { connect, client, platform, presence } = await start({ hooks });
		const member = await connect('member'), peer = await connect('peer');
		const { redis } = client;
		const reply = holdReply(redis, step === 'roster' ? 'hgetall' : evalCachedName(redis, FINALIZE_JOIN_SCRIPT));
		const joining = presence.join(member.ws, 'a', platform);
		await reply.arrived;
		giveUp(platform, member);
		// The next client frame is handled after the unsubscribe.
		await member.subscribe('b');
		reply.release();
		await joining;
		await presence.join(peer.ws, 'a', platform);
		presence.flushDiffs();
		await member.flush();
		expect(member.ws.isSubscribed(tap)).toBe(false);
		expect(member.frames.filter(f => f.topic === tap)).toEqual([]);
		expect((await presence.list('a')).map(data => data.id).sort()).toEqual(['member', 'peer']);

		expect(trackedSubscribe(member.ws, 'a')).toBe(true);
		member.send('presence-snapshot', 'a');
		await poll(() => member.states()).toEqual([{ member: { id: 'member' }, peer: { id: 'peer' } }]);
		await presence.leave(peer.ws, platform, 'a');
		await poll(() => member.frames.some(f => f.topic === tap && f.data?.leaves?.peer)).toBe(true);
		expect(await presence.count('a')).toBe(1);
	});

	it('keeps the roster that a snapshot request opened again while the join waits', async () => {
		const { connect, client, platform, presence } = await start();
		const member = await connect('member'), peer = await connect('peer');
		expect(trackedSubscribe(member.ws, 'a')).toBe(true);
		const read = holdReply(client.redis, 'hgetall');
		const joining = presence.join(member.ws, 'a', platform);
		await read.arrived;
		platform.unsubscribe(member.ws, tap);
		member.send('presence-snapshot', 'a');
		await member.subscribe('b');
		read.release();
		await joining;
		await poll(() => member.states().at(-1)).toEqual({ member: { id: 'member' } });
		expect(member.ws.isSubscribed(tap)).toBe(true);
		await presence.join(peer.ws, 'a', platform);
		await poll(() => member.frames.some(f => f.topic === tap && f.data?.joins?.peer)).toBe(true);
	});

	it('takes back a room that the subscribe hook granted after it was revoked', async () => {
		let release;
		const held = new Promise(resolve => { release = resolve; }), asked = vi.fn();
		const { connect, platform, subscriptions } = await start({ authorize: async (ws, topic) => {
			asked();
			await held;
			trackedSubscribe(ws, topic);
		} });
		const viewer = await connect('viewer');
		expect(trackedSubscribe(viewer.ws, 'a')).toBe(true);
		viewer.send('presence-snapshot', 'a');
		await poll(() => asked.mock.calls.length).toBe(1);
		platform.unsubscribe(viewer.ws, 'a');
		release();
		await viewer.flush();
		expect(viewer.ws.isSubscribed('a')).toBe(false);
		expect(viewer.ws.isSubscribed(tap)).toBe(false);
		expect(viewer.states()).toEqual([]);
		expect(await subscriptions()).toBe(0);
	});

	it('keeps the tap of a member who rejoined while an old snapshot was pending', async () => {
		const { connect, client, platform, presence, subscriptions } = await start();
		const member = await connect('member'), peer = await connect('peer');
		await member.subscribe('a');
		const read = holdReply(client.redis, 'hgetall');
		member.send('presence-snapshot', 'a');
		await read.arrived;
		member.send('unsubscribe', 'a');
		await poll(() => presence.count('a')).toBe(0);
		await member.subscribe('a');
		read.release();
		await member.flush();
		expect(member.ws.isSubscribed(tap)).toBe(true);
		await peer.subscribe('a');
		await poll(() => member.frames.some(f => f.topic === tap && f.data?.joins?.peer)).toBe(true);
		for (const { send } of [member, peer]) send('unsubscribe', 'a');
		await poll(subscriptions).toBe(0);
	});

	it('returns the probe slot when only the adapter knows that the room is gone', async () => {
		const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 10, probeConcurrency: 1 });
		onTestFinished(() => breaker.destroy());
		const { connect, client, platform, subscriptions } = await start({ breaker, hooks: withoutUnsubscribe });
		const first = await connect('first'), second = await connect('second');
		for (const { ws } of [first, second]) expect(trackedSubscribe(ws, 'a')).toBe(true);
		breaker.failure();
		await poll(() => breaker.state).toBe('probing');
		const read = holdReply(client.redis, 'hgetall');
		first.send('presence-snapshot', 'a');
		await read.arrived;
		platform.unsubscribe(first.ws, 'a');
		read.release();
		await poll(subscriptions).toBe(0);
		expect(breaker.state).toBe('probing');
		second.send('presence-snapshot', 'a');
		await poll(() => second.states()).toEqual([{}]);
		expect(breaker.state).toBe('healthy');
		expect(first.states()).toEqual([]);
	});

	it('does not install a tap when a recovery callback stops the tracker', async () => {
		const breaker = createCircuitBreaker({
			failureThreshold: 1, resetTimeout: 10,
			onStateChange: (_, state) => { if (state === 'healthy') presence.destroy(); }
		});
		onTestFinished(() => breaker.destroy());
		const { connect, platform, presence, subscriptions } = await start({ authorize: () => undefined, breaker });
		const viewer = await connect('viewer');
		expect(trackedSubscribe(viewer.ws, 'a')).toBe(true);
		breaker.failure();
		await poll(() => breaker.state).toBe('probing');
		expect(await platform.subscribe(viewer.ws, tap)).toBe('FORBIDDEN');
		await viewer.flush();
		expect(viewer.ws.isSubscribed(tap)).toBe(false);
		expect(viewer.states()).toEqual([]);
		await poll(subscriptions).toBe(0);
	});

	it('releases a circuit-breaker probe slot when a pending sync is cancelled', async () => {
		const breaker = createCircuitBreaker({ failureThreshold: 1, resetTimeout: 10, probeConcurrency: 1 });
		onTestFinished(() => breaker.destroy());
		const { connect, client, platform, presence, subscriptions } = await start({ breaker });
		const first = await connect('first'), second = await connect('second');
		expect(trackedSubscribe(first.ws, 'a')).toBe(true);
		expect(trackedSubscribe(second.ws, 'a')).toBe(true);
		breaker.failure();
		await poll(() => breaker.state).toBe('probing');
		const read = holdReply(client.redis, 'hgetall');
		const cancelled = platform.subscribe(first.ws, tap);
		await read.arrived;
		first.send('unsubscribe', tap);
		await poll(subscriptions).toBe(0);
		expect(await platform.subscribe(second.ws, tap)).toBeNull();
		expect(breaker.state).toBe('healthy');
		read.release();
		expect(await cancelled).toBe('FORBIDDEN');
		await second.flush();
		expect(second.states()).toEqual([{}]);
		second.send('unsubscribe', tap);
		await poll(subscriptions).toBe(0);
	});

	it.each(['unsubscribe', 'close', 'clear', 'destroy'])('releases a pending read on %s', async action => {
		// The application handles grant checks so only the observer reads Redis.
		const { connect, client, platform, presence, subscriptions } = await start({
			authorize: ws => ws.getUserData().id === 'viewer' ? undefined : 'PRIVATE'
		});
		const viewer = await connect('viewer');
		expect(trackedSubscribe(viewer.ws, 'a')).toBe(true);
		const read = holdReply(client.redis, 'hgetall');
		const pending = platform.subscribe(viewer.ws, tap);
		await read.arrived;
		expect(await subscriptions()).toBe(1);
		expect(await presence.count('a')).toBe(0);
		if (action === 'unsubscribe') viewer.send('unsubscribe', tap);
		else if (action === 'close') viewer.socket.close();
		else await presence[action]();
		await poll(subscriptions).toBe(0);
		read.release();
		// The adapter discards hook results after a socket closes.
		const result = await pending;
		if (action !== 'close') {
			expect(result).toBe('FORBIDDEN');
			await viewer.flush();
			expect(viewer.ws.isSubscribed(tap)).toBe(false);
			expect(viewer.ws.isSubscribed('a')).toBe(true);
		}
		expect(viewer.states()).toEqual([]);
		expect(await subscriptions()).toBe(0);
	});

	// A proxied Cluster client would follow the addresses its nodes announce.
	it.skipIf(isClusterBackend())('does not seat a page without listing its user when Redis is silent while it opens', async () => {
		const direct = createBackendClient();
		onTestFinished(() => direct.quit());
		const proxy = await outageProxy(direct.redis.options);
		onTestFinished(() => proxy.down());
		const { createCursor } = await import('../../../src/redis/cursor.js');
		const attached = Promise.withResolvers();
		attached.promise.catch(() => {});
		let cursors;
		const { client, connect, platform, presence } = await start({
			connection: { url: 'redis://127.0.0.1:' + proxy.port, options: { commandTimeout: 1000 } },
			hooks: hooks => ({
				subscribe: hooks.subscribe, unsubscribe: hooks.unsubscribe, close: hooks.close,
				message(ws, ctx) {
					// The page calls the application to join its board and subscribes to it.
					if (ctx.msg?.type !== 'join-board') return hooks.message(ws, ctx);
					cursors.attach(ws, 'a', platform).then(attached.resolve, attached.reject);
					return true;
				}
			})
		});
		cursors = createCursor(client, { binary: false });
		onTestFinished(() => cursors.destroy());
		await (await connect('early')).subscribe('a');
		const page = await connect('page');
		proxy.pauseRepliesTo('presence:user:{a}:page');
		page.socket.send(JSON.stringify({ type: 'join-board' }));
		const ref = page.send('subscribe', 'a');
		await expect(attached.promise).rejects.toMatchObject({ code: 'SUBSCRIBE_DENIED' });
		await poll(() => page.frames.find(f => f.ref === ref)).toMatchObject({ type: 'subscribe-denied', topic: 'a' });
		expect(page.ws.isSubscribed('a')).toBe(false);
		expect(proxy.paused).toBeGreaterThan(0);

		proxy.resume();
		await poll(() => client.redis.status).toBe('ready');
		await page.subscribe('a');
		expect((await presence.list('a')).map(user => user.id).sort()).toEqual(['early', 'page']);
	});
});

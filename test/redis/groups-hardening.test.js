import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest';
import { createGroup } from '../../src/redis/groups.js';
import { createCircuitBreaker } from '../../src/shared/breaker.js';
import { mockRedisClient, mockPlatform, mockWs } from '../../src/testing/index.js';

describe('redis groups concurrency and role-broadcast hardening', () => {
	let client;
	let platform;
	/** @type {Array<{ destroy(): void }>} */
	let groups;

	beforeEach(() => {
		client = mockRedisClient('g:');
		platform = mockPlatform();
		groups = [];
	});

	afterEach(() => {
		for (const g of groups) g.destroy();
	});

	function track(g) {
		groups.push(g);
		return g;
	}

	describe('ensureSubscriber deduplication, breaker accounting, and destroy race', () => {
		it('opens exactly one Redis subscriber and delivers remote events once across N concurrent joins', async () => {
			let duplicateCount = 0;
			let resolveSub;
			const subGate = new Promise((r) => { resolveSub = r; });
			const origDuplicate = client.duplicate.bind(client);
			client.duplicate = (...args) => {
				duplicateCount++;
				const dup = origDuplicate(...args);
				const origSubscribe = dup.subscribe.bind(dup);
				dup.subscribe = async (...subArgs) => {
					await subGate;
					return origSubscribe(...subArgs);
				};
				return dup;
			};

			const g = track(createGroup(client, 'dedup', { memberTtl: 120 }));
			const sockets = [mockWs(), mockWs(), mockWs(), mockWs(), mockWs()];
			const joins = sockets.map((ws) => g.join(ws, platform));

			await Promise.resolve();
			await Promise.resolve();
			expect(duplicateCount).toBe(1);

			resolveSub();
			const results = await Promise.all(joins);
			expect(results).toEqual([true, true, true, true, true]);
			expect(duplicateCount).toBe(1);

			platform.reset();
			await client.redis.publish(
				client.key('group:{dedup}:events'),
				JSON.stringify({ instanceId: 'remote-peer', event: 'ping', data: { ok: true } })
			);
			await new Promise((r) => setTimeout(r, 10));
			const pings = platform.published.filter((p) => p.event === 'ping');
			expect(pings).toHaveLength(1);
		});

		it('clears subscriberPromise when subscribe rejects, records one breaker failure, and recovers on retry', async () => {
			let attempts = 0;
			let closeCount = 0;
			const origDuplicate = client.duplicate.bind(client);
			client.duplicate = (...args) => {
				attempts++;
				const dup = origDuplicate(...args);
				const origSubscribe = dup.subscribe.bind(dup);
				const origDisconnect = dup.disconnect.bind(dup);
				dup.disconnect = () => { closeCount++; return origDisconnect(); };
				if (attempts === 1) {
					dup.subscribe = async () => { throw new Error('transient subscribe failure'); };
				} else {
					dup.subscribe = origSubscribe;
				}
				return dup;
			};

			const breaker = createCircuitBreaker({ failureThreshold: 3 });
			try {
				const g = track(createGroup(client, 'recover-sub', { memberTtl: 120, breaker }));
				const ws1 = mockWs();
				const ws2 = mockWs();
				const ws3 = mockWs();

				// Three concurrent joins share one subscribe attempt -> only 1 breaker failure (not 3).
				const settled = await Promise.allSettled([g.join(ws1, platform), g.join(ws2, platform), g.join(ws3, platform)]);
				expect(settled.every((r) => r.status === 'rejected')).toBe(true);
				expect(attempts).toBe(1);
				expect(closeCount).toBe(1);
				expect(breaker.failures).toBe(1);
				expect(breaker.state).toBe('healthy');

				// Next join retries with a fresh subscriber and succeeds.
				expect(await g.join(ws1, platform)).toBe(true);
				expect(attempts).toBe(2);
				expect(g.has(ws1)).toBe(true);
			} finally {
				breaker.destroy();
			}
		});

		it('closes an in-flight hanging subscriber immediately when destroy() runs and resolves join to false without tripping breaker', async () => {
			let closeCalls = 0;
			let rejectSub;
			const origDuplicate = client.duplicate.bind(client);
			client.duplicate = (...args) => {
				const dup = origDuplicate(...args);
				const origDisconnect = dup.disconnect.bind(dup);
				dup.subscribe = () => new Promise((_, reject) => { rejectSub = reject; });
				dup.disconnect = () => {
					closeCalls++;
					rejectSub?.(new Error('Connection is closed.'));
					return origDisconnect();
				};
				return dup;
			};

			const breaker = createCircuitBreaker({ failureThreshold: 2 });
			try {
				const g = track(createGroup(client, 'destroy-hanging-sub', { memberTtl: 120, breaker }));
				const joinPromise = g.join(mockWs(), platform);
				await Promise.resolve();
				await Promise.resolve();

				// destroy() closes the connecting subscriber immediately; the resulting subscribe rejection resolves join to false with 0 breaker failures.
				g.destroy();
				expect(closeCalls).toBe(1);
				expect(await joinPromise).toBe(false);
				expect(breaker.failures).toBe(0);
			} finally {
				breaker.destroy();
			}
		});

		it('does not poison subscriberPromise when sub.subscribe() throws synchronously', async () => {
			let attempts = 0;
			const origDuplicate = client.duplicate.bind(client);
			client.duplicate = (...args) => {
				attempts++;
				const dup = origDuplicate(...args);
				const origSubscribe = dup.subscribe.bind(dup);
				if (attempts === 1) {
					dup.subscribe = () => { throw new Error('sync subscribe throw'); };
				} else {
					dup.subscribe = origSubscribe;
				}
				return dup;
			};

			const g = track(createGroup(client, 'sync-sub-throw', { memberTtl: 120 }));
			const ws = mockWs();
			await expect(g.join(ws, platform)).rejects.toThrow('sync subscribe throw');
			expect(await g.join(ws, platform)).toBe(true);
			expect(attempts).toBe(2);
		});

		it('closes a late-resolving subscriber if destroy() runs before subscribe settles', async () => {
			let resolveSub;
			const subGate = new Promise((r) => { resolveSub = r; });
			let closeCalls = 0;
			const origDuplicate = client.duplicate.bind(client);
			client.duplicate = (...args) => {
				const dup = origDuplicate(...args);
				const origSubscribe = dup.subscribe.bind(dup);
				const origDisconnect = dup.disconnect.bind(dup);
				dup.subscribe = async (...subArgs) => {
					await subGate;
					return origSubscribe(...subArgs);
				};
				dup.disconnect = () => { closeCalls++; return origDisconnect(); };
				return dup;
			};

			const g = track(createGroup(client, 'destroy-sub', { memberTtl: 120 }));
			const membersKey = client.key('group:{destroy-sub}:members');
			const joinPromise = g.join(mockWs(), platform);
			await Promise.resolve();
			await Promise.resolve();

			g.destroy();
			resolveSub();

			expect(await joinPromise).toBe(false);
			expect(closeCalls).toBeGreaterThanOrEqual(1);
			expect(await client.redis.hgetall(membersKey)).toEqual({});
		});
	});

	describe('join / leave / destroy serialization and orphan rollback', () => {
		it('serializes concurrent join() calls for the same socket so only one Redis member is written', async () => {
			const g = track(createGroup(client, 'dup-join', { memberTtl: 120 }));
			const membersKey = client.key('group:{dup-join}:members');
			const ws = mockWs();

			const results = await Promise.all([
				g.join(ws, platform, 'admin'),
				g.join(ws, platform, 'admin'),
				g.join(ws, platform, 'admin')
			]);
			expect(results).toEqual([true, true, true]);
			expect(g.localMembers()).toHaveLength(1);
			expect(Object.keys(await client.redis.hgetall(membersKey))).toHaveLength(1);
		});

		it('serializes concurrent rejoins while a leave() is in flight without clobbering joinsInFlight', async () => {
			const g = track(createGroup(client, 'rejoin-race', { memberTtl: 120 }));
			const membersKey = client.key('group:{rejoin-race}:members');
			const ws = mockWs();
			await g.join(ws, platform);

			let releaseLeave;
			const leaveGate = new Promise((r) => { releaseLeave = r; });
			const origEval = client.redis.eval.bind(client.redis);
			let intercepted = false;
			client.redis.eval = async (script, ...rest) => {
				if (!intercepted && String(script).includes('GROUP_LEAVE')) {
					intercepted = true;
					await leaveGate;
				}
				return origEval(script, ...rest);
			};

			const leaveP = g.leave(ws, platform);
			await Promise.resolve();
			// Two concurrent rejoins wait on the same in-flight leave, then serialize through joinsInFlight.
			const j1 = g.join(ws, platform);
			const j2 = g.join(ws, platform);
			releaseLeave();

			const [r1, r2] = await Promise.all([j1, j2, leaveP]);
			expect(r1).toBe(true);
			expect(r2).toBe(true);
			expect(g.has(ws)).toBe(true);
			expect(Object.keys(await client.redis.hgetall(membersKey))).toHaveLength(1);
		});

		it('cancels queued join#2 when leave#1 arrives after join#1 and join#2, and ignores null/undefined leave()', async () => {
			const g = track(createGroup(client, 'order-cancel', { memberTtl: 120 }));
			const membersKey = client.key('group:{order-cancel}:members');
			const ws = mockWs();

			// null / undefined leave is a clean no-op (never throws WeakMap TypeError).
			await expect(g.leave(null, platform)).resolves.toBeUndefined();
			await expect(g.leave(undefined, platform)).resolves.toBeUndefined();

			let releaseHgetall;
			const hgetallGate = new Promise((r) => { releaseHgetall = r; });
			let hgetallSeen;
			const hgetallStarted = new Promise((r) => { hgetallSeen = r; });
			const origHgetall = client.redis.hgetall.bind(client.redis);
			let intercepted = false;
			client.redis.hgetall = async (...args) => {
				if (!intercepted) {
					intercepted = true;
					hgetallSeen();
					await hgetallGate;
				}
				return origHgetall(...args);
			};

			const j1 = g.join(ws, platform);
			await hgetallStarted;
			const j2 = g.join(ws, platform);
			const l1 = g.leave(ws, platform);
			releaseHgetall();

			const [r1, r2] = await Promise.all([j1, j2, l1]);
			expect(r1).toBe(false);
			expect(r2).toBe(false);
			expect(g.has(ws)).toBe(false);
			expect(await origHgetall(membersKey)).toEqual({});
		});

		it('handles synchronous re-entrant join() inside onJoin with maxMembers: Infinity without clobbering joinsInFlight', async () => {
			let reentrantPromise = null;
			const ws = mockWs();
			let g;
			g = track(createGroup(client, 'reentrant-onjoin', {
				maxMembers: Infinity,
				memberTtl: 120,
				onJoin(sock) {
					if (!reentrantPromise) {
						reentrantPromise = g.join(sock, platform);
					}
				}
			}));

			const outer = await g.join(ws, platform);
			const inner = await reentrantPromise;
			expect(outer).toBe(true);
			expect(inner).toBe(true);
			expect(g.localMembers()).toHaveLength(1);
			expect(Object.keys(await client.redis.hgetall(client.key('group:{reentrant-onjoin}:members')))).toHaveLength(1);
		});

		it('rolls back an in-flight join when leave() or destroy() arrives during post-JOIN snapshot or publishEvent', async () => {
			let releasePub;
			const pubGate = new Promise((r) => { releasePub = r; });
			let pubSeen;
			const pubStarted = new Promise((r) => { pubSeen = r; });
			const origPub = client.redis.publish.bind(client.redis);
			let intercepted = false;
			client.redis.publish = async (...args) => {
				if (!intercepted) {
					intercepted = true;
					pubSeen();
					await pubGate;
				}
				return origPub(...args);
			};

			const g = track(createGroup(client, 'destroy-mid-pub', { memberTtl: 120 }));
			const membersKey = client.key('group:{destroy-mid-pub}:members');
			const expKey = client.key('group:{destroy-mid-pub}:exp');
			const ws = mockWs();

			const joinP = g.join(ws, platform);
			await pubStarted;

			g.destroy();
			releasePub();

			expect(await joinP).toBe(false);
			expect(g.has(ws)).toBe(false);
			expect(ws._topics.has('__group:destroy-mid-pub')).toBe(false);
			expect(platform.sent.filter((s) => s.event === 'members')).toHaveLength(0);
			expect(await client.redis.hgetall(membersKey)).toEqual({});
			expect(await client.redis.zcard(expKey)).toBe(0);
		});

		it.each(['leave', 'destroy'])('sends peers the same join and leave when %s runs inside the local join publish', async (action) => {
			const g = track(createGroup(client, 'cancel-in-publish', { memberTtl: 120 }));
			const ws = mockWs();
			const local = [];
			const relayed = [];
			const origPub = client.redis.publish.bind(client.redis);
			client.redis.publish = (ch, msg) => {
				relayed.push(JSON.parse(msg).event);
				return origPub(ch, msg);
			};
			platform.publish = (_topic, event) => {
				local.push(event);
				if (event !== 'join') return;
				if (action === 'leave') void g.leave(ws, platform);
				else g.destroy();
			};
			expect(await g.join(ws, platform)).toBe(false);
			expect(local).toEqual(['join', 'leave']);
			expect(relayed).toEqual(['join', 'leave']);
			expect(await client.redis.hgetall(client.key('group:{cancel-in-publish}:members'))).toEqual({});
		});

		it('sends no leave for a join that the group closed over', async () => {
			const onLeave = vi.fn();
			const g = track(createGroup(client, 'close-in-join', { memberTtl: 120, onLeave }));
			const ws = mockWs();
			const relayed = [];
			const origPub = client.redis.publish.bind(client.redis);
			client.redis.publish = async (ch, msg) => {
				const { event } = JSON.parse(msg);
				relayed.push(event);
				if (event === 'join') await g.close(platform);
				return origPub(ch, msg);
			};
			expect(await g.join(ws, platform)).toBe(false);
			expect(platform.published.map((p) => p.event)).toEqual(['join', 'close']);
			expect(relayed).toEqual(['join', 'close']);
			expect(onLeave).not.toHaveBeenCalled();
			expect(ws._topics.has('__group:close-in-join')).toBe(false);
			expect(await client.redis.hgetall(client.key('group:{close-in-join}:members'))).toEqual({});
		});

		it('rolls back local and Redis membership if platform.publish(EVENTS.JOIN) throws', async () => {
			const g = track(createGroup(client, 'join-pub-throw', { memberTtl: 120 }));
			const membersKey = client.key('group:{join-pub-throw}:members');
			const expKey = client.key('group:{join-pub-throw}:exp');
			const ws = mockWs();

			platform.publish = () => { throw new Error('local publish blew up'); };
			await expect(g.join(ws, platform)).rejects.toThrow('local publish blew up');
			expect(g.has(ws)).toBe(false);
			expect(ws._topics.has('__group:join-pub-throw')).toBe(false);
			expect(await client.redis.hgetall(membersKey)).toEqual({});
			expect(await client.redis.zcard(expKey)).toBe(0);
		});

		it('rolls back an in-flight join when leave() arrives during the post-JOIN snapshot read', async () => {
			let releaseHgetall;
			const hgetallGate = new Promise((r) => { releaseHgetall = r; });
			let hgetallSeen;
			const hgetallStarted = new Promise((r) => { hgetallSeen = r; });
			const origHgetall = client.redis.hgetall.bind(client.redis);
			let intercepted = false;
			client.redis.hgetall = async (...args) => {
				if (!intercepted) {
					intercepted = true;
					hgetallSeen();
					await hgetallGate;
				}
				return origHgetall(...args);
			};

			const g = track(createGroup(client, 'leave-mid-join', { memberTtl: 120 }));
			const membersKey = client.key('group:{leave-mid-join}:members');
			const expKey = client.key('group:{leave-mid-join}:exp');
			const ws = mockWs();

			const joinP = g.join(ws, platform);
			await hgetallStarted;

			const leaveP = g.leave(ws, platform);
			releaseHgetall();

			const [joined] = await Promise.all([joinP, leaveP]);
			expect(joined).toBe(false);
			expect(g.has(ws)).toBe(false);
			expect(ws._topics.has('__group:leave-mid-join')).toBe(false);
			expect(await origHgetall(membersKey)).toEqual({});
			expect(await client.redis.zcard(expKey)).toBe(0);
		});
	});

	describe('role-filtered publish and applyEvent send isolation', () => {
		it('isolates per-socket platform.send failures in role-filtered publish and still relays remotely', async () => {
			const g = track(createGroup(client, 'role-isolate', { memberTtl: 120 }));
			const wsBad = mockWs({ id: 'bad' });
			const wsGood = mockWs({ id: 'good' });
			const wsMember = mockWs({ id: 'member' });
			await g.join(wsBad, platform, 'admin');
			await g.join(wsGood, platform, 'admin');
			await g.join(wsMember, platform, 'member');
			platform.reset();

			const relayed = [];
			const origPub = client.redis.publish.bind(client.redis);
			client.redis.publish = async (ch, msg) => {
				relayed.push(JSON.parse(msg));
				return origPub(ch, msg);
			};

			const origSend = platform.send.bind(platform);
			platform.send = (ws, ...rest) => {
				if (ws === wsBad) throw new Error('socket closed mid-broadcast');
				return origSend(ws, ...rest);
			};

			await g.publish(platform, 'alert', { level: 1 }, 'admin');

			const sent = platform.sent.filter((s) => s.event === 'alert');
			expect(sent).toHaveLength(1);
			expect(sent[0].ws).toBe(wsGood);
			expect(sent[0].data).toEqual({ level: 1 });
			expect(relayed.some((r) => r.event === '__role_filtered' && r.data.event === 'alert' && r.data.role === 'admin')).toBe(true);
		});

		it('stops local fan-out and skips remote relay when a re-entrant send callback destroys the group', async () => {
			const g = track(createGroup(client, 'role-reentrant-destroy', { memberTtl: 120 }));
			const ws1 = mockWs({ id: '1' });
			const ws2 = mockWs({ id: '2' });
			await g.join(ws1, platform, 'admin');
			await g.join(ws2, platform, 'admin');
			platform.reset();

			const relayed = [];
			const origPub = client.redis.publish.bind(client.redis);
			client.redis.publish = async (ch, msg) => {
				relayed.push(JSON.parse(msg));
				return origPub(ch, msg);
			};

			const origSend = platform.send.bind(platform);
			platform.send = (ws, ...rest) => {
				const res = origSend(ws, ...rest);
				if (ws === ws1) g.destroy();
				return res;
			};

			await g.publish(platform, 'alert', { x: 1 }, 'admin');
			expect(platform.sent.filter((s) => s.event === 'alert')).toHaveLength(1);
			expect(relayed).toHaveLength(0);
		});

		it('isolates per-socket platform.send failures in remote applyEvent and drops unframable remote event names', async () => {
			const g = track(createGroup(client, 'remote-role-isolate', { memberTtl: 120 }));
			const wsBad = mockWs({ id: 'bad' });
			const wsGood = mockWs({ id: 'good' });
			await g.join(wsBad, platform, 'admin');
			await g.join(wsGood, platform, 'admin');
			platform.reset();

			const origSend = platform.send.bind(platform);
			platform.send = (ws, ...rest) => {
				if (ws === wsBad) throw new Error('broken peer socket');
				return origSend(ws, ...rest);
			};

			// Unframable remote event name is rejected before touching platform.send.
			await client.redis.publish(
				client.key('group:{remote-role-isolate}:events'),
				JSON.stringify({
					instanceId: 'other-node',
					event: '__role_filtered',
					data: { event: 'bad\nevent', data: { ok: 1 }, role: 'admin' }
				})
			);
			await client.redis.publish(
				client.key('group:{remote-role-isolate}:events'),
				JSON.stringify({
					instanceId: 'other-node',
					event: '__role_filtered',
					data: { event: 'secret', data: { ok: 1 }, role: 'admin' }
				})
			);
			await new Promise((r) => setTimeout(r, 15));

			const sent = platform.sent.filter((s) => s.event === 'secret');
			expect(sent).toHaveLength(1);
			expect(sent[0].ws).toBe(wsGood);
			expect(sent[0].data).toEqual({ ok: 1 });
			expect(platform.sent.filter((s) => s.event === 'bad\nevent')).toHaveLength(0);
		});

		it('propagates frame-name, serialization, and platform validation errors up front and evaluates toJSON once', async () => {
			const g = track(createGroup(client, 'role-validate', { memberTtl: 120 }));
			const ws1 = mockWs();
			const ws2 = mockWs();
			await g.join(ws1, platform, 'admin');
			await g.join(ws2, platform, 'admin');
			platform.reset();

			const cyclic = {};
			cyclic.self = cyclic;
			await expect(g.publish(platform, 'evt', cyclic, 'admin')).rejects.toThrow(TypeError);
			await expect(g.publish(platform, 'evt', 1n, 'admin')).rejects.toThrow(TypeError);
			await expect(g.publish(platform, 'evt', () => {}, 'admin')).rejects.toThrow(TypeError);
			await expect(g.publish(platform, 'evt', Symbol('x'), 'admin')).rejects.toThrow(TypeError);
			await expect(g.publish(platform, 'evt', { toJSON() { return undefined; } }, 'admin')).rejects.toThrow(TypeError);
			await expect(g.publish(platform, 'evt', { toJSON() { throw new Error('bad toJSON'); } }, 'admin')).rejects.toThrow('bad toJSON');
			await expect(g.publish(platform, /** @type {any} */ (123), { a: 1 }, 'admin')).rejects.toThrow(TypeError);
			await expect(g.publish(platform, 'bad\nevent', { a: 1 }, 'admin')).rejects.toThrow(/invalid character/);
			await expect(g.publish(platform, 'bad"quote', { a: 1 }, 'admin')).rejects.toThrow(/invalid character/);
			await expect(g.publish(platform, 'bad\\slash', { a: 1 }, 'admin')).rejects.toThrow(/invalid character/);
			await expect(g.publish(platform, 'bad' + String.fromCharCode(0xd800), { a: 1 }, 'admin')).rejects.toThrow(/unpaired surrogate/);
			await expect(g.publish(/** @type {any} */ ({}), 'evt', { a: 1 }, 'admin')).rejects.toThrow(TypeError);
			expect(platform.sent).toHaveLength(0);

			let calls = 0;
			const payload = { toJSON() { calls++; return { snap: calls }; } };
			await g.publish(platform, 'snap-evt', payload, 'admin');
			expect(calls).toBe(1);
			const sent = platform.sent.filter((s) => s.event === 'snap-evt');
			expect(sent).toHaveLength(2);
			expect(sent[0].data).toEqual({ snap: 1 });
			expect(sent[1].data).toEqual({ snap: 1 });
		});
	});
});

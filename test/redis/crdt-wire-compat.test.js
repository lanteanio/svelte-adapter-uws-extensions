// Wire compatibility of the CRDT cluster coordinator with the one published as
// 0.6.0-next.65 (test/fixtures/crdt-next65.js). During a rolling upgrade the
// instances of both releases share one relay channel, so every envelope this
// coordinator sends has to pass the published decoder, and the other way
// round. Both coordinators run against one mock Redis, the published one
// unchanged.

import { describe, it, expect, afterEach, vi } from 'vitest';
import * as Y from 'yjs'; // vocabulary-allow: a declared devDependency, imported by its package name
import { createCrdtAuthority } from 'svelte-adapter-uws/plugins/crdt/replica';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { itemsOf } from '../helpers/crdt-replica-harness.js';
import { createCrdtCluster } from '../../src/redis/crdt.js';
import { resetRuntimeEnv, setRuntimeEnv } from '../../src/shared/runtime.js';
import { createCrdtCluster as createPublishedCluster } from '../fixtures/crdt-next65.js';

const DECL = 'topic:doc';

/** Let the deferred subscribe + publish + synchronous delivery settle. */
const settle = async () => {
	for (let i = 0; i < 5; i++) await Promise.resolve();
	await new Promise((r) => setTimeout(r, 0));
	for (let i = 0; i < 5; i++) await Promise.resolve();
};

/** A recording handler set for one coordinator. */
function recorder() {
	const updates = [];
	const syncRequests = [];
	const syncReplies = [];
	return {
		updates, syncRequests, syncReplies,
		handlers: {
			onUpdate: (declKey, topic, bytes) => updates.push(bytes),
			onSyncRequest: (declKey, topic, sv, from) => syncRequests.push({ sv, from }),
			onSyncReply: (declKey, topic, bytes) => syncReplies.push(bytes)
		}
	};
}

let nextClientId = 1;

/**
 * One instance's document layer over a coordinator, wired the way
 * svelte-realtime wires `platform.crdt`: byte payloads go out as number
 * arrays, and a state vector that is not an array asks for the full state.
 */
function node(factory, client, options = {}) {
	const crdt = factory(client, options);
	const authority = createCrdtAuthority({
		persist: { load: () => null, store: async () => false },
		debounceWait: 60000,
		debounceMaxWait: 60000,
		onError: () => {}
	});
	const held = (declKey, topic) => declKey === DECL && authority.has(topic);
	crdt.onMessage({
		onUpdate: (declKey, topic, bytes) => {
			if (held(declKey, topic)) authority.applyUpdate(topic, bytes);
		},
		onSyncRequest: (declKey, topic, sv, fromInstance) => {
			if (!held(declKey, topic)) return;
			const diff = authority.diff(topic, Array.isArray(sv) ? sv : null);
			if (diff && diff.length > 0) crdt.sendSyncReply(declKey, topic, Array.from(diff), fromInstance);
		},
		onSyncReply: (declKey, topic, bytes) => {
			if (held(declKey, topic)) authority.applyUpdate(topic, bytes);
		}
	});
	return {
		crdt,
		async join(topic) {
			await authority.acquire(topic);
			const sv = authority.stateVector(topic);
			crdt.requestSync(DECL, topic, sv === null ? [] : Array.from(sv));
		},
		edit(topic, key, value) {
			const doc = new Y.Doc();
			doc.clientID = nextClientId++;
			doc.getMap('items').set(key, value);
			const out = authority.applyUpdate(topic, Y.encodeStateAsUpdate(doc));
			doc.destroy();
			if (out) crdt.relayUpdate(DECL, topic, Array.from(out));
		},
		items(topic) {
			return itemsOf(authority.diff(topic, null));
		},
		destroy() {
			authority.destroy();
			crdt.destroy();
		}
	};
}

/** Record every message published on the client, parsed. */
function capture(client) {
	const sent = [];
	const publish = client.redis.publish;
	client.redis.publish = function (channel, message) {
		sent.push(JSON.parse(message));
		return publish.call(this, channel, message);
	};
	return sent;
}

const live = [];
afterEach(() => {
	for (const instance of live.splice(0)) instance.destroy();
});

function pair(prefix, options = {}) {
	const client = mockRedisClient(prefix);
	const published = createPublishedCluster(client, options);
	const current = createCrdtCluster(client, options);
	live.push(published, current);
	const rp = recorder();
	const rc = recorder();
	published.onMessage(rp.handlers);
	current.onMessage(rc.handlers);
	return { client, published, current, rp, rc };
}

describe('createCrdtCluster beside a 0.6.0-next.65 coordinator', () => {
	it('delivers updates in both directions', async () => {
		const { published, current, rp, rc } = pair('crdtmixu:');
		await settle();
		current.relayUpdate('dk', 'doc:1', [1, 2, 3]);
		current.relayUpdate('dk', 'doc:1', new Uint8Array([4, 5]));
		published.relayUpdate('dk', 'doc:1', [6, 7]);
		await settle();
		expect(rp.updates).toEqual([[1, 2, 3], [4, 5]]);
		expect(rc.updates).toEqual([new Uint8Array([6, 7])]);
	});

	it('answers cold joins in both directions with the state vector intact', async () => {
		const { published, current, rp, rc } = pair('crdtmixs:');
		await settle();
		published.requestSync('dk', 'doc:1', [5]);
		await settle();
		expect(rc.syncRequests).toEqual([{ sv: new Uint8Array([5]), from: published.instanceId }]);
		current.sendSyncReply('dk', 'doc:1', new Uint8Array([42, 7]), published.instanceId);
		await settle();
		expect(rp.syncReplies).toEqual([[42, 7]]);

		current.requestSync('dk', 'doc:2', new Uint8Array([8, 9]));
		await settle();
		expect(rp.syncRequests).toEqual([{ sv: [8, 9], from: current.instanceId }]);
		published.sendSyncReply('dk', 'doc:2', [3, 1], current.instanceId);
		await settle();
		expect(rc.syncReplies).toEqual([new Uint8Array([3, 1])]);
	});

	it('carries envelopes over maxEnvelopeBytes as parts in both directions', async () => {
		const { published, current, rp, rc } = pair('crdtmixp:', { maxEnvelopeBytes: 1000 });
		await settle();
		const payload = new Uint8Array(2400);
		for (let i = 0; i < payload.length; i++) payload[i] = (i * 31) & 0xff;
		current.relayUpdate('dk', 'doc:1', payload);
		published.relayUpdate('dk', 'doc:1', Array.from(payload).reverse());
		await settle();
		expect(rp.updates).toHaveLength(1);
		expect(rp.updates[0]).toEqual(Array.from(payload));
		expect(rc.updates).toEqual([new Uint8Array(Array.from(payload).reverse())]);
	});

	it('sends only envelopes the published decoder reads: number arrays and no version field', async () => {
		const client = mockRedisClient('crdtmixw:');
		const sent = capture(client);
		const a = node(createCrdtCluster, client, { maxEnvelopeBytes: 1000 });
		const b = node(createCrdtCluster, client, { maxEnvelopeBytes: 1000 });
		live.push(a, b);
		await a.join('doc:1');
		await settle();
		a.edit('doc:1', 'small', 1);
		await b.join('doc:1');
		await settle();
		a.edit('doc:1', 'large', 'x'.repeat(2000));
		await settle();
		expect(b.items('doc:1')).toEqual({ small: 1, large: 'x'.repeat(2000) });
		// A fresh lease runs a resync round, which every peer answers.
		expect(await b.crdt.acquirePersist('doc:1')).toBe(true);
		await settle();

		const kinds = new Set(sent.map((env) => env.k + (Array.isArray(env.b) && env.b.length === 0 ? ':empty' : '')));
		expect([...kinds].sort()).toEqual(['part', 'srep', 'srep:empty', 'sreq', 'u']);
		for (const env of sent) {
			if (env.k === 'sreq') {
				expect(Array.isArray(env.v)).toBe(true);
				expect(env.sv).toBeUndefined();
			} else {
				expect(env.v).toBeUndefined();
			}
			if (env.k === 'part') {
				expect(typeof env.x).toBe('string');
				if (env.n === 0) expect(env.e.v).toBeUndefined();
			} else if (env.k !== 'sreq') {
				expect(Array.isArray(env.b)).toBe(true);
			}
		}
	});

	it('converges replicas edited on either release, including cold joins', async () => {
		const client = mockRedisClient('crdtmixdoc:');
		const current = node(createCrdtCluster, client);
		const published = node(createPublishedCluster, client);
		live.push(current, published);

		// Each release holds a document alone, then the other one cold-joins it.
		await current.join('doc:current');
		await published.join('doc:published');
		await settle();
		current.edit('doc:current', 'c', 1);
		published.edit('doc:published', 'p', 1);
		await settle();
		await published.join('doc:current');
		await current.join('doc:published');
		await settle();
		expect(published.items('doc:current')).toEqual({ c: 1 });
		expect(current.items('doc:published')).toEqual({ p: 1 });

		// Live edits on either side reach the other.
		current.edit('doc:published', 'c', 2);
		published.edit('doc:current', 'p', 2);
		await settle();
		expect(published.items('doc:published')).toEqual({ p: 1, c: 2 });
		expect(current.items('doc:current')).toEqual({ c: 1, p: 2 });
		expect(current.items('doc:published')).toEqual(published.items('doc:published'));
		expect(published.items('doc:current')).toEqual(current.items('doc:current'));
	});

	it('counts the other release\'s resync answers, so a fresh lease does not wait out the window', async () => {
		vi.useFakeTimers();
		setRuntimeEnv({ clock: { monotonic: () => Date.now() } });
		try {
			// A 900 ms lease waits at most 300 ms for its round.
			const client = mockRedisClient('crdtmixround:');
			const current = node(createCrdtCluster, client, { persistLeaseMs: 900 });
			const published = node(createPublishedCluster, client, { persistLeaseMs: 900 });
			live.push(current, published);
			for (const topic of ['doc:a', 'doc:b']) {
				await current.join(topic);
				await published.join(topic);
			}
			await vi.advanceTimersByTimeAsync(0);
			published.edit('doc:a', 'k', 1);
			published.edit('doc:b', 'k', 2);
			await vi.advanceTimersByTimeAsync(0);
			expect(current.items('doc:a')).toEqual({ k: 1 });
			expect(current.items('doc:b')).toEqual({ k: 2 });

			// Every peer holds the same state, so each answers its round empty.
			const outcomes = {};
			published.crdt.acquirePersist('doc:a').then((granted) => { outcomes.published = granted; });
			current.crdt.acquirePersist('doc:b').then((granted) => { outcomes.current = granted; });
			await vi.advanceTimersByTimeAsync(250);
			expect(outcomes).toEqual({ published: true, current: true });
		} finally {
			for (const instance of live.splice(0)) instance.destroy();
			resetRuntimeEnv();
			vi.useRealTimers();
		}
	});
});

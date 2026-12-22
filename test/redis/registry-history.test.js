import { expect, it } from 'vitest';
import { registrationHistory } from '../../src/redis/registry-history.js';

it('prunes earlier logins once per erasure without changing the order of surviving tabs', () => {
	const history = registrationHistory(new Map([['u', 'active']]), new WeakSet(), 5);
	const older = {}, latest = {};
	history.keep('u', {}, 'old', [0]);
	history.keep('u', older, 'first', [1]);
	history.keep('u', {}, 'stale', [0]);
	history.keep('u', latest, 'last', [2]);
	expect(history.hasRoom()).toBe(false);
	history.prune('u', 1, (entry, stamp) => entry.refresh[0] < stamp);
	expect(history.hasRoom()).toBe(true);
	history.prune('u', 1, () => { throw new Error('duplicate stamp'); });
	expect(history.take('u')?.ws).toBe(latest);
	expect(history.take('u')?.ws).toBe(older);
	expect(history.take('u')).toBeUndefined();
});

it('counts active and displaced sockets together and frees capacity on close and erasure', () => {
	const active = new Map([['a', 'active']]);
	const closed = new WeakSet();
	const history = registrationHistory(active, closed, 4);
	const first = {}, middle = {}, last = {};
	const refresh = ['restore'];
	history.keep('a', first, 'first', refresh);
	history.keep('a', middle, 'middle', []);
	history.keep('a', last, 'last', []);
	expect(history.hasRoom()).toBe(false);
	history.keep('a', {}, 'over-limit', []);
	history.remove('a', middle);
	expect(history.hasRoom()).toBe(true);
	closed.add(last);
	expect(history.take('a')).toEqual({ ws: first, sessionId: 'first', refresh });
	expect(history.take('a')).toBeUndefined();
	history.keep('a', {}, 'replaced', []);
	history.forget('a');
	expect(history.take('a')).toBeUndefined();
	active.set('b', 'active');
	active.set('c', 'active');
	expect(history.hasRoom()).toBe(true);
	history.keep('a', first, 'saved', []);
	expect(history.hasRoom()).toBe(false);
	history.clear();
	expect(history.hasRoom()).toBe(true);
	expect(history.take('a')).toBeUndefined();
});

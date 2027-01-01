import { AsyncLocalStorage } from 'node:async_hooks';
import { afterEach, expect, it, vi } from 'vitest';
import { createSharedReads } from '../../src/shared/shared-reads.js';
import { resetRuntimeEnv, setRuntimeEnv } from '../../src/shared/runtime.js';

afterEach(resetRuntimeEnv);

/** A store of one topic whose reads answer when the test says so. */
function store(events = []) {
	const reads = [];
	const shared = createSharedReads((begin, topic, epoch, create, callerCursor) => new Promise((resolve, reject) => {
		const since = begin();
		const entries = events.filter(entry => entry === null || entry.seq > since);
		reads.push({
			topic, epoch, create, callerCursor, since, reject,
			answer: () => resolve({ lost: false, seq: 9, epoch: 4, floor: null, stale: false, entries })
		});
	}));
	return { reads, shared, resume: (since, epoch = 4) => shared('room', since, epoch, false, false), read: since => shared('room', since, 4, true, true) };
}
const event = (seq, data = { seq }) => ({ seq, topic: 'room', event: 'msg', data });
const settled = () => new Promise(resolve => setImmediate(resolve));

it('sends the first read at once and gives those who ask meanwhile one read of their own', async () => {
	const events = [event(1)];
	const { reads, resume } = store(events);
	const first = resume(0);
	expect(reads).toHaveLength(1);
	const later = Array.from({ length: 999 }, () => resume(0));
	// Stored after the first read was sent: only the later callers are owed it.
	events.push(event(2));
	await settled();
	expect(reads).toHaveLength(1);
	reads[0].answer();
	expect((await first).events.map(e => e.seq)).toEqual([1]);
	await settled();
	expect(reads).toHaveLength(2);
	reads[1].answer();
	for (const answer of await Promise.all(later)) expect(answer.events.map(e => e.seq)).toEqual([1, 2]);

	// Nobody is left, so the next one does not wait either.
	const alone = resume(1);
	expect(reads).toHaveLength(3);
	reads[2].answer();
	expect(await alone).toEqual({ lost: false, seq: 9, epoch: 4, floor: null, stale: false, events: [event(2)], stored: 1 });
});

it('reads from the lowest position and gives each caller what follows its own', async () => {
	const { reads, resume } = store([event(5), event(6), event(7)]);
	const first = resume(7);
	const later = [6, 4, 7, Number.MAX_SAFE_INTEGER].map(since => resume(since));
	reads[0].answer();
	expect((await first).events).toEqual([]);
	await settled();
	expect(reads[1].since).toBe(4);
	reads[1].answer();
	expect((await Promise.all(later)).map(answer => answer.events.map(e => e.seq))).toEqual([[7], [5, 6, 7], [], []]);
});

it('keeps different epochs and kinds of reads apart', async () => {
	const { reads, resume, read, shared } = store();
	resume(0, 4); resume(0, 5); resume(0, null); read(0); shared('other', 0, 4, false, false);
	expect(reads.map(({ topic, epoch, create, callerCursor }) => [topic, epoch, create, callerCursor])).toEqual([
		['room', 4, false, false], ['room', 5, false, false], ['room', null, false, false], ['room', 4, true, true], ['other', 4, false, false]
	]);
});

it('gives every caller data of its own', async () => {
	const data = JSON.parse('{"list":[{"n":1}],"text":"a","none":null,"__proto__":{"own":true}}');
	const { reads, read } = store([event(1, data)]);
	read(0);
	const readers = [read(0), read(0)];
	reads[0].answer();
	await settled();
	reads[1].answer();
	const [a, b] = await Promise.all(readers);
	expect(a.events[0].data).toStrictEqual(data);
	a.events[0].data.list[0].n = 2;
	a.events.length = 0;
	expect(b.events[0].data.list[0].n).toBe(1);
	expect(Object.hasOwn(b.events[0].data, '__proto__')).toBe(true);
});

it('reads once more for data that only the parser of the application can make', async () => {
	class Money { constructor(amount) { this.amount = amount; } }
	const { reads, read } = store([event(1, { price: new Money(3) })]);
	read(0);
	const later = [read(0), read(0)];
	reads[0].answer();
	await settled();
	reads[1].answer();
	await settled();
	expect(reads).toHaveLength(4);
	reads[2].answer(); reads[3].answer();
	for (const answer of await Promise.all(later)) expect(answer.events[0].data.price).toBeInstanceOf(Money);
});

it('counts an unreadable entry for those whose part it can belong to', async () => {
	const { reads, resume } = store([event(1), null, event(3), event(4)]);
	resume(0);
	const later = [resume(0), resume(1), resume(2), resume(3)];
	reads[0].answer();
	await settled();
	reads[1].answer();
	expect((await Promise.all(later)).map(answer => [answer.events.length, answer.stored])).toEqual([[3, 4], [2, 3], [2, 3], [1, 1]]);
});

it('tells everybody who shared a failed read, and goes on with the next', async () => {
	const { reads, resume } = store([event(1)]);
	const first = resume(0), second = resume(0);
	reads[0].reject(new Error('connection lost'));
	await expect(first).rejects.toThrow('connection lost');
	await settled();
	const third = resume(0);
	expect(reads).toHaveLength(2);
	reads[1].reject(new Error('still away'));
	await expect(second).rejects.toThrow('still away');
	await settled();
	expect(reads).toHaveLength(3);
	reads[2].answer();
	expect((await third).events).toHaveLength(1);
});

it('closes a group whose read failed before it was sent', async () => {
	let refuse = true;
	const shared = createSharedReads(async begin => {
		if (refuse) throw new Error('circuit open');
		return { lost: false, seq: 0, epoch: null, floor: null, stale: false, entries: [], since: begin() };
	});
	const ask = () => shared('room', 0, null, false, false);
	const refused = [ask(), ask()];
	for (const answer of refused) await expect(answer).rejects.toThrow('circuit open');
	refuse = false;
	await expect(ask()).resolves.toMatchObject({ events: [] });
});

it('does not let a read that hangs hold up the callers behind it', async () => {
	const timers = [];
	setRuntimeEnv({ timers: { set: (run, ms) => { const timer = { run, ms, unref() {} }; timers.push(timer); return timer; }, clear: timer => { timer.run = null; } } });
	const { reads, resume } = store([event(1)]);
	const hanging = resume(0), behind = resume(0);
	await settled();
	expect(timers.map(timer => timer.ms)).toEqual([10]);
	expect(reads).toHaveLength(1);
	timers[0].run();
	expect(reads).toHaveLength(2);
	reads[1].answer();
	expect((await behind).events).toHaveLength(1);
	reads[0].answer();
	expect((await hanging).events).toHaveLength(1);
});

it('sends a later read in the context of its own first caller', async () => {
	const context = new AsyncLocalStorage(), seen = [];
	const gate = Promise.withResolvers();
	const shared = createSharedReads(async begin => {
		begin();
		seen.push(context.getStore());
		if (seen.length === 1) await gate.promise;
		return { lost: false, seq: 0, epoch: null, floor: null, stale: false, entries: [] };
	});
	const ask = name => context.run(name, async () => { await shared('room', 0, null, false, false); return context.getStore(); });
	const answers = [ask('a'), ask('b'), ask('c')];
	gate.resolve();
	expect(await Promise.all(answers)).toEqual(['a', 'b', 'c']);
	expect(seen).toEqual(['a', 'b']);
});

it('leaves no unhandled rejection', async () => {
	const unhandled = vi.fn();
	process.on('unhandledRejection', unhandled);
	try {
		const { reads, resume } = store();
		const calls = [resume(0), resume(0)];
		for (const call of calls) call.catch(() => {});
		reads[0].reject(new Error('gone'));
		await settled();
		reads[1].reject(new Error('gone'));
		await settled();
		expect(unhandled).not.toHaveBeenCalled();
	} finally { process.off('unhandledRejection', unhandled); }
});

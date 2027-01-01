import { AsyncLocalStorage } from 'node:async_hooks';
import { admittedBreaker, guardBreaker } from '../shared/breaker-admission.js';
import { TimeoutError } from '../shared/errors.js';
import { clearTimer, monotonicNow, setTimer } from '../shared/runtime.js';
import { pgFailure } from './_breaker.js';
import { assertPgOpen, holdPgClose, onPgShutdown, ownsPgPool } from './_client-lifecycle.js';
import { capacityRefusal, refusedBeforeAdmission, rejectedStatement } from './_pool-operations.js';

const RETRY_SINGLY = Symbol('retry rolled-back group');
const GROUP_EVENTS = 100;
const GROUP_BYTES = 1024 * 1024;

function bytes({ batch, topic, event, payload, userId, values }) {
	if (!batch) return Buffer.byteLength(topic) + Buffer.byteLength(event) + Buffer.byteLength(payload) + Buffer.byteLength(userId ?? '');
	let total = 0;
	for (let i = 0; i < values[0].length; i++) {
		total += bytes({ topic: values[0][i], event: values[1][i], payload: values[2][i], userId: values[3][i] });
	}
	return total;
}

function direct(fn, ...args) { return fn(...args); }

/**
 * How long one statement of a store may take, from the line for a slot to the
 * answer. pg starts the query timeout after the checkout. A busy pool without a
 * checkout limit can take longer than that to hand out a connection.
 */
export function statementBudget(client) {
	const options = client.pool?.options;
	return options?.query_timeout > 0
		? Math.min(2147483647, Number(options.query_timeout) + Number(options.connectionTimeoutMillis || 30000))
		: 30000;
}

// Each edge points from an earlier call to a later one. A batch adds all
// its edges synchronously. Only the last predecessor to finish starts it.
// `places` is the line for a slot of the pool, undefined on a client without
// a limit. Only a call whose topics are free stands in it.
export function createReplayQueue(client, { breaker, ensure, starting, opened, places, maxPending, maxPendingBytes, send, committed, refused, fallback }) {
	const tails = new Map();
	let pending = 0, pendingBytes = 0;
	const owned = ownsPgPool(client);
	const options = client.pool?.options;
	const queryMs = options?.query_timeout > 0 ? Number(options.query_timeout) : 30000;
	const timeout = statementBudget(client);
	const waiting = breaker && new Set();
	let barrier, releaseClose, off;

	// Queued callers can spend a full query timeout behind the same failed
	// statement. Account for that wait once, even for separate statements
	// that have not yet had a chance to check the breaker.
	function failure(entries, error, release) {
		for (const entry of entries) {
			if (!entry.counted || breaker.state === 'probing') pgFailure(breaker, error, release);
		}
		if (error?.code !== 'OPERATION_TIMEOUT' || !waiting.size || breaker.state === 'broken') return;
		const topics = entries[0].topics;
		const cutoff = Math.ceil(monotonicNow() - queryMs);
		for (const entry of waiting) {
			if (entry.arrived > cutoff) break;
			if (!entry.counted && entry.topics.some(topic => topics.includes(topic))) {
				entry.counted = true;
				pgFailure(breaker, error, release);
			}
		}
	}

	async function write(entries, binding, run) {
		const first = entries[0];
		const release = guardBreaker(breaker);
		let timer;
		try {
			const ms = Math.min(timeout, Math.ceil(first.deadline - monotonicNow()));
			if (ms <= 0) throw new TimeoutError('postgres', 'replay queue', 2 * timeout);
			// A pool's checkout and query timers do not cover every step
			// between submission and binding, including connection hooks.
			const result = await new Promise((resolve, reject) => {
				timer = setTimer(() => {
					binding.expired = new TimeoutError('postgres', 'replay publish', ms);
					reject(binding.expired);
				}, ms);
				timer?.unref?.();
				run(ms).then(resolve, reject);
			});
			admittedBreaker(breaker, release)?.success();
			return result;
		} catch (error) {
			if (entries.length > 1 && binding.bound && rejectedStatement(error) && error.code.startsWith('22')) {
				// This statement rolled back. Only the individual writes below
				// it can tell us which values failed.
				release();
				return RETRY_SINGLY;
			}
			if (breaker) failure(entries, error, release);
			throw error;
		} finally {
			if (timer !== undefined) clearTimer(timer);
		}
	}

	async function dispatch(entries) {
		const binding = { bound: false, expired: null };
		let result;
		try {
			result = await write(entries, binding, ms => ensure(entries[0].slot).then(() => {
				if (!binding.expired) return send(entries, binding, ms);
			}));
		} catch (error) {
			// A write that expired before its checkout can never bind.
			const rejected = !binding.bound || refusedBeforeAdmission(error) || rejectedStatement(error);
			entries[0].slot?.release();
			for (const entry of entries) entry.resolve(entry.run(refused, entry, error, rejected));
			return;
		}
		// A platform callback may itself publish, even with maxInFlight one.
		entries[0].slot?.release();
		if (result === RETRY_SINGLY) {
			for (const entry of entries) {
				try { await entry.run(publish, [entry]); }
				catch (error) { entry.reject(error); }
			}
			return;
		}
		committed(entries, result);
	}

	function refuse(entry, error) {
		waiting?.delete(entry);
		entry.resolve(entry.run(refused, entry, error, true));
	}

	async function publish(entries) {
		// A store that is starting is waited for without a slot, which the
		// start itself may need.
		if (starting()) {
			try { await write(entries, {}, opened); }
			catch (error) {
				for (const entry of entries) refuse(entry, error);
				return;
			}
		}
		// Share a statement only while the same timer would apply to
		// everyone in it. A fresh arrival keeps its full attempt even
		// when the preceding callers have spent most of their budget.
		for (let i = 0; i < entries.length;) {
			const first = entries[i];
			first.slot = places?.place();
			if (first.slot === null) {
				try { first.slot = await places.wait(first.deadline); }
				catch (error) {
					refuse(first, error);
					i++;
					continue;
				}
			}
			const now = monotonicNow();
			const budget = entry => Math.max(0, Math.min(timeout, Math.ceil(entry.deadline - now)));
			const ms = budget(first);
			let end = i + 1;
			while (end < entries.length && budget(entries[end]) === ms) end++;
			const group = end === entries.length && !i ? entries : entries.slice(i, end);
			if (waiting) for (const entry of group) waiting.delete(entry);
			await first.run(dispatch, group);
			i = end;
		}
	}

	function drain() {
		if (tails.size || barrier) return new Promise(resolve => { releaseClose = resolve; });
	}

	async function start(job) {
		const { entries, topics } = job;
		const first = entries[0];
		try {
			if (first.erase) {
				if (starting()) await opened();
				const slot = await places?.take();
				try { first.resolve(await first.run(first.erase, slot)); }
				finally { slot?.release(); }
			} else if (first.error) {
				// An unsequenced fallback still has a place in live delivery.
				first.resolve(first.run(refused, first, first.error, true));
				await undefined;
			} else {
				// Dispatch resolves callers with their delivery promises. Only
				// storage and the calls into the platform run inside the queue.
				if (entries.length === 1 && !starting() && (first.slot = places?.place()) !== null) {
					waiting?.delete(first);
					await first.run(dispatch, entries);
				} else await publish(entries);
			}
		} catch (error) {
			for (const entry of entries) entry.reject(error);
		} finally {
			if (!first.erase && !first.error) {
				pending -= entries.length;
				pendingBytes -= job.bytes;
			}
			if (barrier === job) barrier = undefined;
			for (const topic of topics) {
				if (tails.get(topic) === job) tails.delete(topic);
			}
			if (!tails.size && !barrier) {
				off?.();
				releaseClose?.();
				releaseClose = off = undefined;
			}
			for (const next of job.next) if (--next.waiting === 0) start(next);
		}
	}

	function enqueue(entry, topics = [entry.topic], behindAll = false) {
		const idle = !tails.size && !barrier;
		// The first one is taken whatever its size, so it is not counted.
		const size = idle || entry.erase ? 0 : bytes(entry);
		try {
			assertPgOpen(client);
			if (size && pending && (pending >= maxPending || pendingBytes + size > maxPendingBytes)) {
				throw capacityRefusal('too many replay publishes are waiting');
			}
		} catch (error) {
			if (entry.erase) throw error;
			if (!fallback || (!barrier && !topics.some(topic => tails.has(topic)))) return refused(entry, error, true);
			entry.error = error;
		}
		if (!entry.erase && !entry.error) {
			pending++;
			pendingBytes += size;
		}
		const result = Promise.withResolvers();
		entry.resolve = result.resolve;
		entry.reject = result.reject;
		entry.topics = topics;
		entry.arrived = monotonicNow();
		entry.deadline = entry.arrived + 2 * timeout;
		const groupable = !entry.erase && !entry.error && !entry.batch && entry.given === undefined;
		const tail = groupable && tails.get(entry.topic);
		if (tail?.waiting && tail.groupable && tail.entries.length < GROUP_EVENTS) {
			const total = tail.bytes + size;
			if (total <= GROUP_BYTES) {
				entry.run = AsyncLocalStorage.snapshot();
				waiting?.add(entry);
				tail.bytes = total;
				tail.entries.push(entry);
				return result.promise;
			}
		}

		const job = { entries: [entry], topics, groupable, bytes: entry.error ? 0 : size, next: [], waiting: 0 };
		function after(prior) {
			if (!prior) return;
			prior.next.push(job);
			job.waiting++;
		}
		if (!topics.length) {
			// Whole-store erasure waits for every earlier topic. New topics
			// must also wait for it, including ones with no previous tail.
			for (const prior of new Set(tails.values())) after(prior);
			tails.clear();
			after(barrier);
			barrier = job;
		} else {
			if (behindAll) for (const prior of new Set(tails.values())) after(prior);
			for (const topic of topics) {
				after(tails.get(topic) ?? barrier);
				tails.set(topic, job);
			}
		}
		if (idle) {
			if (owned) off = onPgShutdown(client, drain);
			else holdPgClose(client, drain());
		}
		if (job.waiting) {
			entry.run = AsyncLocalStorage.snapshot();
			if (!entry.erase && !entry.error) waiting?.add(entry);
		} else {
			entry.run = direct;
			start(job);
		}
		return result.promise;
	}

	return {
		enqueue,
		erase: (fn, topics = []) => enqueue({ erase: fn }, topics),
		// Run behind every earlier write without making later ones wait. The
		// key of its own keeps a closing pool open until it has run.
		erasePast: fn => enqueue({ erase: fn }, [Symbol('erasure')], true)
	};
}

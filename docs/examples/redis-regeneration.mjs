import { setTimeout as sleep } from 'node:timers/promises';

async function beforeDeadline(operation, deadline, onLateValue) {
	let expired = false;
	let timer;
	const answer = operation.then(value => {
		if (expired || performance.now() >= deadline) {
			onLateValue?.(value);
			return null;
		}
		return value;
	});
	const remaining = deadline - performance.now();
	if (remaining <= 0) {
		expired = true;
		void answer.catch(() => {});
		return null;
	}
	try {
		return await Promise.race([
			answer,
			new Promise(resolve => {
				timer = setTimeout(() => {
					expired = true;
					resolve(null);
				}, remaining);
			})
		]);
	} finally {
		clearTimeout(timer);
	}
}

function abortBefore(slot, deadline) {
	return beforeDeadline(slot.abort(), deadline).catch(() => {});
}

/**
 * Coalesce concurrent calls for the same key in the process and across Redis
 * workers. The store is dedicated to regeneration and holds only JSON results.
 */
export function coalesceRegeneration(store, { waitMs = 2000, settleMs = 1000, localTtlMs = 10000 } = {}) {
	if (![waitMs, settleMs, localTtlMs].every(ms => Number.isInteger(ms) && ms >= 0 && ms <= 2147483647)
		|| localTtlMs === 0) {
		throw new RangeError('waitMs, settleMs and localTtlMs must be valid timer durations, with localTtlMs greater than zero');
	}
	const inFlight = new Map();

	async function run(key, regenerate) {
		const deadline = performance.now() + waitMs;
		let remaining = deadline - performance.now();
		while (remaining > 0) {
			const slot = await beforeDeadline(store.acquire(key), deadline, late => {
				if (late.acquired) void late.abort().catch(() => {});
			}).catch(() => null);
			if (slot === null) break;
			if (slot.acquired) {
				let value;
				try {
					value = await regenerate();
				} catch (error) {
					await abortBefore(slot, performance.now() + settleMs);
					throw error;
				}
				const settleDeadline = performance.now() + settleMs;
				try {
					// An empty array keeps undefined distinct from a JSON null.
					const settled = await beforeDeadline(slot.commit(value === undefined ? [] : [value]), settleDeadline);
					if (settled === null) await abortBefore(slot, settleDeadline);
				} catch {
					// Release a result that could not be cached. A replaced
					// lease or an already committed result stays untouched.
					await abortBefore(slot, settleDeadline);
				}
				return value;
			}
			if (!slot.pending) return slot.result[0];

			remaining = deadline - performance.now();
			if (remaining > 0) await sleep(Math.min(remaining, 25 + Math.random() * 25));
			remaining = deadline - performance.now();
		}

		// The deadline or a Redis error permits local work. No slot was
		// obtained, so this path has no result to publish to the shared cache.
		return regenerate();
	}

	return (key, regenerate) => {
		let work = inFlight.get(key);
		if (work === undefined) {
			const release = () => {
				if (inFlight.get(key) === work) inFlight.delete(key);
			};
			const timer = setTimeout(release, localTtlMs);
			timer.unref();
			work = Promise.resolve().then(() => run(key, regenerate)).finally(() => {
				clearTimeout(timer);
				release();
			});
			inFlight.set(key, work);
		}
		return work;
	};
}

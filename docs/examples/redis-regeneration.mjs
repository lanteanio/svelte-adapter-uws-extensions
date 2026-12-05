import { setTimeout as sleep } from 'node:timers/promises';

async function acquireBefore(store, key, deadline) {
	let expired = false;
	let timer;
	const attempt = store.acquire(key).then(slot => {
		if (expired || performance.now() >= deadline) {
			if (slot.acquired) void slot.abort().catch(() => {});
			return null;
		}
		return slot;
	}, () => null);
	try {
		return await Promise.race([
			attempt,
			new Promise(resolve => {
				timer = setTimeout(() => {
					expired = true;
					resolve(null);
				}, Math.max(0, deadline - performance.now()));
			})
		]);
	} finally {
		clearTimeout(timer);
	}
}

/**
 * Coalesce concurrent calls for the same key in the process and across Redis
 * workers. The store is dedicated to regeneration and holds only JSON results.
 */
export function coalesceRegeneration(store, { waitMs = 2000, localTtlMs = 10000 } = {}) {
	if (!Number.isInteger(waitMs) || waitMs < 0 || waitMs > 2147483647
		|| !Number.isInteger(localTtlMs) || localTtlMs < 1 || localTtlMs > 2147483647) {
		throw new RangeError('waitMs and localTtlMs must be valid timer durations, with localTtlMs greater than zero');
	}
	const inFlight = new Map();

	async function run(key, regenerate) {
		const deadline = performance.now() + waitMs;
		let remaining = deadline - performance.now();
		while (remaining > 0) {
			const slot = await acquireBefore(store, key, deadline);
			if (slot === null) break;
			if (slot.acquired) {
				let value;
				try {
					value = await regenerate();
				} catch (error) {
					await slot.abort().catch(() => {});
					throw error;
				}
				try {
					// An empty array keeps undefined distinct from a JSON null.
					await slot.commit(value === undefined ? [] : [value]);
				} catch {
					// Release a result that could not be cached. A replaced
					// lease or an already committed result stays untouched.
					await slot.abort().catch(() => {});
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

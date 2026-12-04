import { clearTimer, microtask, monotonicNow, setTimer } from './runtime.js';

// These descriptors are shared with svelte-realtime. Register only the declared
// fields, so each registry applies the same defaults when producers coexist.
export const BACKGROUND_METRICS = Object.freeze({
	total: Object.freeze({ type: 'counter', name: 'svelte_realtime_background_total', help: 'Background work items by kind and result', labelNames: Object.freeze(['kind', 'result']) }),
	duration: Object.freeze({ type: 'histogram', name: 'svelte_realtime_background_duration_seconds', help: 'Background work item run time in seconds by kind and result', labelNames: Object.freeze(['kind', 'result']), buckets: Object.freeze([0.001, 0.005, 0.025, 0.1, 0.25, 1, 2.5, 10, 30, 60, 300, 900, 3600]) }),
	inflight: Object.freeze({ type: 'gauge', name: 'svelte_realtime_background_inflight', help: 'Background work items running in this process', labelNames: Object.freeze(['kind']) }),
	queued: Object.freeze({ type: 'gauge', name: 'svelte_realtime_background_queued', help: 'Background work items waiting to start', labelNames: Object.freeze(['kind']) }),
	oldestAge: Object.freeze({ type: 'gauge', name: 'svelte_realtime_background_oldest_age_seconds', help: 'Age in seconds of the oldest waiting background work item', labelNames: Object.freeze(['kind']) }),
	retriesExhausted: Object.freeze({ type: 'counter', name: 'svelte_realtime_background_retries_exhausted_total', help: 'Background work items that failed on the last attempt their retry policy allows', labelNames: Object.freeze(['kind']) })
});

const registrations = new WeakMap();
const jobMeasurementKey = (id, token) => String(BigInt(id)) + '/' + token.toLowerCase();

/** Per-attempt tracking exists only while the manual queue has metrics on. */
export function createJobMeasurements(background) {
	const measurements = new Map();
	const deadlines = [];
	let timer = null, nextAt = Infinity, stopped = false;
	function swap(a, b) {
		[deadlines[a], deadlines[b]] = [deadlines[b], deadlines[a]];
		deadlines[a].index = a;
		deadlines[b].index = b;
	}
	function siftUp(index) {
		while (index > 0) {
			const parent = (index - 1) >>> 1;
			if (deadlines[parent].deadline <= deadlines[index].deadline) break;
			swap(parent, index);
			index = parent;
		}
		return index;
	}
	function siftDown(index) {
		while (index * 2 + 1 < deadlines.length) {
			let child = index * 2 + 1;
			if (child + 1 < deadlines.length && deadlines[child + 1].deadline < deadlines[child].deadline) child++;
			if (deadlines[index].deadline <= deadlines[child].deadline) break;
			swap(index, child);
			index = child;
		}
	}
	function remove(key) {
		const measurement = measurements.get(key);
		if (!measurement) return undefined;
		measurements.delete(key);
		const last = deadlines.pop();
		if (last !== measurement) {
			deadlines[measurement.index] = last;
			last.index = measurement.index;
			siftDown(siftUp(last.index));
		}
		measurement.index = -1;
		return measurement;
	}
	function arm() {
		const deadline = deadlines[0]?.deadline ?? Infinity;
		if (stopped || deadline === nextAt) return;
		clearTimer(timer);
		timer = null;
		nextAt = deadline;
		if (deadline === Infinity) return;
		timer = setTimer(expire, Math.min(2147483647, Math.max(1, Math.ceil(deadline - monotonicNow()))));
		timer?.unref?.();
	}
	function expireDue(current) {
		while (deadlines.length && deadlines[0].deadline <= current) {
			const measurement = remove(deadlines[0].key);
			background.finish(measurement.started, 'timeout');
		}
	}
	function expire() {
		timer = null;
		nextAt = Infinity;
		expireDue(monotonicNow());
		arm();
	}
	function endAcknowledgement(observations) {
		expireDue(monotonicNow());
		for (const measurement of observations) {
			if (measurements.get(measurement.key) !== measurement) continue;
			measurement.pending--;
			if (measurement.stale && measurement.pending === 0) {
				remove(measurement.key);
				background.release(measurement.started);
			}
		}
		arm();
	}
	return {
		claim(rows, queue, submitted, leaseMs) {
			if (stopped) return;
			expireDue(monotonicNow());
			const deadline = submitted + leaseMs;
			for (const row of rows) {
				const key = jobMeasurementKey(row.id, row.claim_token);
				if (measurements.has(key)) continue;
				const started = background.start();
				if (deadline <= monotonicNow()) background.finish(started, 'timeout');
				else {
					const measurement = { key, started, queue, deadline, index: deadlines.length, pending: 0, stale: false };
					measurements.set(key, measurement);
					deadlines.push(measurement);
					siftUp(measurement.index);
				}
			}
			arm();
		},
		extend(rows, additionalMs) {
			if (stopped) return;
			expireDue(monotonicNow());
			for (const row of rows) {
				const key = jobMeasurementKey(row.id, row.claim_token);
				const measurement = measurements.get(key);
				if (!measurement) continue;
				measurement.deadline += additionalMs;
				siftDown(measurement.index);
			}
			arm();
		},
		begin(claims) {
			expireDue(monotonicNow());
			// Capture observation identity before submission. Duplicate aliases
			// share one slot; later generations cannot inherit this operation.
			const observations = new Set();
			for (const { id, token } of claims) {
				const key = jobMeasurementKey(id, token);
				const measurement = measurements.get(key);
				if (measurement !== undefined) observations.add(measurement);
			}
			for (const measurement of observations) measurement.pending++;
			arm();
			return observations;
		},
		observe(observations, pending, result) {
			return pending.then(response => {
				try {
					expireDue(monotonicNow());
					const settled = new Set(response.rows.map(row => jobMeasurementKey(row.id, row.claim_token)));
					for (const measurement of observations) {
						if (measurements.get(measurement.key) !== measurement) continue;
						if (settled.has(measurement.key)) {
							remove(measurement.key);
							background.finish(measurement.started, result);
						} else {
							// Another local operation may already have changed the row,
							// while its successful result is still in flight.
							measurement.stale = true;
						}
					}
					return response;
				} finally { endAcknowledgement(observations); }
			}, error => {
				endAcknowledgement(observations);
				throw error;
			});
		},
		clear(queue) {
			expireDue(monotonicNow());
			for (const [key, measurement] of measurements) {
				if (queue !== undefined && measurement.queue !== queue) continue;
				background.release(measurement.started);
				remove(key);
			}
			arm();
		},
		stop() {
			stopped = true;
			clearTimer(timer);
			timer = null;
			for (const measurement of measurements.values()) background.release(measurement.started);
			measurements.clear();
			deadlines.length = 0;
		}
	};
}

function register(registry) {
	let instruments = registrations.get(registry);
	if (instruments) return instruments;
	const s = BACKGROUND_METRICS;
	const counter = (d) => registry.counter(d.name, d.help, [...d.labelNames]);
	const gauge = (d) => registry.gauge(d.name, d.help, [...d.labelNames]);
	instruments = {
		total: counter(s.total),
		duration: registry.histogram(s.duration.name, s.duration.help, { labelNames: [...s.duration.labelNames], buckets: [...s.duration.buckets] }),
		inflight: gauge(s.inflight),
		queued: gauge(s.queued),
		oldestAge: gauge(s.oldestAge),
		retriesExhausted: counter(s.retriesExhausted),
		kinds: new Map()
	};
	registrations.set(registry, instruments);
	return instruments;
}

/** Internal producer of one closed-set kind. Never called with metrics off. */
export function createBackgroundMetrics(registry, kind, ownsRuns = true) {
	const instruments = register(registry);
	let group = instruments.kinds.get(kind);
	if (!group) {
		group = { producers: new Set(), labels: Object.freeze({ kind }), pending: false, ownsRuns: false };
		instruments.kinds.set(kind, group);
	}
	const labels = {
		ok: Object.freeze({ kind, result: 'ok' }),
		error: Object.freeze({ kind, result: 'error' }),
		timeout: Object.freeze({ kind, result: 'timeout' }),
		rejected: Object.freeze({ kind, result: 'rejected' })
	};
	const state = { inflight: 0, queued: 0, oldestAge: 0, queueObserved: false, stopped: false };
	group.producers.add(state);
	group.ownsRuns ||= ownsRuns;

	function flush() {
		group.pending = false;
		let inflight = 0, queued = 0, age = 0;
		let hasQueue = group.ownsRuns;
		for (const producer of group.producers) {
			inflight += producer.inflight;
			queued += producer.queued;
			age = Math.max(age, producer.oldestAge);
			hasQueue ||= producer.queueObserved;
		}
		if (group.ownsRuns && inflight !== group.lastInflight) {
			instruments.inflight.set(group.labels, inflight);
			group.lastInflight = inflight;
		}
		if ((hasQueue || group.lastQueued !== undefined) && queued !== group.lastQueued) {
			instruments.queued.set(group.labels, queued);
			group.lastQueued = queued;
		}
		if ((hasQueue || group.lastAge !== undefined) && age !== group.lastAge) {
			instruments.oldestAge.set(group.labels, age);
			group.lastAge = age;
		}
		if (!hasQueue) {
			group.lastQueued = undefined;
			group.lastAge = undefined;
		}
	}
	function schedule() {
		if (group.pending) return;
		group.pending = true;
		microtask(() => { if (group.pending) flush(); });
	}
	schedule();
	return {
		start() {
			if (state.stopped) return undefined;
			state.inflight++;
			schedule();
			return monotonicNow();
		},
		finish(started, result) {
			if (started === undefined) return;
			state.inflight = Math.max(0, state.inflight - 1);
			instruments.total.inc(labels[result]);
			if (result !== 'timeout') instruments.duration.observe(labels[result], Math.max(0, monotonicNow() - started) / 1000);
			if (state.stopped && state.inflight === 0) group.producers.delete(state);
			schedule();
		},
		release(started) {
			if (started === undefined) return;
			state.inflight = Math.max(0, state.inflight - 1);
			if (state.stopped && state.inflight === 0) group.producers.delete(state);
			schedule();
		},
		rejected() {
			if (!state.stopped) instruments.total.inc(labels.rejected);
		},
		exhausted() {
			if (!state.stopped) instruments.retriesExhausted.inc(group.labels);
		},
		queue(queued, oldestAge) {
			if (state.stopped) return;
			const depth = Number.isFinite(queued) && queued > 0 ? queued : 0;
			const age = depth && Number.isFinite(oldestAge) && oldestAge > 0 ? oldestAge : 0;
			if (state.queueObserved && state.queued === depth && state.oldestAge === age) return;
			state.queueObserved = true;
			state.queued = depth;
			state.oldestAge = age;
			// Ownership loss must clear before a successor can publish its value.
			if (state.queued === 0 && state.oldestAge === 0) flush();
			else schedule();
		},
		stop() {
			if (state.stopped) return;
			state.stopped = true;
			state.queued = 0;
			state.oldestAge = 0;
			if (state.inflight === 0) group.producers.delete(state);
			flush();
		}
	};
}

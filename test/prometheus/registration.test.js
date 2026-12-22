import { describe, expect, it } from 'vitest';
import { createMetrics } from '../../src/prometheus/index.js';

describe('metric registration descriptors', () => {
	it('retains normal label validation and live values outside stable frozen label objects', () => {
		const registry = createMetrics();
		const a = registry.counter('first', 'First', ['kind']);
		const b = registry.counter('second', 'Second', ['result']);
		const g = registry.gauge('gauge_first', 'Gauge', ['kind']);
		const h = registry.histogram('hist_first', 'Histogram', { labelNames: ['kind'], buckets: [0.5, 1] });
		const frozen = Object.freeze({ kind: 'fixed' });
		a.inc(frozen); a.inc(frozen);
		g.set(frozen, 4);
		h.observe(frozen, 0.25); h.observe(frozen, 0.75);
		expect(() => b.inc(frozen)).toThrow('unexpected label');
		let value = 'old';
		const getter = Object.freeze({ get kind() { return value; } });
		const coercion = Object.freeze({ kind: { toString() { return value; } } });
		const mutable = { kind: value };
		for (const labels of [getter, coercion, mutable]) {
			a.inc(labels);
			g.inc(labels);
			h.observe(labels, 0.25);
		}
		value = mutable.kind = 'new';
		for (const labels of [getter, coercion, mutable]) {
			a.inc(labels);
			g.inc(labels);
			h.observe(labels, 0.75);
		}
		const text = registry.serialize();
		expect(text).toContain('first{kind="fixed"} 2');
		expect(text).toContain('first{kind="old"} 3');
		expect(text).toContain('first{kind="new"} 3');
		expect(text).toContain('gauge_first{kind="fixed"} 4');
		expect(text).toContain('gauge_first{kind="old"} 3');
		expect(text).toContain('gauge_first{kind="new"} 3');
		expect(text).toContain('hist_first_count{kind="fixed"} 2');
		expect(text).toContain('hist_first_count{kind="old"} 3');
		expect(text).toContain('hist_first_count{kind="new"} 3');
		expect(text.match(/hist_first_count\{kind="new"\}/g)).toHaveLength(1);
	});

	it('counts and validates repeated values of a single label like the first one', () => {
		const metrics = createMetrics();
		const counter = metrics.counter('repeated', 'Repeated', ['kind']);
		const pair = metrics.counter('pair', 'Pair', ['kind', 'result']);
		const values = ['a"b\\c\nd', '', '__proto__', 'null', ...Array.from({ length: 28 }, (_, i) => 'class' + i)];
		const long = 'x'.repeat(129);
		const list = ['listed'];
		const count = () => {
			for (const kind of [...values, long, list]) counter.inc({ kind });
			for (const result of ['ok', 'error']) pair.inc({ kind: 'class0', result });
		};
		const line = (kind, n) => `repeated{kind="${kind.replaceAll('\\', '\\\\').replaceAll('"', '\\"').replaceAll('\n', '\\n')}"} ${n}\n`;

		count();
		list[0] = 'changed';
		count();
		counter.inc({ kind: null });
		// Only short strings are kept: the rest changes or is slow to look up.
		expect([...counter.valueKeys.keys()]).toEqual(values);
		const text = metrics.serialize();
		for (const kind of [...values, long]) expect(text).toContain(line(kind, kind === 'null' ? 3 : 2));
		for (const kind of ['listed', 'changed']) expect(text).toContain(line(kind, 1));
		for (const result of ['ok', 'error']) expect(text).toContain(`pair{kind="class0",result="${result}"} 2\n`);

		const labels = { kind: 'class0' };
		counter.inc(labels);
		labels.kind = 'class1';
		counter.inc(labels);
		const inherited = Object.create({ kind: 'class0' });
		for (const bad of [undefined, null, {}, { kind: 'class0', extra: 1 }, { extra: 'class0' }, inherited]) {
			expect(() => counter.inc(bad)).toThrow(/label/);
		}

		// A metric with more values than that would look most of them up in vain.
		counter.inc({ kind: 'one more' });
		expect(counter.valueKeys).toBeNull();
		count();
		expect(metrics.serialize()).toContain(line('one more', 1));
		for (const kind of ['class0', 'class1']) expect(metrics.serialize()).toContain(line(kind, 4));
	});

	it.each(['counter', 'gauge', 'histogram'])('%s refuses help and cap drift without changing existing samples', (kind) => {
		const metrics = createMetrics();
		const metric = metrics[kind]('shared', 'Original', { maxSeries: 2 });
		if (kind === 'counter') metric.inc();
		else if (kind === 'gauge') metric.set(7);
		else metric.observe(7);
		const before = metrics.serialize();
		expect(() => metrics[kind]('shared', 'Changed', { maxSeries: 2 })).toThrow('different help');
		expect(() => metrics[kind]('shared', 'Original', { maxSeries: 3 })).toThrow('different maxSeries');
		expect(metrics.serialize()).toBe(before);
	});

	it('refuses histogram bucket, sign policy and bucket cap drift', () => {
		const metrics = createMetrics();
		const options = { buckets: [0.1, 1], allowNegative: false, maxBuckets: 3 };
		const histogram = metrics.histogram('duration_seconds', 'Duration', options);
		expect(() => metrics.histogram('duration_seconds', 'Duration', { ...options, buckets: [10, 100] })).toThrow('different buckets');
		expect(() => metrics.histogram('duration_seconds', 'Duration', { ...options, allowNegative: true })).toThrow('different allowNegative');
		expect(() => metrics.histogram('duration_seconds', 'Duration', { ...options, maxBuckets: 4 })).toThrow('different maxBuckets');
		histogram.observe(0.05);
		expect(metrics.serialize()).toContain('duration_seconds_bucket{le="0.1"} 1');
	});

	it('normalizes labels, buckets, defaults and both factory forms', () => {
		const metrics = createMetrics({ maxSeries: 4, maxBuckets: 5, defaultBuckets: [1, 0.1] });
		const histogram = metrics.histogram('latency', 'Latency', ['b', 'a']);
		expect(metrics.histogram('latency', 'Latency', {
			labelNames: ['a', 'b'], buckets: [0.1, 1, 0.1], allowNegative: false, maxSeries: 4, maxBuckets: 5
		})).toBe(histogram);
	});

	it.each(['counter', 'gauge', 'histogram'])('%s validates a repeated descriptor and owns its label array', (kind) => {
		const metrics = createMetrics();
		const labels = ['route'];
		const metric = metrics[kind]('shared', 'Shared', labels);
		labels[0] = 'tenant';
		expect(metrics[kind]('shared', 'Shared', ['route'])).toBe(metric);
		expect(() => metrics[kind]('shared', 'Shared', { labelNames: ['route'], maxSeries: 0 })).toThrow('maxSeries');
		expect(() => metrics[kind]('shared', 'Shared', ['route', 'route'])).toThrow('duplicate label');
	});
});
it.each(['counter', 'gauge', 'histogram'])('reserves drop accounting before a user %s can replace it', (kind) => {
	const metrics = createMetrics({ prefix: 'app_', maxSeries: 1 });
	expect(() => metrics[kind]('prometheus_series_dropped_total', 'User metric')).toThrow('reserved');
	const requests = metrics.counter('requests_total', 'Requests', ['route']);
	requests.inc({ route: 'first' });
	requests.inc({ route: 'second' });
	expect(metrics.serialize()).toContain('app_prometheus_series_dropped_total{metric="app_requests_total"} 1');
	expect(() => metrics[kind]('prometheus_series_dropped_total', 'User metric')).toThrow('reserved');
	requests.inc({ route: 'third' });
	expect(metrics.serialize()).toContain('app_prometheus_series_dropped_total{metric="app_requests_total"} 2');
});

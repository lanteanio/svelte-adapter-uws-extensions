// Run in a separate process for each source tree. Set BENCH_SRC to its src
// directory when measuring a different version of the metric registry.
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { bench } from './micro-harness.mjs';

const registryModule = process.env.BENCH_SRC
	? pathToFileURL(resolve(process.env.BENCH_SRC, 'prometheus/index.js'))
	: new URL('../src/prometheus/index.js', import.meta.url);
const { createMetrics } = await import(registryModule.href);
const registry = createMetrics();
const counter = registry.counter('bench_total', 'Counter calls', ['kind', 'result']);
const unlabelled = registry.counter('bench_unlabelled_total', 'Counter calls without labels');
const histogram = registry.histogram('bench_duration_seconds', 'Histogram calls', { labelNames: ['kind', 'result'], buckets: [0.01, 0.1, 1] });
const mutable = { kind: 'job', result: 'ok' };
const frozen = Object.freeze({ ...mutable });
const options = { warmup: 100_000, iters: 1_000_000 };

bench('counter increment without labels', () => unlabelled.inc(), options);
bench('counter increment with mutable labels', () => counter.inc(mutable), options);
bench('counter increment with frozen labels', () => counter.inc(frozen), options);
bench('histogram observe with mutable labels', () => histogram.observe(mutable, 0.05), options);
bench('histogram observe with frozen labels', () => histogram.observe(frozen, 0.05), options);

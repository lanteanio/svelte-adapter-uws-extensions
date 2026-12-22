/**
 * Prometheus metrics extension for svelte-adapter-uws-extensions.
 *
 * Exposes extension metrics in Prometheus text exposition format.
 * No external dependencies - the text format is trivial to produce.
 *
 * Zero overhead when not enabled: extensions check for the metrics object
 * with optional chaining, so the engine short-circuits on a single
 * pointer check when metrics is not provided.
 *
 * @module svelte-adapter-uws-extensions/prometheus
 */
import { timingSafeEqual, createHash } from 'node:crypto';
import { types } from 'node:util';
import { EXTENSIONS_ERROR_IDS } from '../error-registry.js';
import { emitRegisteredFailure } from '../shared/diagnostic.js';
import { defineOptions, describeArgument, describeValue, option } from '../shared/options.js';
import { handleRejection } from '../shared/callbacks.js';

const METRIC_NAME_RE = /^[a-zA-Z_:][a-zA-Z0-9_:]*$/;
const LABEL_NAME_RE = /^[a-zA-Z_][a-zA-Z0-9_]*$/;

function validateMetricName(name) {
	if (!METRIC_NAME_RE.test(name)) {
		throw new Error(`invalid Prometheus metric name (must match [a-zA-Z_:][a-zA-Z0-9_:]*)`);
	}
}

function validateLabelName(name) {
	if (typeof name !== 'string' || !LABEL_NAME_RE.test(name)) {
		throw new Error(`invalid Prometheus label name (must match [a-zA-Z_][a-zA-Z0-9_]*)`);
	}
	if (name.startsWith('__')) {
		throw new Error(`invalid Prometheus label name (__ prefix is reserved)`);
	}
}

function escapeHelp(text) {
	return text.replace(/\\/g, '\\\\').replace(/\n/g, '\\n');
}

function assertFinite(value, method) {
	if (typeof value !== 'number' || !Number.isFinite(value)) {
		throw new Error(`${method}: value must be a finite number, got ${describeArgument(value)}`);
	}
}

/**
 * Default per-metric series cap. A "series" in Prometheus is one
 * (metric, labelset) combination - each unique labelset creates a new
 * sample row in `/metrics` output. Past ~10k label combinations per
 * metric, dashboard queries time out, prometheus scrape volume balloons,
 * and the metric becomes operationally useless. This default protects
 * against unbounded-cardinality leaks (e.g. labeling by client IP,
 * user-controlled topic, or request ID without `mapTopic` containment).
 * Pass `Infinity` to opt out per-metric or registry-wide; pass a smaller
 * value when you know the legitimate cardinality is bounded.
 */
const DEFAULT_MAX_SERIES = 10_000;

// A native test keeps long values fast; most values need no escaping at all.
const LABEL_VALUE_ESCAPES = /[\\"\n]/;

// Every result of mapTopic arrives here, also the promise of one that is async.
function labelText(raw) {
	if (typeof raw === 'object') handleRejection(raw);
	return String(raw);
}

function escapeLabelValue(raw) {
	const str = typeof raw === 'string' ? raw : labelText(raw);
	return LABEL_VALUE_ESCAPES.test(str)
		? str.replace(/\\/g, '\\\\').replace(/"/g, '\\"').replace(/\n/g, '\\n')
		: str;
}

/**
 * Serialize a label set into a stable string key for Map lookups.
 * Labels are sorted to ensure {a="1",b="2"} and {b="2",a="1"} hit the same entry.
 */
function labelKey(labels, keys) {
	let out = '';
	for (let i = 0; i < keys.length; i++) {
		if (i > 0) out += ',';
		out += keys[i] + '="' + escapeLabelValue(labels[keys[i]]) + '"';
	}
	return out;
}

/**
 * Format a number for Prometheus output.
 * Handles +Inf, -Inf, and NaN.
 */
function validateLabels(labels, labelNames, metricName) {
	if (labelNames.length === 0) {
		if (labels && Object.keys(labels).length > 0) {
			const keys = Object.keys(labels);
			throw new Error(`unexpected label "${keys[0]}" for metric "${metricName}" (no labels declared)`);
		}
		return;
	}
	if (!labels) {
		throw new Error(`missing required labels for metric "${metricName}" (expected: ${labelNames.join(', ')})`);
	}
	const keys = Object.keys(labels);
	for (let i = 0; i < keys.length; i++) {
		if (!labelNames.includes(keys[i])) {
			throw new Error(`unexpected label "${keys[i]}" for metric "${metricName}" (expected: ${labelNames.join(', ')})`);
		}
	}
	// Every enumerated key is declared. Matching counts prove the entire set.
	if (keys.length === labelNames.length) return;
	for (let i = 0; i < labelNames.length; i++) {
		if (!Object.hasOwn(labels, labelNames[i]) || !keys.includes(labelNames[i])) {
			throw new Error(`missing required label "${labelNames[i]}" for metric "${metricName}"`);
		}
	}
}

// Counters on message paths get a new label object for every message. A metric
// with one label keeps the keys of its values, so a repeated value is
// serialized once. The key follows the value, never the object. Finding a value
// costs a hash of its text, so a metric with more values than fit drops them.
const MAX_VALUE_KEYS = 32;
const MAX_VALUE_KEY_LENGTH = 128;

// Frozen own primitive data properties have stable text. Accessors, inherited
// labels, proxies and shallow-frozen objects can change their values between
// samples. They are validated and read again for every sample.
function seriesKey(metric, labels) {
	const cached = metric.frozenKeys?.get(labels);
	if (cached !== undefined) return cached;
	const names = metric.labelNames;
	validateLabels(labels, names, metric.name);
	const kept = metric.valueKeys;
	let key;
	if (kept === null) key = labelKey(labels, names);
	else {
		const value = labels[names[0]];
		const short = typeof value === 'string' && value.length <= MAX_VALUE_KEY_LENGTH;
		if (short && (key = kept.get(value)) !== undefined) return key;
		key = names[0] + '="' + escapeLabelValue(value) + '"';
		if (short) {
			if (kept.size < MAX_VALUE_KEYS) kept.set(value, key);
			else metric.valueKeys = null;
		}
	}
	if (labels && typeof labels === 'object' && !types.isProxy(labels) && Object.isFrozen(labels) &&
		metric.labelNames.every(name => {
			const d = Object.getOwnPropertyDescriptor(labels, name);
			return d?.enumerable && 'value' in d &&
				(d.value === null || (typeof d.value !== 'object' && typeof d.value !== 'function'));
		})) {
		(metric.frozenKeys ??= new WeakMap()).set(labels, key);
	}
	return key;
}

function formatValue(v) {
	if (v === Infinity) return '+Inf';
	if (v === -Infinity) return '-Inf';
	if (Number.isNaN(v)) return 'NaN';
	return String(v);
}

/**
 * Validate the resolved `maxSeries` value. Must be a positive integer
 * or Infinity (the "no cap" opt-out).
 *
 * @param {unknown} value
 * @param {string} metricName
 */
function validateMaxSeries(value, metricName) {
	if (value === Infinity) return;
	if (!Number.isInteger(value) || value < 1) {
		throw new Error(`metric "${metricName}": maxSeries must be a positive integer or Infinity, got ${describeValue(value)}`);
	}
}

class Counter {
	constructor(name, help, labelNames, maxSeries) {
		validateMetricName(name);
		if (typeof help !== 'string') {
			throw new Error(`metric "${name}": help must be a string`);
		}
		if (labelNames != null) {
			if (!Array.isArray(labelNames)) {
				throw new Error(`metric "${name}": labelNames must be an array`);
			}
			const seen = new Set();
			for (let i = 0; i < labelNames.length; i++) {
				validateLabelName(labelNames[i]);
				if (seen.has(labelNames[i])) {
					throw new Error(`metric "${name}": duplicate label name`);
				}
				seen.add(labelNames[i]);
			}
		}
		validateMaxSeries(maxSeries, name);
		this.name = name;
		this.help = help;
		this.labelNames = labelNames ? [...labelNames].sort() : [];
		this.maxSeries = maxSeries;
		this.samples = new Map();
		this.frozenKeys = null;
		this.valueKeys = this.labelNames.length === 1 ? new Map() : null;
		/**
		 * Callback invoked when a new label-key would exceed `maxSeries`.
		 * Set by `createMetrics()` so the registry-level dropped-series
		 * counter can be lazily registered and labeled by metric name.
		 * @type {((metricName: string) => void) | null}
		 */
		this._onDrop = null;
		/** Latch so the warn-on-cap log fires once per metric, not per drop. */
		this._warned = false;
	}

	inc(labels, n) {
		if (typeof labels === 'number') {
			n = labels;
			labels = undefined;
		}
		const val = n ?? 1;
		assertFinite(val, 'counter.inc()');
		if (val < 0) throw new Error('counter value must not be negative');
		const key = labels === undefined && this.labelNames.length === 0 ? '' : seriesKey(this, labels);
		const existing = this.samples.get(key);
		if (existing === undefined && this.samples.size >= this.maxSeries) {
			recordSeriesDrop(this);
			return;
		}
		this.samples.set(key, (existing ?? 0) + val);
	}

	serialize() {
		let out = '# HELP ' + this.name + ' ' + escapeHelp(this.help) + '\n';
		out += '# TYPE ' + this.name + ' counter\n';
		for (const [key, sample] of this.samples) {
			const lbl = key ? '{' + key + '}' : '';
			out += this.name + lbl + ' ' + formatValue(sample) + '\n';
		}
		return out;
	}
}

class Gauge {
	constructor(name, help, labelNames, maxSeries) {
		validateMetricName(name);
		if (typeof help !== 'string') {
			throw new Error(`metric "${name}": help must be a string`);
		}
		if (labelNames != null) {
			if (!Array.isArray(labelNames)) {
				throw new Error(`metric "${name}": labelNames must be an array`);
			}
			const seen = new Set();
			for (let i = 0; i < labelNames.length; i++) {
				validateLabelName(labelNames[i]);
				if (seen.has(labelNames[i])) {
					throw new Error(`metric "${name}": duplicate label name`);
				}
				seen.add(labelNames[i]);
			}
		}
		validateMaxSeries(maxSeries, name);
		this.name = name;
		this.help = help;
		this.labelNames = labelNames ? [...labelNames].sort() : [];
		this.maxSeries = maxSeries;
		this.samples = new Map();
		this.frozenKeys = null;
		this.valueKeys = this.labelNames.length === 1 ? new Map() : null;
		this.collectFn = null;
		this._collectorFailed = false;
		this._onDrop = null;
		this._warned = false;
	}

	set(labels, n) {
		if (typeof labels === 'number') {
			n = labels;
			labels = undefined;
		}
		assertFinite(n, 'gauge.set()');
		const key = labels === undefined && this.labelNames.length === 0 ? '' : seriesKey(this, labels);
		if (!this.samples.has(key) && this.samples.size >= this.maxSeries) {
			recordSeriesDrop(this);
			return;
		}
		this.samples.set(key, n);
	}

	inc(labels, n) {
		if (typeof labels === 'number') {
			n = labels;
			labels = undefined;
		}
		const val = n ?? 1;
		assertFinite(val, 'gauge.inc()');
		const key = labels === undefined && this.labelNames.length === 0 ? '' : seriesKey(this, labels);
		if (!this.samples.has(key) && this.samples.size >= this.maxSeries) {
			recordSeriesDrop(this);
			return;
		}
		const current = this.samples.get(key) ?? 0;
		this.samples.set(key, current + val);
	}

	dec(labels, n) {
		if (typeof labels === 'number') {
			n = labels;
			labels = undefined;
		}
		const val = n ?? 1;
		assertFinite(val, 'gauge.dec()');
		const key = labels === undefined && this.labelNames.length === 0 ? '' : seriesKey(this, labels);
		if (!this.samples.has(key) && this.samples.size >= this.maxSeries) {
			recordSeriesDrop(this);
			return;
		}
		const current = this.samples.get(key) ?? 0;
		this.samples.set(key, current - val);
	}

	collect(fn) {
		this.collectFn = fn;
		this._collectorFailed = false;
	}

	remove(labels) {
		const key = labels === undefined && this.labelNames.length === 0 ? '' : seriesKey(this, labels);
		this.samples.delete(key);
	}

	serialize() {
		if (this.collectFn) {
			this.samples.clear();
			try {
				const result = this.collectFn();
				if (typeof result?.then === 'function') {
					// The scrape ends before the first await. Preserve samples
					// already set and observe any later rejection.
					Promise.resolve(result).catch(() => {});
					if (this.samples.size === 0) throw new TypeError('gauge.collect returned a promise without setting a sample');
				}
				this._collectorFailed = false;
			} catch {
				// A partial gauge would report an incomplete snapshot as current.
				this.samples.clear();
				if (!this._collectorFailed) {
					this._collectorFailed = true;
					emitRegisteredFailure(EXTENSIONS_ERROR_IDS.PROMETHEUS_COLLECTOR, {
						attributes: { metric: this.name }
					});
				}
				return '';
			}
		}
		let out = '# HELP ' + this.name + ' ' + escapeHelp(this.help) + '\n';
		out += '# TYPE ' + this.name + ' gauge\n';
		for (const [key, sample] of this.samples) {
			const lbl = key ? '{' + key + '}' : '';
			out += this.name + lbl + ' ' + formatValue(sample) + '\n';
		}
		return out;
	}
}

// Duration defaults are seconds; counts, bytes and other units supply buckets.
const DEFAULT_BUCKETS = [0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1];

/**
 * Default bucket-count cap. 32 is generous for any realistic latency /
 * size / duration distribution; past that, each labelset's per-histogram
 * state expands linearly (each bucket is one counter + one wire-format
 * `_bucket` line at scrape time), and the percentile resolution gain
 * past 32 well-chosen buckets is marginal. Pass `Infinity` to opt out
 * per-metric or registry-wide.
 */
const DEFAULT_MAX_BUCKETS = 32;

class Histogram {
	constructor(name, help, labelNames, buckets, allowNegative, maxSeries, maxBuckets) {
		validateMetricName(name);
		if (typeof help !== 'string') {
			throw new Error(`metric "${name}": help must be a string`);
		}
		if (labelNames != null) {
			if (!Array.isArray(labelNames)) {
				throw new Error(`metric "${name}": labelNames must be an array`);
			}
			const seen = new Set();
			for (let i = 0; i < labelNames.length; i++) {
				validateLabelName(labelNames[i]);
				if (seen.has(labelNames[i])) {
					throw new Error(`metric "${name}": duplicate label name`);
				}
				seen.add(labelNames[i]);
			}
		}
		validateMaxSeries(maxSeries, name);
		if (maxBuckets !== Infinity && (!Number.isInteger(maxBuckets) || maxBuckets < 1)) {
			throw new Error(`metric "${name}": maxBuckets must be a positive integer or Infinity, got ${describeValue(maxBuckets)}`);
		}
		this.name = name;
		this.help = help;
		this.labelNames = labelNames ? [...labelNames].sort() : [];
		this.maxSeries = maxSeries;
		const rawBuckets = buckets || DEFAULT_BUCKETS;
		if (!Array.isArray(rawBuckets)) {
			throw new Error(`metric "${name}": buckets must be an array`);
		}
		if (rawBuckets.length > maxBuckets) {
			throw new Error(
				`metric "${name}": buckets length ${rawBuckets.length} exceeds maxBuckets ${maxBuckets}. ` +
				'Mature Prometheus clients soft-cap at 32; percentile-resolution gains past that are marginal ' +
				'while per-labelset state and scrape volume grow linearly. Pass a smaller bucket array, or ' +
				'override `maxBuckets` per-metric (7th positional arg to `histogram()`) or registry-wide ' +
				'(`createMetrics({ maxBuckets })`).'
			);
		}
		for (let i = 0; i < rawBuckets.length; i++) {
			if (typeof rawBuckets[i] !== 'number' || !Number.isFinite(rawBuckets[i])) {
				throw new Error(`metric "${name}": bucket values must be finite numbers, got ${describeValue(rawBuckets[i])}`);
			}
		}
		this.maxBuckets = maxBuckets;
		this.buckets = [...new Set(rawBuckets)].sort((a, b) => a - b);
		this.bucketLabels = this.buckets.map(formatValue);
		// Histograms are non-negative by default (Prometheus convention).
		// Negative observations corrupt `_sum` and break histogram bucket
		// monotonicity (`rate()` queries return wrong values), so reject
		// them unless the caller explicitly opts in. Signed-observation
		// use cases (latency skew, p&l, temperature deltas) pass true.
		this.allowNegative = allowNegative === true;
		// per label-key: { counts: number[], sum: number, count: number }
		this.samples = new Map();
		this.frozenKeys = null;
		this.valueKeys = this.labelNames.length === 1 ? new Map() : null;
		this._onDrop = null;
		this._warned = false;
	}

	observe(labels, value) {
		if (typeof labels === 'number') {
			value = labels;
			labels = undefined;
		}
		assertFinite(value, 'histogram.observe()');
		if (!this.allowNegative && value < 0) {
			throw new Error('histogram value must not be negative (pass `allowNegative: true` at histogram() registration to opt in)');
		}
		const key = labels === undefined && this.labelNames.length === 0 ? '' : seriesKey(this, labels);
		let state = this.samples.get(key);
		if (!state) {
			if (this.samples.size >= this.maxSeries) {
				recordSeriesDrop(this);
				return;
			}
			state = {
				counts: new Array(this.buckets.length).fill(0),
				sum: 0,
				count: 0
			};
			this.samples.set(key, state);
		}
		state.sum += value;
		state.count++;
		for (let i = 0; i < this.buckets.length; i++) {
			if (value <= this.buckets[i]) state.counts[i]++;
		}
	}

	serialize() {
		let out = '# HELP ' + this.name + ' ' + escapeHelp(this.help) + '\n';
		out += '# TYPE ' + this.name + ' histogram\n';
		for (const [baseLabels, state] of this.samples) {
			for (let i = 0; i < this.buckets.length; i++) {
				const le = this.bucketLabels[i];
				const lbl = baseLabels
					? '{' + baseLabels + ',le="' + le + '"}'
					: '{le="' + le + '"}';
				out += this.name + '_bucket' + lbl + ' ' + state.counts[i] + '\n';
			}
			const infLabel = baseLabels
				? '{' + baseLabels + ',le="+Inf"}'
				: '{le="+Inf"}';
			out += this.name + '_bucket' + infLabel + ' ' + state.count + '\n';

			const sumLabel = baseLabels ? '{' + baseLabels + '}' : '';
			out += this.name + '_sum' + sumLabel + ' ' + formatValue(state.sum) + '\n';
			out += this.name + '_count' + sumLabel + ' ' + state.count + '\n';
		}
		return out;
	}
}

/**
 * Drop callback called from `Counter.inc` / `Gauge.set/inc/dec` /
 * `Histogram.observe` when adding a new (metric, labelset) combination
 * would push `samples.size` past the metric's `maxSeries` cap. Routes
 * to the registry-level dropped-series counter (registered lazily on
 * first drop) and warn-once-per-metric to console.
 *
 * @param {Counter | Gauge | Histogram} metric
 */
function recordSeriesDrop(metric) {
	if (metric._onDrop) metric._onDrop(metric.name);
	if (!metric._warned) {
		metric._warned = true;
		emitRegisteredFailure(EXTENSIONS_ERROR_IDS.PROMETHEUS_SERIES_CAP, {
			attributes: { metric: metric.name, maxSeries: metric.maxSeries }
		});
	}
}

/**
 * @typedef {Object} MetricsOptions
 * @property {string} [prefix=''] - Prefix for all metric names
 * @property {(topic: string) => string} [mapTopic] - Map topic, group and tenant identifiers to bounded label classes. Defaults to the identifier-free class "all"
 * @property {number[]} [defaultBuckets] - Default histogram buckets
 * @property {number} [maxSeries=10_000] - Default per-metric series cap (label combinations).
 *   Past the cap, new labelsets are dropped, a warn-once log fires per metric, and the
 *   built-in `prometheus_series_dropped_total{metric}` counter (lazily registered on first
 *   drop) tracks the ongoing drop rate. Pass `Infinity` to disable. Individual metrics
 *   can override via the per-factory `maxSeries` argument.
 * @property {number} [maxBuckets=32] - Maximum number of buckets a histogram may declare.
 *   Each labelset's per-histogram state grows linearly with bucket count (one counter per
 *   bucket + one `_bucket` line per scrape); mature client libraries soft-cap around 32.
 *   Throws at registration if the bucket array exceeds the cap. Pass `Infinity` to disable.
 *   Individual histograms can override via the per-factory `maxBuckets` argument.
 */

/**
 * Create a Prometheus metrics registry.
 *
 * @param {MetricsOptions} [options]
 *
 * @example
 * ```js
 * import { createMetrics } from 'svelte-adapter-uws-extensions/prometheus';
 *
 * const metrics = createMetrics({ prefix: 'myapp_' });
 *
 * // Pass to extensions:
 * const presence = createPresence(redis, { metrics, key: 'id' });
 *
 * // Mount the endpoint. RECOMMENDED: bind `/metrics` behind a network
 * // barrier (private scrape port, internal LB, sidecar) rather than
 * // exposing it next to public traffic. When that is not available,
 * // wrap with `metrics.authedHandler(predicate)`:
 * app.get('/metrics', metrics.handler);
 * //
 * // OR (auth helper for same-listener mounts; compare tokens in
 * // constant time - a `===` compare on a secret is a timing oracle):
 * // const token = process.env.METRICS_SCRAPE_TOKEN;
 * // app.get('/metrics', metrics.authedHandler((res, req) =>
 * //   metrics.tokenEquals(req.getHeader('x-scrape-token'), token)
 * // ));
 * ```
 */
/**
 * Constant-time bearer-token comparison for `authedHandler` predicates.
 *
 * Compares fixed-width SHA-256 digests rather than the raw bytes, so the work
 * done does not depend on either side's length. Comparing raw bytes and
 * burning a same-length dummy on a mismatch does NOT achieve that: the dummy
 * is sized by the PRESENTED length, so the cost varies with it and the timing
 * minimum sits exactly at the expected length - handing an attacker the
 * secret's length before they have guessed a byte of it.
 *
 * An empty string on either side is always false. `process.env.X` is `''` for
 * `X=`, and uWS `req.getHeader()` returns `''` for a header that is absent, so
 * an empty-vs-empty comparison would authorize every unauthenticated scrape at
 * exactly the moment an operator believes they enabled authentication.
 *
 * @param {unknown} presented
 * @param {unknown} expected
 * @returns {boolean}
 */
export function tokenEquals(presented, expected) {
	if (typeof presented !== 'string' || typeof expected !== 'string') return false;
	if (presented.length === 0 || expected.length === 0) return false;
	const a = createHash('sha256').update(presented, 'utf8').digest();
	const b = createHash('sha256').update(expected, 'utf8').digest();
	return timingSafeEqual(a, b);
}

const validateRegistryOptions = defineOptions({
	factory: 'createMetrics',
	label: 'createMetrics',
	types: 'MetricsOptions in prometheus/index.d.ts'
}, {
	// A non-string prefix only failed at the first registration, far from the
	// configuration that caused it.
	prefix: option.string,
	mapTopic: option.known,
	defaultBuckets: option.numberArray,
	maxSeries: option.known,
	maxBuckets: option.known
});

// The options form of counter() / gauge() / histogram(). The values are judged
// by the instrument constructors; this adds the unknown-key warning (a counter
// silently ignored `buckets`) and the one flag read with `=== true`.
const validateMetricOptions = defineOptions({
	factory: 'counter() / gauge()',
	label: 'metric',
	types: 'MetricOptions in prometheus/index.d.ts'
}, {
	labelNames: option.known,
	maxSeries: option.known
});
const validateHistogramOptions = defineOptions({
	factory: 'histogram()',
	label: 'metric',
	types: 'HistogramOptions in prometheus/index.d.ts'
}, {
	labelNames: option.known,
	maxSeries: option.known,
	buckets: option.known,
	allowNegative: option.boolean,
	maxBuckets: option.known
});

// Wrappers may replace both the registration method and the returned handle.
// Use the original label array to identify the hook across module copies.
const DURATION_HOOK = Symbol.for('svelte-adapter-uws-extensions.prometheus.connectionDuration');
const TRANSPORT_BUCKETS = [1, 5, 15, 30, 60, 300, 900, 3600, 21600, 86400];

function isTransportDuration(h, maxSeries, maxBuckets) {
	return h instanceof Histogram && h.help === 'WebSocket connection lifetime in seconds' &&
		h.labelNames.length === 1 && h.labelNames[0] === 'outcome' &&
		!h.allowNegative && h.maxSeries === maxSeries && h.maxBuckets === maxBuckets &&
		h.buckets.length === TRANSPORT_BUCKETS.length && h.buckets.every((v, i) => v === TRANSPORT_BUCKETS[i]);
}

export function createMetrics(options = {}) {
	options = validateRegistryOptions(options);
	const prefix = options.prefix || '';
	if (options.mapTopic != null && typeof options.mapTopic !== 'function') {
		throw new Error('createMetrics: mapTopic must be a function');
	}
	const mapTopic = options.mapTopic || (() => 'all');
	const defaultBuckets = options.defaultBuckets || DEFAULT_BUCKETS;
	const defaultMaxSeries = options.maxSeries ?? DEFAULT_MAX_SERIES;
	validateMaxSeries(defaultMaxSeries, '<registry default>');
	const defaultMaxBuckets = options.maxBuckets ?? DEFAULT_MAX_BUCKETS;
	if (defaultMaxBuckets !== Infinity && (!Number.isInteger(defaultMaxBuckets) || defaultMaxBuckets < 1)) {
		throw new Error(`createMetrics: maxBuckets must be a positive integer or Infinity, got ${describeValue(defaultMaxBuckets)}`);
	}
	const registry = new Map();
	const hookOnly = new WeakSet();

	/**
	 * Lazily-registered counter that records each (metric, drop) event.
	 * Created on first drop so a healthy registry never adds the extra
	 * series-dropped lines to its `/metrics` output. Itself has
	 * `maxSeries: Infinity` so a high-cardinality drop pattern cannot
	 * cause the drop counter itself to start dropping.
	 * @type {Counter | null}
	 */
	let droppedCounter = null;
	const droppedCounterName = prefix + 'prometheus_series_dropped_total';

	/**
	 * Wire the per-metric `_onDrop` hook to a lazy registration of the
	 * registry-level dropped-series counter. Called from the factories
	 * after each metric is created.
	 *
	 * @param {Counter | Gauge | Histogram} metric
	 */
	function attachDropHook(metric) {
		metric._onDrop = (metricName) => {
			if (!droppedCounter) {
				droppedCounter = new Counter(
					droppedCounterName,
					'Number of (metric, labelset) combinations dropped because the metric reached its maxSeries cap.',
					['metric'],
					Infinity
				);
				registry.set(droppedCounterName, droppedCounter);
			}
			droppedCounter.inc({ metric: metricName });
		};
	}

	// The metric factories accept EITHER positional args or a single options
	// object as the third argument. The histogram's seven-positional form
	// (`histogram(name, help, labelNames, buckets, allowNegative, maxSeries,
	// maxBuckets)`) forces a caller who only wants `maxBuckets` to thread four
	// placeholders; the options form (`histogram(name, help, { maxBuckets })`) is
	// self-documenting. A `labelNames` array - or an omitted third arg - keeps
	// the positional form, so every existing positional call is unchanged. The
	// options form supersedes any trailing positional args.
	function resolveMetricArgs(labelNames, positional, validate = validateMetricOptions) {
		if (labelNames != null && typeof labelNames === 'object' && !Array.isArray(labelNames)) {
			const o = validate(labelNames);
			return {
				labelNames: o.labelNames,
				buckets: o.buckets,
				allowNegative: o.allowNegative,
				maxSeries: o.maxSeries,
				maxBuckets: o.maxBuckets
			};
		}
		return { labelNames, ...positional };
	}

	// Same-name re-registration must also be same-SHAPE: silently returning an
	// instrument whose labelNames differ from the caller's would make every
	// subsequent emit from that caller throw (validateLabels enforces the
	// registered set), surfacing at the first emit in production instead of at
	// startup. Mirrors the existing different-type throw.
	function assertSameLabelNames(existing, requested, fullName) {
		const a = existing.labelNames;
		const b = requested;
		let same = a.length === b.length;
		for (let i = 0; same && i < a.length; i++) same = a[i] === b[i];
		if (!same) {
			throw new Error(`metric "${fullName}" already registered with different labels`);
		}
	}

	function assertSameDescriptor(existing, requested, fullName) {
		assertSameLabelNames(existing, requested.labelNames, fullName);
		for (const field of ['help', 'maxSeries', 'allowNegative', 'maxBuckets']) {
			if (existing[field] !== requested[field]) {
				throw new Error(`metric "${fullName}" already registered with different ${field}`);
			}
		}
		if (existing instanceof Histogram && (existing.buckets.length !== requested.buckets.length ||
			existing.buckets.some((value, index) => value !== requested.buckets[index]))) {
			throw new Error(`metric "${fullName}" already registered with different buckets`);
		}
	}

	function counter(name, help, labelNames, maxSeries) {
		const a = resolveMetricArgs(labelNames, { maxSeries });
		const fullName = prefix + name;
		if (fullName === droppedCounterName) {
			throw new Error('prometheus_series_dropped_total is reserved for registry drop accounting');
		}
		const c = new Counter(fullName, help, a.labelNames, a.maxSeries ?? defaultMaxSeries);
		const existing = registry.get(fullName);
		if (existing) {
			if (!(existing instanceof Counter)) throw new Error(`metric "${fullName}" already registered as a different type`);
			assertSameDescriptor(existing, c, fullName);
			return existing;
		}
		attachDropHook(c);
		registry.set(fullName, c);
		return c;
	}

	function gauge(name, help, labelNames, maxSeries) {
		const a = resolveMetricArgs(labelNames, { maxSeries });
		const fullName = prefix + name;
		if (fullName === droppedCounterName) {
			throw new Error('prometheus_series_dropped_total is reserved for registry drop accounting');
		}
		const g = new Gauge(fullName, help, a.labelNames, a.maxSeries ?? defaultMaxSeries);
		const existing = registry.get(fullName);
		if (existing) {
			if (!(existing instanceof Gauge)) throw new Error(`metric "${fullName}" already registered as a different type`);
			assertSameDescriptor(existing, g, fullName);
			return existing;
		}
		attachDropHook(g);
		registry.set(fullName, g);
		return g;
	}

	function histogram(name, help, labelNames, buckets, allowNegative, maxSeries, maxBuckets) {
		const a = resolveMetricArgs(labelNames, { buckets, allowNegative, maxSeries, maxBuckets }, validateHistogramOptions);
		const fullName = prefix + name;
		if (fullName === droppedCounterName) {
			throw new Error('prometheus_series_dropped_total is reserved for registry drop accounting');
		}
		const h = new Histogram(
			fullName,
			help,
			a.labelNames,
			a.buckets || defaultBuckets,
			a.allowNegative,
			a.maxSeries ?? defaultMaxSeries,
			a.maxBuckets ?? defaultMaxBuckets
		);
		const existing = registry.get(fullName);
		const hook = a.labelNames?.[DURATION_HOOK];
		if (existing) {
			if (!(existing instanceof Histogram)) throw new Error(`metric "${fullName}" already registered as a different type`);
			// A wrapper may cache the first handle. Promote it in place, and
			// only before any explicit registration or observation.
			if (hookOnly.has(existing) && !existing.samples.size &&
				isTransportDuration(h, defaultMaxSeries, defaultMaxBuckets)) {
				Object.assign(existing, h);
				attachDropHook(existing);
			} else if (!hook || !isTransportDuration(existing, defaultMaxSeries, defaultMaxBuckets)) {
				assertSameDescriptor(existing, h, fullName);
			}
			if (!hook) hookOnly.delete(existing);
		} else {
			attachDropHook(h);
			registry.set(fullName, h);
			if (hook) hookOnly.add(h);
		}
		if (hook) hook(existing ?? h);
		return existing ?? h;
	}

	function serialize() {
		let out = '';
		for (const c of registry.values()) {
			const s = c.serialize();
			if (s) out += s;
		}
		return out;
	}

	function writeMetrics(res) {
		res.writeStatus('200 OK');
		res.writeHeader('Content-Type', 'text/plain; version=0.0.4; charset=utf-8');
		res.end(serialize());
	}

	function handler(res, req) {
		if (typeof res.cork === 'function') res.cork(() => writeMetrics(res));
		else writeMetrics(res);
	}

	/**
	 * Wrap `handler` with a caller-supplied auth predicate. The predicate
	 * receives `(res, req)` and returns truthy to allow the request or
	 * falsy to deny. May be synchronous or return a Promise. When the
	 * predicate denies, the response is a `401 Unauthorized` with a
	 * minimal text body and no metrics payload.
	 *
	 * This is an *opt-in* wrapper. The default `handler` does no auth -
	 * the recommended deployment shape is to bind `/metrics` behind a
	 * network barrier (private port, internal load balancer, sidecar
	 * scrape target) rather than relying on app-layer auth. Use this
	 * helper when the metrics endpoint lives on the same listener as
	 * public traffic and a network barrier is not available.
	 *
	 * Predicate exceptions are caught and treated as denial (500-level
	 * info is not leaked back; the response is the same 401 shape).
	 *
	 * @param {(res: any, req: any) => boolean | Promise<boolean>} predicate
	 * @returns {(res: any, req: any) => Promise<void>}
	 *
	 * @example
	 * ```js
	 * // Token-based auth from env. Compare in constant time - a `===`
	 * // compare on a secret is a timing oracle.
	 * const expectedToken = process.env.METRICS_SCRAPE_TOKEN;
	 * app.get('/metrics', metrics.authedHandler((res, req) => {
	 *   return metrics.tokenEquals(req.getHeader('x-scrape-token'), expectedToken);
	 * }));
	 * ```
	 *
	 * @example
	 * ```js
	 * // IP-allowlist (when behind a non-CDN reverse proxy that surfaces
	 * // the real client IP via the upgrade hook's userData chain).
	 * const SCRAPE_ALLOWLIST = new Set(['10.0.0.5', '10.0.0.6']);
	 * app.get('/metrics', metrics.authedHandler((res, req) => {
	 *   const ip = Buffer.from(res.getRemoteAddressAsText()).toString();
	 *   return SCRAPE_ALLOWLIST.has(ip);
	 * }));
	 * ```
	 */
	function authedHandler(predicate) {
		if (typeof predicate !== 'function') {
			throw new Error('createMetrics.authedHandler: predicate must be a function');
		}
		return async function authedMetricsHandler(res, req) {
			// uWS requires onAborted before any async work so a client
			// hang-up does not leave us calling res.* on a dead socket.
			let aborted = false;
			res.onAborted(() => { aborted = true; });

			let allowed;
			try {
				allowed = await predicate(res, req);
			} catch {
				allowed = false;
			}
			if (aborted) return;

			res.cork(() => {
				if (allowed) {
					writeMetrics(res);
				} else {
					res.writeStatus('401 Unauthorized');
					res.writeHeader('Content-Type', 'text/plain; charset=utf-8');
					res.end('Unauthorized\n');
				}
			});
		};
	}

	return {
		counter,
		gauge,
		histogram,
		serialize,
		handler,
		authedHandler,
		// On the registry as well as a module export: `authedHandler` is
		// reached through the registry, so the predicate people copy reads
		// naturally as `metrics.tokenEquals(...)` with nothing extra to
		// import. Same function either way.
		tokenEquals,
		mapTopic
	};
}

/**
 * Default histogram buckets for `connectionMetricsHook`. Tuned for the
 * realistic distribution of WebSocket session shapes:
 *   - Duration: short reconnect (1s) -> idle dashboard tab (1 day).
 *   - Messages: silent reconnect (1) -> chatty game (100k).
 *   - Bytes: keepalive only (1KB) -> bulk transfer (256MB).
 */
const appCloseLabels = Object.freeze({ code: 'app' });
const WS_CONNECTION_DURATION_NAME = 'ws_connection_duration_seconds';
const DEFAULT_DURATION_BUCKETS = [1, 10, 60, 300, 1800, 3600, 14400, 86400];
const DEFAULT_MESSAGE_BUCKETS = [1, 10, 100, 1000, 10000, 100000];
const DEFAULT_BYTE_BUCKETS = [1024, 65536, 1048576, 16777216, 268435456];

const wirerOptionsFor = (factory) => defineOptions({
	factory,
	label: factory,
	types: 'PublishRateMetricsOptions in prometheus/index.d.ts'
}, {
	topN: option.known,
	// Called at scrape time, where a non-function failed every scrape.
	mapTopic: option.function
});
const validatePublishRateWirerOptions = wirerOptionsFor('wirePublishRateMetrics');
const validateClusterPublishRateWirerOptions = wirerOptionsFor('wireClusterPublishRateMetrics');

/**
 * Wire `platform.pressure.topPublishers` into per-topic publish-rate gauges.
 *
 * Uses `gauge.collect()` so values are scraped on demand from the adapter's
 * pressure snapshot rather than continuously accounted on the publish hot
 * path. Read every Prometheus scrape; otherwise free.
 *
 * @param {{ pressure?: { topPublishers?: Array<{topic: string, messagesPerSec: number, bytesPerSec: number}> } }} platform
 * @param {ReturnType<typeof createMetrics>} metrics
 * @param {{ topN?: number, mapTopic?: (topic: string) => string }} [options]
 */
export function wirePublishRateMetrics(platform, metrics, options = {}) {
	options = validatePublishRateWirerOptions(options);
	if (!platform || typeof platform !== 'object') {
		throw new TypeError('wirePublishRateMetrics: platform is required');
	}
	if (!metrics || typeof metrics.gauge !== 'function') {
		throw new TypeError('wirePublishRateMetrics: metrics registry is required');
	}
	const topN = options.topN ?? 10;
	if (!Number.isInteger(topN) || topN < 1) {
		throw new TypeError('wirePublishRateMetrics: topN must be a positive integer');
	}
	const mapTopic = options.mapTopic ?? metrics.mapTopic ?? (() => 'all');

	const rateGauge = metrics.gauge(
		'ws_topic_publish_rate',
		'Top publishers by messages/sec, sampled from platform.pressure',
		['topic']
	);
	const bytesGauge = metrics.gauge(
		'ws_topic_publish_bytes',
		'Top publishers by bytes/sec, sampled from platform.pressure',
		['topic']
	);

	function snapshot() {
		const top = platform.pressure && Array.isArray(platform.pressure.topPublishers)
			? platform.pressure.topPublishers
			: [];
		return top.length > topN ? top.slice(0, topN) : top;
	}

	rateGauge.collect(() => {
		for (const t of snapshot()) {
			rateGauge.inc({ topic: mapTopic(t.topic) }, t.messagesPerSec);
		}
	});
	bytesGauge.collect(() => {
		for (const t of snapshot()) {
			bytesGauge.inc({ topic: mapTopic(t.topic) }, t.bytesPerSec);
		}
	});
}

/**
 * Wire cluster-wide publish-rate gauges from a publish-rate aggregator
 * (`redis/publish-rate`). Mirrors `wirePublishRateMetrics` but at the
 * cluster layer: the gauges scrape the aggregator's merged top-N at
 * collect time, no continuous accounting. Both wirers can be active
 * simultaneously - the local view shows hot-shard pressure, the
 * cluster view shows global capacity.
 *
 * @param {{ topPublishers: Array<{topic: string, messagesPerSec: number, bytesPerSec: number}> }} aggregator
 * @param {ReturnType<typeof createMetrics>} metrics
 * @param {{ topN?: number, mapTopic?: (topic: string) => string }} [options]
 */
export function wireClusterPublishRateMetrics(aggregator, metrics, options = {}) {
	options = validateClusterPublishRateWirerOptions(options);
	if (!aggregator || typeof aggregator !== 'object') {
		throw new TypeError('wireClusterPublishRateMetrics: aggregator is required');
	}
	if (!metrics || typeof metrics.gauge !== 'function') {
		throw new TypeError('wireClusterPublishRateMetrics: metrics registry is required');
	}
	const topN = options.topN ?? 10;
	if (!Number.isInteger(topN) || topN < 1) {
		throw new TypeError('wireClusterPublishRateMetrics: topN must be a positive integer');
	}
	const mapTopic = options.mapTopic ?? metrics.mapTopic ?? (() => 'all');

	const rateGauge = metrics.gauge(
		'cluster_topic_publish_rate',
		'Top publishers by cluster-wide messages/sec, summed across instances',
		['topic']
	);
	const bytesGauge = metrics.gauge(
		'cluster_topic_publish_bytes',
		'Top publishers by cluster-wide bytes/sec, summed across instances',
		['topic']
	);

	function snapshot() {
		const top = Array.isArray(aggregator.topPublishers) ? aggregator.topPublishers : [];
		return top.length > topN ? top.slice(0, topN) : top;
	}

	rateGauge.collect(() => {
		for (const t of snapshot()) {
			rateGauge.inc({ topic: mapTopic(t.topic) }, t.messagesPerSec);
		}
	});
	bytesGauge.collect(() => {
		for (const t of snapshot()) {
			bytesGauge.inc({ topic: mapTopic(t.topic) }, t.bytesPerSec);
		}
	});
}

/**
 * Returns a `close` hook that emits per-connection histograms + a close-code
 * counter from the adapter's close-ctx telemetry. Composes with a user-
 * provided close hook by passing `userClose` as the second argument.
 *
 * @param {ReturnType<typeof createMetrics>} metrics
 * @param {((ws: any, ctx: any) => void | Promise<void>) | undefined} [userClose]
 */
export function connectionMetricsHook(metrics, userClose) {
	if (!metrics || typeof metrics.histogram !== 'function') {
		throw new TypeError('connectionMetricsHook: metrics registry is required');
	}
	if (userClose !== undefined && typeof userClose !== 'function') {
		throw new TypeError('connectionMetricsHook: userClose must be a function if provided');
	}

	const durations = [];
	const labels = [];
	Object.defineProperty(labels, DURATION_HOOK, { value(h) {
		if (!durations.includes(h)) durations.push(h);
	} });
	const durationHist = metrics.histogram(WS_CONNECTION_DURATION_NAME, 'Connection duration in seconds at close', labels, DEFAULT_DURATION_BUCKETS);
	const msgsInHist = metrics.histogram(
		'ws_connection_messages_in',
		'Messages received per connection at close',
		[],
		DEFAULT_MESSAGE_BUCKETS
	);
	const msgsOutHist = metrics.histogram(
		'ws_connection_messages_out',
		'Messages sent per connection at close',
		[],
		DEFAULT_MESSAGE_BUCKETS
	);
	const bytesInHist = metrics.histogram(
		'ws_connection_bytes_in',
		'Bytes received per connection at close',
		[],
		DEFAULT_BYTE_BUCKETS
	);
	const bytesOutHist = metrics.histogram(
		'ws_connection_bytes_out',
		'Bytes sent per connection at close',
		[],
		DEFAULT_BYTE_BUCKETS
	);
	const closeCounter = metrics.counter(
		'ws_connection_close_total',
		'Connections closed by close code',
		['code']
	);

	return async function close(ws, ctx) {
		if (ctx) {
			if (typeof ctx.duration === 'number' && ctx.duration >= 0) {
				// A single forwarding registry can fan out to both standalone
				// and transport registries. Only the former need this sample.
				if (durations.length > 1) {
					for (const h of durations) {
						if (!h.labelNames.length) h.observe(ctx.duration / 1000);
					}
				} else if (!durations[0]?.labelNames.length) {
					durationHist.observe(ctx.duration / 1000);
				}
			}
			if (typeof ctx.messagesIn === 'number' && ctx.messagesIn >= 0) {
				msgsInHist.observe(ctx.messagesIn);
			}
			if (typeof ctx.messagesOut === 'number' && ctx.messagesOut >= 0) {
				msgsOutHist.observe(ctx.messagesOut);
			}
			if (typeof ctx.bytesIn === 'number' && ctx.bytesIn >= 0) {
				bytesInHist.observe(ctx.bytesIn);
			}
			if (typeof ctx.bytesOut === 'number' && ctx.bytesOut >= 0) {
				bytesOutHist.observe(ctx.bytesOut);
			}
			if (ctx.code !== undefined && ctx.code !== null) {
				closeCounter.inc(ctx.code >= 3000 && ctx.code <= 4999 ? appCloseLabels : { code: String(ctx.code) });
			}
		}
		if (userClose) await userClose(ws, ctx);
	};
}

// Re-export the assertion-metrics wirer for discoverability alongside
// the other `wire*Metrics` factories. Source-of-truth lives in
// `shared/assert.js` so the assert helper owns its observability
// surface end-to-end.
export { wireAssertionMetrics } from '../shared/assert.js';


export { wireBreakerMetrics } from './_breaker-metrics.js';

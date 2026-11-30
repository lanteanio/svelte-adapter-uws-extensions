import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { afterEach, describe, it } from 'vitest';
import { createCursor as leadCursor } from 'svelte-adapter-uws/plugins/cursor';
import { createCursor } from '../../src/redis/cursor.js';
import { createViewportCuller } from '../../src/redis/cursor/spatial.js';
import { mockRedisClient } from '../../src/testing/mock-redis.js';
import { mockWs } from '../../src/testing/mock-ws.js';
import { setRuntimeEnv, resetRuntimeEnv } from '../../src/shared/runtime.js';
import { walkPlatform } from '../helpers/walk-platform.js';

// Every assertion here compares numbers, booleans, references or short
// lists. A failing equality on a mover batch would make node:assert inspect
// and diff tens of thousands of entries, which costs far more than the code
// under test.

const trackers = [];
function tracker(viewport = true, maxMovers = 512) {
	const cursor = createCursor(mockRedisClient('viewport:'), { viewport, maxMovers });
	trackers.push(cursor);
	return cursor;
}
afterEach(() => {
	for (const cursor of trackers.splice(0)) cursor.destroy();
	resetRuntimeEnv();
});

/** Finite rects whose padded cell indices are not safe integers, with the viewport options they meet. */
const unsafe = [
	['positive unsafe cell', true, { x: 2 ** 64, y: 0, w: 1, h: 1 }],
	['negative unsafe cell', true, { x: -(2 ** 64), y: 0, w: 1, h: 1 }],
	['unsafe vertical cell', true, { x: 0, y: 2 ** 64, w: 1, h: 1 }],
	['horizontal sum overflow', { enabled: true, padding: 0, cell: Number.MAX_VALUE }, { x: Number.MAX_VALUE, y: 0, w: Number.MAX_VALUE, h: 1 }],
	['vertical sum overflow', { enabled: true, padding: 0, cell: Number.MAX_VALUE }, { x: 0, y: Number.MAX_VALUE, w: 1, h: Number.MAX_VALUE }],
	['zoom padding overflow', true, { x: 0, y: 0, w: 1, h: 1, zoom: Number.MIN_VALUE }],
	['padded minimum overflow', { enabled: true, padding: Number.MAX_VALUE, cell: Number.MAX_VALUE }, { x: -Number.MAX_VALUE, y: 0, w: 1, h: 1 }],
	['padded maximum overflow', { enabled: true, padding: Number.MAX_VALUE, cell: Number.MAX_VALUE }, { x: 0, y: 0, w: Number.MAX_VALUE, h: 1 }],
	['cell division overflow', { enabled: true, padding: 0, cell: Number.MIN_VALUE }, { x: 1, y: 0, w: 1, h: 1 }],
	['index past 2^53', { enabled: true, padding: 0, cell: 1 }, { x: 2 ** 60, y: 0, w: 1, h: 1 }]
];

describe('cursor viewport numeric reports', () => {
	// The adapter's in-memory plugin records any finite rect with a positive
	// size, and so does this one. What keeps such a rect from stalling the
	// worker is the bound in the cull itself, checked below.
	for (const [name, viewport, rect] of unsafe) {
		it(`records a rect with ${name} as the adapter's plugin does`, () => {
			const cursor = tracker(viewport);
			const lead = leadCursor({ viewport });
			const ws = mockWs({ id: 'viewer' });
			cursor.viewport(ws, 'board', rect);
			lead.viewport(ws, 'board', rect);
			assert.deepEqual(cursor.viewportFor(ws, 'board'), lead.viewportFor(ws, 'board'));
			assert.equal(cursor.stats().viewportsReported, 1);
			lead.clear();
		});
	}

	it('records safe reports while viewport culling is disabled', () => {
		const cursor = tracker(false);
		const ws = mockWs({ id: 'viewer' });
		cursor.viewport(ws, 'board', { x: 0, y: 0, w: 10, h: 10 });
		assert.deepEqual(cursor.viewportFor(ws, 'board'), { x: 0, y: 0, w: 10, h: 10, zoom: 1 });
	});
});

function movers(n, position) {
	const positions = Array.from({ length: n }, (_, i) => position(i));
	const entries = positions.map((data, i) => ({ key: String(i), data }));
	return { entries, positions };
}

/** Sorted keys as one string, compared by identity only. */
function selectedKeys(items) { return items.map((entry) => entry.key).sort().join(','); }

describe('cursor viewport bounded spatial iteration', () => {
	it('matches direct culling for a normal indexed batch and unpositioned movers', () => {
		const culler = createViewportCuller({ viewportCell: 16, viewportPadding: 4 });
		const { entries, positions } = movers(512, (i) => i === 0 ? null : { x: (i % 32) * 3 - 20, y: Math.floor(i / 32) * 3 - 20 });
		const rect = { x: -5, y: -5, w: 30, h: 15, zoom: 0.5 };
		const direct = culler.cullDirect(rect, entries, positions);
		const directKeys = selectedKeys(direct), directCount = direct.length;
		culler.buildFlushCells(positions, entries.length);
		const indexed = culler.cullIndexed(rect, entries, positions, [0]);
		assert.ok(indexed !== entries && indexed.length < entries.length, 'the rect selects a part of the board');
		assert.ok(selectedKeys(indexed) === directKeys, `indexed cull selected ${indexed.length} movers, direct cull ${directCount}`);
		culler.reset();
	});

	it('advances at both safe-integer cell boundaries', () => {
		const culler = createViewportCuller({ viewportCell: 1, viewportPadding: 0 });
		for (const x of [Number.MAX_SAFE_INTEGER - 1, Number.MIN_SAFE_INTEGER]) {
			const { entries, positions } = movers(512, (i) => ({ x: i === 0 ? x : 0, y: 0 }));
			const rect = { x, y: 0, w: 1, h: 1, zoom: 1 };
			culler.buildFlushCells(positions, entries.length);
			const selected = culler.cullIndexed(rect, entries, positions, []);
			assert.equal(selected.length, 1);
			assert.equal(selected[0].key, '0');
		}
		culler.reset();
	});

	it('clamps a cell area larger than the mover batch', () => {
		const culler = createViewportCuller({ viewportCell: 1, viewportPadding: 0 });
		const { entries, positions } = movers(512, (i) => ({ x: i, y: 0 }));
		culler.buildFlushCells(positions, entries.length);
		assert.ok(culler.cullIndexed({ x: 0, y: 0, w: 512, h: 512, zoom: 1 }, entries, positions, []) === entries);
		culler.reset();
	});

	it('clamps safe endpoints whose area would exceed exact integer arithmetic', () => {
		const culler = createViewportCuller({ viewportCell: 1, viewportPadding: 0 });
		const { entries, positions } = movers(512, (i) => ({ x: i, y: 0 }));
		culler.buildFlushCells(positions, entries.length);
		const rect = { x: Number.MIN_SAFE_INTEGER, y: Number.MIN_SAFE_INTEGER, w: Number.MAX_SAFE_INTEGER * 2, h: Number.MAX_SAFE_INTEGER * 2, zoom: 1 };
		assert.ok(culler.cullIndexed(rect, entries, positions, []) === entries);
		culler.reset();
	});

	for (const axis of ['x', 'y']) {
		it(`clamps a wrapping ${axis} cell span before buckets can repeat`, () => {
			const culler = createViewportCuller({ viewportCell: 1, viewportPadding: 0 });
			const { entries, positions } = movers(65537, (i) => ({ x: i === 0 ? 0 : -100, y: i === 0 ? 0 : -100 }));
			culler.buildFlushCells(positions, entries.length);
			const rect = { x: 0, y: 0, w: axis === 'x' ? 65536 : 0.5, h: axis === 'y' ? 65536 : 0.5, zoom: 1 };
			const result = culler.cullIndexed(rect, entries, positions, []);
			assert.ok(result === entries, `expected the deliver-all clamp, got ${result.length} entries`);
			culler.reset();
		});
	}

	it('filters the full non-repeating packed axis without clamping', () => {
		const culler = createViewportCuller({ viewportCell: 1, viewportPadding: 0 });
		const { entries, positions } = movers(65536, (i) => ({ x: i === 0 ? 0 : -100, y: i === 0 ? 0 : -100 }));
		culler.buildFlushCells(positions, entries.length);
		const selected = culler.cullIndexed({ x: 0, y: 0, w: 65535, h: 0.5, zoom: 1 }, entries, positions, []);
		assert.equal(selected.length, 1);
		assert.equal(selected[0].key, '0');
		culler.reset();
	});

	// Each rect whose cell indices are not safe integers. The culls run in a
	// child process with a small heap and a deadline, so a culler that enters
	// its loop for one of them fails the test instead of spinning or growing
	// the test process.
	it('returns the deliver-all clamp for every rect whose cell indices are not safe integers', () => {
		const spatial = pathToFileURL(fileURLToPath(new URL('../../src/redis/cursor/spatial.js', import.meta.url))).href;
		const cases = unsafe.map(([name, viewport, rect]) => ({
			name,
			cell: viewport === true ? 256 : viewport.cell,
			padding: viewport === true ? 256 : viewport.padding,
			rect: { zoom: 1, ...rect }
		}));
		const script = `
			const { createViewportCuller } = await import(${JSON.stringify(spatial)});
			const cases = JSON.parse(${JSON.stringify(JSON.stringify(cases))});
			const walked = [];
			for (const { name, cell, padding, rect } of cases) {
				const culler = createViewportCuller({ viewportCell: cell, viewportPadding: padding });
				const positions = Array.from({ length: 512 }, () => ({ x: 0, y: 0 }));
				const entries = positions.map((data, i) => ({ key: String(i), data }));
				culler.buildFlushCells(positions, entries.length);
				if (culler.cullIndexed(rect, entries, positions, []) !== entries) walked.push(name);
			}
			process.stdout.write(walked.length === 0 ? 'clamp' : 'walked: ' + walked.join(', '));
		`;
		let out;
		try {
			out = execFileSync(process.execPath, ['--max-old-space-size=64', '--input-type=module', '-e', script], { encoding: 'utf8', timeout: 10000, maxBuffer: 4096, stdio: ['ignore', 'pipe', 'ignore'] });
		} catch (error) {
			assert.fail('the culler did not return: ' + (error.signal || error.code || 'exit ' + error.status));
		}
		assert.equal(out, 'clamp');
	}, 20000);
});

function scheduledTurn() {
	const pending = new Map();
	setRuntimeEnv({
		clock: { now: () => 1000000, monotonic: () => 1000000, wallEpoch: () => 1000000 },
		timers: {
			set(fn, ms) { const handle = { unref() {} }; pending.set(handle, { fn, ms }); return handle; },
			clear(handle) { pending.delete(handle); }
		}
	});
	return () => {
		let calls = 0;
		for (const [handle, timer] of pending) {
			if (timer.ms > 0) continue;
			pending.delete(handle);
			assert.ok(++calls < 100, 'scheduled turn must finish');
			timer.fn();
		}
	};
}

describe('cursor indexed viewport public delivery', () => {
	for (const maxMovers of [512, Infinity]) {
		it(`culls a scheduled mover batch with maxMovers ${maxMovers}`, () => {
			const flush = scheduledTurn();
			const cursor = createCursor(mockRedisClient('viewport-delivery:'), {
				throttle: 0, topicThrottle: 16, snapshotIntervalMs: 0, binary: false,
				viewport: { enabled: true, padding: 0, cell: 16 }, maxMovers
			});
			trackers.push(cursor);
			const platform = walkPlatform();
			const viewer = mockWs({ id: 'viewer' });
			platform.addSubscriber(viewer, '__cursor:board');
			cursor.viewport(viewer, 'board', { x: 0, y: 0, w: 1, h: 1 });
			const count = maxMovers === Infinity ? 513 : 512;
			for (let i = 0; i < count; i++) {
				cursor.update(mockWs({ id: String(i) }), 'board', { x: i % 2 === 0 ? 0 : 1000000, y: 0 }, platform);
			}
			flush();
			const delivered = platform.sentTo(viewer).filter((frame) => frame.event === 'bulk' || frame.event === 'update')
				.flatMap((frame) => frame.event === 'bulk' ? frame.data : [frame.data]);
			assert.equal(delivered.length, Math.ceil(count / 2));
			assert.equal(new Set(delivered.map((entry) => entry.key)).size, delivered.length);
			assert.equal(delivered.filter((entry) => entry.data.x !== 0).length, 0);
			assert.equal(cursor.stats().moversDeferred, 0);
			assert.equal(cursor.stats().perSubscriberFlushes, 1);
		});
	}
});

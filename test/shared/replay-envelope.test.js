import { describe, it, expect } from 'vitest';
import { replayHasHole, replayGap } from '../../src/shared/replay-envelope.js';

describe('replayHasHole', () => {
	it('returns false when currentSeq is 0 (vacant or cleared topic preserves plain end)', () => {
		expect(replayHasHole([], 0, 0)).toBe(false);
		expect(replayHasHole([], 5, 0)).toBe(false);
	});

	it('returns true when sinceSeq exceeds a positive currentSeq', () => {
		expect(replayHasHole([], 5, 1)).toBe(true);
		expect(replayHasHole([], 10, 3)).toBe(true);
	});

	it('returns false for a contiguous run reaching currentSeq', () => {
		expect(replayHasHole([], 3, 3)).toBe(false);
		expect(replayHasHole([{ seq: 1 }, { seq: 2 }], 0, 2)).toBe(false);
		expect(replayHasHole([{ seq: 2 }, { seq: 3 }], 1, 3)).toBe(false);
	});

	it('detects leading, interior, and trailing holes', () => {
		expect(replayHasHole([{ seq: 3 }], 1, 3)).toBe(true);
		expect(replayHasHole([{ seq: 2 }, { seq: 4 }], 1, 4)).toBe(true);
		expect(replayHasHole([{ seq: 2 }], 1, 3)).toBe(true);
		expect(replayHasHole([], 1, 3)).toBe(true);
	});
});

describe('replayGap', () => {
	it('reports truncated when since exceeds current for both current=0 and current>0', () => {
		expect(replayGap(5, 0, null, null)).toEqual({ truncated: true, missingFrom: 6 });
		expect(replayGap(5, 1, null, null)).toEqual({ truncated: true, missingFrom: 6 });
		expect(replayGap(10, 3, null, null)).toEqual({ truncated: true, missingFrom: 11 });
	});

	it('reports not truncated when caught up or next matches since + 1', () => {
		expect(replayGap(3, 3, null, null)).toEqual({ truncated: false, missingFrom: null });
		expect(replayGap(1, 3, null, 2)).toEqual({ truncated: false, missingFrom: null });
	});

	it('reports truncated when next skips past since + 1 or entry is corrupt', () => {
		expect(replayGap(1, 3, null, 3)).toEqual({ truncated: true, missingFrom: 2 });
		expect(replayGap(1, 3, null, null)).toEqual({ truncated: true, missingFrom: 2 });
		expect(replayGap(1, 3, null, 2, true)).toEqual({ truncated: true, missingFrom: 2 });
	});

	it('checks caller-owned floor bounds', () => {
		expect(replayGap(2, 10, 5, 6)).toEqual({ truncated: true, missingFrom: 3 });
		expect(replayGap(12, 10, 5, null)).toEqual({ truncated: true, missingFrom: 13 });
		expect(replayGap(5, 10, 5, 8)).toEqual({ truncated: false, missingFrom: null });
	});
});

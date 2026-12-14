import { describe, it, expect } from 'vitest';
import { GOLDEN_CONFIGS, verifyGoldenConfig } from '../../scripts/sim-golden.js';

describe('deterministic simulation golden corpora', () => {
	for (const cfg of GOLDEN_CONFIGS) {
		it(`matches committed golden fingerprints for ${cfg.name}`, async () => {
			const report = await verifyGoldenConfig(cfg);
			expect(report.ok, JSON.stringify(report.drifts, null, 2)).toBe(true);
			expect(report.matched).toBe(report.total);
			expect(report.total).toBeGreaterThan(0);
		});
	}
});

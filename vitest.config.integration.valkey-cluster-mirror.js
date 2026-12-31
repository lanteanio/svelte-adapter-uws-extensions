import { defineConfig, configDefaults } from 'vitest/config';

const report = process.env.INTEGRATION_CLUSTER_MIRROR_REPORT;

// Valkey cluster-mirror tier: runs the SAME standalone redis/ integration
// suites against a real Valkey Cluster, with createBackendClient switched to
// the cluster backend (INTEGRATION_BACKEND=cluster, set by the global-setup).
// The Valkey analogue of vitest.config.integration.cluster-mirror.js - it
// completes the backend matrix (Redis solo, Valkey solo, Redis cluster, Valkey
// cluster). Field-TTL tests run on Valkey 9.0 and newer.
export default defineConfig({
	test: {
		include: ['test/integration/redis/**/*.test.js'],
		exclude: [...configDefaults.exclude],
		globalSetup: ['./test/integration/global-setup-valkey-cluster-mirror.js'],
		setupFiles: ['./test/integration/redis/setup-settled.js'],
		fileParallelism: false,
		isolate: true,
		pool: 'forks',
		retry: 0,
		...(report ? { reporters: ['default', 'json'], outputFile: { json: report } } : {}),
		testTimeout: 30000,
		hookTimeout: 90000
	}
});

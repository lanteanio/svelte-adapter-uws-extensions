import { defineConfig, configDefaults } from 'vitest/config';

const report = process.env.INTEGRATION_CLUSTER_MIRROR_REPORT;

// Cluster-mirror tier: runs the SAME standalone redis/ integration suites
// against a real Redis Cluster, with createBackendClient switched to the
// cluster backend (INTEGRATION_BACKEND=cluster, set by the global-setup). This
// is the DRY half of "mirror the solo integration suites against the cluster"
// - one set of suites, two backends. The redis-cluster/ tier (vitest.config.integration.cluster.js)
// keeps its own cluster-only suites; this config covers the mirrored ones.
export default defineConfig({
	test: {
		include: ['test/integration/redis/**/*.test.js'],
		exclude: [...configDefaults.exclude],
		globalSetup: ['./test/integration/global-setup-cluster-mirror.js'],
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

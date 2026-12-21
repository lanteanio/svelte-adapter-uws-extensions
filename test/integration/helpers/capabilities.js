// The uWebSockets.js test server loads a Node-specific native binary.
// Importing the adapter's constants and running the drivers works on Bun.
export const nativeTestServer = !process.versions.bun;

// These values select tests for the package's documented feature floors. The
// server identity test verifies that the selected image really has this line.
const service = process.env.INTEGRATION_SERVICE;
const line = process.env.INTEGRATION_SERVER_LINE;
const [major, minor = 0] = (line ?? '').split('.').map(Number);
export const hashFieldTtl = !line || (service === 'valkey' ? major >= 9 : major > 7 || major === 7 && minor >= 4);
export const shardedPubsub = !line || service === 'valkey' || major >= 7;
export const supportedBus = ([name]) => name !== 'sharded' || shardedPubsub;

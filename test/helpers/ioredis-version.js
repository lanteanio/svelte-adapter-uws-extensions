import { createRequire } from 'node:module';

const [major, minor] = createRequire(import.meta.url)('ioredis/package.json').version.split('.').map(Number);

/**
 * ioredis 5.10, the lowest version the package allows, parses addresses with
 * the legacy parser of Node and does not reconnect a lost Cluster node.
 */
export const ioredis510 = major === 5 && minor < 11;

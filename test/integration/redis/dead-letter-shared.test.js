import { afterAll, beforeAll, beforeEach } from 'vitest';
import { createDeadLetter } from '../../../src/redis/dead-letter.js';
import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
import { sharedDeadLetters } from '../helpers/shared-dead-letters.js';

let client;
beforeAll(() => { client = createBackendClient({ keyPrefix: 'inttest-dlq-shared:' }); });
beforeEach(() => resetBackendKeys(client));
afterAll(() => client.quit());

sharedDeadLetters(options => createDeadLetter(client, options));

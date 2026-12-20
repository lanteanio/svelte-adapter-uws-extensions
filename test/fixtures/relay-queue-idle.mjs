import assert from 'node:assert/strict';
import { createRelayQueue } from '../../src/redis/_relay-queue.js';

async function measure(schedule) {
	let start;
	const keepAlive = setTimeout(() => {}, 2000);
	try {
		return await new Promise(resolve => {
			const queue = createRelayQueue({
				submit() { resolve(performance.now() - start); }
			});
			schedule(() => {
				start = performance.now();
				queue.push('tick', 1);
			});
		});
	} finally {
		clearTimeout(keepAlive);
	}
}

const timer = await measure(run => setTimeout(run, 100));
const immediate = await measure(setImmediate);
assert.ok(timer < 300 && immediate < 300, 'Relay delay in ms: ' + JSON.stringify({ timer, immediate }));

// A last publish must reach submit even with no other work to keep Node
// alive. A blocked submission must not keep scheduling more drains.
let submitted = 0;
const queue = createRelayQueue({
	maxPendingMs: 30000,
	submit() {
		submitted++;
		queue.push('waiting', 1);
		return new Promise(() => {});
	}
});
process.on('exit', () => assert.equal(submitted, 1));
setImmediate(() => queue.push('last', 1));

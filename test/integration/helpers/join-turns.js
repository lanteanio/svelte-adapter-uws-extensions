import { onTestFinished } from 'vitest';
import { getRuntimeEnv, resetRuntimeEnv, setRuntimeEnv } from '../../../src/shared/runtime.js';

/**
 * Stop the clock that paces repeated joins, so that a join which waits for its
 * turn keeps waiting however slow the machine is, until the test calls `go`.
 * @returns {{ waits: () => number, go: () => void }} `waits` counts how often a join was told to wait
 */
export function holdJoinTurns() {
	const { clock } = getRuntimeEnv(), stopped = clock.monotonic();
	let waits = 0, running = false;
	setRuntimeEnv({
		clock: { monotonic: () => running ? clock.monotonic() : stopped },
		timers: {
			set(callback, ms, ...args) {
				if (callback.name === 'drain') waits++;
				return setTimeout(callback, ms, ...args);
			}
		}
	});
	onTestFinished(resetRuntimeEnv);
	return { waits: () => waits, go() { running = true; } };
}

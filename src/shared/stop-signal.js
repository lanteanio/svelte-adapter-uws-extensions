/**
 * Hears that the server is asked to stop while `init` still runs. The adapter
 * holds such a signal back until `init` is done, so a start that waits for a
 * server has to end its wait, or only a SIGKILL would stop the process.
 *
 * Internal - not a package export.
 *
 * @module svelte-adapter-uws-extensions/shared/stop-signal
 */

/**
 * Listen from before the first attempt, which can take seconds by itself.
 * @returns {{ stopped: boolean, onstop(): void, off(): void }}
 */
export function watchStop() {
	// Without a listener the signal ends the process, and one of ours would
	// prevent that.
	const signals = ['SIGTERM', 'SIGINT'].filter((signal) => process.listenerCount(signal) > 0);
	const watch = {
		stopped: false,
		onstop() {},
		off() { for (const signal of signals) process.removeListener(signal, heard); }
	};
	function heard() {
		watch.stopped = true;
		watch.onstop();
	}
	for (const signal of signals) process.on(signal, heard);
	return watch;
}

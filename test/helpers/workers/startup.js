import { BroadcastChannel } from 'node:worker_threads';

// Hold either the import or the first handler invocation until the parent
// stops this thread. The two signals distinguish dispatch from execution.
const url = new URL(import.meta.url);
const channel = new BroadcastChannel(url.searchParams.get('channel'));
function hold(stage) {
	channel.postMessage(stage);
	return new Promise(() => {});
}
if (url.searchParams.has('holdImport')) await hold('import');

export default function handle() {
	return hold('handler');
}

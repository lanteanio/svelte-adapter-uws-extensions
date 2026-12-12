import { randomUUID } from 'node:crypto';
import { BroadcastChannel, threadId } from 'node:worker_threads';

// No worker can finish until the parent has seen the entire pool running.
export default async function meet(ctx) {
	const channel = new BroadcastChannel(ctx.input.channel);
	try {
		await new Promise(resolve => {
			channel.onmessage = ({ data }) => { if (data === 'release') resolve(); };
			channel.postMessage(threadId);
		});
		return threadId;
	} finally {
		channel.close();
	}
}

export async function runTogether(runner, size) {
	const channel = new BroadcastChannel(randomUUID());
	const running = new Set();
	channel.onmessage = ({ data }) => {
		running.add(data);
		if (running.size === size) channel.postMessage('release');
	};
	try {
		runner.register('meet', null, { worker: { path: new URL(import.meta.url), pool: { size, idleTimeout: 0 } } });
		return await Promise.all(Array.from({ length: size }, () => runner.run('meet', { input: { channel: channel.name } })));
	} finally {
		channel.close();
	}
}

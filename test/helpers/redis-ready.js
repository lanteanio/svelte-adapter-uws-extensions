// A Cluster can exhaust its startup attempts before the first ready event.
export async function untilReady(redis) {
	if (redis.status === 'ready') return;
	if (redis.status !== 'end') {
		await new Promise(resolve => {
			const done = () => {
				redis.off('ready', done);
				redis.off('end', done);
				resolve();
			};
			redis.once('ready', done);
			redis.once('end', done);
		});
	}
	if (redis.status !== 'ready') throw new Error('Redis connection ended before ready');
}

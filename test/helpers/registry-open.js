const OPENS = /^\s*-- REGISTRY_OPEN/;

/**
 * Put `around(send)` in place of every command of `redis` that writes a new
 * registration of the connection registry, on the mock client and a real one.
 * @returns {() => void} puts the commands back
 */
export function aroundOpens(redis, around) {
	const undo = [];
	const wrap = (name, opens) => {
		const run = redis[name];
		undo.push(() => { redis[name] = run; });
		redis[name] = (...args) => {
			const send = () => run.apply(redis, args);
			return opens(args) ? around(send) : send();
		};
	};
	const scripts = redis.scriptsSet;
	if (!scripts) wrap('eval', ([script]) => OPENS.test(script));
	else {
		for (const name of Object.keys(scripts)) if (OPENS.test(scripts[name].lua)) wrap(name, () => true);
		// The client learns a script at its first use.
		const define = redis.defineCommand;
		redis.defineCommand = (name, script) => {
			define.call(redis, name, script);
			if (OPENS.test(script.lua)) wrap(name, () => true);
		};
		undo.push(() => { redis.defineCommand = define; });
	}
	return () => { for (const back of undo.splice(0)) back(); };
}

/** Hold only the reply to the next one. Redis runs it, and all that follows. */
export function holdNextOpen(redis) {
	const held = Promise.withResolvers(), resume = Promise.withResolvers();
	const back = aroundOpens(redis, async (send) => {
		back();
		const reply = await send();
		held.resolve();
		await resume.promise;
		return reply;
	});
	return { held: held.promise, resume: resume.resolve };
}

/**
 * Park the first broker delivery that matches at the subscribers `client`
 * opens. Other workers and later frames continue while it waits. Install it
 * before the tracker subscribes.
 * @param {any} client
 * @param {(frame: any) => boolean} matches
 * @returns {Promise<() => void>} resolves once parked, with the delayed delivery
 */
export function parkFrame(client, matches) {
	const seen = Promise.withResolvers();
	let held = false;
	const duplicate = client.duplicate.bind(client);
	client.duplicate = (...args) => {
		const sub = duplicate(...args), listen = sub.on;
		sub.on = function(event, listener) {
			if (event !== 'message') return listen.call(this, event, listener);
			return listen.call(this, event, (channel, raw) => {
				if (!held && matches(JSON.parse(raw))) {
					held = true;
					seen.resolve(() => listener(channel, raw));
				} else listener(channel, raw);
			});
		};
		return sub;
	};
	return seen.promise;
}

/**
 * Hold every broker delivery that matches at the subscribers `client` opens.
 * Returns `{ frames, releaseAll }` so multi-topic tests can verify all frames
 * are parked and optionally release them later.
 * @param {any} client
 * @param {(frame: any) => boolean} matches
 */
export function holdFrames(client, matches) {
	/** @type {Array<{ frame: any, deliver: () => void }>} */
	const frames = [];
	const duplicate = client.duplicate.bind(client);
	client.duplicate = (...args) => {
		const sub = duplicate(...args), listen = sub.on;
		sub.on = function(event, listener) {
			if (event !== 'message') return listen.call(this, event, listener);
			return listen.call(this, event, (channel, raw) => {
				const frame = JSON.parse(raw);
				if (matches(frame)) frames.push({ frame, deliver: () => listener(channel, raw) });
				else listener(channel, raw);
			});
		};
		return sub;
	};
	return {
		frames,
		releaseAll() {
			for (const entry of frames.splice(0)) entry.deliver();
		}
	};
}

/** Whether a peer frame announces an erasure rather than an ordinary leave. */
export const announcesErasure = frame => frame.event === 'leave' && frame.payload?.data === null;

/**
 * The roster a browser holds after these frames.
 * @param {Array<{ event: string, data: any }>} frames
 */
export function clientRoster(frames) {
	const roster = {};
	for (const { event, data } of frames) {
		if (event === 'heartbeat' && !Array.isArray(data)) Object.assign(roster, data);
		if (event !== 'diff') continue;
		Object.assign(roster, data.joins);
		for (const key of Object.keys(data.leaves)) delete roster[key];
		for (const [key, fields] of Object.entries(data.updates ?? {})) if (roster[key]) roster[key] = { ...roster[key], ...fields };
	}
	return roster;
}

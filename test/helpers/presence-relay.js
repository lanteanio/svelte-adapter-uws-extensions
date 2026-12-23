import { PUBLISH_MEMBER_SCRIPT } from '../../src/redis/presence/lua.js';

/**
 * Take over the events that the presence trackers on `client` publish. The
 * leave comes from the script that removes the member and passes by.
 * `handler` gets the channel, the event text and a function that sends it.
 * @param {any} client
 * @param {(channel: string, raw: string, send: (raw?: string) => Promise<number>) => any} handler
 * @returns {() => void} gives the events back
 */
export function onRelay(client, handler) {
	const { redis } = client, { publish, eval: evaluate } = redis;
	redis.publish = (channel, raw) => handler(channel, raw, (text = raw) => publish.call(redis, channel, text));
	redis.eval = (script, ...args) => {
		if (script !== PUBLISH_MEMBER_SCRIPT) return evaluate.call(redis, script, ...args);
		const raw = args.pop();
		return handler(args.at(-1), raw, (text = raw) => evaluate.call(redis, script, ...args, text));
	};
	return () => { redis.publish = publish; redis.eval = evaluate; };
}

/** The events that the presence trackers on `client` publish from now on. */
export function relayedEvents(client) {
	const events = [];
	onRelay(client, (_channel, raw, send) => {
		events.push(JSON.parse(raw));
		return send();
	});
	return events;
}

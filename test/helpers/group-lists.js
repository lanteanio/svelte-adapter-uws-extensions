/**
 * Count a member list that is published on the group's topic as sent to every
 * subscribed socket, so `platform.sent` holds each list that a client received.
 */
export function receivedLists(platform) {
	const { publish } = platform;
	platform.publish = (topic, event, data, options) => {
		if (event === 'members') {
			for (const ws of new Set(platform.sent.map(frame => frame.ws))) {
				if (ws.isSubscribed(topic)) platform.sent.push({ ws, topic, event, data });
			}
		}
		return publish.call(platform, topic, event, data, options);
	};
	return platform;
}

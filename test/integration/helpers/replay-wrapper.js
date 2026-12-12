import { expect, vi } from 'vitest';

export async function exerciseReplayWrapper(buffer) {
	const platform = { publish: vi.fn(() => true) };
	const forwarding = { features: buffer.features, publish: (...args) => buffer.publish(...args) };
	const limited = { publish: (bus, topic, event, data) => buffer.publish(bus, topic, event, data) };
	expect(buffer.features).toEqual({ callerSeq: true });
	expect(Object.isFrozen(buffer.features)).toBe(true);
	expect(buffer).not.toHaveProperty('publishOutcome');
	for (const [wrapper, topic, seq] of [[forwarding, 'forwarding', 17], [limited, 'limited', 1]]) {
		const options = wrapper.features?.callerSeq ? { seq: 17 } : undefined;
		const result = await wrapper.publish(platform, topic, 'ok', 42, options);
		expect(result).toEqual({ outcome: 'committed', phase: 'complete', persisted: true, broadcasted: true, seq });
		expect(platform.publish).toHaveBeenLastCalledWith(topic, 'ok', 42, expect.objectContaining({ seq }));
		expect((await buffer.read(topic, 0)).events.map(e => e.seq)).toEqual([seq]);
	}
}

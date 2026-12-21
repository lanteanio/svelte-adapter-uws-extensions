import { clearTimer, setTimer } from '../../shared/runtime.js';

const INTERVAL = 30_000;
export const ROSTER_LIFETIME = INTERVAL * 3;
export const ROSTER_MEMBERS = 64;
export const ROSTER_FRAME_BYTES = 16_384;

export function createRenewals(topics, publish, maxEnvelopeBytes, instanceId) {
	let timer = null;
	let sweep = null;

	function budget(topic) {
		const header = { instanceId, topic, event: 'roster', payload: [], activation: [] };
		return Math.min(ROSTER_FRAME_BYTES, maxEnvelopeBytes) - Buffer.byteLength(JSON.stringify(header));
	}
	function memberBytes(member, generation) {
		return Buffer.byteLength(JSON.stringify(member)) + String(generation).length;
	}
	function fits(topic, key, user, generation) {
		try { return memberBytes({ key, user }, generation) <= budget(topic); }
		catch { return false; }
	}

	function* rooms() {
		let remainingRooms = topics.size;
		for (const [topic, entries] of topics) {
			if (remainingRooms-- === 0) break;
			const limit = budget(topic);
			let remaining = entries.size, visited = 0, bytes = 0;
			let users = [], generations = [], platform;
			function flush() {
				if (users.length) publish(topic, users, generations, platform);
				users = [];
				generations = [];
				bytes = 0;
			}
			for (const [key, entry] of entries) {
				if (remaining-- === 0 || topics.get(topic) !== entries) break;
				if (visited === ROSTER_MEMBERS) {
					flush();
					visited = 0;
					yield;
				}
				visited++;
				if (topics.get(topic) !== entries) break;
				if (entries.get(key) !== entry || entry.removing || !entry.renew) continue;
				const member = { key, user: entry.user };
				const generation = entry.activation;
				let size;
				try { size = memberBytes(member, generation); }
				catch { continue; }
				if (size > limit) continue;
				if (users.length && bytes + 2 + size > limit) {
					flush();
					yield;
					if (topics.get(topic) !== entries) break;
					if (entries.get(key) !== entry || entry.removing || entry.activation !== generation) continue;
				}
				bytes += size + (users.length ? 2 : 0); // One comma in each Redis envelope array.
				users.push(member);
				generations.push(generation);
				platform = entry.platform;
			}
			if (topics.get(topic) === entries) flush();
			yield;
		}
	}

	function start(delay = INTERVAL) {
		if (timer !== null || !topics.size) return;
		timer = setTimer(tick, delay);
		timer?.unref?.();
	}
	function tick() {
		timer = null;
		const active = sweep ??= rooms();
		for (let i = 0; i < 8 && active === sweep; i++) {
			if (!active.next().done) continue;
			sweep = null;
			start();
			return;
		}
		if (active === sweep) start(1);
	}
	function stop() {
		if (timer !== null) clearTimer(timer);
		timer = null;
		sweep = null;
	}
	return { start, stop, fits };
}

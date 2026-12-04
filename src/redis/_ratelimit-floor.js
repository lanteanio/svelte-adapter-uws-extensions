/**
 * Bounded local fallback buckets. Ordinary entries are ordered by last use.
 * Active bans have their own order, so a flood of fresh keys cannot evict
 * them. If bans occupy every slot, an unseen key waits for a slot to expire.
 *
 * @template {{ bannedUntil: number }} Entry
 * @param {number} capacity
 */
export function createFloorBuckets(capacity) {
	/** @type {Map<string, Entry>} */
	const unbanned = new Map();
	/** @type {Map<string, { key: string, value: Entry, index: number }>} */
	const banned = new Map();
	/** @type {{ key: string, value: Entry, index: number }[]} */
	const deadlines = [];

	function swap(a, b) {
		const node = deadlines[a];
		deadlines[a] = deadlines[b];
		deadlines[b] = node;
		deadlines[a].index = a;
		node.index = b;
	}

	function rise(index) {
		while (index > 0) {
			const parent = (index - 1) >> 1;
			if (deadlines[parent].value.bannedUntil <= deadlines[index].value.bannedUntil) break;
			swap(index, parent);
			index = parent;
		}
		return index;
	}

	function sink(index) {
		for (let child = index * 2 + 1; child < deadlines.length; child = index * 2 + 1) {
			const right = child + 1;
			if (right < deadlines.length && deadlines[right].value.bannedUntil < deadlines[child].value.bannedUntil) child = right;
			if (deadlines[index].value.bannedUntil <= deadlines[child].value.bannedUntil) break;
			swap(index, child);
			index = child;
		}
	}

	function removeBan(key) {
		const node = banned.get(key);
		if (node === undefined) return false;
		banned.delete(key);
		const tail = deadlines.pop();
		if (tail !== node) {
			tail.index = node.index;
			deadlines[tail.index] = tail;
			sink(rise(tail.index));
		}
		return true;
	}

	return {
		/** @param {string} key */
		get(key) { return unbanned.get(key) ?? banned.get(key)?.value; },
		/** @param {number} now */
		retryMs(now) {
			if (banned.size < capacity) return 0;
			return Math.max(0, deadlines[0].value.bannedUntil - now);
		},
		/** @param {string} key @param {Entry} entry @param {number} now */
		touch(key, entry, now) {
			if (entry.bannedUntil > now) return;
			const present = unbanned.delete(key) || removeBan(key);
			if (!present && unbanned.size + banned.size >= capacity) {
				// The caller waited if an expired slot was unavailable.
				if (unbanned.size > 0) unbanned.delete(unbanned.keys().next().value);
				else removeBan(deadlines[0].key);
			}
			unbanned.set(key, entry);
		},
		/** @param {string} key @param {Entry} entry */
		protect(key, entry) {
			unbanned.delete(key);
			removeBan(key);
			const node = { key, value: entry, index: deadlines.length };
			banned.set(key, node);
			deadlines.push(node);
			rise(node.index);
		}
	};
}

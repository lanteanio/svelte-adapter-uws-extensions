// Only displaced registrations need links. A tab can close anywhere in
// the list, so unlink by socket in constant time even for a shared account.
export function registrationHistory(active, closed, limit) {
	const lists = new Map();
	let retained = 0;

	function hasRoom() {
		return active.size + retained < limit;
	}

	function keep(key, ws, sessionId, refresh) {
		if (!hasRoom() || closed.has(ws)) return;
		let list = lists.get(key);
		if (!list) {
			list = { latest: null, sockets: new Map(), stamp: 0 };
			lists.set(key, list);
		}
		const entry = { ws, sessionId, refresh, older: list.latest, newer: null };
		if (list.latest) list.latest.newer = entry;
		list.latest = entry;
		list.sockets.set(ws, entry);
		retained++;
	}

	function remove(key, ws) {
		const list = lists.get(key);
		const entry = list?.sockets.get(ws);
		if (!entry) return;
		if (entry.newer) entry.newer.older = entry.older;
		else list.latest = entry.older;
		if (entry.older) entry.older.newer = entry.newer;
		list.sockets.delete(ws);
		if (!list.latest) lists.delete(key);
		retained--;
	}

	function take(key) {
		let entry;
		while ((entry = lists.get(key)?.latest)) {
			remove(key, entry.ws);
			if (!closed.has(entry.ws)) return { ws: entry.ws, sessionId: entry.sessionId, refresh: entry.refresh };
		}
	}

	function forget(key) {
		const list = lists.get(key);
		if (!list) return;
		retained -= list.sockets.size;
		lists.delete(key);
	}

	// All later opens inherit the same stamp until the next erasure.
	// Check the retained tabs once per stamp, even on a busy account.
	function prune(key, stamp, erased) {
		const list = lists.get(key);
		if (!list || list.stamp >= stamp) return;
		list.stamp = stamp;
		for (const entry of list.sockets.values()) {
			if (erased(entry, stamp)) remove(key, entry.ws);
		}
	}

	function clear() {
		retained = 0;
		lists.clear();
	}

	return { hasRoom, keep, remove, take, forget, prune, clear };
}

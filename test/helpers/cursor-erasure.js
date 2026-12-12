import { vi } from 'vitest';
import { ACTIVE_FIELD, generationKey } from '../../src/redis/cursor/erase.js';

export async function storageKey(redis, hash) {
	const token = await redis.hget(hash, ACTIVE_FIELD);
	return token ? generationKey(hash, token) : hash;
}

export async function snapshotRows(redis, hash) {
	const rows = await redis.hgetall(hash);
	const token = rows[ACTIVE_FIELD];
	return token ? redis.hgetall(generationKey(hash, token)) : rows;
}

// Redis preserves writes before a failing Lua command. Run the same script
// with just that command refused, so the retry observes the real receipt.
export function refuseEraseCommand(client, command) {
	const original = client.redis.eval.bind(client.redis);
	return vi.spyOn(client.redis, 'eval').mockImplementation((script, ...args) => {
		if (script.includes('-- CURSOR_ERASE_V1')) {
			const line = script.split('\n').find(statement => statement.startsWith("redis.call('" + command + "'"));
			if (!line) throw new Error('erase command fixture is out of date');
			script = script.replace(line, "error('command refused')");
		}
		return original(script, ...args);
	});
}

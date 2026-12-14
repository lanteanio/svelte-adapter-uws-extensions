import { realpathSync } from 'node:fs';
import { createRequire } from 'node:module';
import { resolve } from 'node:path';

// Older Node 22 releases lack import.meta.main. Their loader resolves the
// module path through symlinks but leaves argv[1] as the caller supplied it.
export function isMain(meta) {
	if (typeof meta.main === 'boolean') return meta.main;
	const arg = process.argv[1];
	if (!arg) return false;
	let entry;
	// The entry loader also accepts `node scripts/smoke`, so resolve the same way.
	try { entry = realpathSync.native(createRequire(meta.url).resolve(resolve(arg))); } catch { return false; }
	const file = realpathSync.native(new URL(meta.url));
	return process.platform === 'win32' ? entry.toLowerCase() === file.toLowerCase() : entry === file;
}

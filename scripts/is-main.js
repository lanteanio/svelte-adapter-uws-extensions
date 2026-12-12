import { existsSync, realpathSync } from 'node:fs';

// Older Node 22 releases lack import.meta.main. Their loader resolves the
// module path through symlinks but leaves argv[1] as the caller supplied it.
export function isMain(meta) {
	if (typeof meta.main === 'boolean') return meta.main;
	const arg = process.argv[1];
	if (!arg || !existsSync(arg)) return false;
	const entry = realpathSync.native(arg);
	const file = realpathSync.native(new URL(meta.url));
	return process.platform === 'win32' ? entry.toLowerCase() === file.toLowerCase() : entry === file;
}

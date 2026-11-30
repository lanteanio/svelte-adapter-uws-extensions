/**
 * The npm CLI script the pack tests run with this node binary.
 *
 * Under `npm test` it is the npm that started the run (`npm_execpath`).
 * Started any other way (an editor, a bare `vitest`, `node
 * node_modules/vitest/vitest.mjs run`) it is the npm installed with the node
 * binary, which Node keeps next to the binary on Windows and under `../lib` on
 * Linux and macOS. Both are tried, so those runs pack the way `npm test` does
 * on every platform.
 *
 * An `npm_execpath` that names another package manager is not used: the tests
 * pass npm's own `pack` flags.
 *
 * Test-only: never imported by production code.
 */
import { existsSync } from 'node:fs';
import { dirname, join } from 'node:path';

/**
 * @param {{ env?: Record<string, string | undefined>, execPath?: string, exists?: (path: string) => boolean }} [from]
 *   Where to look; the running process by default.
 * @returns {string | null} the path of `npm-cli.js`, or null when there is none
 */
export function findNpmCli({ env = process.env, execPath = process.execPath, exists = existsSync } = {}) {
	const configured = env.npm_execpath;
	if (configured && /npm-cli\.js$/.test(configured)) return configured;
	const bin = dirname(execPath);
	return [
		join(bin, 'node_modules', 'npm', 'bin', 'npm-cli.js'),
		join(bin, '..', 'lib', 'node_modules', 'npm', 'bin', 'npm-cli.js')
	].find((path) => exists(path)) ?? null;
}

/**
 * {@link findNpmCli}, throwing when there is no npm to pack with.
 *
 * @param {string} what - names the caller in the error, e.g. `packed README examples`
 * @param {Parameters<typeof findNpmCli>[0]} [from] - where to look; the running process by default
 * @returns {string}
 */
export function npmCli(what, from) {
	const npm = findNpmCli(from);
	if (npm === null) {
		throw new Error(what + ': no npm CLI found next to ' + (from?.execPath ?? process.execPath) + '; run it through npm test');
	}
	return npm;
}

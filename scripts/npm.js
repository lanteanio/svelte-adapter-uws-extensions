import { spawnSync } from 'node:child_process';
import { mkdtempSync, readFileSync, readdirSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

function quote(argument) {
	const text = String(argument);
	return /[\s"^&|<>()]/.test(text) ? '"' + text.replace(/"/g, '\\"') + '"' : text;
}

/**
 * Run the npm that publishes. Under an npm lifecycle that is the invoking
 * CLI, reused directly. From a plain shell it is the npm on PATH, which on
 * Windows is a .cmd shim and has to go through the shell as one command line.
 *
 * @param {string[]} args
 * @param {string} cwd
 * @param {{ env?: NodeJS.ProcessEnv, timeout?: number }} [options]
 */
export function runNpm(args, cwd, { env = process.env, timeout = 120_000 } = {}) {
	const cli = env.npm_execpath;
	const options = { cwd, env, encoding: 'utf8', maxBuffer: 64 * 1024 * 1024, timeout, windowsHide: true };
	if (cli && /npm-cli\.js$/.test(cli)) return spawnSync(process.execPath, [cli, ...args], options);
	if (process.platform === 'win32') return spawnSync(['npm', ...args].map(quote).join(' '), { ...options, shell: true });
	return spawnSync('npm', args, options);
}

/**
 * Pack a checkout as `npm publish` would and return the tarball bytes.
 * `--dry-run=false` matters: `npm publish --dry-run` exports its dry-run
 * setting to lifecycle scripts, and a nested pack would then write nothing.
 *
 * @param {string} directory
 * @returns {Buffer}
 */
export function packCheckout(directory) {
	const destination = mkdtempSync(join(tmpdir(), 'extensions-pack-'));
	try {
		const result = runNpm(['pack', '--ignore-scripts', '--dry-run=false', '--json', '--pack-destination', destination], directory);
		if (result.error || result.status !== 0) throw new Error('npm pack failed: ' + (result.error?.message || result.stderr || result.stdout || result.status));
		const tarballs = readdirSync(destination).filter(name => name.endsWith('.tgz'));
		if (tarballs.length !== 1) throw new Error('npm pack wrote ' + tarballs.length + ' tarballs, expected one');
		return readFileSync(join(destination, tarballs[0]));
	} finally {
		rmSync(destination, { recursive: true, force: true, maxRetries: 5, retryDelay: 100 });
	}
}

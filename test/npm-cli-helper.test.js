// The npm lookup the pack tests share (test/helpers/npm-cli.js), on layouts
// this machine does not have: every input is handed in, so the Linux and
// macOS placement is checked on Windows and the Windows one elsewhere. The
// last case runs the lookup on this machine's own filesystem.

import { describe, it, expect } from 'vitest';
import { existsSync } from 'node:fs';
import { join } from 'node:path';
import { findNpmCli, npmCli } from './helpers/npm-cli.js';

const bin = join('opt', 'node', 'bin');
const execPath = join(bin, 'node');
/** Where Node keeps npm on Windows: next to the binary. */
const besideBinary = join(bin, 'node_modules', 'npm', 'bin', 'npm-cli.js');
/** Where Node keeps npm on Linux and macOS: under the sibling lib directory. */
const underLib = join('opt', 'node', 'lib', 'node_modules', 'npm', 'bin', 'npm-cli.js');

/** A lookup on a machine where only `present` exist, recording what was probed. */
function lookup(env, present) {
	const probed = [];
	const found = findNpmCli({ env, execPath, exists: (path) => { probed.push(path); return present.includes(path); } });
	return { found, probed };
}

describe('the npm CLI lookup of the pack tests', () => {
	it('uses the npm that started the run', () => {
		const running = join('somewhere', 'npm', 'bin', 'npm-cli.js');
		const { found, probed } = lookup({ npm_execpath: running }, []);
		expect(found).toBe(running);
		expect(probed).toHaveLength(0);
	});

	it('finds npm next to the node binary, as on Windows', () => {
		expect(lookup({}, [besideBinary]).found).toBe(besideBinary);
	});

	it('finds npm under ../lib, as on Linux and macOS', () => {
		const { found, probed } = lookup({}, [underLib]);
		expect(found).toBe(underLib);
		expect(probed).toHaveLength(2);
		expect(probed[0]).toBe(besideBinary);
		expect(probed[1]).toBe(underLib);
	});

	it('prefers the one next to the binary when both exist', () => {
		expect(lookup({}, [besideBinary, underLib]).found).toBe(besideBinary);
	});

	it('does not pack with another package manager named by npm_execpath', () => {
		const other = join('opt', 'pnpm', 'bin', 'pnpm.cjs');
		expect(lookup({ npm_execpath: other }, [underLib]).found).toBe(underLib);
		expect(lookup({ npm_execpath: '' }, [underLib]).found).toBe(underLib);
	});

	it('answers null when there is no npm, and the throwing form says how to run the test', () => {
		expect(lookup({}, []).found).toBeNull();
		expect(() => npmCli('pack test', { env: {}, execPath, exists: () => false }))
			.toThrow('pack test: no npm CLI found next to ' + execPath + '; run it through npm test');
		expect(npmCli('pack test', { env: {}, execPath, exists: (path) => path === underLib })).toBe(underLib);
	});

	it('finds the npm installed with the running node binary without npm_execpath', () => {
		const found = findNpmCli({ env: {} });
		expect(found).not.toBeNull();
		expect(found.endsWith(join('node_modules', 'npm', 'bin', 'npm-cli.js'))).toBe(true);
		expect(existsSync(found)).toBe(true);
	});
});

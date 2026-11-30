// The npm lookup the pack tests share (test/helpers/npm-cli.js), on layouts
// this machine does not have: every input is handed in, so the Linux and
// macOS placement is checked on Windows and the Windows one elsewhere.

import { describe, it, expect } from 'vitest';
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
		const { found, probed } = lookup({ npm_execpath: running }, [running]);
		expect(found).toBe(running);
		expect(probed).toEqual([running]);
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
		expect(lookup({ npm_execpath: 'pnpm-cli.js' }, ['pnpm-cli.js', underLib]).found).toBe(underLib);
		expect(lookup({ npm_execpath: 'missing/npm-cli.js' }, [underLib]).found).toBe(underLib);
	});

	it('answers null when there is no npm, and the throwing form says how to run the test', () => {
		expect(lookup({}, []).found).toBeNull();
		expect(() => npmCli('pack test', { env: {}, execPath, exists: () => false }))
			.toThrow('pack test: no npm CLI found on PATH or next to ' + execPath + '; run it through npm test');
		expect(npmCli('pack test', { env: {}, execPath, exists: (path) => path === underLib })).toBe(underLib);
	});

	it('resolves a system npm symlink when npm is packaged separately from node', () => {
		const bin = join('usr', 'bin');
		const cli = join('usr', 'share', 'nodejs', 'npm', 'bin', 'npm-cli.js');
		const found = findNpmCli({ env: { PATH: bin }, execPath, exists: () => false, realpath: path => {
			expect(path).toBe(join(bin, 'npm'));
			return cli;
		} });
		expect(found).toBe(cli);
	});
});

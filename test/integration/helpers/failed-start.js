import { spawn, spawnSync } from 'node:child_process';

// Compose can start some services before the daemon reports a busy host
// port. Repeating the same up converges that project without discarding
// volumes. The caller still tears it down if the second attempt fails.
export function runCompose(command, args, options) {
	if (!args.includes('up')) return spawnSync(command, args, options);
	const attempt = () => {
		const result = spawnSync(command, args, { ...options, stdio: ['inherit', 'inherit', 'pipe'], maxBuffer: 16 * 1024 * 1024 });
		if (result.stderr && options.stdio !== 'pipe') process.stderr.write(result.stderr);
		return result;
	};
	const result = attempt();
	if (!result.error && result.status !== 0 && /address already in use|port is already allocated|only one usage of each socket address/i.test(result.stderr)) {
		console.warn('[integration] host port busy, retrying compose up once');
		Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 500);
		return attempt();
	}
	return result;
}

// A synchronous down blocks the Vitest coordinator while it is still
// receiving shutdown acknowledgements from the last worker.
export function stopStack(project, file) {
	return new Promise((resolve, reject) => {
		const child = spawn('docker', ['compose', '-p', project, '-f', file, 'down', '-v'], { stdio: 'inherit', windowsHide: true });
		child.on('error', reject);
		child.on('close', (code, signal) => {
			if (code === 0) resolve();
			else reject(new Error('docker compose down failed for ' + project + ' (' + (signal ?? code) + ')'));
		});
	});
}

/**
 * Remove a stack whose start failed part way: the containers that did start
 * keep running otherwise, because Vitest runs no teardown for a global setup
 * that threw. The start error stays the one the caller reports. A removal that
 * fails too names the command that removes the stack by hand, since a stack
 * left running holds its ports on a shared host.
 *
 * @param {() => unknown} down - the setup's own `docker compose ... down -v`
 * @param {string} project - the Compose project name
 * @param {string} composeFile - the Compose file the stack was started from
 */
export function removeFailedStack(down, project, composeFile) {
	try {
		down();
	} catch {
		console.error(
			`[integration] could not remove the stack ${project} after its start failed; ` +
			`remove it with: docker compose -p ${project} -f "${composeFile}" down -v`
		);
	}
}

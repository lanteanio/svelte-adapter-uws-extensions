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

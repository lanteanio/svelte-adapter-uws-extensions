import { afterEach, describe, expect, it, vi } from 'vitest';

const spawnSync = vi.fn(() => ({ status: 0 }));
vi.mock('node:child_process', () => ({ spawnSync }));

const previousProject = process.env.INTEGRATION_COMPOSE_PROJECT;
process.env.INTEGRATION_COMPOSE_PROJECT = 'shared-integration-project';
const { runCompose } = await import('./integration/helpers/failed-start.js');
const standalone = await import('./integration/global-setup-redis.js');
const cluster = await import('./integration/global-setup-cluster.js');
if (previousProject === undefined) delete process.env.INTEGRATION_COMPOSE_PROJECT;
else process.env.INTEGRATION_COMPOSE_PROJECT = previousProject;

// The setups export their URLs and node lists through the environment.
const exported = [
	'INTEGRATION_REDIS_URL', 'INTEGRATION_POSTGRES_URL', 'INTEGRATION_PGBOUNCER_SESSION_URL',
	'INTEGRATION_PGBOUNCER_TRANSACTION_URL', 'INTEGRATION_REDIS_CLUSTER_NODES', 'INTEGRATION_REDIS_CLUSTER_NAT_MAP'
];
const exportedBefore = Object.fromEntries(exported.map((key) => [key, process.env[key]]));

afterEach(() => {
	spawnSync.mockReset();
	spawnSync.mockImplementation(() => ({ status: 0 }));
	for (const [key, value] of Object.entries(exportedBefore)) {
		if (value === undefined) delete process.env[key];
		else process.env[key] = value;
	}
});

describe('integration stack start failures', () => {
	it('retries a transient port conflict once with the same project and options', () => {
		const conflict = { status: 1, stderr: 'failed to bind host port: address already in use' };
		const args = ['compose', '-p', 'one', 'up', '--wait'];
		const options = { stdio: 'pipe', env: { PORT: '21000' } };
		const warn = vi.spyOn(console, 'warn').mockImplementation(() => {});
		try {
			spawnSync.mockReturnValueOnce(conflict);
			expect(runCompose('docker', args, options).status).toBe(0);
			expect(spawnSync.mock.calls[0]).toEqual(spawnSync.mock.calls[1]);
			spawnSync.mockReset().mockReturnValue(conflict);
			expect(runCompose('docker', args, options)).toBe(conflict);
			expect(spawnSync).toHaveBeenCalledTimes(2);
		} finally { warn.mockRestore(); }
	});

	it('does not retry unrelated startup failures', () => {
		spawnSync.mockReturnValue({ status: 1, stderr: 'image not found' });
		expect(runCompose('docker', ['compose', 'up'], { stdio: 'pipe' }).status).toBe(1);
		expect(spawnSync).toHaveBeenCalledTimes(1);
	});

	it.each(['redis', 'postgres', 'pgbouncer', 'valkey', 'cluster', 'valkey-cluster'])('the %s setup removes a stack whose start failed', async (name) => {
		const { default: setup } = await import(`./integration/global-setup-${name}.js`);
		spawnSync.mockImplementation((command, args) => ({ status: args.includes('up') ? 1 : 0 }));
		const log = vi.spyOn(console, 'log').mockImplementation(() => {});
		try {
			await expect(setup()).rejects.toThrow();
		} finally {
			log.mockRestore();
		}

		const commands = spawnSync.mock.calls.map(([, args]) => args.slice(args.indexOf('-f') + 2).join(' '));
		expect(commands[0]).toMatch(/^up -d/);
		// A cluster stack has a container that ends once the cluster stands, which --wait takes for a failure.
		expect(commands[0].includes('--wait')).toBe(!name.endsWith('cluster'));
		expect(commands.at(-1)).toBe('down -v');
	});

	it.each(['redis', 'postgres', 'pgbouncer', 'valkey', 'cluster', 'valkey-cluster'])('the %s setup reports the start error, and the command to remove the stack, when the removal fails too', async (name) => {
		const { default: setup } = await import(`./integration/global-setup-${name}.js`);
		spawnSync.mockImplementation(() => ({ status: 1 }));
		const log = vi.spyOn(console, 'log').mockImplementation(() => {});
		const error = vi.spyOn(console, 'error').mockImplementation(() => {});
		try {
			await expect(setup()).rejects.toThrow(/up -d/);
			expect(error).toHaveBeenCalledTimes(1);
			expect(error.mock.calls[0][0]).toMatch(/could not remove the stack \S+ after its start failed; remove it with: docker compose -p \S+ -f "[^"]+docker-compose[\w.-]*\.yml" down -v$/);
		} finally {
			log.mockRestore();
			error.mockRestore();
		}
	});
});

describe('integration Compose project isolation', () => {
	it('suffixes the cluster project when standalone and cluster share one environment value', () => {
		standalone.composeDown();
		cluster.composeDown();

		expect(spawnSync).toHaveBeenCalledTimes(2);
		const projects = spawnSync.mock.calls.map(([, args]) => args[args.indexOf('-p') + 1]);
		expect(projects).toEqual(['shared-integration-project', 'shared-integration-project-cluster']);
		expect(new Set(projects).size).toBe(2);
	});
});

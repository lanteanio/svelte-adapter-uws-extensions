import { spawnSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { afterEach, describe, expect, it } from 'vitest';
import { checkComposeText, isLoopback, looksLikeCompose, shortSyntaxHost } from '../scripts/check-compose-ports.js';

const root = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const script = join(root, 'scripts', 'check-compose-ports.js');

/** @type {string[]} */
const fixtures = [];

afterEach(() => {
	for (const dir of fixtures.splice(0)) rmSync(dir, { recursive: true, force: true });
});

/** @param {string[]} args */
function run(args) {
	const result = spawnSync(process.execPath, [script, ...args], { encoding: 'utf8', timeout: 25000, windowsHide: true });
	return { error: result.error, status: result.status, output: (result.stdout || '') + (result.stderr || '') };
}

/**
 * A directory holding the given files.
 *
 * @param {Record<string, string>} files paths relative to the directory
 */
function fixture(files) {
	const dir = mkdtempSync(join(tmpdir(), 'extensions-check-compose-ports-'));
	fixtures.push(dir);
	for (const [path, text] of Object.entries(files)) {
		mkdirSync(dirname(join(dir, path)), { recursive: true });
		writeFileSync(join(dir, path), text);
	}
	return dir;
}

/**
 * The gate's output over a directory holding the given files.
 *
 * @param {Record<string, string>} files
 */
const check = (files) => run(['--root', fixture(files)]);

/** @param {string} port */
const service = (port) => `services:\n  redis:\n    image: redis\n    ports:\n      - ${JSON.stringify(port)}\n`;

/** @param {string} port */
const violationsOf = (port) => checkComposeText(service(port)).violations;

describe('check-compose-ports', () => {
	it('passes the integration stacks of this repository', () => {
		const { error, status, output } = run([]);
		expect(error).toBeUndefined();
		for (const file of [
			'docker-compose.yml',
			'docker-compose.cluster.yml',
			'docker-compose.pgbouncer.yml',
			'docker-compose.valkey.yml',
			'docker-compose.valkey-cluster.yml'
		]) {
			expect(output).toContain(`test/integration/${file}: `);
		}
		expect(output).toMatch(/\d+ Compose files, \d+ published ports, all on loopback/);
		expect(status).toBe(0);
	}, 30000);

	it('finds Compose files by name and by content at any depth, and skips installed packages', () => {
		const { status, output } = check({
			'test/integration/docker-compose.yml': service('${PORT:-56379}:6379'),
			'deploy/stacks/compose.prod.yaml': service('127.0.0.1:6380:6379'),
			'stacks/redis.yml': service('6381:6379'),
			'.devcontainer/docker-compose.yml': service('6382:6379'),
			'node_modules/some-package/docker-compose.yml': service('6383:6379'),
			'.github/workflows/ci.yml': 'on: push\njobs:\n  test:\n    runs-on: ubuntu-latest\n    services:\n      redis:\n        image: redis\n        ports:\n          - "6384:6379"\n',
			'test/integration/notes.yml': 'title: notes\nitems: [a, b]\n'
		});
		expect(status).toBe(1);
		expect(output).toContain('test/integration/docker-compose.yml: service redis: port "${PORT:-56379}:6379" publishes on every interface');
		expect(output).toContain('stacks/redis.yml: service redis: port "6381:6379" publishes on every interface');
		expect(output).toContain('.devcontainer/docker-compose.yml: service redis: port "6382:6379" publishes on every interface');
		expect(output).toContain('deploy/stacks/compose.prod.yaml: 1 published ports, all on loopback');
		expect(output).not.toContain('node_modules');
		expect(output).not.toContain('ci.yml');
		expect(output).not.toContain('notes.yml');
		expect(output).toContain('3 port mappings, services or references are not bound to loopback');
	});

	it('passes a directory whose Compose files bind every port to loopback', () => {
		const { status, output } = check({
			'docker-compose.yml': service('127.0.0.1:${PORT:-56379}:6379'),
			'test/integration/docker-compose.cluster.yml': service('[::1]:57000:6379')
		});
		expect(output).toContain('2 Compose files, 2 published ports, all on loopback');
		expect(status).toBe(0);
	});

	it('checks a file a service extends, whatever its name', () => {
		const { status, output } = check({
			'test/integration/docker-compose.yml': 'services:\n  redis:\n    extends:\n      file: base/redis.conf\n      service: redis\n',
			'test/integration/base/redis.conf': service('6379:6379')
		});
		expect(output).toContain('test/integration/base/redis.conf: service redis: port "6379:6379" publishes on every interface');
		expect(status).toBe(1);
	});

	it('checks the files an include pulls in, in each of its spellings', () => {
		const { status, output } = check({
			'docker-compose.yml': 'include:\n  - a.txt\n  - path: b.txt\n  - path:\n      - c.txt\n',
			'a.txt': service('127.0.0.1:1:1'),
			'b.txt': service('2:2'),
			'c.txt': service('3:3')
		});
		expect(output).toContain('a.txt: 1 published ports, all on loopback');
		expect(output).toContain('b.txt: service redis: port "2:2" publishes on every interface');
		expect(output).toContain('c.txt: service redis: port "3:3" publishes on every interface');
		expect(status).toBe(1);
	});

	it('refuses a reference it cannot follow', () => {
		const { status, output } = check({
			'stack/docker-compose.yml': [
				'include:',
				'  - ${STACK:-redis}.yml',
				'  - missing.yml',
				'  - ../../outside.yml',
				'services:',
				'  redis:',
				'    extends:',
				'      file: gone.yml',
				'      service: redis',
				''
			].join('\n')
		});
		expect(output).toContain('stack/docker-compose.yml: pulls in "${STACK:-redis}.yml", an interpolated path this check cannot follow');
		expect(output).toContain('stack/docker-compose.yml: pulls in "missing.yml", which does not exist');
		expect(output).toContain('stack/docker-compose.yml: pulls in "../../outside.yml", which is outside the checked directory');
		expect(output).toContain('stack/docker-compose.yml: pulls in "gone.yml", which does not exist');
		expect(status).toBe(1);
	});

	it('reads the file list from git in a work tree, ignored files left out', () => {
		const dir = fixture({
			'.gitignore': 'ignored/\n',
			'ignored/docker-compose.yml': service('6379:6379'),
			'stack.yml': service('6380:6380')
		});
		const init = spawnSync('git', ['init', '-q', dir], { encoding: 'utf8', windowsHide: true });
		expect(init.status).toBe(0);
		const { status, output } = run(['--root', dir]);
		expect(output).toContain('stack.yml: service redis: port "6380:6380" publishes on every interface');
		expect(output).not.toContain('ignored/');
		expect(status).toBe(1);
	});

	it.each([
		['an interpolated host port and the loopback address', '127.0.0.1:${INTEGRATION_REDIS_HOST_PORT:-56379}:6379'],
		['a port range', '127.0.0.1:57000-57005:6379'],
		['a protocol suffix', '127.0.0.1:5353:53/udp'],
		['another address in 127.0.0.0/8', '127.0.0.2:6379:6379'],
		['the IPv6 loopback address', '[::1]:6379:6379']
	])('accepts %s', (_, port) => {
		const { violations, ports } = checkComposeText(service(port));
		expect(violations).toEqual([]);
		expect(ports).toBe(1);
	});

	it.each([
		['an interpolated host port without an address', '${INTEGRATION_REDIS_HOST_PORT:-56379}:6379'],
		['a host port without an address', '56379:6379'],
		['a bare container port', '6379'],
		['every IPv4 interface', '0.0.0.0:6379:6379'],
		['every IPv6 interface', '[::]:6379:6379'],
		['an interpolated address, whatever its default', '${HOST:-127.0.0.1}:6379:6379'],
		['a host name instead of an address', 'localhost:6379:6379'],
		['a public address', '203.0.113.7:6379:6379'],
		['an octet out of range', '127.0.0.256:6379:6379'],
		['a shortened IPv4 address', '127.1:6379:6379'],
		['an IPv6 address missing its host port', '[::1]:6379'],
		['a malformed IPv6 bracket suffix', '[::1]0.0.0.0:6379:6379']
	])('refuses %s', (_, port) => {
		const violations = violationsOf(port);
		expect(violations).toHaveLength(1);
		expect(violations[0]).toContain(`service redis: port "${port}" publishes on every interface`);
	});

	it('refuses a bare container port written as a number', () => {
		const { violations } = checkComposeText('services:\n  redis:\n    ports:\n      - 6379\n');
		expect(violations).toEqual(['service redis: port "6379" publishes on every interface; write "127.0.0.1:<host port>:<container port>"']);
	});

	it('reads host_ip in the long syntax', () => {
		const long = (hostIp) => 'services:\n  redis:\n    ports:\n      - target: 6379\n        published: "56379"\n'
			+ (hostIp === undefined ? '' : `        host_ip: ${hostIp}\n`);
		expect(checkComposeText(long('127.0.0.1')).violations).toEqual([]);
		expect(checkComposeText(long(undefined)).violations).toHaveLength(1);
		expect(checkComposeText(long('0.0.0.0')).violations[0]).toContain('needs host_ip 127.0.0.1');
	});

	it('refuses a service on the host network, however it is named', () => {
		const mode = (value) => checkComposeText(`services:\n  redis:\n    image: redis\n    network_mode: ${JSON.stringify(value)}\n`).violations;
		expect(mode('host')).toEqual(['service redis: network_mode host listens on every host interface']);
		expect(mode('${MODE:-bridge}')[0]).toContain('service redis: network_mode "${MODE:-bridge}" is interpolated');
		expect(mode('bridge')).toEqual([]);
		expect(mode('service:other')).toEqual([]);

		// Refused where it is declared, with or without a service in the same
		// file: another file loaded with this one can attach to it.
		const networks = (definition) => checkComposeText(`networks:\n  ${definition}\n`).violations;
		expect(networks('hostnet:\n    external: true\n    name: host')).toEqual(['network hostnet is or could be the host network, which listens on every host interface']);
		expect(networks('hostnet:\n    external:\n      name: host')).toHaveLength(1);
		expect(networks('hostnet:\n    name: ${NET:-bridge}')).toHaveLength(1);
		expect(networks('host:\n    external: true')).toHaveLength(1);
		expect(networks('host:\n    name: ""\n    external: true')).toHaveLength(1);
		expect(networks('hostnet:\n    name: ""\n    external:\n      name: host')).toHaveLength(1);
		expect(networks('host:\n    external:\n      name: ""')).toHaveLength(1);
		expect(networks('hostnet:\n    driver: host')).toHaveLength(1);
		expect(networks('hostnet:\n    driver: ${DRV:-bridge}')).toHaveLength(1);
		expect(checkComposeText('networks: host\n').violations).toEqual(['networks is not a mapping']);
		expect(networks('default:\n    external: true\n    name: host')).toHaveLength(1);
		expect(networks('hostnet:\n    external: true\n    name: shared')).toEqual([]);
		expect(networks('cluster:\n    driver: bridge')).toEqual([]);
	});

	it('refuses a host network declared in a file of its own or in the file that extends a service', () => {
		const { status, output } = check({
			'test/integration/docker-compose.yml': service('127.0.0.1:6379:6379'),
			'test/integration/hostnet.yml': 'networks:\n  default:\n    external: true\n    name: host\n',
			'stack/docker-compose.yml': 'services:\n  redis:\n    extends:\n      file: base.yml\n      service: redis\nnetworks:\n  hostnet:\n    external: true\n    name: host\n',
			'stack/base.yml': 'services:\n  redis:\n    image: redis\n    networks:\n      - hostnet\n'
		});
		expect(output).toContain('test/integration/hostnet.yml: network default is or could be the host network');
		expect(output).toContain('stack/docker-compose.yml: network hostnet is or could be the host network');
		expect(output).toContain('2 port mappings, services or references are not bound to loopback');
		expect(status).toBe(1);
	});

	it('keeps going past YAML that fails to build, and refuses it only in a Compose file', () => {
		const broken = 'a: &x 1\nb:\n  <<: *x\n';
		const { status, output } = check({
			'notes.yml': broken,
			'docker-compose.yml': service('127.0.0.1:6379:6379'),
			'docker-compose.broken.yml': broken
		});
		expect(output).not.toContain('notes.yml');
		expect(output).toContain('docker-compose.yml: 1 published ports, all on loopback');
		expect(output).toMatch(/docker-compose\.broken\.yml: does not parse: /);
		expect(output).not.toMatch(/\n\s+at /);
		expect(status).toBe(1);
		expect(looksLikeCompose(broken)).toBe(false);
	});

	it('resolves merge keys before it reads the ports', () => {
		const text = 'x-ports: &ports\n  ports:\n    - "56379:6379"\nservices:\n  redis:\n    <<: *ports\n    image: redis\n';
		expect(checkComposeText(text).violations).toHaveLength(1);
	});

	it('accepts services that publish nothing', () => {
		const text = 'services:\n  init:\n    image: redis\n    expose:\n      - "6379"\n  worker:\n    image: redis\n    ports: []\nnetworks:\n  cluster:\n    driver: bridge\n';
		expect(checkComposeText(text)).toEqual({ violations: [], ports: 0, references: [] });
		expect(checkComposeText('')).toEqual({ violations: [], ports: 0, references: [] });
	});

	it('refuses a file it cannot read as Compose', () => {
		expect(checkComposeText('services:\n  redis:\n    ports: [\n').violations[0]).toMatch(/^does not parse: /);
		expect(checkComposeText('services:\n  redis:\n    ports: "56379:6379"\n').violations).toEqual(['service redis: ports is not a list']);
		expect(checkComposeText('- one\n- two\n').violations).toEqual(['is not a Compose mapping']);
	});

	it('tells a Compose file from other YAML by its root keys', () => {
		expect(looksLikeCompose('services:\n  a:\n    image: redis\n')).toBe(true);
		expect(looksLikeCompose('include:\n  - other.yml\n')).toBe(true);
		expect(looksLikeCompose('networks:\n  shared: {}\n')).toBe(true);
		expect(looksLikeCompose('on: push\njobs:\n  a:\n    services:\n      redis:\n        image: redis\n')).toBe(false);
		expect(looksLikeCompose('services: [\n')).toBe(false);
		expect(looksLikeCompose('- services\n')).toBe(false);
	});

	it('splits short-syntax mappings around interpolated values', () => {
		expect(shortSyntaxHost('127.0.0.1:${A:-1}:${B:-2}')).toBe('127.0.0.1');
		expect(shortSyntaxHost('${A:-1}:6379')).toBeNull();
		expect(shortSyntaxHost('[::1]:1:2')).toBe('::1');
		expect(shortSyntaxHost('[::1')).toBeNull();
		expect(isLoopback('127.255.255.255')).toBe(true);
		expect(isLoopback('127.0.0.01')).toBe(false);
		expect(isLoopback('VAR')).toBe(false);
	});
});

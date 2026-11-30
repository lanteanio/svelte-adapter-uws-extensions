#!/usr/bin/env node
/**
 * Guard that every port a Compose file of this repository publishes binds to a
 * loopback address. A mapping without a host address ("57000:6379") makes
 * Docker publish on every interface, and Docker's published ports bypass a
 * host firewall such as ufw: an integration stack started on a machine with a
 * public address would serve an unauthenticated Redis and a Postgres with the
 * fixture password to the internet.
 *
 * Accepted: the short syntax with a loopback host address
 * ("127.0.0.1:<host port>:<container port>", any address in 127.0.0.0/8, or
 * "[::1]:..."), and the long syntax with a loopback `host_ip`. Refused: a
 * mapping without a host address, a bare container port, a host address that
 * is not a loopback literal (an interpolated one included, since the
 * environment could set it to 0.0.0.0), `network_mode: host`, which skips
 * publishing and listens on the host's own interfaces, and a Compose file that
 * does not parse.
 *
 * Compose files are found by name (`*compose*.yml` or `*compose*.yaml`)
 * anywhere in the repository outside node_modules, dot-directories and the
 * gitignored local directories. `yaml` is an existing devDependency. Run via
 * `npm run check`; wired into `pretest` so the unit run enforces it.
 *
 * `--root <dir>` checks another directory; the tests point it at fixtures so
 * the gate can be shown to fail.
 *
 * @module scripts/check-compose-ports
 */
import { readdirSync, readFileSync } from 'node:fs';
import { dirname, join, relative, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { parseAllDocuments } from 'yaml';

const rootArg = process.argv.indexOf('--root');
const root = rootArg !== -1 && process.argv[rootArg + 1]
	? resolve(process.argv[rootArg + 1])
	: resolve(dirname(fileURLToPath(import.meta.url)), '..');

// Directories that hold no Compose file of this repository: installed
// packages, and the local directories .gitignore lists.
const SKIP = new Set(['node_modules', 'build', 'coverage', 'source', 'audits']);
const COMPOSE_FILE = /compose[^/\\]*\.ya?ml$/i;

/** @param {string} dir @returns {string[]} */
function walk(dir) {
	const out = [];
	for (const entry of readdirSync(dir, { withFileTypes: true })) {
		if (entry.name.startsWith('.') || SKIP.has(entry.name)) continue;
		const full = join(dir, entry.name);
		if (entry.isDirectory()) out.push(...walk(full));
		else if (entry.isFile() && COMPOSE_FILE.test(entry.name)) out.push(full);
	}
	return out;
}

// `${NAME}`, `${NAME:-default}` and `$NAME`. Each is replaced by a token that
// is not an address, so an interpolated host address is never read as
// loopback and the colons inside a default value do not split the mapping.
const INTERPOLATION = /\$\{[^}]*\}|\$[A-Za-z_][A-Za-z0-9_]*/g;

/** @param {string} host */
export function isLoopback(host) {
	if (host === '::1') return true;
	const octets = host.split('.');
	return octets.length === 4 && octets[0] === '127'
		&& octets.every((octet) => /^(0|[1-9]\d{0,2})$/.test(octet) && Number(octet) <= 255);
}

/**
 * The host address of a short-syntax mapping
 * ("[HOST:][HOST_PORT:]CONTAINER_PORT[/PROTOCOL]"), or null when it names none.
 *
 * @param {string | number} spec
 * @returns {string | null}
 */
export function shortSyntaxHost(spec) {
	const text = String(spec).replace(INTERPOLATION, 'VAR');
	if (text.startsWith('[')) {
		const close = text.indexOf(']');
		return close === -1 ? null : text.slice(1, close);
	}
	const parts = text.split(':');
	return parts.length === 3 ? parts[0] : null;
}

/**
 * Every published port of one Compose document that is not bound to loopback.
 *
 * @param {unknown} document
 * @returns {{ violations: string[], ports: number }}
 */
export function checkDocument(document) {
	const violations = [];
	let ports = 0;
	if (document === null || document === undefined) return { violations, ports };
	if (typeof document !== 'object' || Array.isArray(document)) {
		return { violations: ['is not a Compose mapping'], ports };
	}
	const services = /** @type {any} */ (document).services;
	if (services === undefined || services === null) return { violations, ports };
	if (typeof services !== 'object' || Array.isArray(services)) {
		return { violations: ['services is not a mapping'], ports };
	}
	for (const [name, service] of Object.entries(services)) {
		if (service === null || typeof service !== 'object') continue;
		if (service.network_mode === 'host') {
			violations.push(`service ${name}: network_mode host listens on every host interface`);
		}
		if (service.ports === undefined || service.ports === null) continue;
		if (!Array.isArray(service.ports)) {
			violations.push(`service ${name}: ports is not a list`);
			continue;
		}
		for (const entry of service.ports) {
			ports++;
			if (entry !== null && typeof entry === 'object') {
				const host = typeof entry.host_ip === 'string' ? entry.host_ip : null;
				if (host === null || !isLoopback(host)) {
					violations.push(`service ${name}: port ${JSON.stringify(entry)} needs host_ip 127.0.0.1`);
				}
				continue;
			}
			if (typeof entry !== 'string' && typeof entry !== 'number') {
				violations.push(`service ${name}: port ${JSON.stringify(entry)} is not a port mapping`);
				continue;
			}
			const host = shortSyntaxHost(entry);
			if (host === null || !isLoopback(host)) {
				violations.push(`service ${name}: port "${entry}" publishes on every interface; write "127.0.0.1:<host port>:<container port>"`);
			}
		}
	}
	return { violations, ports };
}

/**
 * Check one Compose file.
 *
 * @param {string} text
 * @returns {{ violations: string[], ports: number }}
 */
export function checkComposeText(text) {
	const violations = [];
	let ports = 0;
	for (const document of parseAllDocuments(text, { merge: true })) {
		if (document.errors.length > 0) {
			violations.push('does not parse: ' + document.errors[0].message.split('\n')[0]);
			continue;
		}
		const result = checkDocument(document.toJS({ maxAliasCount: 100 }));
		violations.push(...result.violations);
		ports += result.ports;
	}
	return { violations, ports };
}

function main() {
	const files = walk(root).sort();
	let failures = 0;
	let published = 0;
	for (const file of files) {
		const name = relative(root, file).split('\\').join('/');
		const { violations, ports } = checkComposeText(readFileSync(file, 'utf8'));
		published += ports;
		if (violations.length === 0) {
			console.log(`check-compose-ports: ${name}: ${ports} published ports, all on loopback`);
			continue;
		}
		failures += violations.length;
		for (const violation of violations) console.error(`check-compose-ports: ${name}: ${violation}`);
	}
	if (failures > 0) {
		console.error(`check-compose-ports: ${failures} port mappings or services are not bound to loopback`);
		process.exitCode = 1;
		return;
	}
	console.log(`check-compose-ports: ${files.length} Compose files, ${published} published ports, all on loopback`);
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) main();

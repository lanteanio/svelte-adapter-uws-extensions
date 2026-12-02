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
 * environment could set it to 0.0.0.0), the host network (`network_mode:
 * host`, or a declared network whose name is `host`, wherever it is declared:
 * it skips publishing and listens on the host's own interfaces), a network
 * mode or network name that is interpolated, and a Compose file that does not
 * parse.
 *
 * Which files are Compose files: every YAML file whose name contains
 * "compose", and every YAML file whose root mapping has `services`, `include`
 * or `networks`, whatever its name. Files a Compose file pulls in through
 * `include` or a service's `extends.file` are checked too, whatever their name
 * and whether or not they are tracked; a reference this check cannot follow
 * (interpolated, missing, outside the checked directory) is refused rather
 * than skipped. The files come from `git ls-files` (tracked, plus untracked
 * files that are not ignored), or from a walk of the directory when it is not
 * a git work tree. `yaml` is an existing devDependency. Run via
 * `npm run check`; wired into `pretest` so the unit run enforces it.
 *
 * `--root <dir>` checks another directory; the tests point it at fixtures so
 * the gate can be shown to fail.
 *
 * @module scripts/check-compose-ports
 */
import { execFileSync } from 'node:child_process';
import { readdirSync, readFileSync, statSync } from 'node:fs';
import { dirname, isAbsolute, join, relative, resolve, sep } from 'node:path';
import { fileURLToPath } from 'node:url';
import { parseAllDocuments } from 'yaml';

const YAML_FILE = /\.ya?ml$/i;
const COMPOSE_NAME = /compose[^/\\]*\.ya?ml$/i;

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
		if (close === -1 || text[close + 1] !== ':' || text.slice(close + 2).split(':').length !== 2) return null;
		return text.slice(1, close);
	}
	const parts = text.split(':');
	return parts.length === 3 ? parts[0] : null;
}

/** @param {unknown} value */
const isMapping = (value) => value !== null && typeof value === 'object' && !Array.isArray(value);

/** @param {unknown} value */
const interpolated = (value) => typeof value === 'string' && value.includes('$');

/**
 * The keys of the top-level networks that are the host network, or whose name
 * is interpolated and so could be. Each is refused where it is declared,
 * whether or not a service of the same file attaches to it: another file
 * loaded with this one (`-f`, `include`, `extends`) can attach to it, and a
 * `default` network declared this way carries every service that names none.
 *
 * @param {unknown} networks
 * @returns {string[]}
 */
function hostNetworks(networks) {
	const keys = [];
	if (!isMapping(networks)) return keys;
	for (const [key, definition] of Object.entries(/** @type {Record<string, any>} */ (networks))) {
		let name = null;
		let driver = null;
		if (isMapping(definition)) {
			const external = definition.external;
			if (typeof definition.name === 'string' && definition.name !== '') name = definition.name;
			else if (isMapping(external) && typeof external.name === 'string' && external.name !== '') name = external.name;
			else if (external) name = key;
			if (typeof definition.driver === 'string') driver = definition.driver;
		}
		if (name === 'host' || interpolated(name) || driver === 'host' || interpolated(driver)) keys.push(key);
	}
	return keys;
}

/**
 * The files one Compose document pulls in: `include` entries and services'
 * `extends.file`, as written.
 *
 * @param {any} document
 * @returns {string[]}
 */
function references(document) {
	const out = [];
	const include = document.include;
	for (const entry of Array.isArray(include) ? include : include === undefined ? [] : [include]) {
		if (typeof entry === 'string') out.push(entry);
		else if (isMapping(entry)) {
			const path = entry.path;
			for (const p of Array.isArray(path) ? path : [path]) out.push(p);
		} else out.push(entry);
	}
	if (isMapping(document.services)) {
		for (const service of Object.values(document.services)) {
			if (isMapping(service) && isMapping(service.extends) && service.extends.file !== undefined) {
				out.push(service.extends.file);
			}
		}
	}
	return out;
}

/**
 * Every published port of one Compose document that is not bound to loopback,
 * and the files it pulls in.
 *
 * @param {unknown} document
 * @returns {{ violations: string[], ports: number, references: unknown[] }}
 */
export function checkDocument(document) {
	const violations = [];
	let ports = 0;
	if (document === null || document === undefined) return { violations, ports, references: [] };
	if (!isMapping(document)) {
		return { violations: ['is not a Compose mapping'], ports, references: [] };
	}
	const doc = /** @type {any} */ (document);
	const refs = references(doc);
	if (doc.networks !== undefined && doc.networks !== null && !isMapping(doc.networks)) {
		violations.push('networks is not a mapping');
	}
	for (const network of hostNetworks(doc.networks)) {
		violations.push(`network ${network} is or could be the host network, which listens on every host interface`);
	}
	const services = doc.services;
	if (services === undefined || services === null) return { violations, ports, references: refs };
	if (!isMapping(services)) {
		violations.push('services is not a mapping');
		return { violations, ports, references: refs };
	}
	for (const [name, service] of Object.entries(services)) {
		if (!isMapping(service)) continue;
		if (service.network_mode === 'host') {
			violations.push(`service ${name}: network_mode host listens on every host interface`);
		} else if (interpolated(service.network_mode)) {
			violations.push(`service ${name}: network_mode ${JSON.stringify(service.network_mode)} is interpolated and could name the host network`);
		}
		if (service.ports === undefined || service.ports === null) continue;
		if (!Array.isArray(service.ports)) {
			violations.push(`service ${name}: ports is not a list`);
			continue;
		}
		for (const entry of service.ports) {
			ports++;
			if (isMapping(entry)) {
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
	return { violations, ports, references: refs };
}

/**
 * The parsed documents of one YAML text, or the first parse error.
 *
 * @param {string} text
 * @returns {{ documents: unknown[], error: string | null }}
 */
function parse(text) {
	const documents = [];
	try {
		for (const document of parseAllDocuments(text, { merge: true })) {
			if (document.errors.length > 0) {
				return { documents, error: document.errors[0].message.split('\n')[0] };
			}
			documents.push(document.toJS({ maxAliasCount: 100 }));
		}
	} catch (error) {
		// Building the value can throw past the parse itself: a merge key whose
		// source is not a mapping, or more aliases than the bound.
		const message = error instanceof Error ? error.message : String(error);
		return { documents, error: message.split('\n')[0] };
	}
	return { documents, error: null };
}

/**
 * Check one Compose file's text.
 *
 * @param {string} text
 * @returns {{ violations: string[], ports: number, references: unknown[] }}
 */
export function checkComposeText(text) {
	const { documents, error } = parse(text);
	if (error !== null) return { violations: ['does not parse: ' + error], ports: 0, references: [] };
	const violations = [];
	const refs = [];
	let ports = 0;
	for (const document of documents) {
		const result = checkDocument(document);
		violations.push(...result.violations);
		refs.push(...result.references);
		ports += result.ports;
	}
	return { violations, ports, references: refs };
}

/** Root keys that make a YAML file a Compose file by content. */
const COMPOSE_ROOT_KEYS = ['services', 'include', 'networks'];

/**
 * Whether a YAML text is a Compose file by content: a root mapping with
 * `services`, `include` or `networks`. A text that does not parse is not one
 * by content, and the answer never throws.
 *
 * @param {string} text
 */
export function looksLikeCompose(text) {
	const { documents, error } = parse(text);
	if (error !== null) return false;
	return documents.some((document) => isMapping(document)
		&& COMPOSE_ROOT_KEYS.some((key) => Object.hasOwn(/** @type {object} */ (document), key)));
}

/**
 * The files of a directory: git's view of the work tree (tracked, plus
 * untracked files that are not ignored) when it is one, otherwise a walk that
 * leaves out installed packages and git's own directory.
 *
 * @param {string} dir
 * @returns {string[]}
 */
function listFiles(dir) {
	let listed = null;
	try {
		listed = execFileSync('git', ['-C', dir, 'ls-files', '-z', '--cached', '--others', '--exclude-standard'], {
			encoding: 'utf8',
			stdio: ['ignore', 'pipe', 'ignore'],
			maxBuffer: 64 * 1024 * 1024,
			windowsHide: true
		});
	} catch {
		listed = null;
	}
	if (listed !== null) return listed.split('\0').filter(Boolean).map((path) => join(dir, path));
	return walk(dir);
}

/** @param {string} dir @returns {string[]} */
function walk(dir) {
	const out = [];
	for (const entry of readdirSync(dir, { withFileTypes: true })) {
		if (entry.name === 'node_modules' || entry.name === '.git') continue;
		const full = join(dir, entry.name);
		if (entry.isDirectory()) out.push(...walk(full));
		else out.push(full);
	}
	return out;
}

/**
 * Whether `file` lies outside `root`.
 *
 * @param {string} root
 * @param {string} file
 */
function outside(root, file) {
	const rel = relative(root, file);
	return rel === '..' || rel.startsWith('..' + sep) || isAbsolute(rel);
}

/** @param {string} root */
function main(root) {
	/** @param {string} file */
	const display = (file) => (outside(root, file) ? file : relative(root, file)).split('\\').join('/');
	/** @param {string} file @returns {string | null} */
	const read = (file) => {
		try {
			return statSync(file).isFile() ? readFileSync(file, 'utf8') : null;
		} catch {
			return null;
		}
	};

	const queue = [];
	for (const file of listFiles(root).sort()) {
		if (!YAML_FILE.test(file)) continue;
		if (COMPOSE_NAME.test(file)) { queue.push(file); continue; }
		const text = read(file);
		if (text !== null && looksLikeCompose(text)) queue.push(file);
	}

	const checked = new Set();
	let files = 0;
	let failures = 0;
	let published = 0;
	/** @param {string} file @param {string} violation */
	const fail = (file, violation) => {
		failures++;
		console.error(`check-compose-ports: ${display(file)}: ${violation}`);
	};
	while (queue.length > 0) {
		const file = /** @type {string} */ (queue.shift());
		if (checked.has(file)) continue;
		checked.add(file);
		const text = read(file);
		if (text === null) {
			// A listed file that is gone from the work tree (deleted, not yet
			// staged) is nothing Compose can load.
			continue;
		}
		files++;
		const { violations, ports, references: refs } = checkComposeText(text);
		published += ports;
		for (const ref of refs) {
			if (typeof ref !== 'string' || ref === '') {
				violations.push(`pulls in ${JSON.stringify(ref)}, which is not a file path`);
				continue;
			}
			if (interpolated(ref)) {
				violations.push(`pulls in ${JSON.stringify(ref)}, an interpolated path this check cannot follow`);
				continue;
			}
			const target = resolve(dirname(file), ref);
			if (outside(root, target)) {
				violations.push(`pulls in ${JSON.stringify(ref)}, which is outside the checked directory`);
				continue;
			}
			if (read(target) === null) {
				violations.push(`pulls in ${JSON.stringify(ref)}, which does not exist`);
				continue;
			}
			if (!checked.has(target)) queue.push(target);
		}
		if (violations.length === 0) {
			console.log(`check-compose-ports: ${display(file)}: ${ports} published ports, all on loopback`);
			continue;
		}
		for (const violation of violations) fail(file, violation);
	}
	if (failures > 0) {
		console.error(`check-compose-ports: ${failures} port mappings, services or references are not bound to loopback`);
		process.exitCode = 1;
		return;
	}
	console.log(`check-compose-ports: ${files} Compose files, ${published} published ports, all on loopback`);
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
	const rootArg = process.argv.indexOf('--root');
	main(rootArg !== -1 && process.argv[rootArg + 1]
		? resolve(process.argv[rootArg + 1])
		: resolve(dirname(fileURLToPath(import.meta.url)), '..'));
}

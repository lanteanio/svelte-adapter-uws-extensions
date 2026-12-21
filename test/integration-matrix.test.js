import { readdirSync, readFileSync } from 'node:fs';
import { describe, expect, it } from 'vitest';
import { parse } from 'yaml';

const read = (path) => readFileSync(new URL('../' + path, import.meta.url), 'utf8');
const { scripts } = JSON.parse(read('package.json'));

// Every backend tier is a vitest.config.integration.<tier>.js file; the
// directory listing, not a list kept beside it, is what the umbrella and the
// hosted workflow must cover.
const tiers = readdirSync(new URL('..', import.meta.url))
	.map((name) => /^vitest\.config\.integration\.([a-z-]+)\.js$/.exec(name)?.[1])
	.filter(Boolean)
	.sort();
const tierScripts = tiers.map((tier) => 'test:integration:' + tier);

function npmScripts(command) {
	return [...command.matchAll(/\bnpm\s+(?:run(?:-script)?\s+(?:--?\S+\s+)*["']?([\w:.-]+)|(test)\b)/g)].map(match => match[1] || match[2]);
}

function expandLanes(name, scripts, seen = new Set()) {
	if (!(name in scripts)) throw new Error(`Unknown npm script: ${name}`);
	if (seen.has(name)) throw new Error(`Cyclic npm script: ${name}`);
	const children = npmScripts(scripts[name]);
	const chain = new Set(seen).add(name);
	return [name, ...children.flatMap((child) => expandLanes(child, scripts, chain))];
}

function workflowLanes(source) {
	const lanes = [];
	function visit(value) {
		if (!value || typeof value !== 'object') return;
		if (typeof value.run === 'string') lanes.push(...npmScripts(value.run));
		for (const child of Object.values(value)) visit(child);
	}
	visit(parse(source));
	return lanes;
}

function covered(roots) {
	return new Set(roots.flatMap((name) => expandLanes(name, scripts)));
}

describe('integration tier coverage', () => {
	it('runs both standalone suites on Bun every night, even when one of them fails', () => {
		const { on, jobs: { bun } } = parse(read('.github/workflows/integration.yml'));
		expect(on.schedule).toHaveLength(1);
		expect(bun.if).toBe("github.event_name == 'schedule'");
		expect(bun.strategy).toEqual({ 'fail-fast': false, matrix: { service: ['redis', 'postgres'] } });
		expect(bun.env.SERVICE).toBe('${{ matrix.service }}');
		expect(bun.steps.at(-1).run).toBe('bun --bun node_modules/vitest/vitest.mjs run --config "vitest.config.integration.$SERVICE.js"');
	});

	it('skips the native test server on Bun and documents where', () => {
		const section = read('docs/ci-support.md').split('## Nightly Bun checks')[1].split('\n## ')[0];
		const documented = [...section.matchAll(/^(?:- |  ).*$/gm)].flatMap(([line]) => [...line.matchAll(/`([a-z-]+)`/g)].map(match => match[1]));
		const native = [];
		for (const service of ['redis', 'postgres']) for (const file of readdirSync(new URL('integration/' + service, import.meta.url))) {
			const source = file.endsWith('.test.js') ? read('test/integration/' + service + '/' + file) : '';
			if (/createTestServer\(/.test(source)) expect(source, file).toContain('nativeTestServer');
			if (/nativeTestServer|replayReconnectIntegrationCases/.test(source)) native.push(file.replace('.test.js', ''));
		}
		expect(documented.sort()).toEqual(native.sort());
	});

	it('finds every backend tier', () => {
		expect(tiers.length).toBeGreaterThan(0);
		for (const tier of tiers) {
			const command = scripts['test:integration:' + tier];
			expect(command).toMatch(/\bvitest\s+run\b/);
			const config = /(?:--config|-c)(?:\s+|=)["']?(?:\.\/)?([^"'\s]+)/.exec(command);
			expect(config?.[1]).toBe('vitest.config.integration.' + tier + '.js');
		}
	});

	it('runs every tier from the umbrella, the full lane and the release lane', () => {
		for (const lane of ['test:integration', 'verify:full', 'verify:release']) {
			const reached = covered([lane]);
			expect(tierScripts.filter((name) => !reached.has(name)), lane + ' misses tiers').toEqual([]);
		}
	});

	it('reaches every tier from the integration workflow', () => {
		const source = read('.github/workflows/integration.yml');
		const reached = covered(workflowLanes(source));
		expect(tierScripts.filter((name) => !reached.has(name)), 'hosted workflow misses tiers').toEqual([]);
	});
});

describe('backend images', () => {
	const digest = /@sha256:[0-9a-f]{64}$/;
	// Compose resolves YAML merge keys before evaluating each service.
	function composeServices(file) {
		return parse(read('test/integration/' + file), { merge: true }).services;
	}

	it('pins every Compose service image by digest', () => {
		const files = readdirSync(new URL('integration/', import.meta.url)).filter((name) => /^docker-compose.*\.yml$/.test(name));
		expect(files.length).toBeGreaterThan(0);
		for (const file of files) {
			const services = composeServices(file);
			const base = file.endsWith('cluster-relay.yml')
				? composeServices(file.replace('-relay.yml', '.yml')) : {};
			for (const [name, service] of Object.entries(services)) {
				// An override variable may stand in front of the default; the
				// default itself must still be pinned.
				const configured = service.image ?? base[name]?.image;
				const image = /^\$\{[A-Z_]+:-(.+)\}$/.exec(configured)?.[1] ?? configured;
				expect(image, file + ' ' + name).toMatch(digest);
			}
		}
	});

	it('uses the same Redis image for standalone and Cluster tests', () => {
		const override = composeServices('docker-compose.yml').redis.image;
		expect(composeServices('docker-compose.cluster.yml')['redis-node-0'].image).toBe(override);
	});
});

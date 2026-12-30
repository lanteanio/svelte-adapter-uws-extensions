import { randomUUID } from 'node:crypto';
import { existsSync, lstatSync, readdirSync, realpathSync } from 'node:fs';
import { createRequire } from 'node:module';
import { tmpdir } from 'node:os';
import { dirname, join, parse, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { expect, it } from 'vitest';
import { createKitApp, EXTENSIONS } from './helpers/kit-app.js';

const root = resolve(fileURLToPath(new URL('..', import.meta.url)));
const temp = resolve(tmpdir());
const sameDrive = parse(root).root.toLowerCase() === parse(temp).root.toLowerCase();
const parent = sameDrive ? temp : root;

it('keeps Kit and its temporary app on one drive and resolves the installed extensions', () => {
	const app = createKitApp('kit-consumer');
	try {
		expect(dirname(resolve(app.path))).toBe(parent);
		const consumer = createRequire(join(app.path, 'package.json'));
		const installed = join(realpathSync(app.path), 'node_modules', EXTENSIONS);
		expect(lstatSync(installed).isSymbolicLink()).toBe(false);
		expect(realpathSync(consumer.resolve(EXTENSIONS + '/redis'))).toBe(join(installed, 'src/redis/index.js'));
		expect(realpathSync(join(app.path, 'node_modules/@sveltejs/kit'))).toBe(
			realpathSync(join(root, 'node_modules/@sveltejs/kit'))
		);
	} finally {
		app.remove();
	}
	expect(existsSync(app.path)).toBe(false);
});

it('removes the linked app when its package manifest cannot be written', () => {
	const name = 'broken-kit-' + randomUUID();
	const dependencies = {};
	dependencies.loop = dependencies;
	expect(() => createKitApp(name, dependencies)).toThrow(TypeError);
	expect(readdirSync(parent).some(entry => entry.startsWith(name + '-'))).toBe(false);
});

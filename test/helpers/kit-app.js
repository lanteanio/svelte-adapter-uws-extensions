// A real SvelteKit app in a temporary folder, built with the installed adapter
// and started with Node. It uses this package's source as an installed package.
import { spawn, spawnSync } from 'node:child_process';
import { once } from 'node:events';
import { cpSync, mkdirSync, mkdtempSync, readdirSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, isAbsolute, join, relative } from 'node:path';
import { fileURLToPath } from 'node:url';
import { stripVTControlCharacters } from 'node:util';

const root = fileURLToPath(new URL('../..', import.meta.url));
export const vite = join(root, 'node_modules/vite/bin/vite.js');
export const EXTENSIONS = 'svelte-adapter-uws-extensions';

// Kit builds entry names relative to the app. A linked layout on a
// different Windows drive would leave an absolute path in the entry name.
/** @param {string} name */
export function kitAppDirectory(name) {
	const temp = tmpdir();
	return mkdtempSync(join(isAbsolute(relative(root, temp)) ? root : temp, name + '-'));
}

/** @param {string} name @param {Record<string, string>} [dependencies] @param {boolean} [websocket] */
export function createKitApp(name, dependencies = {}, websocket = false) {
	const app = kitAppDirectory(name);

	/** @param {string} path @param {string} content */
	function write(path, content) {
		mkdirSync(dirname(join(app, path)), { recursive: true });
		writeFileSync(join(app, path), content);
	}

	const remove = () => rmSync(app, { recursive: true, force: true, maxRetries: 10, retryDelay: 200 });
	try {
		// Link installed packages. The extensions are copied, because Vite treats a linked package as source.
		const from = join(root, 'node_modules'), to = join(app, 'node_modules');
		const link = name => symlinkSync(join(from, name), join(to, name), 'junction');
		mkdirSync(to);
		for (const name of readdirSync(from)) {
			if (name.startsWith('.') || name === EXTENSIONS) continue;
			if (!name.startsWith('@')) { link(name); continue; }
			mkdirSync(join(to, name));
			for (const scoped of readdirSync(join(from, name))) link(name + '/' + scoped);
		}
		cpSync(join(root, 'src'), join(to, EXTENSIONS, 'src'), { recursive: true });
		cpSync(join(root, 'package.json'), join(to, EXTENSIONS, 'package.json'));

		write('package.json', JSON.stringify({
			name, private: true, type: 'module', imports: { '#lib/*': './src/lib/*' },
			dependencies: { [EXTENSIONS]: '*', 'svelte-adapter-uws': '*', ...dependencies }
		}));
		write('vite.config.js', `import adapter from 'svelte-adapter-uws';
			import uws from 'svelte-adapter-uws/vite';
			import { sveltekit } from '@sveltejs/kit/vite';
			export default { plugins: [sveltekit({ adapter: adapter(${websocket ? '{ websocket: true }' : ''}) })${websocket ? ', uws()' : ''}] };`);
		write('src/app.html', '<!doctype html><html><head>%sveltekit.head%</head><body>%sveltekit.body%</body></html>');
	} catch (error) {
		// The caller cannot remove an app it never received.
		remove();
		throw error;
	}

	/** Run `vite build` and return its status and output. */
	function build() {
		const result = spawnSync(process.execPath, [vite, 'build'], {
			cwd: app, encoding: 'utf8', env: { ...process.env, NODE_ENV: undefined, VITEST: undefined }, timeout: 60_000
		});
		return { status: result.status, output: result.stdout + result.stderr };
	}

	/**
	 * Start a server in the app, pass its address to `use` and stop it.
	 * @template T
	 * @param {string[]} args
	 * @param {(address: string) => Promise<T>} use
	 */
	async function serve(args, use) {
		const child = spawn(process.execPath, args, {
			cwd: app, env: { ...process.env, NODE_ENV: undefined, VITEST: undefined, HOST: '127.0.0.1', PORT: '0' },
			stdio: ['ignore', 'pipe', 'pipe'], timeout: 60_000, killSignal: 'SIGKILL'
		});
		let output = '', result;
		const closed = once(child, 'close');
		// Both servers pick a free port and print it.
		const listening = new Promise(resolve => {
			for (const stream of [child.stdout, child.stderr]) stream.on('data', chunk => {
				output = stripVTControlCharacters(output + chunk);
				const address = /http:\/\/127\.0\.0\.1:\d+(?=\D)/.exec(output);
				if (address) resolve(address[0]);
			});
		});
		try {
			const address = await Promise.race([listening, closed.then(() => null)]);
			if (!address) throw new Error('the server exited');
			result = await use(address);
		} catch (error) {
			throw new Error(error.message + '\n' + output, { cause: error });
		} finally {
			child.kill('SIGKILL');
			await closed;
		}
		return { result, output };
	}

	return { path: app, write, build, serve, remove };
}

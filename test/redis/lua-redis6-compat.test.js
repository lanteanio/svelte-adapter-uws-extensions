import { describe, it, expect, vi } from 'vitest';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { mockWs } from '../helpers/mock-ws.js';
import { mockPlatform } from '../helpers/mock-platform.js';
import { createGroup } from '../../src/redis/groups.js';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { FORGET_JOBS_SCRIPT } from '../../src/redis/forget-jobs/lua.js';

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '../..');
const SRC_DIR = path.join(ROOT, 'src');

// Redis 6 CMD_RANDOM commands that poison script replication unless
// pcall(redis.replicate_commands) runs before the first Redis call.
const NON_DETERMINISTIC_COMMANDS = new Set([
	'TIME', 'SCAN', 'HSCAN', 'SSCAN', 'ZSCAN',
	'RANDOMKEY', 'SRANDMEMBER', 'SPOP', 'HRANDFIELD', 'ZRANDMEMBER',
	'LASTSAVE', 'PUBSUB'
]);

// Redis commands that mutate keyspace or publish side effects.
const WRITE_COMMANDS = new Set([
	'SET', 'SETEX', 'PSETEX', 'SETNX', 'MSET', 'MSETNX', 'GETSET', 'GETDEL',
	'APPEND', 'SETRANGE', 'INCR', 'INCRBY', 'INCRBYFLOAT', 'DECR', 'DECRBY',
	'DEL', 'UNLINK', 'EXPIRE', 'PEXPIRE', 'EXPIREAT', 'PEXPIREAT', 'PERSIST',
	'RENAME', 'RENAMENX', 'COPY', 'RESTORE',
	'HSET', 'HSETNX', 'HMSET', 'HDEL', 'HINCRBY', 'HINCRBYFLOAT',
	'HEXPIRE', 'HPEXPIRE', 'HEXPIREAT', 'HPEXPIREAT', 'HPERSIST',
	'ZADD', 'ZREM', 'ZINCRBY', 'ZREMRANGEBYRANK', 'ZREMRANGEBYSCORE',
	'ZREMRANGEBYLEX', 'ZPOPMIN', 'ZPOPMAX',
	'SADD', 'SREM', 'SPOP', 'SMOVE',
	'LPUSH', 'RPUSH', 'LPOP', 'RPOP', 'LSET', 'LTRIM', 'LREM', 'LINSERT',
	'XADD', 'XDEL', 'XTRIM', 'XACK', 'XGROUP', 'XCLAIM', 'XAUTOCLAIM',
	'PUBLISH', 'SPUBLISH'
]);

function walkJs(dir) {
	const files = [];
	for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
		const full = path.join(dir, entry.name);
		if (entry.isDirectory()) {
			if (path.relative(SRC_DIR, full).split(path.sep)[0] === 'testing') continue;
			files.push(...walkJs(full));
		} else if (entry.name.endsWith('.js')) {
			files.push(full);
		}
	}
	return files;
}

// Strip Lua line (-- ...) and long-bracket (--[=[ ... ]=]) comments while
// preserving quoted string literals so '--' inside strings is never stripped.
function stripLuaComments(lua) {
	let out = '';
	let i = 0;
	while (i < lua.length) {
		const ch = lua[i];
		if (ch === "'" || ch === '"') {
			const quote = ch;
			out += ch;
			i++;
			while (i < lua.length) {
				const c = lua[i];
				out += c;
				if (c === '\\' && i + 1 < lua.length) {
					out += lua[i + 1];
					i += 2;
					continue;
				}
				i++;
				if (c === quote) break;
			}
			continue;
		}
		if (ch === '-' && lua[i + 1] === '-') {
			i += 2;
			if (lua[i] === '[') {
				let eq = 0;
				let j = i + 1;
				while (j < lua.length && lua[j] === '=') { eq++; j++; }
				if (lua[j] === '[') {
					const close = ']' + '='.repeat(eq) + ']';
					const end = lua.indexOf(close, j + 1);
					i = end === -1 ? lua.length : end + close.length;
					out += ' ';
					continue;
				}
			}
			while (i < lua.length && lua[i] !== '\n') i++;
			continue;
		}
		out += ch;
		i++;
	}
	return out;
}

function skipJsSpaceAndComments(source, pos) {
	let i = pos;
	while (i < source.length) {
		const ch = source[i];
		if (ch === ' ' || ch === '\t' || ch === '\r' || ch === '\n') { i++; continue; }
		if (ch === '/' && source[i + 1] === '/') {
			i += 2;
			while (i < source.length && source[i] !== '\n') i++;
			continue;
		}
		if (ch === '/' && source[i + 1] === '*') {
			const end = source.indexOf('*/', i + 2);
			i = end === -1 ? source.length : end + 2;
			continue;
		}
		break;
	}
	return i;
}

function readJsQuoted(source, pos) {
	const quote = source[pos];
	let value = '';
	let i = pos + 1;
	while (i < source.length) {
		const ch = source[i];
		if (ch === '\\' && i + 1 < source.length) {
			const next = source[i + 1];
			if (next === 'n') value += '\n';
			else if (next === 't') value += '\t';
			else if (next === 'r') value += '\r';
			else value += next;
			i += 2;
			continue;
		}
		if (ch === quote) return { value, end: i + 1 };
		value += ch;
		i++;
	}
	return { value, end: i };
}

// Read a JS template literal starting at the opening backtick, respecting
// escapes and arbitrarily nested `${...}` expressions (including nested
// braces, strings, comments, and inner template literals).
function readJsTemplate(source, pos) {
	let value = '';
	let i = pos + 1;
	while (i < source.length) {
		const ch = source[i];
		if (ch === '\\' && i + 1 < source.length) {
			value += ch + source[i + 1];
			i += 2;
			continue;
		}
		if (ch === '`') return { value, end: i + 1 };
		if (ch === '$' && source[i + 1] === '{') {
			const exprStart = i;
			i += 2;
			let depth = 1;
			while (i < source.length && depth > 0) {
				i = skipJsSpaceAndComments(source, i);
				if (i >= source.length) break;
				const c = source[i];
				if (c === "'" || c === '"') { i = readJsQuoted(source, i).end; continue; }
				if (c === '`') { i = readJsTemplate(source, i).end; continue; }
				if (c === '{') { depth++; i++; continue; }
				if (c === '}') { depth--; i++; continue; }
				i++;
			}
			value += source.slice(exprStart, i);
			continue;
		}
		value += ch;
		i++;
	}
	return { value, end: i };
}

// Read a string or template literal, plus any `+` concatenated string/template
// literals following it, returning the combined text and end index.
function readStringExpression(source, pos) {
	const first = source[pos] === '`' ? readJsTemplate(source, pos) : readJsQuoted(source, pos);
	let value = first.value;
	let end = first.end;
	for (;;) {
		const afterSpace = skipJsSpaceAndComments(source, end);
		if (source[afterSpace] !== '+') break;
		const nextPos = skipJsSpaceAndComments(source, afterSpace + 1);
		const nextCh = source[nextPos];
		if (nextCh !== '`' && nextCh !== "'" && nextCh !== '"') break;
		const next = nextCh === '`' ? readJsTemplate(source, nextPos) : readJsQuoted(source, nextPos);
		value += next.value;
		end = next.end;
	}
	return { value, end };
}

function lineNumberAt(source, index) {
	let line = 1;
	for (let i = 0; i < index; i++) {
		if (source[i] === '\n') line++;
	}
	return line;
}

// Parse static ES named imports so cross-file Lua fragments resolve cleanly.
function parseImports(relFile, source) {
	const map = new Map();
	const dir = path.dirname(relFile);
	const importRe = /import\s*\{([^}]+)\}\s*from\s*['"]([^'"]+)['"]/g;
	let match;
	while ((match = importRe.exec(source)) !== null) {
		const spec = match[2];
		if (!spec.startsWith('.')) continue;
		const target = path.posix.normalize(path.posix.join(dir, spec));
		for (const part of match[1].split(',')) {
			const trimmed = part.trim();
			if (!trimmed) continue;
			const [imported, local] = trimmed.split(/\s+as\s+/);
			map.set((local ?? imported).trim(), { file: target, name: imported.trim() });
		}
	}
	return map;
}

// Extract all named bindings (`const/let/var NAME = <str/tpl>`), function
// returns (`return <str/tpl>`), and inline string/template expressions
// containing Lua `redis.call` / `redis.pcall` from a JS source file.
function extractJsLuaBlocks(relFile, source) {
	const blocks = [];
	let i = 0;
	while (i < source.length) {
		i = skipJsSpaceAndComments(source, i);
		if (i >= source.length) break;
		const ch = source[i];
		if (ch === "'" || ch === '"' || ch === '`') {
			const exprStart = i;
			const { value, end } = readStringExpression(source, i);
			const prefix = source.slice(Math.max(0, exprStart - 80), exprStart);
			const bindMatch = /(?:^|[\n;{}])\s*(?:export\s+)?(?:const|let|var)\s+([A-Za-z_$][A-Za-z0-9_$]*)\s*=\s*$/.exec(prefix);
			if (bindMatch) {
				blocks.push({ file: relFile, name: bindMatch[1], named: true, body: value });
			} else if (/\breturn\s*$/.test(prefix) && /redis\.p?call\s*\(/i.test(value)) {
				blocks.push({ file: relFile, name: `return@L${lineNumberAt(source, exprStart)}`, named: false, body: value });
			} else if (/redis\.p?call\s*\(/i.test(value)) {
				blocks.push({ file: relFile, name: `expr@L${lineNumberAt(source, exprStart)}`, named: false, body: value });
			}
			i = end;
			continue;
		}
		i++;
	}
	return blocks;
}

function collectLuaScripts() {
	const files = walkJs(SRC_DIR);
	const allBlocks = [];
	const byKey = new Map();
	const importsByFile = new Map();

	for (const file of files) {
		const rel = path.relative(ROOT, file).replace(/\\/g, '/');
		const source = fs.readFileSync(file, 'utf8');
		// Keep split calls and named helper strings that another script can interpolate.
		if (!/redis\.|\\|\+|(?:const|let|var)\s+[\w$]+\s*=\s*['"`]/i.test(source)) continue;
		importsByFile.set(rel, parseImports(rel, source));
		for (const block of extractJsLuaBlocks(rel, source)) {
			allBlocks.push(block);
			if (block.named) byKey.set(`${rel}::${block.name}`, block.body);
		}
	}

	function resolveTarget(relFile, ident) {
		const localKey = `${relFile}::${ident}`;
		if (byKey.has(localKey)) return localKey;
		const imported = importsByFile.get(relFile)?.get(ident);
		if (imported) {
			const importedKey = `${imported.file}::${imported.name}`;
			if (byKey.has(importedKey)) return importedKey;
		}
		return null;
	}

	// Track helper fragments strictly per (file, binding) key.
	const interpolatedKeys = new Set();
	for (const block of allBlocks) {
		for (const ref of block.body.matchAll(/\$\{([A-Za-z_$][A-Za-z0-9_$]*)\}/g)) {
			const target = resolveTarget(block.file, ref[1]);
			if (target) interpolatedKeys.add(target);
		}
	}

	function expand(relFile, body, depth = 0) {
		if (depth > 8) return body;
		return body.replace(/\$\{([A-Za-z_$][A-Za-z0-9_$]*)\}/g, (full, ident) => {
			const target = resolveTarget(relFile, ident);
			if (!target) return full;
			const targetFile = target.slice(0, target.indexOf('::'));
			return expand(targetFile, byKey.get(target), depth + 1);
		});
	}

	const scripts = [];
	for (const block of allBlocks) {
		const key = `${block.file}::${block.name}`;
		if (block.named && interpolatedKeys.has(key)) continue;
		const expanded = expand(block.file, block.body);
		if (!/redis\.p?call\s*\(/i.test(expanded)) continue;
		scripts.push({ file: block.file, name: block.name, source: expanded });
	}
	return scripts;
}

function checkScriptRedis6Compat(luaSource) {
	const code = stripLuaComments(luaSource);
	const commands = [...code.matchAll(/redis\.p?call\s*\(\s*['"]([A-Za-z0-9_]+)['"]/gi)]
		.map((m) => ({ cmd: m[1].toUpperCase(), index: m.index }));
	const callsNonDet = commands.some((c) => NON_DETERMINISTIC_COMMANDS.has(c.cmd));
	const callsWrite = commands.some((c) => WRITE_COMMANDS.has(c.cmd));
	if (!callsNonDet || !callsWrite) return { checked: false, violation: null };

	const repMatch = /\bpcall\s*\(\s*redis\.replicate_commands\s*\)/.exec(code);
	if (!repMatch) return { checked: true, violation: 'missing pcall(redis.replicate_commands)' };
	if (repMatch.index > commands[0].index) {
		return { checked: true, violation: 'calls pcall(redis.replicate_commands) after its first redis.call' };
	}
	return { checked: true, violation: null };
}

describe('Redis 6 Lua compatibility', () => {
	it('enables command replication via pcall(redis.replicate_commands) before any Redis call in every mutating script using non-deterministic commands', () => {
		const scripts = collectLuaScripts();
		const checkedScripts = [];
		const violations = [];

		for (const script of scripts) {
			const result = checkScriptRedis6Compat(script.source);
			if (!result.checked) continue;
			checkedScripts.push(`${script.file}:${script.name}`);
			if (result.violation) {
				violations.push(`${script.file}:${script.name} ${result.violation}`);
			}
		}

		expect(checkedScripts.length).toBeGreaterThanOrEqual(21);
		expect(checkedScripts).toContain('src/redis/cursor/erase.js:SNAPSHOT_SCRIPT');
		expect(checkedScripts).toContain('src/redis/forget-jobs/lua.js:FORGET_JOBS_SCRIPT');
		expect(violations).toEqual([]);
	}, 30_000);

	it('checks the assembled group scripts registered for cleanup, join and leave', async () => {
		const client = mockRedisClient('redis6-groups:');
		const define = vi.spyOn(client.redis, 'defineCommand');
		const group = createGroup(client, 'room');
		try {
			const ws = mockWs();
			const platform = mockPlatform();
			expect(await group.join(ws, platform)).toBe(true);
			await group.leave(ws, platform);
			for (const [, { lua }] of define.mock.calls) {
				expect(checkScriptRedis6Compat(lua).violation).toBeNull();
			}
		} finally {
			group.destroy();
			define.mockRestore();
		}
	});

	it('rejects commented-out or bare replicate_commands and catches HSCAN/TIME before writes', () => {
		expect(checkScriptRedis6Compat(`
			-- pcall(redis.replicate_commands)
			local t = redis.call('TIME')
			redis.call('SET', KEYS[1], t[1])
		`).violation).toBe('missing pcall(redis.replicate_commands)');

		expect(checkScriptRedis6Compat(`
			redis.replicate_commands()
			local t = redis.call('TIME')
			redis.call('SET', KEYS[1], t[1])
		`).violation).toBe('missing pcall(redis.replicate_commands)');

		expect(checkScriptRedis6Compat(`
			local scan = redis.call('HSCAN', KEYS[1], '0')
			redis.call('SET', KEYS[2], '1')
		`).violation).toBe('missing pcall(redis.replicate_commands)');

		expect(checkScriptRedis6Compat(`
			redis.call('SET', KEYS[1], '1')
			pcall(redis.replicate_commands)
			local t = redis.call('TIME')
			return t
		`).violation).toBe('calls pcall(redis.replicate_commands) after its first redis.call');
	});

	it('executes pcall(redis.replicate_commands) and FORGET_JOBS_SCRIPT cleanly on mockRedisClient', async () => {
		const client = mockRedisClient('redis6-lua:');
		const script = `
			pcall(redis.replicate_commands)
			local t = redis.call('TIME')
			local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
			redis.call('SET', KEYS[1], tostring(now), 'PX', 5000)
			return redis.call('GET', KEYS[1])
		`;
		const value = await client.redis.eval(script, 1, client.key('k'));
		expect(Number(value)).toBeGreaterThan(0);

		const keys = Array.from({ length: 14 }, (_, idx) => client.key(`fj:${idx}:{fj}`));
		const reply = await client.redis.eval(FORGET_JOBS_SCRIPT, keys.length, ...keys, 'maintain', '{}', '100');
		expect(JSON.parse(reply).value).toBeNull();
	});
});

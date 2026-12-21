import { createHash } from 'node:crypto';
import { createRequire } from 'node:module';

const require = createRequire(import.meta.url);
let fengari;

function loadLua() {
	if (fengari) return fengari;
	let resolved;
	try { resolved = require.resolve('fengari'); }
	catch (error) {
		if (error.code !== 'MODULE_NOT_FOUND') throw error;
		throw new Error('mock-redis: Lua scripting requires Fengari. Install it with npm install --save-dev fengari@0.1.5.', { cause: error });
	}
	return (fengari = require(resolved));
}

/** One synchronous interpreter per mock keyspace, created on first use. */
export function createMockLua(command) {
	const { lua, lauxlib, lualib, to_luastring: bytes } = loadLua();
	const L = lauxlib.luaL_newstate();
	const compiled = new Map();
	let registering = false;
	const jsonNull = {};
	for (const [name, open] of [['_G', lualib.luaopen_base], ['string', lualib.luaopen_string], ['table', lualib.luaopen_table], ['math', lualib.luaopen_math]]) {
		lauxlib.luaL_requiref(L, bytes(name), open, true);
		lua.lua_pop(L, 1);
	}

	function push(value, json = false) {
		if (value === null || value === undefined) {
			if (json) lua.lua_pushlightuserdata(L, jsonNull);
			else lua.lua_pushboolean(L, false);
		} else if (typeof value === 'string') lua.lua_pushstring(L, bytes(value));
		else if (typeof value === 'number') {
			// Redis integer replies stringify without a decimal suffix in Lua.
			// Fengari's integer type can hold signed 32-bit values.
			if (!json && Number.isInteger(value) && value >= -2147483648 && value <= 2147483647) lua.lua_pushinteger(L, value);
			else lua.lua_pushnumber(L, value);
		}
		else if (typeof value === 'boolean') lua.lua_pushboolean(L, value);
		else {
			lua.lua_newtable(L);
			for (const [key, item] of Object.entries(value)) {
				push(item, json);
				if (Array.isArray(value)) lua.lua_rawseti(L, -2, Number(key) + 1);
				else lua.lua_setfield(L, -2, bytes(key));
			}
		}
	}

	function read(index, json = false, depth = 0) {
		if (depth > 256) throw new Error('Lua reply or JSON nesting exceeds the mock limit');
		const i = lua.lua_absindex(L, index);
		switch (lua.lua_type(L, i)) {
			case lua.LUA_TSTRING: return lua.lua_tojsstring(L, i);
			case lua.LUA_TNUMBER: return json ? lua.lua_tonumber(L, i) : Math.trunc(lua.lua_tonumber(L, i));
			case lua.LUA_TBOOLEAN: return json ? lua.lua_toboolean(L, i) : lua.lua_toboolean(L, i) ? 1 : null;
			case lua.LUA_TTABLE: break;
			default: return null;
		}
		if (json) {
			const entries = [];
			let array = true;
			let max = 0;
			lua.lua_pushnil(L);
			while (lua.lua_next(L, i)) {
				const numeric = lua.lua_type(L, -2) === lua.LUA_TNUMBER;
				const key = numeric ? lua.lua_tonumber(L, -2) : lua.lua_tojsstring(L, -2);
				array = array && numeric && Number.isInteger(key) && key > 0;
				if (numeric) max = Math.max(max, key);
				entries.push([key, read(-1, true, depth + 1)]);
				lua.lua_pop(L, 1);
			}
			if (!array || entries.length === 0 || max !== entries.length) return Object.fromEntries(entries);
			const values = [];
			for (const [key, item] of entries) values[key - 1] = item;
			return values;
		}
		for (const key of ['err', 'ok']) {
			lua.lua_getfield(L, i, bytes(key));
			const value = lua.lua_type(L, -1) === lua.LUA_TSTRING ? lua.lua_tojsstring(L, -1) : null;
			lua.lua_pop(L, 1);
			if (value !== null) {
				if (key === 'err') throw new Error(value);
				return value;
			}
		}
		const values = [];
		for (let n = 1; ; n++) {
			lua.lua_rawgeti(L, i, n);
			if (lua.lua_isnil(L, -1)) { lua.lua_pop(L, 1); return values; }
			values.push(read(-1, false, depth + 1));
			lua.lua_pop(L, 1);
		}
	}

	function expose(name, callback) {
		lua.lua_pushcfunction(L, () => {
			try { callback(); return 1; }
			catch (error) { lua.lua_pushstring(L, bytes(error.message)); return lua.lua_error(L); }
		});
		lua.lua_setglobal(L, bytes(name));
	}

	expose('_command', () => {
		if (registering) throw new Error('ERR Redis commands are unavailable during library registration');
		const args = [];
		for (let i = 1; i <= lua.lua_gettop(L); i++) {
			const type = lua.lua_type(L, i);
			if (type !== lua.LUA_TNUMBER && type !== lua.LUA_TSTRING) throw new Error('ERR Lua redis lib command arguments must be strings or integers');
			args.push(type === lua.LUA_TNUMBER ? String(lua.lua_tonumber(L, i)) : lua.lua_tojsstring(L, i));
		}
		push(command(args.shift().toLowerCase(), args));
	});
	// Redis cjson rejects lone surrogate escapes (including in object keys)
	// and writes doubles with 14 significant digits. Decoding keeps all digits.
	expose('_decode', () => push(JSON.parse(lua.lua_tojsstring(L, 1), (key, value) => {
		if (!key.isWellFormed() || (typeof value === 'string' && !value.isWellFormed())) {
			throw new Error('Expected value but found invalid unicode escape code');
		}
		return value;
	}), true));
	expose('_encode', () => push(JSON.stringify(read(1, true), (_, value) =>
		typeof value === 'number' ? Number(value.toPrecision(14)) : value).replace(/\x7f/g, '\\u007f')));
	expose('_sha1', () => push(createHash('sha1').update(lua.lua_tojsstring(L, 1)).digest('hex')));
	lua.lua_pushlightuserdata(L, jsonNull);
	lua.lua_setglobal(L, bytes('_null'));

	function check(status) {
		if (status !== lua.LUA_OK) throw new Error(lua.lua_tojsstring(L, -1) ?? 'Lua execution failed');
	}

	// Redis Lua 5.1 uses double arithmetic. Fengari also has 32-bit integers,
	// so normalize parsed numbers before expressions such as TIME * 1000.
	check(lauxlib.luaL_dostring(L, bytes(`
		dofile, loadfile, print = nil, nil, nil
		local original = tonumber
		tonumber = function(v, base) local n = original(v, base); if n then return n + 0.0 end end
		local rawUnpack = table.unpack
		unpack = function(t, i, j)
			local first = i or 1
			local last = j or #t
			if last - first + 1 > 7999 then error('too many results to unpack') end
			return rawUnpack(t, first, last)
		end
		-- The paging index uses the binary representation of a Redis double.
		struct = {pack = function(format, value)
			if format ~= '>d' then error('unsupported Redis struct format') end
			return string.pack('>d', value)
		end}
		cjson = {decode = _decode, encode = _encode, null = _null}
		redis = {
			call = _command, sha1hex = _sha1, error_reply = function(e) return {err = e} end,
			status_reply = function(s) return {ok = s} end,
			pcall = function(...) local ok, r = pcall(_command, ...); if ok then return r else return {err = r} end end
		}
	`)));

	function compile(source) {
		let ref = compiled.get(source);
		if (ref !== undefined) return ref;
		const base = lua.lua_gettop(L);
		try {
			check(lauxlib.luaL_loadstring(L, bytes('return function(KEYS, ARGV)\n' + source + '\nend')));
			check(lua.lua_pcall(L, 0, 1, 0));
			ref = lauxlib.luaL_ref(L, lua.LUA_REGISTRYINDEX);
			compiled.set(source, ref);
			return ref;
		} finally { lua.lua_settop(L, base); }
	}

	function call(ref, keys, args) {
		const base = lua.lua_gettop(L);
		try {
			lua.lua_rawgeti(L, lua.LUA_REGISTRYINDEX, ref);
			push(keys.map(String));
			push(args.map(String));
			check(lua.lua_pcall(L, 2, 1, 0));
			return read(-1);
		} finally { lua.lua_settop(L, base); }
	}

	// Functions share the Lua chunk's local variables. A failed replacement
	// disposes only its new closures and leaves the prior library callable.
	function library(source) {
		const base = lua.lua_gettop(L);
		const refs = new Map();
		const close = () => {
			for (const ref of refs.values()) lauxlib.luaL_unref(L, lua.LUA_REGISTRYINDEX, ref);
			refs.clear();
		};
		function register() {
			const name = lua.lua_tojsstring(L, 1);
			if (!name || !lua.lua_isfunction(L, 2) || refs.has(name)) {
				lua.lua_pushstring(L, bytes('ERR invalid function registration'));
				return lua.lua_error(L);
			}
			lua.lua_pushvalue(L, 2);
			refs.set(name, lauxlib.luaL_ref(L, lua.LUA_REGISTRYINDEX));
			return 0;
		}
		try {
			registering = true;
			lua.lua_getglobal(L, bytes('redis'));
			lua.lua_pushcfunction(L, register);
			lua.lua_setfield(L, -2, bytes('register_function'));
			check(lauxlib.luaL_loadstring(L, bytes(source.replace(/^#![^\n]*\n?/, ''))));
			check(lua.lua_pcall(L, 0, 0, 0));
			return { functions: new Map([...refs].map(([name, ref]) => [name, (keys, args) => call(ref, keys, args)])), close };
		} catch (error) {
			close();
			throw error;
		} finally {
			registering = false;
			lua.lua_settop(L, base);
			lua.lua_getglobal(L, bytes('redis'));
			lua.lua_pushnil(L);
			lua.lua_setfield(L, -2, bytes('register_function'));
			lua.lua_pop(L, 1);
		}
	}
	return {
		compile, library,
		evaluate: (source, keys, args) => call(compile(source), keys, args),
		flush() {
			for (const ref of compiled.values()) lauxlib.luaL_unref(L, lua.LUA_REGISTRYINDEX, ref);
			compiled.clear();
		}
	};
}

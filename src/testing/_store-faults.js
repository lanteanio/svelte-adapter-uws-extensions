import { randomU32 } from '../shared/runtime.js';

/** Marker symbol on errors created by a DISCONNECT fault so pipeline.exec() can reject the whole batch. */
export const DISCONNECT_FAULT = Symbol('svti.mock.disconnect-fault');

const REDIS_WRITE_COMMANDS = new Set([
	'set', 'incr', 'incrby', 'del', 'rename', 'unlink',
	'expire', 'pexpire', 'pexpireat', 'persist',
	'zadd', 'zincrby', 'zremrangebyrank', 'zremrangebyscore', 'zrem',
	'xadd', 'xdel',
	'hset', 'hmset', 'hdel', 'hincrby', 'hexpire', 'hpexpire',
	'eval', 'evalsha', 'fcall', 'function', 'script'
]);

// Commands that reclaim or expire memory rather than allocate it; real Redis
// allows these under maxmemory OOM (no denyoom flag) while still refusing them
// on a READONLY replica.
const REDIS_OOM_EXEMPT_WRITES = new Set([
	'del', 'unlink',
	'expire', 'pexpire', 'pexpireat',
	'zrem', 'zremrangebyrank', 'zremrangebyscore',
	'xdel',
	'hdel', 'hexpire', 'hpexpire'
]);

const REDIS_CLEANUP_COMMANDS = new Set([
	'unsubscribe', 'punsubscribe', 'sunsubscribe', 'quit', 'disconnect'
]);

const REDIS_FAULT_KINDS = Object.freeze({
	READONLY: 'READONLY',
	OOM: 'OOM',
	NOSCRIPT: 'NOSCRIPT',
	DISCONNECT: 'DISCONNECT'
});

const PG_FAULT_KINDS = Object.freeze({
	'40001': '40001',
	SERIALIZATION: '40001',
	'40P01': '40P01',
	DEADLOCK: '40P01',
	DISCONNECT: 'DISCONNECT',
	'57P01': '57P01',
	'57P03': '57P03'
});

const PG_DISCONNECT_KINDS = new Set(['DISCONNECT', '57P01', '57P03']);

/** True when `error` represents a Redis connection disconnect fault. */
export function isRedisDisconnectError(error) {
	return Boolean(error && (error[DISCONNECT_FAULT] || error.code === 'ECONNRESET'));
}

function validateProbability(name, value) {
	if (value === undefined) return 0;
	if (typeof value !== 'number' || Number.isNaN(value) || value < 0 || value > 1) {
		throw new RangeError(`store faults: "${name}" probability must be a number in [0, 1]`);
	}
	return value;
}

function validateCount(value) {
	if (value === undefined) return 1;
	if (value === Infinity) return Infinity;
	if (typeof value !== 'number' || !Number.isInteger(value) || value < 1) {
		throw new RangeError('store faults: "count" must be a positive integer or Infinity');
	}
	return value;
}

function validateAfter(value) {
	if (value === undefined) return 0;
	if (typeof value !== 'number' || !Number.isInteger(value) || value < 0) {
		throw new RangeError('store faults: "after" must be a non-negative integer');
	}
	return value;
}

function makeRngFloat(faultRng) {
	if (faultRng === undefined || faultRng === null) {
		return () => randomU32() / 0x100000000;
	}
	if (typeof faultRng.float === 'function') return () => faultRng.float();
	if (typeof faultRng.u32 === 'function') return () => faultRng.u32() / 0x100000000;
	throw new TypeError('store faults: faultRng must provide a float() or u32() function');
}

function snapshotByKind(map) {
	const out = {};
	for (const [k, v] of Object.entries(map)) {
		Object.defineProperty(out, k, { value: v, enumerable: true, writable: true, configurable: true });
	}
	return out;
}

function buildRedisError(kind) {
	switch (kind) {
		case 'READONLY':
			return Object.assign(new Error("READONLY You can't write against a read only replica."), { name: 'ReplyError' });
		case 'OOM':
			return Object.assign(new Error("OOM command not allowed when used memory > 'maxmemory'."), { name: 'ReplyError' });
		case 'NOSCRIPT':
			return Object.assign(new Error('NOSCRIPT No matching script. Please use EVAL.'), { name: 'ReplyError' });
		case 'DISCONNECT':
			return Object.assign(new Error('Connection is closed.'), { code: 'ECONNRESET', [DISCONNECT_FAULT]: true });
		default:
			throw new RangeError(`mockRedisClient: unknown fault kind "${kind}"`);
	}
}

function normalizeRedisKind(kind) {
	if (kind instanceof Error) return { kind: 'CUSTOM', error: kind, isDisconnect: isRedisDisconnectError(kind) };
	if (typeof kind !== 'string') {
		throw new TypeError('mockRedisClient: fault kind must be a fault name string or Error instance');
	}
	const canonical = REDIS_FAULT_KINDS[kind.trim().toUpperCase()];
	if (!canonical) {
		throw new RangeError(`mockRedisClient: unknown fault kind "${kind}" (expected READONLY, OOM, NOSCRIPT, or DISCONNECT)`);
	}
	return { kind: canonical, error: null, isDisconnect: canonical === 'DISCONNECT' };
}

function compileRedisMatcher(filter) {
	if (filter === undefined || filter === null) return null;
	if (typeof filter === 'function') return filter;
	if (Array.isArray(filter)) {
		const set = new Set(filter.map((c) => String(c).toLowerCase()));
		return (cmd) => set.has(cmd);
	}
	throw new TypeError('mockRedisClient: fault command filter must be an array of command names or a predicate');
}

function normalizeRedisConfig(config) {
	if (config === undefined || config === null) return null;
	if (typeof config === 'function') {
		return { inject: config, match: null, readonly: 0, oom: 0, noscript: 0, disconnect: 0 };
	}
	if (typeof config !== 'object') {
		throw new TypeError('mockRedisClient: commandFaults must be an object, function, or null');
	}
	const readonly = validateProbability('readonly', config.readonly);
	const oom = validateProbability('oom', config.oom);
	const noscript = validateProbability('noscript', config.noscript);
	const disconnect = validateProbability('disconnect', config.disconnect);
	const match = compileRedisMatcher(config.match);
	const inject = typeof config.inject === 'function' ? config.inject : null;
	if (config.inject !== undefined && !inject) {
		throw new TypeError('mockRedisClient: commandFaults.inject must be a function');
	}
	if (!inject && readonly === 0 && oom === 0 && noscript === 0 && disconnect === 0) return null;
	return { inject, match, readonly, oom, noscript, disconnect };
}

function isRedisReadOnlySubcommand(cmd, args) {
	if (cmd === 'function') return String(args?.[0] ?? '').toUpperCase() === 'LIST';
	if (cmd === 'script') return String(args?.[0] ?? '').toUpperCase() === 'EXISTS';
	return false;
}

/**
 * Deterministic command fault controller for `mockRedisClient`.
 *
 * Zero overhead when no faults are active: a single empty check returns null
 * without reading the RNG. Probabilistic draws use `faultRng` when supplied or
 * fall back to the injectable runtime seam (`randomU32`).
 *
 * @param {any} initialConfig
 * @param {any} faultRng
 * @param {(cmd: string) => boolean} isDefinedCommand
 */
export function createRedisFaultController(initialConfig, faultRng, isDefinedCommand) {
	const nextFloat = makeRngFloat(faultRng);
	/** @type {Array<{ kind: string, error: Error | null, isDisconnect: boolean, remaining: number, skip: number, matcher: ((cmd: string, args: unknown[]) => boolean) | null }>} */
	const queue = [];
	let activeConfig = normalizeRedisConfig(initialConfig);
	let injected = 0;
	/** @type {Record<string, number>} */
	const byKind = Object.create(null);

	function record(kind) {
		injected++;
		byKind[kind] = (byKind[kind] || 0) + 1;
	}

	function isWrite(cmd, args) {
		return (REDIS_WRITE_COMMANDS.has(cmd) || isDefinedCommand(cmd)) && !isRedisReadOnlySubcommand(cmd, args);
	}

	function isOomEligible(cmd, args) {
		return isWrite(cmd, args) && !REDIS_OOM_EXEMPT_WRITES.has(cmd);
	}

	function isScript(cmd) {
		return cmd === 'evalsha' || isDefinedCommand(cmd);
	}

	function defaultMatches(kind, cmd, args) {
		if (kind === 'READONLY') return isWrite(cmd, args);
		if (kind === 'OOM') return isOomEligible(cmd, args);
		if (kind === 'NOSCRIPT') return isScript(cmd);
		return !REDIS_CLEANUP_COMMANDS.has(cmd);
	}

	function injectFault(spec) {
		if (spec instanceof Error || typeof spec === 'string') {
			const norm = normalizeRedisKind(spec);
			queue.push({ ...norm, remaining: 1, skip: 0, matcher: null });
			return;
		}
		if (!spec || typeof spec !== 'object') {
			throw new TypeError('mockRedisClient: _injectFault expects a fault kind, Error, or rule object');
		}
		const norm = normalizeRedisKind(spec.kind);
		const remaining = validateCount(spec.count);
		const skip = validateAfter(spec.after);
		const matcher = compileRedisMatcher(spec.commands);
		queue.push({ ...norm, remaining, skip, matcher });
	}

	function setConfig(config) {
		activeConfig = normalizeRedisConfig(config);
	}

	function clear() {
		queue.length = 0;
		activeConfig = null;
	}

	function resetStats() {
		injected = 0;
		for (const k of Object.keys(byKind)) delete byKind[k];
	}

	function stats() {
		return { injected, byKind: snapshotByKind(byKind) };
	}

	function check(command, args) {
		if (queue.length === 0 && activeConfig === null) return null;
		const cmd = String(command).toLowerCase();

		for (let i = 0; i < queue.length; i++) {
			const rule = queue[i];
			const matches = rule.matcher ? rule.matcher(cmd, args) : defaultMatches(rule.kind, cmd, args);
			if (!matches) continue;
			if (rule.skip > 0) {
				rule.skip--;
				continue;
			}
			if (rule.remaining !== Infinity) {
				rule.remaining--;
				if (rule.remaining <= 0) queue.splice(i, 1);
			}
			const error = rule.error || buildRedisError(rule.kind);
			record(rule.kind);
			return { error, kind: rule.kind, isDisconnect: rule.isDisconnect };
		}

		if (activeConfig === null) return null;
		if (activeConfig.match && !activeConfig.match(cmd, args)) return null;

		if (activeConfig.inject) {
			const custom = activeConfig.inject(cmd, args);
			if (custom instanceof Error) {
				const isDisconnect = isRedisDisconnectError(custom);
				record('CUSTOM');
				return { error: custom, kind: 'CUSTOM', isDisconnect };
			}
		}

		if (activeConfig.disconnect > 0 && !REDIS_CLEANUP_COMMANDS.has(cmd) && nextFloat() < activeConfig.disconnect) {
			record('DISCONNECT');
			return { error: buildRedisError('DISCONNECT'), kind: 'DISCONNECT', isDisconnect: true };
		}
		if (activeConfig.readonly > 0 && isWrite(cmd, args) && nextFloat() < activeConfig.readonly) {
			record('READONLY');
			return { error: buildRedisError('READONLY'), kind: 'READONLY', isDisconnect: false };
		}
		if (activeConfig.oom > 0 && isOomEligible(cmd, args) && nextFloat() < activeConfig.oom) {
			record('OOM');
			return { error: buildRedisError('OOM'), kind: 'OOM', isDisconnect: false };
		}
		if (activeConfig.noscript > 0 && isScript(cmd) && nextFloat() < activeConfig.noscript) {
			record('NOSCRIPT');
			return { error: buildRedisError('NOSCRIPT'), kind: 'NOSCRIPT', isDisconnect: false };
		}
		return null;
	}

	return { injectFault, setConfig, clear, resetStats, stats, check };
}

/** True when `sql` begins a Postgres transaction block. */
export function isPgBeginSql(sql) {
	return /^BEGIN(?:\s+(?:WORK|TRANSACTION|ISOLATION\s+LEVEL\b|READ\s+(?:WRITE|ONLY)|(?:NOT\s+)?DEFERRABLE).*)?;?$/i.test(sql);
}

/** True when `sql` commits a Postgres transaction block. */
export function isPgCommitSql(sql) {
	return /^(?:COMMIT|END)(?:\s+(?:WORK|TRANSACTION))?(?:\s+AND\s+(?:NO\s+)?CHAIN)?;?$/i.test(sql);
}

/** True when `sql` rolls back to a savepoint (keeps the enclosing transaction open). */
export function isPgRollbackToSavepointSql(sql) {
	return /^ROLLBACK(?:\s+(?:WORK|TRANSACTION))?\s+TO(?:\s+SAVEPOINT)?\s+\S+;?$/i.test(sql);
}

/** True when `sql` rolls back an entire Postgres transaction block. */
export function isPgRollbackSql(sql) {
	return /^ROLLBACK(?:\s+(?:WORK|TRANSACTION))?(?:\s+AND\s+(?:NO\s+)?CHAIN)?;?$/i.test(sql);
}

function pgError(message, code, pgLevel, isDisconnect = false) {
	const err = new Error(message);
	err.code = code;
	if (pgLevel) err.severity = pgLevel;
	if (isDisconnect) err[DISCONNECT_FAULT] = true;
	return err;
}

function buildPgError(kind) {
	switch (kind) {
		case '40001':
			return pgError('could not serialize access due to concurrent update', '40001', 'ERROR');
		case '40P01':
			return pgError('deadlock detected', '40P01', 'ERROR');
		case 'DISCONNECT':
			return pgError('Connection terminated unexpectedly', 'ECONNRESET', null, true);
		case '57P01':
			return pgError('terminating connection due to administrator command', '57P01', 'FATAL', true);
		case '57P03':
			return pgError('the database system is starting up', '57P03', 'FATAL', true);
		default:
			throw new RangeError(`mockPgClient: unknown fault kind "${kind}"`);
	}
}

function normalizePgKind(kind) {
	if (kind instanceof Error) {
		const isDisconnect = Boolean(kind[DISCONNECT_FAULT] || kind.code === 'ECONNRESET' || kind.code === '57P01' || kind.code === '57P03');
		return { kind: typeof kind.code === 'string' && kind.code ? kind.code : 'CUSTOM', error: kind, isDisconnect };
	}
	if (typeof kind !== 'string') {
		throw new TypeError('mockPgClient: fault kind must be a SQLSTATE/fault name string or Error instance');
	}
	const canonical = PG_FAULT_KINDS[kind.trim().toUpperCase()];
	if (!canonical) {
		throw new RangeError(`mockPgClient: unknown fault kind "${kind}" (expected 40001, 40P01, DISCONNECT, 57P01, or 57P03)`);
	}
	return { kind: canonical, error: null, isDisconnect: PG_DISCONNECT_KINDS.has(canonical) };
}

function compilePgMatcher(filter) {
	if (filter === undefined || filter === null) return null;
	if (typeof filter === 'function') return filter;
	if (typeof filter === 'string') return (sql) => sql.includes(filter);
	if (filter instanceof RegExp) {
		const flags = filter.flags.replace(/[gy]/g, '');
		const re = flags === filter.flags ? filter : new RegExp(filter.source, flags);
		return (sql) => re.test(sql);
	}
	throw new TypeError('mockPgClient: fault match filter must be a string, RegExp, or predicate');
}

function normalizePgConfig(config) {
	if (config === undefined || config === null) return null;
	if (typeof config === 'function') {
		return { inject: config, match: null, serialization: 0, deadlock: 0, disconnect: 0 };
	}
	if (typeof config !== 'object') {
		throw new TypeError('mockPgClient: queryFaults must be an object, function, or null');
	}
	const serialization = validateProbability('serialization', config.serialization);
	const deadlock = validateProbability('deadlock', config.deadlock);
	const disconnect = validateProbability('disconnect', config.disconnect);
	const match = compilePgMatcher(config.match);
	const inject = typeof config.inject === 'function' ? config.inject : null;
	if (config.inject !== undefined && !inject) {
		throw new TypeError('mockPgClient: queryFaults.inject must be a function');
	}
	if (!inject && serialization === 0 && deadlock === 0 && disconnect === 0) return null;
	return { inject, match, serialization, deadlock, disconnect };
}

function isPgCleanupOrProbe(sql, values) {
	if (isPgRollbackSql(sql) || isPgRollbackToSavepointSql(sql) || /^UNLISTEN\b/i.test(sql)) return true;
	if (sql.includes('svti_notify_probe_')) return true;
	return Array.isArray(values) && typeof values[0] === 'string' && values[0].includes('svti_notify_probe_');
}

function isPgDdlOrBegin(sql) {
	return isPgBeginSql(sql) || /^(?:CREATE|ALTER)\b/i.test(sql);
}

function isPgMutatingOrLocking(sql) {
	return /^(?:INSERT|UPDATE|DELETE|WITH)\b/i.test(sql)
		|| /\bFOR\s+UPDATE\b/i.test(sql)
		|| /pg_(?:try_)?advisory_(?:xact_)?lock(?:_shared)?\b/i.test(sql);
}

/**
 * Deterministic query fault controller for `mockPgClient`.
 *
 * Models SQLSTATE 40001 (serialization failure), 40P01 (deadlock detected),
 * connection disconnects (ECONNRESET / 57P01 / 57P03), and custom errors.
 * Zero overhead when no faults are active.
 *
 * @param {any} initialConfig
 * @param {any} faultRng
 */
export function createPgFaultController(initialConfig, faultRng) {
	const nextFloat = makeRngFloat(faultRng);
	/** @type {Array<{ kind: string, error: Error | null, isDisconnect: boolean, remaining: number, skip: number, matcher: ((sql: string, values: unknown[], ctx: { connId: number, inTx: boolean }) => boolean) | null }>} */
	const queue = [];
	let activeConfig = normalizePgConfig(initialConfig);
	let injected = 0;
	/** @type {Record<string, number>} */
	const byKind = Object.create(null);

	function record(kind) {
		injected++;
		byKind[kind] = (byKind[kind] || 0) + 1;
	}

	function defaultMatches(kind, sql, values) {
		if (isPgCleanupOrProbe(sql, values)) return false;
		if (kind === '40001') return !isPgDdlOrBegin(sql);
		if (kind === '40P01') return isPgMutatingOrLocking(sql);
		return true;
	}

	function injectFault(spec) {
		if (spec instanceof Error || typeof spec === 'string') {
			const norm = normalizePgKind(spec);
			queue.push({ ...norm, remaining: 1, skip: 0, matcher: null });
			return;
		}
		if (!spec || typeof spec !== 'object') {
			throw new TypeError('mockPgClient: _injectFault expects a fault kind, Error, or rule object');
		}
		const norm = normalizePgKind(spec.kind);
		const remaining = validateCount(spec.count);
		const skip = validateAfter(spec.after);
		const matcher = compilePgMatcher(spec.match);
		queue.push({ ...norm, remaining, skip, matcher });
	}

	function setConfig(config) {
		activeConfig = normalizePgConfig(config);
	}

	function clear() {
		queue.length = 0;
		activeConfig = null;
	}

	function resetStats() {
		injected = 0;
		for (const k of Object.keys(byKind)) delete byKind[k];
	}

	function stats() {
		return { injected, byKind: snapshotByKind(byKind) };
	}

	function check(sql, values, ctx) {
		if (queue.length === 0 && activeConfig === null) return null;

		for (let i = 0; i < queue.length; i++) {
			const rule = queue[i];
			const matches = rule.matcher ? rule.matcher(sql, values, ctx) : defaultMatches(rule.kind, sql, values);
			if (!matches) continue;
			if (rule.skip > 0) {
				rule.skip--;
				continue;
			}
			if (rule.remaining !== Infinity) {
				rule.remaining--;
				if (rule.remaining <= 0) queue.splice(i, 1);
			}
			const error = rule.error || buildPgError(rule.kind);
			record(rule.kind);
			return { error, kind: rule.kind, isDisconnect: rule.isDisconnect };
		}

		if (activeConfig === null) return null;
		if (activeConfig.match && !activeConfig.match(sql, values, ctx)) return null;

		if (activeConfig.inject) {
			const custom = activeConfig.inject(sql, values, ctx);
			if (custom instanceof Error) {
				const kind = typeof custom.code === 'string' && custom.code ? custom.code : 'CUSTOM';
				const isDisconnect = Boolean(custom[DISCONNECT_FAULT] || custom.code === 'ECONNRESET' || custom.code === '57P01' || custom.code === '57P03');
				record(kind);
				return { error: custom, kind, isDisconnect };
			}
		}

		if (isPgCleanupOrProbe(sql, values)) return null;
		if (activeConfig.disconnect > 0 && nextFloat() < activeConfig.disconnect) {
			record('DISCONNECT');
			return { error: buildPgError('DISCONNECT'), kind: 'DISCONNECT', isDisconnect: true };
		}
		if (activeConfig.serialization > 0 && !isPgDdlOrBegin(sql) && nextFloat() < activeConfig.serialization) {
			record('40001');
			return { error: buildPgError('40001'), kind: '40001', isDisconnect: false };
		}
		if (activeConfig.deadlock > 0 && isPgMutatingOrLocking(sql) && nextFloat() < activeConfig.deadlock) {
			record('40P01');
			return { error: buildPgError('40P01'), kind: '40P01', isDisconnect: false };
		}
		return null;
	}

	return { injectFault, setConfig, clear, resetStats, stats, check };
}

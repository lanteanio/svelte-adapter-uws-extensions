// Each observation runs in a fresh process. Set CURSOR_BENCH_ROUNDS,
// CURSOR_BENCH_ITERATIONS and CURSOR_BENCH_REDIS_URL to override the defaults.
// CURSOR_BENCH_AGED=1 keeps writing past a one-second cursor TTL before
// sampling, so each hash is older than its first erasure-state companion.
import { spawnSync } from 'node:child_process';
import { performance } from 'node:perf_hooks';
import { fileURLToPath } from 'node:url';
import Redis from 'ioredis';
import { ERASE_FIELD, SNAPSHOT_SCRIPT, erasureStateKey } from '../src/redis/cursor/erase.js';

const PARENT_SNAPSHOT_SCRIPT = `
-- CURSOR_SNAPSHOT_V1
local stored = 0
for first = 3, #ARGV, 256 do
  local last = math.min(first + 255, #ARGV)
  local markers = {}
  for i = first, last, 2 do markers[#markers + 1] = ARGV[1] .. ARGV[i] end
  local receipts = redis.call('HMGET', KEYS[1], unpack(markers))
  local hasReceipt = false
  for _, receipt in ipairs(receipts) do
    if receipt then hasReceipt = true; break end
  end
  if not hasReceipt then
    redis.call('HSET', KEYS[1], unpack(ARGV, first, last))
    stored = stored + #markers
  else
    local fields = {}
    for j, marker in ipairs(receipts) do
      local i = first + (j - 1) * 2
      local accept = not marker
      if marker then
        local ok, receipt = pcall(cjson.decode, marker)
        local erased = ok and type(receipt) == 'table' and tonumber(receipt.activation)
        if erased then
          local valid, entry = pcall(cjson.decode, ARGV[i + 1])
          local activation = valid and type(entry) == 'table' and tonumber(entry.activation)
          accept = activation and activation > erased
        end
      end
      if accept then
        fields[#fields + 1] = ARGV[i]
        fields[#fields + 1] = ARGV[i + 1]
      end
    end
    if #fields > 0 then
      redis.call('HSET', KEYS[1], unpack(fields))
      stored = stored + #fields / 2
    end
  end
end
if stored > 0 then redis.call('EXPIRE', KEYS[1], ARGV[2]) end
return stored
`;

const url = process.env.CURSOR_BENCH_REDIS_URL || 'redis://127.0.0.1:56379';
const aged = process.env.CURSOR_BENCH_AGED === '1';
const ttl = aged ? 1 : 60;
const scriptPath = fileURLToPath(import.meta.url);
const widths = [1, 8, 64];

function percentile(sorted, fraction) {
	return sorted[Math.min(sorted.length - 1, Math.floor(sorted.length * fraction))];
}

function distribution(values) {
	const sorted = [...values].sort((a, b) => a - b);
	return {
		p50: percentile(sorted, 0.5),
		p95: percentile(sorted, 0.95),
		p99: percentile(sorted, 0.99),
		mean: values.reduce((sum, value) => sum + value, 0) / values.length
	};
}

async function measure(mode, width, iterations) {
	const redis = new Redis(url, { lazyConnect: true });
	await redis.connect();
	redis.defineCommand('snapshotWrite', { lua: mode === 'companion' ? SNAPSHOT_SCRIPT : PARENT_SNAPSHOT_SCRIPT });
	const key = `bench:cursor:{snapshot:paired:${width}}`;
	const stateKey = mode === 'companion' ? erasureStateKey(key) : null;
	const fields = [];
	const args = [ERASE_FIELD, ttl];
	for (let i = 0; i < width; i++) {
		const field = `connection:${i}`, value = JSON.stringify({ user: 'mover', data: { x: i, y: i }, activation: 1, ts: 1 });
		fields.push(field, value);
		args.push(field, value);
	}
	const write = mode === 'unfenced'
		? () => redis.pipeline().hset(key, ...fields).expire(key, ttl).exec()
		: mode === 'parent'
			? () => redis.snapshotWrite(1, key, ...args)
			: () => redis.snapshotWrite(2, key, stateKey, ...args);
	try {
		if (aged) {
			const until = performance.now() + 1300;
			while (performance.now() < until) await write();
		} else {
			for (let i = 0; i < 200; i++) await write();
		}
		const samples = [];
		for (let i = 0; i < iterations; i++) {
			const started = performance.now();
			await write();
			samples.push((performance.now() - started) * 1000);
		}
		return distribution(samples);
	} finally {
		await redis.del(...(stateKey ? [key, stateKey] : [key]));
		await redis.quit();
	}
}

function runPaired(rounds, iterations) {
	const results = [];
	for (let round = 0; round < rounds; round++) {
		for (const width of widths) {
			const modes = round % 2 === 0
				? ['parent', 'companion', 'unfenced']
				: ['unfenced', 'companion', 'parent'];
			const row = { round: round + 1, width };
			for (const mode of modes) {
				const child = spawnSync(process.execPath, [scriptPath, '--measure', mode, String(width), String(iterations)], {
					cwd: new URL('..', import.meta.url),
					encoding: 'utf8',
					env: { ...process.env, CURSOR_BENCH_REDIS_URL: url }
				});
				if (child.status !== 0) throw new Error(child.stderr || child.stdout || `benchmark exited ${child.status}`);
				row[mode] = JSON.parse(child.stdout);
			}
			row.delta = (row.companion.p50 / row.parent.p50 - 1) * 100;
			row.unfencedDelta = (row.companion.p50 / row.unfenced.p50 - 1) * 100;
			results.push(row);
			console.log(JSON.stringify(row));
		}
	}
	console.log('Summary of round medians (microseconds):');
	for (const width of widths) {
		const rows = results.filter(row => row.width === width);
		const parent = distribution(rows.map(row => row.parent.p50));
		const companion = distribution(rows.map(row => row.companion.p50));
		const unfenced = distribution(rows.map(row => row.unfenced.p50));
		const delta = (companion.p50 / parent.p50 - 1) * 100;
		const unfencedDelta = (companion.p50 / unfenced.p50 - 1) * 100;
		console.log(JSON.stringify({ width, parent, companion, unfenced, medianDelta: delta, unfencedDelta }));
	}
}

const args = process.argv.slice(2);
if (args[0] === '--measure') {
	const result = await measure(args[1], Number(args[2]), Number(args[3]));
	process.stdout.write(JSON.stringify(result));
} else {
	runPaired(Number(process.env.CURSOR_BENCH_ROUNDS) || 14, Number(process.env.CURSOR_BENCH_ITERATIONS) || 1500);
}

// With keyBy 'ip', every address of one IPv6 network is one client, as in the
// adapter's built-in upgrade and preflight limits.

import { readFileSync } from 'node:fs';
import { describe, it, expect, beforeEach, vi } from 'vitest';
import { mockRedisClient } from '../helpers/mock-redis.js';
import { createRateLimit, createCompositeRateLimit } from '../../src/redis/ratelimit.js';
import { createUpgradeBucket, createLocalUpgradeBucket } from '../../src/redis/upgrade-bucket.js';
import { clientBucketKey } from '../../src/shared/client-ip.js';

const from = (ip) => ({ getUserData: () => ({ ip }) });
const LOGIN = { points: 5, interval: 900000 };
/** How many of `addresses` one call each gets through. */
const admitted = async (admit, addresses) => {
	let ok = 0;
	for (const address of addresses) if (await admit(address)) ok++;
	return ok;
};
const oneNetwork = Array.from({ length: 200 }, (_, i) => '2001:db8:1:2:' + (i + 1).toString(16) + '::' + (i + 9).toString(16));
const ipv4 = Array.from({ length: 200 }, (_, i) => '198.51.100.' + (i + 1));
const mapped = Array.from({ length: 200 }, (_, i) => '::ffff:203.0.113.' + (i + 1));
const nat64 = Array.from({ length: 200 }, (_, i) => '64:ff9b::c633:' + (i + 1).toString(16));

describe("keyBy 'ip' counts an IPv6 client by its network", () => {
	let client;
	beforeEach(() => {
		vi.restoreAllMocks();
		client = mockRedisClient('test:');
	});

	const doors = {
		'createRateLimit': () => {
			const limiter = createRateLimit(client, LOGIN);
			return async (address) => (await limiter.consume(from(address))).allowed;
		},
		'createRateLimit consumeKey': () => {
			const limiter = createRateLimit(client, LOGIN);
			return async (address) => (await limiter.consumeKey(address)).allowed;
		},
		'a composite dimension': () => {
			const limiter = createCompositeRateLimit(client, { dimensions: {
				address: { ...LOGIN, keyBy: 'ip' },
				all: { points: 100000, interval: 60000, keyBy: () => 'everyone' }
			} });
			return async (address) => (await limiter.consume(from(address))).allowed;
		},
		'createUpgradeBucket': () => {
			const bucket = createUpgradeBucket(client, { perMinute: 5 });
			return (address) => bucket.admit(address);
		},
		'createLocalUpgradeBucket': () => {
			const bucket = createLocalUpgradeBucket({ perMinute: 5 });
			return (address) => bucket.admit(address);
		}
	};

	for (const [name, door] of Object.entries(doors)) {
		it(`${name}: 200 addresses of one /64 share a budget of 5`, async () => {
			expect(await admitted(door(), oneNetwork)).toBe(5);
		});
		it(`${name}: IPv4, mapped IPv4 and NAT64 addresses keep a budget each`, async () => {
			expect(await admitted(door(), ipv4)).toBe(200);
			expect(await admitted(door(), mapped)).toBe(200);
			expect(await admitted(door(), nat64)).toBe(200);
		});
	}

	it('reset, ban and unban with a full address act on its network', async () => {
		const limiter = createRateLimit(client, LOGIN);
		const stored = () => client._hashes.get('test:v2:ratelimit:5/900000/0:[null,"2001:db8:1:2::"]');
		await limiter.ban('2001:db8:1:2::1', 60000);
		expect(Number(stored().get('bannedUntil'))).toBeGreaterThan(0);
		expect((await limiter.consume(from('2001:db8:1:2:aaaa::9'))).allowed).toBe(false);
		expect((await limiter.consume(from('2001:db8:1:3::1'))).allowed).toBe(true);
		await limiter.unban('[2001:db8:1:2::77]:443');
		expect(Number(stored()?.get('bannedUntil') ?? 0)).toBe(0);
		await limiter.reset('2001:db8:1:2:ffff::1');
		expect(stored()).toBeUndefined();
		expect((await limiter.consume(from('2001:db8:1:2::5'))).remaining).toBe(4);

		const composite = createCompositeRateLimit(client, { dimensions: {
			address: { ...LOGIN, keyBy: 'ip' },
			host: { ...LOGIN, keyBy: (ws) => ws.getUserData().ip }
		} });
		await composite.ban('address', '2001:db8:4:4::1', 60000);
		expect((await composite.consume(from('2001:db8:4:4:aaaa::9'))).tripped).toBe('address');
		await composite.unban('address', '2001:db8:4:4::2');
		await composite.reset('address', '2001:db8:4:4::3');
		expect((await composite.consume(from('2001:db8:4:4:aaaa::9'))).remaining).toEqual({ address: 4, host: 4 });

		const bucket = createUpgradeBucket(client, { perMinute: 1 });
		expect(await bucket.admit('2001:db8:9:9::1')).toBe(true);
		expect(await bucket.admit('2001:db8:9:9::2')).toBe(false);
		await bucket.reset('2001:db8:9:9::3');
		expect(await bucket.admit('2001:db8:9:9::4')).toBe(true);
	});

	it('leaves the keys of a keyBy function, and explicit keys of such a limiter, as they are', async () => {
		const limiter = createRateLimit(client, { ...LOGIN, keyBy: (ws) => ws.getUserData().ip });
		expect(await admitted(async (address) => (await limiter.consume(from(address))).allowed, oneNetwork)).toBe(200);
		await limiter.ban('2001:db8:1:2::1', 60000);
		expect((await limiter.consumeKey('2001:db8:1:2::2')).allowed).toBe(true);
	});

	it('keeps a key that is not an address whole, whatever its length', async () => {
		const limiter = createRateLimit(client, LOGIN);
		const long = 'k'.repeat(300);
		expect((await limiter.consumeKey(long + 'a')).remaining).toBe(4);
		expect((await limiter.consumeKey(long + 'b')).remaining).toBe(4);
		expect((await limiter.consumeKey('login:2001:db8:1:2::1')).remaining).toBe(4);
		expect((await limiter.consumeKey('login:2001:db8:1:2::2')).remaining).toBe(4);
	});

	it('does not parse a value that is too long to be an address', () => {
		const zone = (length) => 'FE80::1%' + 'A'.repeat(length - 8);
		expect(clientBucketKey(zone(128))).toBe(zone(128).toLowerCase());
		expect(clientBucketKey(zone(129))).toBe(zone(129));
	});

	it('gives the same answer for more addresses than it remembers', () => {
		const network = (i) => '2001:db8:' + (i >> 4).toString(16) + ':' + (i & 15).toString(16) + '::';
		for (let pass = 0; pass < 2; pass++) {
			for (let i = 0; i < 3000; i++) expect(clientBucketKey(network(i) + '9')).toBe(network(i));
		}
	});

	it('names every address of the shared list as the adapter does', () => {
		const list = JSON.parse(readFileSync(new URL('../fixtures/client-bucket-keys.json', import.meta.url), 'utf8'));
		expect(list.length).toBeGreaterThan(20);
		for (const [address, key] of list) expect([address, clientBucketKey(address)]).toEqual([address, key]);
	});
});

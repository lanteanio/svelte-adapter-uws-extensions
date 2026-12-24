/**
 * Client-address classification for the per-IP rate-limit proxy-collapse warning.
 *
 * A per-IP limiter keys on `userData.remoteAddress`, which the adapter resolves
 * from ADDRESS_HEADER / XFF_DEPTH. When the server sits behind an address-
 * rewriting proxy (a docker userland-proxy, an L4 load balancer, a non-XFF
 * proxy) and ADDRESS_HEADER is unset, every client arrives as the same gateway
 * address - so a per-IP bucket silently degrades into one shared global bucket.
 *
 * The keyed address being a loopback / private / link-local one while no proxy
 * header is configured is the signature of that collapse: a real internet
 * client never presents one. These helpers let a limiter emit a one-shot
 * diagnostic when it first rejects on such a key, the per-message counterpart to
 * the adapter's own upgrade-path warning. They are pure and run off the hot path
 * (once per limiter, on the first denial), so clarity wins over micro-tuning.
 *
 * @module svelte-adapter-uws-extensions/shared/client-ip
 */

import { parseIpLiteral } from './address.js';

// Longer than any address. An ADDRESS_HEADER value can be client text of any
// length, and this runs on every upgrade.
const MAX_ADDRESS_LEN = 128;

// Parsing an IPv6 address takes about 2 us and a limiter asks once for every
// message, so the last answers are kept. Emptied when full.
const MAX_REMEMBERED = 1024;
/** @type {Map<string, string>} */
const remembered = new Map();

/**
 * Classify a dotted-quad IPv4 string as loopback / private / link-local /
 * unspecified. Returns false for any routable (public) address or malformed
 * input.
 * @param {string} s
 * @returns {boolean}
 */
function isPrivateOrLoopbackV4(s) {
	const parts = s.split('.');
	if (parts.length !== 4) return false;
	const o = [];
	for (let i = 0; i < 4; i++) {
		// Reject non-numeric or out-of-range octets so a malformed string never
		// classifies as private by coincidence.
		if (!/^\d{1,3}$/.test(parts[i])) return false;
		const n = Number(parts[i]);
		if (n > 255) return false;
		o.push(n);
	}
	const [a, b] = o;
	if (a === 0) return true; // 0.0.0.0/8 - "this network" / unspecified
	if (a === 127) return true; // 127.0.0.0/8 - loopback
	if (a === 10) return true; // 10.0.0.0/8 - private
	if (a === 172 && b >= 16 && b <= 31) return true; // 172.16.0.0/12 - private
	if (a === 192 && b === 168) return true; // 192.168.0.0/16 - private
	if (a === 169 && b === 254) return true; // 169.254.0.0/16 - link-local
	return false;
}

/**
 * Classify a lowercased IPv6 string as loopback / unique-local / link-local /
 * unspecified. Returns false for global-unicast (public) addresses.
 * @param {string} s
 * @returns {boolean}
 */
function isPrivateOrLoopbackV6(s) {
	if (s === '::' || s === '::1') return true; // unspecified, loopback
	if (s.startsWith('fc') || s.startsWith('fd')) return true; // fc00::/7 - unique local
	// fe80::/10 - link-local (first hextet 0xfe80-0xfebf)
	if (s.startsWith('fe8') || s.startsWith('fe9') || s.startsWith('fea') || s.startsWith('feb')) return true;
	return false;
}

/**
 * True when `ip` is a loopback, private, link-local, or unspecified address -
 * or an unusable sentinel ('', 'unknown', a non-string). A routable public
 * address returns false. Used as the collapse signature for the proxy-collapse
 * warning, never to make a rate-limit decision.
 *
 * @param {unknown} ip
 * @returns {boolean}
 */
export function isPrivateOrLoopbackAddress(ip) {
	if (typeof ip !== 'string') return true; // no usable address -> collapse signature
	let addr = ip.trim().toLowerCase();
	if (addr === '' || addr === 'unknown') return true;

	// Strip an IPv6 zone id (fe80::1%eth0) and surrounding brackets ([::1]).
	const zone = addr.indexOf('%');
	if (zone !== -1) addr = addr.slice(0, zone);
	if (addr.startsWith('[') && addr.endsWith(']')) addr = addr.slice(1, -1);

	// IPv4-mapped / -compatible IPv6 (::ffff:127.0.0.1, ::127.0.0.1): classify by
	// the embedded dotted IPv4 tail.
	if (addr.startsWith('::ffff:') || addr.startsWith('::')) {
		const tail = addr.slice(addr.lastIndexOf(':') + 1);
		if (tail.includes('.')) return isPrivateOrLoopbackV4(tail);
	}

	if (addr.includes(':')) return isPrivateOrLoopbackV6(addr);
	return isPrivateOrLoopbackV4(addr);
}

/**
 * True when an ADDRESS_HEADER is configured in the environment - i.e. the
 * adapter is told which proxy header carries the real client IP. Matches the
 * unprefixed `ADDRESS_HEADER` and any adapter-envPrefix form (`*_ADDRESS_HEADER`)
 * so a custom `envPrefix` deploy is detected too. A blank value counts as unset.
 *
 * Read once at limiter creation (process env is fixed before the server starts),
 * never per request.
 *
 * @param {Record<string, string | undefined>} [env]
 * @returns {boolean}
 */
export function isAddressHeaderConfigured(env = process.env) {
	for (const name in env) {
		if (name === 'ADDRESS_HEADER' || name.endsWith('_ADDRESS_HEADER')) {
			const v = env[name];
			if (typeof v === 'string' && v.trim() !== '') return true;
		}
	}
	return false;
}

/**
 * The bucket one client address counts in: the rule of the adapter's
 * built-in upgrade and preflight limits, kept equal to it.
 *
 * A global IPv6 address counts as its /64 and a 6to4 address as its /48: that
 * is the smallest block a line or a server is given, and every address in it
 * is the same client. IPv4 (also IPv4-mapped IPv6, in any spelling) keeps
 * its dotted quad. NAT64, Teredo, link-local, zone-qualified and zero-prefix
 * addresses keep their full canonical form, because unrelated clients share
 * those prefixes. Brackets and a valid port are dropped. A value that is not
 * an address literal, or too long to be one, is returned unchanged.
 *
 * @param {string} value
 * @returns {string}
 */
export function clientBucketKey(value) {
	if (value.length > MAX_ADDRESS_LEN) return value;
	// Fast exit for bare IPv4 and opaque non-address tokens that carry neither
	// a colon (port / IPv6 separator) nor a leading bracket.
	if (value.indexOf(':') === -1 && value.charCodeAt(0) !== 91) return value;

	let key = remembered.get(value);
	if (key === undefined) {
		key = foldToPrefix(value);
		if (remembered.size >= MAX_REMEMBERED) remembered.clear();
		remembered.set(value, key);
	}
	return key;
}

/**
 * @param {string} value
 * @returns {string}
 */
function foldToPrefix(value) {
	const parsed = parseIpLiteral(value, true);
	if (parsed === null) return value;

	// IPv4 (including `a.b.c.d:port` and all IPv4-mapped IPv6 forms):
	// canonical dotted quad without port or brackets.
	if (parsed.family === 4) return parsed.canonical;

	// Zone-qualified IPv6 (`fe80::1%eth0`, `[fe80::1%eth0]:54321`,
	// `2001:db8:1:2::1%eth0`): keep canonical address + zone without port or
	// brackets, and never fold into a global /64 bucket.
	if (parsed.zone !== '') return parsed.canonical;

	const h = parsed.hextets;

	// A zero /64 (`::1`, `::`, IPv4-compatible forms) is not a routed
	// allocation prefix; keep the full canonical address (port/brackets stripped).
	if (h[0] === 0 && h[1] === 0 && h[2] === 0 && h[3] === 0) return parsed.canonical;

	// Prefixes where the /64 is SHARED BY UNRELATED CLIENTS, so folding merges
	// people who have nothing to do with each other:
	//
	// - NAT64 (`64:ff9b::/32`, RFC 6052 + the RFC 8215 local-use range): a
	//   server behind a translator sees EVERY IPv4 client as `64:ff9b::a.b.c.d`,
	//   so one bucket would hold the entire translated IPv4 internet and ten
	//   upgrades would lock out every IPv4 user of that deployment.
	// - Teredo (`2001::/32`): the /64 identifies the relay, not the host.
	// - Link-local (`fe80::/10`): one /64 for an entire LAN.
	//
	// Keep the full canonical address (port/brackets stripped) instead of /64.
	if (h[0] === 0x64 && h[1] === 0xff9b) return parsed.canonical;
	if (h[0] === 0x2001 && h[1] === 0) return parsed.canonical;
	if ((h[0] & 0xffc0) === 0xfe80) return parsed.canonical;

	// 6to4 gives one site `2002:V4ADDR::/48`. Folding only the ordinary /64
	// leaves that site 65,536 independently metered subnet buckets.
	if (h[0] === 0x2002) {
		return `${h[0].toString(16)}:${h[1].toString(16)}:${h[2].toString(16)}::`;
	}
	return `${h[0].toString(16)}:${h[1].toString(16)}:${h[2].toString(16)}:${h[3].toString(16)}::`;
}

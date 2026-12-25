// IP literal parsing, kept equal to `src/runtime/utils/address.js` of
// svelte-adapter-uws so both packages name one client alike.

/**
 * Parse four lowercase ASCII hex digits starting at `offset`, or -1.
 * @param {string} s
 * @param {number} offset
 * @returns {number}
 */
function parseHex4(s, offset) {
	let out = 0;
	for (let i = 0; i < 4; i++) {
		const c = s.charCodeAt(offset + i);
		let d;
		if (c >= 48 && c <= 57) d = c - 48;
		else if (c >= 97 && c <= 102) d = c - 87;
		else return -1;
		out = (out << 4) | d;
	}
	return out;
}

/**
 * Return true when `port` is a decimal TCP/UDP port number (0-65535).
 * @param {string} port
 * @returns {boolean}
 */
function isValidPort(port) {
	if (!/^\d{1,5}$/.test(port)) return false;
	return Number(port) <= 65535;
}

/**
 * Parse a canonical decimal IPv4 dotted quad (no leading zeros) into its
 * unsigned 32-bit integer value, or null if not valid IPv4.
 * @param {string} host
 * @returns {number | null}
 */
function parseIpv4(host) {
	if (!/^\d{1,3}(\.\d{1,3}){3}$/.test(host)) return null;
	const parts = host.split('.');
	let out = 0;
	for (let i = 0; i < 4; i++) {
		const octet = parts[i];
		if (octet.length > 1 && octet.charCodeAt(0) === 48) return null;
		const n = Number(octet);
		if (n > 255) return null;
		out = out * 256 + n;
	}
	return out;
}

/**
 * Format an unsigned 32-bit IPv4 integer as a canonical dotted quad.
 * @param {number} u32
 * @returns {string}
 */
function formatIpv4(u32) {
	return `${(u32 >>> 24) & 255}.${(u32 >>> 16) & 255}.${(u32 >>> 8) & 255}.${u32 & 255}`;
}

/**
 * Parse a lowercased, bracket- and zone-free IPv6 literal (with optional
 * embedded dotted-quad IPv4 tail) into its eight 16-bit hextets, or null
 * when malformed.
 * @param {string} host
 * @returns {number[] | null}
 */
function parseIpv6Hextets(host) {
	if (host.indexOf(':') === -1) return null;
	let head = host;
	/** @type {number[] | null} */
	let tailHextets = null;

	// Embedded IPv4 tail (e.g. ::ffff:1.2.3.4 or 64:ff9b::198.51.100.7)
	// stands in for the final two 16-bit groups.
	const lastColon = host.lastIndexOf(':');
	const last = host.slice(lastColon + 1);
	if (last.indexOf('.') !== -1) {
		const v4 = parseIpv4(last);
		if (v4 === null) return null;
		head = host.slice(0, lastColon + 1) + '0:0';
		tailHextets = [(v4 >>> 16) & 0xffff, v4 & 0xffff];
	}

	const parts = head.split('::');
	if (parts.length > 2) return null;
	const left = parts[0] ? parts[0].split(':') : [];
	const right = parts.length === 2 && parts[1] ? parts[1].split(':') : [];
	const missing = 8 - left.length - right.length;
	// RFC 4291: `::` must elide at least one 16-bit zero group.
	if (parts.length === 2 ? missing <= 0 : missing !== 0) return null;

	const groups = parts.length === 2
		? [...left, ...Array(missing).fill('0'), ...right]
		: left;
	if (groups.length !== 8) return null;

	/** @type {number[]} */
	const hextets = new Array(8);
	for (let i = 0; i < 8; i++) {
		const g = groups[i];
		if (!/^[0-9a-f]{1,4}$/.test(g)) return null;
		hextets[i] = parseInt(g, 16);
	}
	if (tailHextets !== null) {
		hextets[6] = tailHextets[0];
		hextets[7] = tailHextets[1];
	}
	return hextets;
}

/**
 * Return true when an 8-hextet IPv6 address is in the IPv4-mapped prefix
 * `::ffff:0:0/96`.
 * @param {number[]} hextets
 * @returns {boolean}
 */
function isIpv4MappedHextets(hextets) {
	return hextets[0] === 0 && hextets[1] === 0 && hextets[2] === 0 &&
		hextets[3] === 0 && hextets[4] === 0 && hextets[5] === 0xffff;
}

/**
 * Format an 8-hextet IPv6 address in RFC 5952 canonical compressed form:
 * lowercase minimal hex groups with the longest zero run of length >= 2
 * compressed to `::` (leftmost run wins ties).
 * @param {number[]} hextets
 * @returns {string}
 */
function formatCanonicalIpv6(hextets) {
	let bestStart = -1;
	let bestLen = 0;
	let curStart = -1;
	let curLen = 0;
	for (let i = 0; i < 8; i++) {
		if (hextets[i] === 0) {
			if (curStart === -1) curStart = i;
			curLen++;
			if (curLen > bestLen) {
				bestStart = curStart;
				bestLen = curLen;
			}
		} else {
			curStart = -1;
			curLen = 0;
		}
	}
	if (bestLen < 2) {
		return hextets.map((h) => h.toString(16)).join(':');
	}
	const left = hextets.slice(0, bestStart).map((h) => h.toString(16)).join(':');
	const right = hextets.slice(bestStart + bestLen).map((h) => h.toString(16)).join(':');
	return `${left}::${right}`;
}

/**
 * @typedef {{ family: 4, v4: number, canonical: string, mapped: boolean }} ParsedIpv4
 * @typedef {{ family: 6, hextets: number[], zone: string, canonical: string, mapped: false }} ParsedIpv6
 */

/**
 * Parse a lowercased IPv6 body (with optional `%zone`) into its canonical
 * representation, unwrapping IPv4-mapped IPv6 (`::ffff:0:0/96`) to canonical
 * dotted-quad IPv4. Rejects zone IDs on IPv4-mapped addresses.
 * @param {string} lower
 * @returns {ParsedIpv4 | ParsedIpv6 | null}
 */
function parseIpv6Body(lower) {
	const pct = lower.indexOf('%');
	let addr = lower;
	let zone = '';
	if (pct !== -1) {
		zone = lower.slice(pct + 1);
		if (!zone || !/^[0-9a-z_.~-]+$/.test(zone)) return null;
		addr = lower.slice(0, pct);
	}
	// Fast path for the expanded 39-character form uWS emits on dual-stack
	// listeners (`0000:0000:0000:0000:0000:ffff:xxxx:xxxx`).
	if (zone === '' && addr.length === 39 && addr.startsWith('0000:0000:0000:0000:0000:ffff:') && addr.charCodeAt(34) === 58) {
		const hi = parseHex4(addr, 30);
		const lo = parseHex4(addr, 35);
		if (hi !== -1 && lo !== -1) {
			const v4 = ((hi << 16) | lo) >>> 0;
			return { family: 4, v4, canonical: formatIpv4(v4), mapped: true };
		}
	}
	const hextets = parseIpv6Hextets(addr);
	if (hextets === null) return null;
	if (isIpv4MappedHextets(hextets)) {
		if (zone !== '') return null;
		const v4 = ((hextets[6] << 16) | hextets[7]) >>> 0;
		return { family: 4, v4, canonical: formatIpv4(v4), mapped: true };
	}
	const canonical = formatCanonicalIpv6(hextets);
	return { family: 6, hextets, zone, canonical: zone ? `${canonical}%${zone}` : canonical, mapped: false };
}

/**
 * Parse an IPv4, IPv6, or IPv4-mapped-IPv6 literal (optionally bracketed and
 * optionally carrying a trailing `:port` when `allowPort` is true) into its
 * canonical representation. All IPv4-mapped IPv6 spellings unwrap to canonical
 * dotted-quad IPv4 (`1.2.3.4`); pure IPv6 addresses normalize per RFC 5952.
 *
 * Returns null for malformed literals, non-address tokens, invalid ports,
 * brackets around non-IPv6 hosts, or zone IDs on IPv4 / IPv4-mapped forms.
 *
 * @param {string} input
 * @param {boolean} [allowPort]
 * @returns {ParsedIpv4 | ParsedIpv6 | null}
 */
export function parseIpLiteral(input, allowPort = true) {
	if (!input) return null;

	// Bracketed IPv6 literal, with or without `:port`.
	if (input.charCodeAt(0) === 91) {
		const end = input.indexOf(']');
		if (end === -1) return null;
		const suffix = input.slice(end + 1);
		if (suffix !== '') {
			if (!allowPort || suffix.charCodeAt(0) !== 58 || !isValidPort(suffix.slice(1))) return null;
		}
		return parseIpv6Body(input.slice(1, end).toLowerCase());
	}

	const colon = input.indexOf(':');
	// Bare IPv4 (no colons).
	if (colon === -1) {
		const v4 = parseIpv4(input);
		if (v4 === null) return null;
		return { family: 4, v4, canonical: formatIpv4(v4), mapped: false };
	}

	// Single colon: can only be `ipv4:port` (any valid IPv6 has >= 2 colons).
	if (input.indexOf(':', colon + 1) === -1) {
		if (!allowPort) return null;
		const host = input.slice(0, colon);
		const port = input.slice(colon + 1);
		if (!isValidPort(port)) return null;
		const v4 = parseIpv4(host);
		if (v4 === null) return null;
		return { family: 4, v4, canonical: formatIpv4(v4), mapped: false };
	}

	// Bare IPv6 (optionally with `%zone`).
	return parseIpv6Body(input.toLowerCase());
}

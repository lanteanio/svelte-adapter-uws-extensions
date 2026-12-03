/**
 * Construction-time option validation shared by every extension factory.
 *
 * The policy is the adapter's (`src/config-guards.js` in svelte-adapter-uws):
 *
 * - A key the factory does not read WARNS, once per distinct set of unknown
 *   keys, with the closest documented key when one is close enough to name.
 *   It never throws: an app pinning an older extensions version must still
 *   start with an options object that carries a newer version's key.
 * - A known key whose VALUE the factory cannot honor THROWS, naming the values
 *   it accepts. A misshaped value is not read as "use the default": most
 *   factories compare numbers with `>` or read flags with `=== true`, so a
 *   string or a negative number silently disables the bound it configures.
 * - `undefined` and `null` are both absent. Neither is judged here, and the
 *   options handed back to the factory leave a `null` out, so the factory
 *   applies its default exactly as for an omitted key.
 * - Errors are plain `Error`s, as the adapter's configuration guards and the
 *   factories' own checks throw.
 *
 * Keys the factory already judges itself are declared with `option.known`
 * so their established messages stay the ones users see. Refinements such as
 * `timerCeiling` add a bound those checks miss without taking the message
 * away from the values the factory already refuses.
 *
 * Internal - not a package export.
 *
 * @module svelte-adapter-uws-extensions/shared/options
 */

import { types } from 'node:util';
import { redactConnectionUrl } from './sensitive.js';

/**
 * Milliseconds ceiling of a Node timer delay. `setTimeout` / `setInterval`
 * store the delay in a signed 32-bit integer, and a larger delay overflows to
 * fire every millisecond - so an interval meant to slow a heartbeat or a
 * sampler down would instead run it in the tightest loop the event loop
 * allows.
 */
export const MAX_TIMER_INTERVAL_MS = 0x7fffffff;

/**
 * Distinct unknown-key sets already reported. A per-room or per-tenant
 * factory is constructed many times with the same options, and one typo must
 * not print one warning per construction. Bounded so that an app building
 * option keys dynamically cannot grow it without limit; when full it starts
 * over, which at worst repeats a warning.
 */
const warnedUnknownKeySets = new Set();
const MAX_WARNED_UNKNOWN_KEY_SETS = 256;

/** A double slash (or backslash pair) opens the authority of a URL. */
const AUTHORITY_START = /[/\\]{2}/;
/**
 * WHATWG special schemes (`http`, `https`, `ws`, `wss`, `ftp`, `file`) also
 * accept zero or one `/` or `\` before authority, and WHATWG strips `[\t\n\r]`
 * anywhere inside the scheme name or before `:` / `/` / `\`. Disjoint literal
 * anchors around each `[\t\n\r]*` keep matching strictly O(N).
 */
const URL_CTRL = '[\\t\\n\\r]*';
const SPECIAL_SCHEME_RE = new RegExp(
	`(?:^|[^a-z0-9+.-])(?:h${URL_CTRL}t${URL_CTRL}t${URL_CTRL}p(?:${URL_CTRL}s)?|w${URL_CTRL}s(?:${URL_CTRL}s)?|f${URL_CTRL}t${URL_CTRL}p|f${URL_CTRL}i${URL_CTRL}l${URL_CTRL}e)${URL_CTRL}:(?:${URL_CTRL}[/\\\\])?`,
	'i'
);

/**
 * Decode `\uXXXX` escapes (full 4-hex BMP, including non-ASCII whitespace such
 * as `\u2028`, `\u00a0`, `\ufeff`) in one O(N) pass WITHOUT collapsing `\\`,
 * `\/`, `\n`, `\r`, or `\t`, so literal WHATWG backslash URLs keep their
 * `[/\\]{2}` boundary alongside Unicode-escaped `?`/`#`/`@`.
 *
 * @param {string} text
 * @returns {string}
 */
function decodeUnicodeEscapesOnce(text) {
	if (!text.includes('\\u') && !text.includes('\\U')) return text;
	let out = '';
	for (let i = 0; i < text.length; i++) {
		if (text.charCodeAt(i) === 92 && i + 5 < text.length &&
			(text[i + 1] === 'u' || text[i + 1] === 'U')) {
			const hex = text.slice(i + 2, i + 6);
			if (/^[0-9a-fA-F]{4}$/.test(hex)) {
				out += String.fromCharCode(parseInt(hex, 16));
				i += 5;
				continue;
			}
		}
		out += text[i];
	}
	return out;
}

/**
 * Decode one layer of JSON string escapes (`\\`, `\/`, `\"`, `\b`, `\f`, `\n`,
 * `\r`, `\t`, and `\uXXXX`) in one strict O(N) pass (zero regex backtracking).
 *
 * @param {string} text
 * @returns {string}
 */
function decodeJsonEscapesOnce(text) {
	let out = '';
	let changed = false;
	for (let i = 0; i < text.length; i++) {
		if (text.charCodeAt(i) !== 92 || i + 1 >= text.length) {
			out += text[i];
			continue;
		}
		const next = text[i + 1];
		if (next === '\\' || next === '/' || next === '"') {
			out += next;
			i++;
			changed = true;
		} else if (next === 'b') { out += '\b'; i++; changed = true; }
		else if (next === 'f') { out += '\f'; i++; changed = true; }
		else if (next === 'n') { out += '\n'; i++; changed = true; }
		else if (next === 'r') { out += '\r'; i++; changed = true; }
		else if (next === 't') { out += '\t'; i++; changed = true; }
		else if ((next === 'u' || next === 'U') && i + 5 < text.length) {
			const hex = text.slice(i + 2, i + 6);
			if (/^[0-9a-fA-F]{4}$/.test(hex)) {
				out += String.fromCharCode(parseInt(hex, 16));
				i += 5;
				changed = true;
				continue;
			}
			out += '\\';
		} else {
			out += '\\';
		}
	}
	return changed ? out : text;
}

/** @param {string} rawKey */
function isQueryPasswordKey(rawKey) {
	const cleaned = rawKey.replace(/[\t\n\r]/g, '');
	try { return /^(?:password|pass|pwd)$/i.test(decodeURIComponent(cleaned.replace(/\+/g, ' '))); }
	catch { return false; }
}

/**
 * Scrub an active query DSN around its first `?`/`&`-delimited password
 * parameter (`password`, `pass`, `pwd`), removing both earlier parameters
 * (`?***&password=***`) and anything trailing after it. Probes all candidate
 * slots in one strictly O(N) `redactConnectionUrl` pass (substituting `___`
 * for each candidate value). When `fromRaw` is `true`, inspects raw pre-cut
 * text (neutralizing `@` to `_` in the probe so an embedded `:`..`@` cannot
 * swallow `&password=...`) and returns `null` if no active query password is
 * present.
 *
 * @param {string} after
 * @param {boolean} fromRaw
 * @returns {string | null}
 */
function trimAfterQueryMask(after, fromRaw) {
	const firstQuestion = after.indexOf('?');
	if (firstQuestion === -1 || after.indexOf('=', firstQuestion) === -1) return fromRaw ? null : after;
	/** @type {Array<{ delimPos: number, valStart: number, valEnd: number, probeEnd: number }>} */
	const candidates = [];
	let lastDelim = -1;
	let hasEq = false;
	let keyBuf = '';
	for (let i = firstQuestion; i < after.length; i++) {
		const ch = after.charCodeAt(i);
		if (ch === 63 || ch === 38) {
			lastDelim = i;
			hasEq = false;
			keyBuf = '';
		} else if (ch === 61) {
			if (!hasEq && lastDelim >= firstQuestion && keyBuf.length > 0 && keyBuf.length <= 32 && isQueryPasswordKey(keyBuf)) {
				let valStart = i + 1;
				while (valStart < after.length) {
					const vc = after.charCodeAt(valStart);
					if (vc !== 9 && vc !== 10 && vc !== 13) break;
					valStart++;
				}
				let valEnd = -1;
				if (fromRaw) {
					valEnd = valStart;
					while (valEnd < after.length) {
						const vc = after.charCodeAt(valEnd);
						if (vc === 38 || vc === 35 || vc === 63 || vc === 34 || vc === 39 || vc <= 32) break;
						valEnd++;
					}
					candidates.push({ delimPos: lastDelim, valStart, valEnd, probeEnd: 0 });
					i = valEnd - 1;
				} else {
					if (after.startsWith('***', valStart)) {
						valEnd = valStart + 3;
					} else if (valStart === after.length || /^[&#"'\s]/.test(after[valStart])) {
						valEnd = valStart;
					}
					if (valEnd !== -1 && (valEnd < after.length || lastDelim > firstQuestion)) {
						candidates.push({ delimPos: lastDelim, valStart, valEnd, probeEnd: 0 });
					}
				}
			}
			hasEq = true;
		} else if (ch !== 9 && ch !== 10 && ch !== 13) {
			if (keyBuf.length <= 32) keyBuf += after[i];
		}
	}
	if (candidates.length === 0) return fromRaw ? null : after;
	let probe = '';
	let cursor = 0;
	for (const c of candidates) {
		const seg = after.slice(cursor, c.valStart);
		probe += (fromRaw && seg.includes('@') ? seg.replaceAll('@', '_') : seg) + '___';
		c.probeEnd = probe.length;
		cursor = c.valEnd;
	}
	const tailSeg = after.slice(cursor);
	probe += fromRaw && tailSeg.includes('@') ? tailSeg.replaceAll('@', '_') : tailSeg;
	const probed = redactConnectionUrl(probe);
	if (probed === probe) return fromRaw ? null : after;
	let probeDiff = 0;
	const minLen = Math.min(probe.length, probed.length);
	while (probeDiff < minLen && probe.charCodeAt(probeDiff) === probed.charCodeAt(probeDiff)) probeDiff++;
	for (const c of candidates) {
		if (c.probeEnd > probeDiff) {
			if (c.delimPos === firstQuestion) return after.slice(0, c.valStart) + '***';
			const joiner = after[c.delimPos] === '?' ? '&' : after[c.delimPos];
			return after.slice(0, firstQuestion + 1) + '***' + joiner + after.slice(c.delimPos + 1, c.valStart) + '***';
		}
	}
	return fromRaw ? null : after;
}

/**
 * Map an index in control-stripped `scan` back to its exact index in `raw`.
 *
 * @param {string} raw
 * @param {number} scanIndex
 * @returns {number}
 */
function mapScanIndex(raw, scanIndex) {
	if (!/[\t\n\r]/.test(raw)) return scanIndex;
	let pos = 0;
	for (let i = 0; i < raw.length; i++) {
		const code = raw.charCodeAt(i);
		if (code === 9 || code === 10 || code === 13) continue;
		if (pos === scanIndex) return i;
		pos++;
	}
	return raw.length;
}

/**
 * Map an index in `raw` to its corresponding index in control-stripped `scan`.
 *
 * @param {string} raw
 * @param {number} rawIndex
 * @returns {number}
 */
function mapRawToScanIndex(raw, rawIndex) {
	if (!/[\t\n\r]/.test(raw)) return rawIndex;
	let pos = 0;
	for (let i = 0; i < rawIndex && i < raw.length; i++) {
		const code = raw.charCodeAt(i);
		if (code !== 9 && code !== 10 && code !== 13) pos++;
	}
	return pos;
}

/**
 * Find the earliest authority opening in `redacted` / `scan`: either `[/\\]{2}`
 * or a WHATWG special scheme with zero or one `/` or `\` (`http:`, `http:/`,
 * `http:\`, etc.), preserving raw `[\t\n\r]` token boundaries.
 *
 * @param {string} redacted
 * @param {string} scan
 * @returns {{ start: number, delimLen: number } | null}
 */
function findEarliestAuthority(redacted, scan) {
	const dbl = scan.search(AUTHORITY_START);
	let specialStart = -1;
	let specialLen = 0;
	const rawSpecial = SPECIAL_SCHEME_RE.exec(redacted);
	if (rawSpecial !== null) {
		const matched = rawSpecial[0];
		const lastChar = matched[matched.length - 1];
		const scanEnd = mapRawToScanIndex(redacted, rawSpecial.index + matched.length);
		if (lastChar === '/' || lastChar === '\\') {
			specialStart = scanEnd - 1;
			specialLen = 1;
		} else {
			specialStart = scanEnd;
			specialLen = 0;
		}
	}
	if (dbl === -1 && specialStart === -1) return null;
	if (dbl !== -1 && (specialStart === -1 || dbl <= specialStart)) {
		return { start: dbl, delimLen: 2 };
	}
	return { start: specialStart, delimLen: specialLen };
}

/**
 * Mask one concrete string view (raw or escape-decoded) without modifying
 * escapes beforehand so WHATWG backslash URLs keep their `[/\\]{2}` boundary.
 * Preserves raw `[\t\n\r]` control boundaries in untouched prefixes and tails
 * so subsequent escape-decoded passes still see them intact.
 *
 * @param {string} text
 * @returns {string}
 */
function maskRawView(text) {
	const scan = /[\t\n\r]/.test(text) ? text.replace(/[\t\n\r]/g, '') : text;
	const auth = findEarliestAuthority(text, scan);
	const start = auth === null ? -1 : auth.start;
	const delimLen = auth === null ? 0 : auth.delimLen;
	const firstColon = scan.indexOf(':');
	const lastAt = scan.lastIndexOf('@');
	const firstQuestion = text.indexOf('?');
	if (start !== -1 && (firstColon === -1 || start < firstColon || firstColon >= lastAt)) {
		const rawStart = mapScanIndex(text, start);
		if (firstQuestion !== -1 && firstQuestion < rawStart) {
			const queryMasked = trimAfterQueryMask(text, true);
			if (queryMasked !== null) return queryMasked;
		}
		const authority = start + delimLen;
		const hasUserinfo = lastAt >= authority;
		if (hasUserinfo && /[?#]/.test(scan.slice(authority, lastAt))) {
			return /** @type {string} */ (trimAfterQueryMask(redactConnectionUrl(text.slice(0, rawStart) + scan.slice(start, authority) + '***'), false));
		}
		const tail = scan.slice(hasUserinfo ? lastAt + 1 : authority);
		const query = tail.search(/[?#]/);
		if (!hasUserinfo && query === -1) return /** @type {string} */ (trimAfterQueryMask(redactConnectionUrl(text), false));
		const out = text.slice(0, rawStart) + scan.slice(start, authority) + (hasUserinfo ? '***@' : '');
		const keptTail = query === -1
			? text.slice(mapScanIndex(text, lastAt) + 1)
			: tail.slice(0, query + 1) + '***';
		return /** @type {string} */ (trimAfterQueryMask(redactConnectionUrl(out + keptTail), false));
	}
	if (firstColon !== -1 && firstColon < lastAt) {
		const leadingScheme = /^[a-z][a-z0-9+.-]*:[/\\]{2}/i.exec(scan);
		const hasLeadingScheme = leadingScheme !== null && leadingScheme[0].length <= lastAt;
		const rawCut = hasLeadingScheme ? mapScanIndex(text, leadingScheme[0].length) : mapScanIndex(text, firstColon) + 1;
		if (firstQuestion !== -1 && firstQuestion < rawCut) {
			const queryMasked = trimAfterQueryMask(text, true);
			if (queryMasked !== null) return queryMasked;
		}
		const prefix = hasLeadingScheme ? leadingScheme[0] : text.slice(0, rawCut);
		const maskStart = hasLeadingScheme ? leadingScheme[0].length : firstColon + 1;
		if (/[?#]/.test(scan.slice(maskStart, lastAt))) {
			return /** @type {string} */ (trimAfterQueryMask(redactConnectionUrl(prefix + '***'), false));
		}
		const tail = scan.slice(lastAt + 1);
		const query = tail.search(/[?#]/);
		const maskedTail = query === -1
			? text.slice(mapScanIndex(text, lastAt) + 1)
			: tail.slice(0, query + 1) + '***';
		return /** @type {string} */ (trimAfterQueryMask(redactConnectionUrl(prefix + '***@' + maskedTail), false));
	}
	return /** @type {string} */ (trimAfterQueryMask(redactConnectionUrl(text), false));
}

/**
 * Check whether an escape-decoded view of un-truncated `source` opens an active
 * query DSN before any authority or userinfo cut (so raw Branch 1/2 truncation
 * cannot delete an escaped `password`/`pass`/`pwd` trigger while keeping an
 * earlier query secret intact). Skips when raw `source` already opens an
 * authority before any raw or escaped `?`. Strictly O(N) (bounded passes).
 *
 * @param {string} source
 * @returns {string | null}
 */
function findEscapedOpenQueryMask(source) {
	const rawScan = /[\t\n\r]/.test(source) ? source.replace(/[\t\n\r]/g, '') : source;
	const rawAuth = findEarliestAuthority(source, rawScan);
	const rawAuthStart = rawAuth === null ? -1 : mapScanIndex(source, rawAuth.start);
	if (rawAuthStart !== -1) {
		let rawPrefix = source.slice(0, rawAuthStart);
		let hasEarlyQ = rawPrefix.includes('?');
		if (!hasEarlyQ && rawPrefix.includes('\\')) {
			for (let p = 0; p < 6 && !hasEarlyQ; p++) {
				const u = decodeUnicodeEscapesOnce(rawPrefix);
				if (u !== rawPrefix) {
					rawPrefix = u;
					if (rawPrefix.includes('?')) { hasEarlyQ = true; break; }
					continue;
				}
				const j = decodeJsonEscapesOnce(rawPrefix);
				if (j === rawPrefix) break;
				rawPrefix = j;
				if (rawPrefix.includes('?')) hasEarlyQ = true;
			}
		}
		if (!hasEarlyQ) return null;
	}
	/** @param {string} view */
	const probeView = (view) => {
		const qIdx = view.indexOf('?');
		if (qIdx === -1 || view.indexOf('=', qIdx) === -1) return null;
		const vScan = /[\t\n\r]/.test(view) ? view.replace(/[\t\n\r]/g, '') : view;
		const vAuth = findEarliestAuthority(view, vScan);
		if (vAuth !== null && mapScanIndex(view, vAuth.start) < qIdx) return null;
		const vColon = vScan.indexOf(':');
		const vAt = vScan.lastIndexOf('@');
		if (vColon !== -1 && vColon < vAt && mapScanIndex(view, vColon) + 1 < qIdx) return null;
		return trimAfterQueryMask(view, true);
	};
	let cur = source;
	for (let pass = 0; pass < 6 && cur.includes('\\'); pass++) {
		let u = cur;
		for (let uPass = 0; uPass < 6; uPass++) {
			const nextU = decodeUnicodeEscapesOnce(u);
			if (nextU === u) break;
			u = nextU;
			const foundU = probeView(u);
			if (foundU !== null) return foundU;
		}
		const next = decodeJsonEscapesOnce(cur);
		if (next === cur) break;
		cur = next;
		const foundJ = probeView(cur);
		if (foundJ !== null) return foundJ;
	}
	return null;
}

/**
 * Mask what a URL-shaped string can carry as a credential: the whole userinfo
 * (a token used as the user name included) and the whole query and fragment.
 * Everything from a leading scheme's `//` (or the first `:` for scheme-less
 * credentials) to the last `@` of the string is masked, and after that
 * everything from the first `?` or `#`. The bounds are taken this wide on
 * purpose: a password holding an unencoded `/`, `?`, `#`, whitespace, or
 * multiple concatenated URLs cannot hide a tail between `:` and `@`, and a
 * refusal message can pay the price of over-masking. Tabs and line breaks are
 * stripped on URL-shaped spans as a URL parser drops them, while preserving
 * raw control boundaries for scheme-less query DSNs (`postgres:`, sockets).
 *
 * @param {string} text
 * @param {number} [depth=0]
 * @returns {string}
 */
function maskUrlText(text, depth = 0) {
	let source = text;
	if (depth < 4 && /^\s*[\[{\"]/.test(text)) {
		try {
			JSON.parse(text);
			let changed = false;
			const mapped = text.replace(/("(?:[^"\\]|\\.)*")(\s*:)?/g, (token, quoted, colon) => {
				const value = JSON.parse(quoted);
				const safe = maskUrlText(value, depth + 1);
				if (safe === value) return token;
				changed = true;
				return JSON.stringify(safe) + (colon ?? '');
			});
			if (changed) source = mapped;
		} catch { /* free text */ }
	}
	if (source.includes('\\')) {
		const escapedQuery = findEscapedOpenQueryMask(source);
		if (escapedQuery !== null) {
			source = escapedQuery;
		} else {
			let decodedAt = source;
			for (let uPass = 0; uPass < 6; uPass++) {
				const nextU = decodeUnicodeEscapesOnce(decodedAt);
				if (nextU === decodedAt) break;
				decodedAt = nextU;
			}
			if (decodedAt !== source && decodedAt.includes('@')) {
				const maskedAt = maskRawView(decodedAt);
				if (maskedAt !== decodedAt) source = maskedAt;
			}
		}
	}
	let result = maskRawView(source);
	let current = result;
	// Step escape decoding one layer at a time (strictly O(N), max 6 passes).
	// At each layer, exhaust nested `\uXXXX` escapes first WITHOUT collapsing
	// `\\`/`\/`/`\n`/`\r`/`\t`/`\b`/`\f` so literal WHATWG backslash URLs
	// keep their authority boundary alongside multi-layer `\u005cu003f` / `\u0040`.
	for (let pass = 0; pass < 6 && current.includes('\\'); pass++) {
		let u = current;
		let maskedInUnicode = false;
		for (let uPass = 0; uPass < 6; uPass++) {
			const nextU = decodeUnicodeEscapesOnce(u);
			if (nextU === u) break;
			const maskedU = maskRawView(nextU);
			if (maskedU !== nextU) {
				result = maskedU;
				current = result;
				maskedInUnicode = true;
				break;
			}
			u = nextU;
		}
		if (maskedInUnicode) continue;
		const next = decodeJsonEscapesOnce(current);
		if (next === current) break;
		const maskedNext = maskRawView(next);
		if (maskedNext !== next) {
			result = maskedNext;
			current = result;
			continue;
		}
		current = next;
	}
	return result;
}

/** True for Buffer, TypedArray, DataView, ArrayBuffer and SharedArrayBuffer (including cross-realm). */
function isBinaryContainer(value) {
	return ArrayBuffer.isView(value) || types.isAnyArrayBuffer(value);
}

/** True for the `{ type: 'Buffer', data: [...] }` JSON form emitted by `Buffer.prototype.toJSON()`. */
function isBufferJson(value) {
	return value !== null && typeof value === 'object' && !Array.isArray(value) &&
		/** @type {any} */ (value).type === 'Buffer' && Array.isArray(/** @type {any} */ (value).data) &&
		Object.keys(value).length === 2;
}

/** Unwrap a boxed String object (including cross-realm or tag-forged instances), or return null. */
function unwrapBoxedString(value) {
	return types.isStringObject(value) ? String.prototype.valueOf.call(value) : null;
}

/**
 * `JSON.stringify` replacer of {@link describeValue}: masks every string and
 * every object key that looks like a URL, writes a BigInt as `<n>n`, and
 * replaces binary containers with their kind instead of dumping raw bytes.
 *
 * @this {any}
 * @param {string} key
 * @param {unknown} value
 */
function maskingReplacer(key, value) {
	let raw = value;
	try { if (this && typeof this === 'object') raw = this[key]; } catch { /* fall back to JSON-transformed value */ }
	if (types.isProxy(raw)) return `[${describeKind(raw)}]`;
	if (types.isProxy(value)) return `[${describeKind(value)}]`;
	if (isBinaryContainer(raw)) return `[${describeKind(raw)}]`;
	if (isBinaryContainer(value)) return `[${describeKind(value)}]`;
	if (isBufferJson(value)) return '[an instance of Buffer]';
	if (typeof value === 'string') return maskUrlText(value);
	const boxed = unwrapBoxedString(value);
	if (boxed !== null) return maskUrlText(boxed);
	if (typeof value === 'bigint') return `${value}n`;
	if (value !== null && typeof value === 'object' && !Array.isArray(value)) {
		const keys = Object.keys(value);
		if (keys.some((k) => maskUrlText(k) !== k)) {
			const copy = Object.create(null);
			for (const k of keys) copy[maskUrlText(k)] = /** @type {any} */ (value)[k];
			return copy;
		}
	}
	return value;
}

/**
 * Render a rejected value for a refusal message without throwing on the
 * exotic ones. Every refusal that shows the value it got renders it here, so
 * the rules below hold for all of them.
 *
 * The message reaches the startup log. A URL-shaped string, alone or anywhere
 * inside an object or array, is shown with its userinfo, query and fragment
 * masked (see {@link maskUrlText}): a URL handed to the wrong option would
 * otherwise be printed whole. A Buffer or other binary view is named by its
 * kind rather than serialized as bytes. A function is shown as `[function]`,
 * never by its source. A value `JSON.stringify` cannot render (a cycle, a
 * throwing `toJSON`) is named by its kind. An option that is itself a
 * credential is declared with {@link credential}, whose refusal prints no
 * part of the value.
 *
 * @param {unknown} value
 * @returns {string}
 */
export function describeValue(value) {
	switch (typeof value) {
		case 'bigint': return `${value}n`;
		case 'number': return Object.is(value, -0) ? '-0' : String(value);
		case 'undefined': return 'undefined';
		case 'function': return '[function]';
		case 'symbol': return value.description === undefined ? 'Symbol()' : `Symbol(${maskUrlText(value.description)})`;
		case 'string': return JSON.stringify(maskUrlText(value));
	}
	if (types.isProxy(value)) return describeKind(value);
	const boxed = unwrapBoxedString(value);
	if (boxed !== null) return JSON.stringify(maskUrlText(boxed));
	if (isBinaryContainer(value)) return describeKind(value);
	try {
		const json = JSON.stringify(value, maskingReplacer);
		if (json !== undefined) return json;
	} catch { /* a cycle, or a toJSON or getter that throws */ }
	return describeKind(value);
}

/** A class name that is safe to print: an identifier of ordinary length. */
const CLASS_NAME = /^[A-Za-z_$][\w$]{0,63}$/;

/**
 * Name the kind of a value and nothing of its content: its type, or for an
 * object its class. For a value that can carry a credential or a user's data,
 * where even a masked or truncated rendering could hand a reader of the log
 * something to work with.
 *
 * @param {unknown} value
 * @returns {string}
 */
export function describeKind(value) {
	if (value === null) return 'null';
	if (value === undefined) return 'undefined';
	const type = typeof value;
	if (type !== 'object') return `a ${type}`;
	let name;
	try {
		if (Array.isArray(value)) return 'an array';
		// A proxy or an accessor may throw here; the kind is then just "an object".
		const proto = Object.getPrototypeOf(value);
		if (proto !== null && proto !== Object.prototype) name = proto.constructor?.name;
	} catch { /* named below */ }
	if (typeof name !== 'string' || name === 'Object' || !CLASS_NAME.test(name)) return 'an object';
	return `an instance of ${name}`;
}

/**
 * @param {string} surface
 * @param {string} expected
 * @param {unknown} value
 * @returns {never}
 */
function refuse(surface, expected, value) {
	throw new Error(`${surface} must be ${expected} - got ${describeValue(value)} (${typeof value}).`);
}

/**
 * @param {string} surface
 * @param {string} expected
 * @param {unknown} value
 * @returns {never}
 */
function refuseCredential(surface, expected, value) {
	throw new Error(
		`${surface} must be ${expected} - got ${describeKind(value)}. ` +
		'The value is not shown because this option can carry a credential.'
	);
}

/**
 * @param {string} surface
 * @param {number} ceiling
 * @param {string} unit
 * @param {unknown} value
 * @returns {never}
 */
function throwTimerOverflow(surface, ceiling, unit, value) {
	throw new Error(
		`${surface} must be no greater than ${ceiling} ${unit}, because Node ` +
		`stores a timer delay in a signed 32-bit integer and a larger delay overflows to fire ` +
		`every millisecond - the tight loop an interval this large was meant to avoid - got ` +
		`${describeValue(value)}.`
	);
}

/** What each {@link rule} accepts, so {@link credential} can refuse in its own words. */
const ruleParts = new WeakMap();

/** Rules declared through {@link credential}. */
const credentialRules = new WeakSet();

/**
 * A value rule: `test` decides, `expected` names what passes. Every rule is a
 * `(surface, value) => void` that throws on a value it refuses.
 *
 * @param {string} expected
 * @param {(value: any) => boolean} test
 * @returns {(surface: string, value: unknown) => void}
 */
function rule(expected, test) {
	const check = (surface, value) => {
		if (!test(value)) refuse(surface, expected, value);
	};
	ruleParts.set(check, { expected, test });
	return check;
}

/**
 * Option names that say the value is a credential or a connection target that
 * embeds one. `defineOptions` refuses a schema that declares such a key any
 * other way than through {@link credential}, so adding one cannot leave its
 * value in a refusal by oversight. A value of this kind under another name
 * (a driver options bag, a pool) is declared the same way by hand.
 */
const CREDENTIAL_NAME = /secret|passw(?:or)?d|passphrase|token|credential|connectionstring|dsn|ur[il]$/i;

/**
 * Declare an option whose value can carry a credential: a connection URL, a
 * driver options bag holding a password or TLS key, a signing secret, a pool
 * built from any of them. The rule judges the value as before; its refusal
 * names the kind of value received and never the value, because a
 * configuration error is thrown at startup and lands in the log.
 *
 * Takes a rule of the `option` table that judges a type, or `option.known`
 * for a key the factory judges itself - a declaration that the factory's own
 * messages must keep the value out as well.
 *
 * @param {(surface: string, value: unknown) => void} check
 * @returns {(surface: string, value: unknown) => void}
 */
export function credential(check) {
	const parts = ruleParts.get(check);
	if (parts === undefined && check !== option.known) {
		throw new TypeError('options: credential() takes option.known or a type rule of the option table');
	}
	const guarded = parts === undefined
		? () => {}
		: (surface, value) => {
			if (!parts.test(value)) refuseCredential(surface, parts.expected, value);
		};
	credentialRules.add(guarded);
	return guarded;
}

const isArraySafe = (value) => {
	try { return Array.isArray(value); } catch { return false; }
};
const isObject = (value) => {
	if (value === null || typeof value !== 'object') return false;
	try { return !Array.isArray(value); } catch { return false; }
};
const isFiniteNumber = (value) => typeof value === 'number' && Number.isFinite(value);

/**
 * Refuse a present value that is not a boolean, with the adapter's message.
 * For a flag read as `=== true` or `=== false`, the string `'false'` from an
 * environment variable silently picks the wrong side.
 *
 * @param {string} surface - how the message names the option, e.g. `redis cursor: viewport.enabled`
 * @param {unknown} value
 */
export function assertBooleanOption(surface, value) {
	if (value === undefined || value === null || typeof value === 'boolean') return;
	throw new Error(
		`${surface} must be true or false - got ${describeValue(value)} (${typeof value}). ` +
		'Only false turns it off, so any other value would silently leave it on. If the value ' +
		"comes from the environment, convert it explicitly (e.g. process.env.X !== 'false')."
	);
}

/**
 * Refuse a present value that is not an array of strings, with the adapter's
 * messages. A field list is compared against field names, so a non-string
 * entry can never match and would be dropped without a word.
 *
 * @param {string} surface
 * @param {unknown} value
 */
export function assertStringArrayOption(surface, value) {
	if (value === undefined || value === null) return;
	if (isArraySafe(value)) {
		for (const entry of value) {
			if (typeof entry === 'string') continue;
			throw new Error(
				`${surface} entries must be field-name strings - got ${describeValue(entry)} (${typeof entry}). ` +
				'An entry is matched against field names, so any other type would never match.'
			);
		}
		return;
	}
	throw new Error(`${surface} must be an array of field names - got ${describeValue(value)} (${typeof value}).`);
}

/** An object whose prototype is `Object.prototype` or `null`, so a spread copies it as written. */
const isPlainObject = (value) => {
	if (value === null || typeof value !== 'object') return false;
	try {
		const proto = Object.getPrototypeOf(value);
		return proto === Object.prototype || proto === null;
	} catch { return false; }
};

export const option = Object.freeze({
	/** Accepted key whose value the factory judges itself. */
	known: () => {},
	/**
	 * Accepted key the factory judges itself, where `null` is a documented
	 * setting rather than "not set" (the pub/sub `systemChannel: null` turns
	 * the health events off), so the validator hands it through.
	 */
	nullable: () => {},
	boolean: rule('true or false', (value) => typeof value === 'boolean'),
	function: rule('a function', (value) => typeof value === 'function'),
	object: rule('an object', isObject),
	/**
	 * Copied with a spread: a string would turn into indexed characters, and a
	 * Map or a Date would flatten to its own enumerable fields.
	 */
	plainObject: rule('a plain object', isPlainObject),
	string: rule('a string', (value) => typeof value === 'string'),
	stringArray: rule('an array of strings', (value) => isArraySafe(value) && value.every((entry) => typeof entry === 'string')),
	/** A list matched against field names, refused as the adapter's plugins refuse it. */
	fieldNames: assertStringArrayOption,
	numberArray: rule('an array of finite numbers', (value) => isArraySafe(value) && value.every(isFiniteNumber)),
	positiveNumber: rule('a number > 0', (value) => isFiniteNumber(value) && value > 0),
	positiveInteger: rule('an integer >= 1', (value) => Number.isSafeInteger(value) && value >= 1),
	/**
	 * A breaker, a metrics registry or a similar collaborator. Only a truthy
	 * non-object is refused: most factories read a falsy one as "none"
	 * (`if (!b)`), so `breaker: false` keeps working where it worked.
	 */
	collaborator: rule('an object (or omitted)', (value) => !value || isObject(value))
});

/**
 * A millisecond delay that feeds a Node timer: a finite number at or above
 * `min`, and no greater than the timer ceiling once multiplied by `scale`
 * (a seconds option feeds its timer `value * 1000`). Fractional milliseconds
 * stay legal; Node timers accept them.
 *
 * @param {{ min?: number, exclusiveMin?: boolean, scale?: number, ceiling?: number, unit?: string }} [bounds]
 */
export function interval({ min = 0, exclusiveMin = false, scale = 1, ceiling = MAX_TIMER_INTERVAL_MS, unit = 'milliseconds' } = {}) {
	const floor = exclusiveMin ? `> ${min}` : `>= ${min}`;
	const base = rule(`a number ${floor} (${unit})`, (value) => isFiniteNumber(value) && (exclusiveMin ? value > min : value >= min));
	const limit = Math.floor(ceiling / scale);
	return (surface, value) => {
		base(surface, value);
		if (/** @type {number} */ (value) * scale > ceiling) throwTimerOverflow(surface, limit, unit, value);
	};
}

/**
 * The timer ceiling alone, for an interval the factory already validates. It
 * judges only finite numbers, so every value the factory's own check refuses
 * keeps that check's message.
 *
 * @param {{ scale?: number, ceiling?: number, unit?: string }} [bounds]
 */
export function timerCeiling({ scale = 1, ceiling = MAX_TIMER_INTERVAL_MS, unit = 'milliseconds' } = {}) {
	const limit = Math.floor(ceiling / scale);
	return (surface, value) => {
		if (isFiniteNumber(value) && /** @type {number} */ (value) * scale > ceiling) throwTimerOverflow(surface, limit, unit, value);
	};
}

/**
 * Refuse a fractional lifetime that Redis receives as a PX / PEXPIRE / EXPIRE
 * argument. Redis refuses a fractional one, so a value such as `1500.5`
 * passes a `>= 1` check and then fails every write that sets the expiry.
 * Only a finite value at or above `min` (1 by default) is judged, leaving
 * every other value to the factory's own check and message.
 *
 * @param {string} surface
 * @param {unknown} value
 * @param {{ scale?: number, unit?: string, min?: number }} [shape] - `scale` converts the
 *   option's unit to the milliseconds Redis receives (1000 for seconds), and
 *   `min` is 0 for a value whose own check already admits zero
 * @returns {void}
 */
export function assertWholeExpiry(surface, value, { scale = 1, unit = 'milliseconds', min = 1 } = {}) {
	if (!isFiniteNumber(value) || /** @type {number} */ (value) < min) return;
	if (Number.isInteger(/** @type {number} */ (value) * scale)) return;
	const whole = scale === 1 ? unit : `milliseconds (${unit} with at most three decimals)`;
	throw new Error(
		`${surface} must be a whole number of ${whole} - got ${describeValue(value)}. ` +
		'Redis refuses a fractional expiry, so every write that sets it would fail.'
	);
}

/**
 * {@link assertWholeExpiry} as a schema rule, optionally followed by another
 * rule (a timer ceiling, for a lifetime that also paces a timer).
 *
 * @param {{ scale?: number, unit?: string, also?: (surface: string, value: unknown) => void }} [shape]
 */
export function wholeExpiry({ scale = 1, unit = 'milliseconds', also } = {}) {
	return (surface, value) => {
		assertWholeExpiry(surface, value, { scale, unit });
		also?.(surface, value);
	};
}

/**
 * Several rules in order; the first that refuses throws.
 *
 * @param {...((surface: string, value: unknown) => void)} checks
 */
export function allOf(...checks) {
	return (surface, value) => {
		for (const check of checks) check(surface, value);
	};
}

/**
 * The closest documented key to an unrecognized one, or `null` when nothing is
 * close enough to name. A case-insensitive exact match wins outright; after
 * that, an edit distance of at most 2 between names of 4+ characters. Anything
 * further apart stays suggestion-free, because a wrong guess in a warning is
 * worse than none.
 *
 * @param {string} key
 * @param {Iterable<string>} known
 * @returns {string | null}
 */
export function suggestOptionKey(key, known) {
	const lower = key.toLowerCase();
	for (const candidate of known) {
		if (candidate.toLowerCase() === lower) return candidate;
	}
	if (key.length < 4) return null;
	let best = null;
	let bestDistance = 3;
	for (const candidate of known) {
		if (candidate.length < 4) continue;
		const distance = boundedEditDistance(lower, candidate.toLowerCase(), 2);
		if (distance !== null && distance < bestDistance) {
			best = candidate;
			bestDistance = distance;
		}
	}
	return best;
}

/**
 * Levenshtein distance capped at `bound`; `null` once the strings are provably
 * further apart, so the scan over a key set stays cheap.
 *
 * @param {string} a
 * @param {string} b
 * @param {number} bound
 * @returns {number | null}
 */
function boundedEditDistance(a, b, bound) {
	if (Math.abs(a.length - b.length) > bound) return null;
	let previous = Array.from({ length: b.length + 1 }, (_, i) => i);
	for (let i = 1; i <= a.length; i++) {
		const row = [i];
		let rowMin = i;
		for (let j = 1; j <= b.length; j++) {
			const cost = a[i - 1] === b[j - 1] ? 0 : 1;
			const value = Math.min(previous[j] + 1, row[j - 1] + 1, previous[j - 1] + cost);
			row.push(value);
			if (value < rowMin) rowMin = value;
		}
		if (rowMin > bound) return null;
		previous = row;
	}
	return previous[b.length] <= bound ? previous[b.length] : null;
}

/**
 * @param {string} reason Why this backend cannot apply the adapter's eviction policy.
 * @returns {(label: string) => void}
 */
export function inMemoryOnlyOption(reason) {
	let warned = false;
	return label => {
		if (warned) return;
		warned = true;
		console.warn(`[extensions] ${label} applies only to the adapter's in-memory plugin. ${reason}`);
	};
}

/**
 * Build the validator for one factory's options. The schema maps every
 * accepted top-level key to its value rule; it is read once here, so a factory
 * constructed per room pays one key walk per construction and nothing more.
 *
 * The validator returns the options the factory reads from. A top-level
 * `null` means "not set", as in the adapter, so it is left out of what the
 * factory sees and every default and established check behaves as if the key
 * were omitted - including checks written as `options.x !== undefined` and
 * destructuring defaults, which `null` would otherwise pass straight through.
 * Without a `null` the caller's object comes back unchanged; with one, a
 * shallow copy (same prototype) without those keys. A key declared with
 * `option.nullable` keeps its `null`, which is a setting of its own there.
 *
 * A section named in `nested` (an options object such as the cursor's
 * `viewport`) has its own keys checked the same way, and an unknown one is
 * reported with its section, as `viewport.padd`.
 *
 * @template T
 * @param {{ factory: string, label: string, types: string }} names
 *   `factory` is the function users call (named in the unknown-key warning),
 *   `label` prefixes value errors the way the factory's own errors do, and
 *   `types` points at the documented options interface.
 * @param {Record<string, (surface: string, value: unknown) => void>} schema
 * @param {{ nested?: Record<string, Set<string>> }} [sections]
 * @returns {(bag: T) => T}
 */
export function defineOptions({ factory, label, types }, schema, { nested } = {}) {
	const known = new Set(Object.keys(schema));
	const keepsNull = new Set(Object.keys(schema).filter((key) => schema[key] === option.nullable));
	const entries = Object.entries(schema);
	for (const [key, check] of entries) {
		if (CREDENTIAL_NAME.test(key) && !credentialRules.has(check)) {
			throw new TypeError(
				`${factory}: option '${key}' is named like a credential, so its rule must be declared with credential() ` +
				'to keep a refused value out of the message'
			);
		}
	}
	return function validateOptions(bag) {
		if (bag === null || typeof bag !== 'object') return bag;
		const options = /** @type {Record<string, unknown>} */ (bag);
		for (const [key, check] of entries) {
			const value = options[key];
			if (value === undefined || value === null) continue;
			check(`${label}: ${key}`, value);
		}
		let unknown = null;
		let absent = null;
		for (const key of Object.keys(options)) {
			if (options[key] === null && !keepsNull.has(key)) (absent ??= []).push(key);
			if (!known.has(key)) {
				(unknown ??= []).push(describeUnknown(key, known, ''));
				continue;
			}
			const inner = nested?.[key];
			const section = options[key];
			if (inner && isObject(section)) {
				for (const sub of Object.keys(/** @type {object} */ (section))) {
					if (!inner.has(sub)) (unknown ??= []).push(describeUnknown(sub, inner, key + '.'));
				}
			}
		}
		if (unknown !== null) warnUnknown(factory, types, unknown);
		if (absent === null) return bag;
		const copy = Object.assign(Object.create(Object.getPrototypeOf(options)), options);
		for (const key of absent) delete copy[key];
		return copy;
	};
}

/**
 * @param {string} key
 * @param {Set<string>} known
 * @param {string} prefix - the section an inner key belongs to, as `viewport.`
 */
function describeUnknown(key, known, prefix) {
	const suggestion = suggestOptionKey(key, known);
	return suggestion === null ? prefix + key : `${prefix}${key} (did you mean '${prefix}${suggestion}'?)`;
}

/**
 * @param {string} factory
 * @param {string} types
 * @param {string[]} described
 */
function warnUnknown(factory, types, described) {
	const id = `${types}\0${factory}\0${described.slice().sort().join('\0')}`;
	if (warnedUnknownKeySets.has(id)) return;
	if (warnedUnknownKeySets.size >= MAX_WARNED_UNKNOWN_KEY_SETS) warnedUnknownKeySets.clear();
	warnedUnknownKeySets.add(id);
	console.warn(
		`[extensions] unknown ${factory} option(s): ${described.join(', ')} - ` +
		`not recognized by ${factory} and ignored. Check the spelling against the ` +
		`documented options (${types}).`
	);
}

/**
 * Match keys that look like auth/session credentials. Excludes the bare
 * substring "key" because legitimate id-like fields often contain it; only
 * the api, private and access key forms ("apiKey", "private_key") match.
 * Used by stripInternal() to redact userData before it leaves the process.
 */
export const SENSITIVE_STRIP_RE = /token|secret|password|passwd|passphrase|api[_-]?key|private[_-]?key|access[_-]?key|auth|session|cookie|jwt|credential/i;

/**
 * Same as STRIP, plus "key". Used only for warnings; legitimate id-like
 * fields often contain "key" so we tell the developer instead of silently
 * dropping the field.
 */
export const SENSITIVE_WARN_RE = /token|secret|password|passwd|passphrase|key|auth|session|cookie|jwt|credential/i;

/**
 * Recursively strip internal/sensitive keys from a user-supplied object.
 * Drops keys starting with "__" (internal adapter state - catches
 * "__proto__" so the result is safe to spread / Object.assign without
 * triggering prototype pollution), keys matching SENSITIVE_STRIP_RE
 * (token/secret/password/passwd/passphrase/api key/private key/access key/
 * auth/session/cookie/jwt/credential), and the
 * "constructor" and "prototype" keys (defense-in-depth against
 * shadow-via-Object.assign on consumer targets).
 *
 * Binary views (Buffer, TypedArray, DataView, ArrayBuffer) are
 * substituted with a "[bytes: <len>]" placeholder. Default Object.keys
 * iteration over a binary view yields stringified numeric indices, so
 * naively walking them would JSON.stringify the raw bytes into log
 * lines - a credential-in-logs hazard for any caller that pipes auth
 * tokens through as Buffers.
 *
 * Cycle-safe via a per-call WeakSet, and bounded on BOTH axes that a
 * hostile shape can grow. Past `STRIP_MAX_DEPTH` levels a subtree becomes
 * a `"[deep]"` placeholder, and past `STRIP_MAX_NODES` visited nodes the
 * rest of the walk becomes `"[truncated]"`.
 *
 * The node budget is not redundant with the depth cap. The WeakSet tracks
 * the ancestor PATH (entries are removed on the way back up) so that a
 * legitimately repeated sibling is not silently dropped as a cycle - which
 * means a shared subtree is re-walked once per reference, and
 * `let n = {x:1}; for (let i=0;i<26;i++) n = {a:n, b:n}` expands to 2^26
 * visits at depth 26, comfortably inside the depth cap and fatal to the
 * process (a V8 heap OOM, which no caller can catch). This is reachable
 * from app-constructed presence/cursor userData and from assert context.
 *
 * What the budget bounds, stated exactly: the OUTPUT, and the walk's own
 * per-value work. It does not bound `Object.keys` on a single container.
 * JavaScript has no O(1) own-key count, so learning that an object is too
 * wide to walk costs one key-array materialization of that width - and the
 * ancestor set is a path set, so a wide object behind several references
 * pays it once per reference. One 3M-key object behind three references
 * takes ~0.9 s and ~45 MB to produce 55 bytes of output. Arrays do not have
 * this term: `obj.length` is O(1) and is charged before the walk. The bound
 * is therefore O(`STRIP_MAX_NODES` + widest-object x references-to-it), not
 * O(`STRIP_MAX_NODES`), and a caller placing untrusted data here should
 * bound the width upstream.
 *
 * @param {unknown} obj
 * @param {WeakSet<object>} [ancestors]
 * @param {number} [depth]
 * @param {{ n: number }} [budget] - Shared visit counter for one top-level call.
 * @param {(key: string) => boolean} [dropKey] - Internal projection-policy override.
 */
export const STRIP_MAX_DEPTH = 32;
export const STRIP_MAX_NODES = 100_000;
export function stripInternal(obj, ancestors, depth, budget, dropKey) {
	if (depth === undefined) depth = 0;
	if (!budget) budget = { n: 0 };
	if (!obj || typeof obj !== 'object') return obj;
	if (ArrayBuffer.isView(obj) || obj instanceof ArrayBuffer) {
		const len = /** @type {{ byteLength: number }} */ (obj).byteLength;
		return '[bytes: ' + len + ']';
	}
	if (depth >= STRIP_MAX_DEPTH) return '[deep]';
	// Entry guard, BEFORE any per-container work. Charging a container its
	// width bounds the OUTPUT, but `Object.keys` is itself O(width) and
	// allocating, and returning '[truncated]' does not stop the parent's
	// sibling loop - so without this, every remaining slot pointing at the
	// same wide object still pays a full key materialization after the
	// budget is already blown. A 100k-element array of references to one
	// 100k-key object bounded the output to 280KB and still blocked the
	// event loop for over three minutes. Placed above `ancestors.add`, so
	// there is no path entry to undo.
	if (budget.n > STRIP_MAX_NODES) return '[truncated]';
	if (!ancestors) ancestors = new WeakSet();
	if (ancestors.has(obj)) return undefined;
	ancestors.add(obj);
	let result;
	// Each container charges its OWN WIDTH once, before walking it. Every
	// value the walk can emit occupies a slot in some container, so the sum
	// of widths bounds the output just as counting each emitted value did -
	// without paying a counter increment per primitive on the hot path. The
	// leaf FAN-OUT stays bounded, so the shared-subtree expansion the budget
	// exists to stop still lands inside it: in
	// `let n = [1..1000]; for (let i=0;i<26;i++) n = [n, n]` each re-walk of
	// the 1000-element leaf charges 1000, rather than being free because its
	// elements are primitives.
	// The WeakSet is a PATH set, so EVERY exit below has to leave it as it
	// found it - including the exceptional one. `obj[k]` invokes a getter,
	// which is free to throw; unwinding without the delete leaves this object
	// permanently in the caller's set, and the next walk that reaches it
	// drops it as a phantom cycle.
	//
	// catch-and-rethrow rather than `finally`: identical semantics here, but
	// `finally` also has to model the RETURN path, and it measured with
	// occasional double-digit excursions on this per-connection primitive
	// where catch stayed at or below the unguarded baseline on every shape.
	// `catch` does not run on a RETURN the way `finally` does, so each early
	// exit below carries its own unwind. That is the one thing the
	// catch-and-rethrow form does not get for free, and missing it leaves the
	// truncated object in the caller's path set - where the next walk reads it
	// as a phantom cycle and silently drops the whole subtree.
	try {
		if (Array.isArray(obj)) {
			const width = obj.length;
			budget.n += width;
			if (budget.n > STRIP_MAX_NODES) { ancestors.delete(obj); return '[truncated]'; }
			// Indexed loop rather than `.map`: the callback captures three
			// variables and allocates one closure per array, which measured
			// +6-7% on an array-of-objects shape - and this runs per connection
			// on `select()` output. Inlining the primitive check here also
			// matches the object branch below and skips a call per element.
			// Deliberately NOT re-checking the budget per slot the way the
			// object branch below does, and the asymmetry is the measurement,
			// not an oversight. `obj.length` above is an O(1) count charged
			// BEFORE the walk, so a wide array is already refused at entry -
			// the object branch has no O(1) key count and that is the whole
			// gap the re-check exists to close. What is left here is an array
			// carrying index ACCESSORS, which takes a deliberate
			// `Object.defineProperty` on an index and does not arise from
			// app-constructed presence or cursor data. Adding the check cost
			// +8.7 to +13.1% on a 200-element primitive array across three
			// interleaved runs - this loop body is tight enough that one
			// integer compare per element is a tenth of it.
			const out = new Array(width);
			for (let i = 0; i < width; i++) {
				const v = obj[i];
				out[i] = (v && typeof v === 'object') ? stripInternal(v, ancestors, depth + 1, budget, dropKey) : v;
			}
			result = out;
		} else {
			const keys = Object.keys(obj);
			budget.n += keys.length;
			if (budget.n > STRIP_MAX_NODES) { ancestors.delete(obj); return '[truncated]'; }
			result = {};
			for (const k of keys) {
				if (
					k.startsWith('__') || k === 'constructor' || k === 'prototype' ||
					(dropKey ? dropKey(k) : SENSITIVE_STRIP_RE.test(k))
				) continue;
				// Re-checked per key, after the skip filters so a dropped key
				// pays nothing for it. `budget.n` moves only inside this
				// function, so between two iterations of this loop it can only
				// have changed by a nested walk - but once it has, reading
				// `obj[k]` is pure waste, and reading it is not free: the
				// property is free to be a getter that builds another wide
				// object before handing back a value this walk then discards.
				// A container of 5000 such getters invoked all 5000 and cost
				// 3.1 s; it now invokes the ones the budget actually paid for.
				// The emitted shape is unchanged for the object-valued keys
				// this bounds - they truncate either way - and for primitives
				// it now matches the documented contract, which already said
				// the REST OF THE WALK becomes '[truncated]'.
				if (budget.n > STRIP_MAX_NODES) { result[k] = '[truncated]'; continue; }
				const v = obj[k];
				result[k] = (v && typeof v === 'object') ? stripInternal(v, ancestors, depth + 1, budget, dropKey) : v;
			}
		}
	} catch (err) {
		ancestors.delete(obj);
		throw err;
	}
	ancestors.delete(obj);
	return result;
}

/**
 * JSON string layers decoded for redaction. Each layer escapes the quotes of
 * the one inside it, so real text stays far below this; a value nested deeper
 * is masked whole whenever it could still carry a credential.
 */
const REDACT_MAX_JSON_DEPTH = 8;

/**
 * Redact the password segment of a connection URL so the URL is safe to
 * embed in log lines and error messages. Substitutes the userinfo password
 * with `***` and any `password=` / `pass=` / `pwd=` / `sslpassword=` / `sentinelPassword=`
 * query-string value with `***`. Other URL bytes (scheme, user, host, port, path, fragment,
 * non-password query params) pass through unchanged where boundaries are
 * unambiguous. Query passwords can consume trailing free text because drivers
 * accept whitespace inside them. Defensive against
 * non-string input so callers can pipe through arbitrary error context
 * without a type guard.
 *
 * Implementation is a byte-level scan (not URL parsing) so it correctly
 * redacts:
 *
 * - **Passwords containing `@`** (`redis://user:p@ssword@host`). A naive
 *   first-`@` regex stops too early and leaks the tail of the password.
 *   The scan walks to the LAST `@` in the authority region.
 * - **IPv6 hosts** (`redis://:secret@[::1]:6379`). Host brackets are
 *   preserved, while raw brackets in userinfo remain credential bytes.
 * - **Query-string passwords** (`postgres://host/db?password=hunter2`).
 *   pg accepts `password` and `sslpassword` as connection parameters, ioredis
 *   `password` and `sentinelPassword`; redaction is case-insensitive and
 *   matches these as well as `pass` / `pwd`.
 * - **Every URL in the string, not just the first.** Callers pass whole
 *   error messages and whole stack traces, which routinely carry the DSN
 *   more than once; redacting only the first occurrence leaks the rest.
 *   The scan does not stop at whitespace: a userinfo password runs to the
 *   last `@` before the next `/`, `?` or `#`, and a query password to the
 *   next `&` or `#` or the end of the string. JSON containers are decoded
 *   per string so unrelated fields and formatting are retained. A string
 *   nested more than eight JSON string layers deep is replaced with `***`
 *   when it contains an `@`, a `?` or a `\u` escape.
 *
 * @param {unknown} url
 * @param {PropertyKey} [propertyName] The field carrying this text, when known.
 * @param {boolean} [insideLuaReport] Prevent nested integration frames from recursing.
 * @param {boolean} [rawOnly] Skip escaped-slash decoding (used by Lua JSON header verification).
 * @param {number} [jsonDepth] Current JSON unwrapping depth.
 * @returns {string}
 */
export function redactConnectionUrl(url, propertyName, insideLuaReport = false, rawOnly = false, jsonDepth = 0) {
	if (typeof url !== 'string' || url.length === 0) return String(url);
	// Past the bound, fail closed. Nothing is redacted from text without an
	// `@` or a `?`; JSON escaping keeps both verbatim and only a `\u` escape
	// can produce one in a deeper layer, so text without any of the three
	// holds no credential however far it decodes.
	if (jsonDepth >= REDACT_MAX_JSON_DEPTH) return /[@?]|\\u/.test(url) ? '***' : url;
	// Decode valid JSON strings before looking for schemes, including schemes
	// whose slashes are escaped. Preserve all other fields and formatting.
	if (/^\s*[\[{\"]/.test(url)) {
		try {
			JSON.parse(url);
			let property;
			return url.replace(/("(?:[^"\\]|\\.)*")(\s*:)?/g, (token, quoted, colon) => {
				const value = JSON.parse(quoted);
				const safe = redactConnectionUrl(value, colon ? undefined : property, false, rawOnly, jsonDepth + 1);
				property = colon ? value : undefined;
				return safe === value ? token : JSON.stringify(safe) + (colon ?? '');
			});
		} catch { /* free text: use conservative credential boundaries */ }
	}

	const addressField = typeof propertyName === 'string' &&
		/^(?:(?:redis|postgres|postgresql|database|connection)[_-]?)?(?:url|uri|dsn|address|connection[_-]?string)$|^input$/i.test(propertyName);
	// Preserve Redis/Valkey Lua source markers (6.2 EVAL, 7+ EVAL/FCALL, and
	// compile errors) without weakening URL or ioredis credential boundaries:
	// a framing split is allowed only when the scanner's own authority, query,
	// and prose-label rules show no credential can span the boundary.
	if (!addressField && !insideLuaReport) {
		const prefix = /^((?:[\w.]*Error: )?ERR Error (?:running script \(call to f_[\da-f]{40}\): @user_script:\d+: (?:user_script:\d+: )?|compiling (?:script \(new function\)|function): @?[A-Za-z0-9_]+:\d+: ))/.exec(url);
		if (prefix) {
			const head = prefix[1];
			const rest = url.slice(head.length);
			const safeRest = redactConnectionUrl(rest, undefined, true, rawOnly, jsonDepth);
			if (canStripLuaHeader(head, rest, head.includes('Error compiling '), false, safeRest)) {
				return head + safeRest;
			}
		} else if (url.includes(' on @')) {
			const frame = /^((?:[\w.]*Error: )?[A-Z][A-Z0-9_]+ (?:@?[A-Za-z0-9_]+:\d+: )?)([^\r\n]*?)( script: (?:[A-Za-z0-9_.-]+, )?on @[A-Za-z0-9_]+:\d+\.)(?=$|\r?\n)/.exec(url);
			if (frame) {
				const head = frame[1];
				const detail = frame[2];
				const trailer = frame[3];
				const tail = url.slice(frame[0].length);
				const safeDetail = redactConnectionUrl(detail, undefined, true, rawOnly, jsonDepth);
				const safeTail = tail.length > 0 ? redactConnectionUrl(tail, undefined, true, rawOnly, jsonDepth) : '';
				if (canStripLuaHeader(head, detail, false, true, safeDetail) && canSplitLuaTrailer(head, detail, trailer, tail, safeTail, safeDetail)) {
					return head + safeDetail + trailer + safeTail;
				}
			}
		} else if (url.includes(' @')) {
			const fnPrefix = /^((?:[\w.]*Error: )?[A-Z][A-Z0-9_]+ @[A-Za-z0-9_]+:\d+: )/.exec(url);
			if (fnPrefix) {
				const head = fnPrefix[1];
				const rest = url.slice(head.length);
				const safeRest = redactConnectionUrl(rest, undefined, true, rawOnly, jsonDepth);
				if (canStripLuaHeader(head, rest, false, false, safeRest)) {
					return head + safeRest;
				}
			}
		}
	}

	if (!url.includes('@') && !url.includes('?')) return url;
	const ranges = collectRedactionRanges(url, addressField, false);
	if (!rawOnly) {
		const escaped = /\\(?:\/|u002f)/i.test(url);
		if (escaped) for (const range of collectRedactionRanges(url, addressField, true)) ranges.push(range);
		// ioredis 5.10 splits user and password at an encoded colon as well.
		if (/%3a/i.test(url)) for (const range of collectRedactionRanges(url, addressField, escaped, true)) ranges.push(range);
	}
	if (ranges.length === 0) return url;
	if (ranges.length > 1) ranges.sort((a, b) => a[0] - b[0] || a[1] - b[1]);
	const merged = [ranges[0]];
	for (let i = 1; i < ranges.length; i++) {
		const [start, end] = ranges[i];
		const previous = merged[merged.length - 1];
		if (start <= previous[1]) previous[1] = Math.max(previous[1], end);
		else merged.push([start, end]);
	}
	let result = '', cursor = 0;
	for (const [originalStart, originalEnd] of merged) {
		result += url.slice(cursor, originalStart) + '***';
		cursor = originalEnd;
	}
	return result + url.slice(cursor);
}

/**
 * Strip URL-ignored control bytes and optionally decode JSON-escaped slashes
 * (`\/`, `\u002f`) while recording exact raw start offsets and skipped-control
 * counts so redacted ranges map back to the original string cleanly.
 * @param {string} source
 * @param {boolean} unescapeSlashes
 * @param {boolean} decodeColons - read `%3A` as a colon
 */
function buildScan(source, unescapeSlashes, decodeColons) {
	const needsStrip = /[\t\n\r]/.test(source);
	const needsUnescape = unescapeSlashes && /\\(?:\/|u002f)/i.test(source);
	if (!needsStrip && !needsUnescape && !decodeColons) return { scan: source, offsets: null, controlCount: null };
	const offsets = [];
	const controlCount = needsStrip ? [] : null;
	const chars = [];
	let skipped = 0;
	for (let i = 0; i < source.length; i++) {
		const code = source.charCodeAt(i);
		if (code === 9 || code === 10 || code === 13) { skipped++; continue; }
		if (decodeColons && code === 37 && /^3a$/i.test(source.slice(i + 1, i + 3))) {
			chars.push(':');
			offsets.push(i);
			if (controlCount) controlCount.push(skipped);
			i += 2;
			continue;
		}
		if (needsUnescape && code === 92) {
			// A diagnostic can contain JSON quoted inside more JSON without
			// being a JSON document itself. Collapse the full escape run in
			// this scan view only. Keep the raw scan and original offsets.
			let end = i + 1;
			while (source.charCodeAt(end) === 92) end++;
			const next = source.charCodeAt(end);
			if (next === 47 || ((next === 117 || next === 85) && source.slice(end + 1, end + 5).toLowerCase() === '002f')) {
				chars.push('/');
				offsets.push(i);
				if (controlCount) controlCount.push(skipped);
				i = next === 47 ? end : end + 4;
				continue;
			}
			// Consume unrelated escapes once, even in a long backslash run.
			for (; i < end; i++) {
				chars.push(source[i]);
				offsets.push(i);
				if (controlCount) controlCount.push(skipped);
			}
			i--;
			continue;
		}
		chars.push(source[i]);
		offsets.push(i);
		if (controlCount) controlCount.push(skipped);
	}
	return { scan: chars.join(''), offsets, controlCount };
}

/**
 * Collect redacted `[rawStart, rawEnd]` intervals in `url` under one scan view.
 * @param {string} url
 * @param {boolean} addressField
 * @param {boolean} unescapeSlashes
 * @param {boolean} [decodeColons]
 * @returns {Array<[number, number]>}
 */
function collectRedactionRanges(url, addressField, unescapeSlashes, decodeColons = false) {
	// WHATWG parsing removes these controls even inside schemes and keys.
	// Keep an offset map only when needed, so the output retains original
	// non-credential text rather than normalizing a whole diagnostic.
	const { scan, offsets, controlCount } = buildScan(url, unescapeSlashes, decodeColons);
	if (!scan.includes('@') && !scan.includes('?')) return [];

	// Collect ranges on the original scan before removing anything. A query
	// password can contain another apparent URL, whose own password must also
	// be found even when its scheme falls inside the first redacted range.
	const boundaries = [];
	for (let i = 0; i < scan.length; i++) {
		if (scan[i] === '&' || scan[i] === '#') boundaries.push(i);
	}
	boundaries.push(scan.length);
	let boundary = 0;
	/** @type {Array<[number, number]>} */
	const ranges = [];
	function hide(start, end) {
		if (start >= end) return;
		const previous = ranges[ranges.length - 1];
		if (previous && start <= previous[1]) previous[1] = Math.max(previous[1], end);
		else ranges.push([start, end]);
	}
	const rootSocket = scan[0] === '/' && !(scan[1] === '/' && !(controlCount !== null && controlCount[1] > controlCount[0]));
	let active = false, query = false, fragment = false, pendingQuery = false, field = -1;
	let token = 0, rawToken = 0, lastColon = -1, lastQuestion = -1, lastHash = -1;
	const rawStarts = [];
	let socketPath = rootSocket, socketQuery = false, socketField = -1, socketQueryStart = -1, nextAmp = -1;
	let networkPath = -1, authorityEnd = -1, lastAt = -1, lastHostAt = -1, wordBeforeAt = -1;
	let separateAddress = false, mailHost = false;
	for (let i = 0; i < scan.length; i++) {
		while (boundaries[boundary] <= i) boundary++;
		const char = scan[i];
		const hadRawControl = controlCount !== null && i > 0 && controlCount[i] > controlCount[i - 1];
		if (hadRawControl) { rawToken = i; rawStarts.push(i); }
		const slashBoundary = char === '/' && (i === token || hadRawControl || (i !== networkPath && startsAddressPath(scan, i)));
		const scheme = char === ':' && scan.startsWith('//', i + 1);
		const validTokenScheme = scheme && lastColon < token && /^[a-z][a-z0-9+.-]*$/i.test(scan.slice(token, i));
		const relative = slashBoundary && scan[i + 1] === '/';
		const immediateDoubleSlash = scan[i + 1] === '/' && !(controlCount !== null && controlCount[i + 1] > controlCount[i]);
		if (slashBoundary && !immediateDoubleSlash) socketPath = true;
		// ioredis also accepts user:password@host without a scheme, and
		// pg-connection-string accepts scheme-only postgres:app?host=...&password=...
		// An address can begin at a token boundary inside a driver message.
		let name = null;
		if (char === ':' && !scheme) {
			if (lastColon < token && lastQuestion < token && /^[^:/?# ]*$/.test(scan.slice(token, i))) {
				name = scan.slice(token, i);
			} else if (rawToken > token && lastColon < rawToken && lastQuestion < rawToken && /^[^:/?# ]*$/.test(scan.slice(rawToken, i))) {
				name = scan.slice(rawToken, i);
			}
		}
		const pgScheme = char === ':' && !scheme && /postgres(?:ql)?$/i.test(scan.slice(Math.max(0, i - 10), i));
		const bare = name !== null || pgScheme;
		if (char === ':') lastColon = i;
		if (scheme || relative || bare) {
			const start = scheme ? i + 3 : relative ? i + 2 : i + 1;
			// Several apparent starts can share an authority in free text.
			// Locate the last @ and the last one followed by a host byte once.
			// Bare addresses need the latter to tolerate trailing prose.
			if (start >= authorityEnd) {
				authorityEnd = start;
				lastAt = -1;
				lastHostAt = -1;
				while (authorityEnd < scan.length && !'/#?'.includes(scan[authorityEnd])) {
					if (scan[authorityEnd] === '@') {
						lastAt = authorityEnd;
						if (HOST_START.test(scan[authorityEnd + 1] ?? '')) lastHostAt = authorityEnd;
					}
					authorityEnd++;
				}
				// A bracketed IPv6 host or a trailing DNS dot can end in
				// punctuation just before the network URL's path.
				if ((scheme || relative) && !/\s/.test(scan.slice(start, authorityEnd))) networkPath = authorityEnd;
				wordBeforeAt = lastHostAt;
				while (wordBeforeAt > start && scan[wordBeforeAt - 1] !== ' ') wordBeforeAt--;
				let hostEnd = lastHostAt >= start ? lastHostAt + 1 : -1;
				while (hostEnd !== -1 && hostEnd < authorityEnd && scan[hostEnd] !== ' ') hostEnd++;
				const hasUrlTail = hostEnd !== -1 && hostEnd < scan.length && scan[hostEnd] !== ' ';
				const ctrlEnd = hasUrlTail ? hostEnd : hostEnd - 1;
				const hasControl = controlCount !== null && lastHostAt > wordBeforeAt && hostEnd > lastHostAt + 1 &&
					controlCount[ctrlEnd] > controlCount[wordBeforeAt];
				const earlierAt = lastHostAt > start && scan.slice(start, lastHostAt).includes('@');
				({ separateAddress, mailHost } = classifyProseAddress(scan, wordBeforeAt, lastHostAt, hostEnd, earlierAt, hasControl, hasUrlTail));
			}
			// A conventional diagnostic label may precede a separate address
			// or a mailbox in prose. Keep it when the credential-shaped word
			// is later in the message. An empty or leading-space password in
			// the address itself is still handled at its own colon.
			const label = !addressField && bare && /^(?:[\w.]*error|warning|failure|failed)$/i.test(name) &&
				scan[start] === ' ' && wordBeforeAt > start &&
				(separateAddress || (mailHost && /(?!\p{Default_Ignorable_Code_Point})[\p{L}\p{N}]/u.test(scan.slice(start, wordBeforeAt))));
			// Encoded colons are common in ordinary messages. Without a scheme such
			// a password ends at the first space, and an encoded URL holds none.
			let end = lastHostAt;
			if (decodeColons && !addressField && bare && !pgScheme && url[offsets[i]] === '%') {
				end = -1;
				for (let j = /^%2f%2f/i.test(scan.slice(start, start + 6)) ? lastHostAt + 1 : start; j <= lastHostAt && !/\s/.test(scan[j]); j++) {
					if (scan[j] === '@' && HOST_START.test(scan[j + 1] ?? '')) end = j;
				}
			}
			if (scheme || relative || pgScheme || (end >= start && !label)) {
				if (bare) hide(i + 1, pgScheme ? lastAt : end);
				else if (lastAt >= start) {
					const colon = scan.slice(start, lastAt).indexOf(':');
					if (colon !== -1) hide(start + colon + 1, lastAt);
				}
				active = true;
				pendingQuery = true;
				fragment = false;
				field = -1;
				if (!rootSocket && validTokenScheme) socketPath = false;
			}
		}

		if (char === '?') {
			// A bare host, a host with a port or path, an absolute Unix
			// socket path, or a leading query-only Postgres DSN (?host=...&password=...)
			// can all introduce query options. Leave standalone prose alone.
			if (socketQuery && i === socketQueryStart) {
				// URLSearchParams strips one leading '?' from the query slice.
				socketField = i + 1;
				socketQueryStart = -1;
			} else if (socketPath) {
				socketQuery = true;
				socketField = i + 1;
				socketQueryStart = i + 1;
				socketPath = false;
			}
			const minStart = Math.max(token, lastQuestion + 1, lastHash + 1);
			const leadingQuery = (i === token || i === rawToken) && i + 1 < scan.length && scan[i + 1] !== ' ' && scan[i + 1] !== '#';
			if (addressField || leadingQuery || hasBareQueryHost(scan, rawStarts, token, minStart, i)) {
				active = true;
				pendingQuery = true;
				fragment = false;
			}
			lastQuestion = i;
		}
		if (char === '#') lastHash = i;
		if (CONNECTION_TOKEN_BOUNDARY.test(char)) { token = i + 1; rawToken = i + 1; rawStarts.length = 0; }
		else if (char === '[') { rawStarts.push(i); rawToken = i + 1; rawStarts.push(i + 1); }
		else if (/[\s\x00-\x1f]/.test(char)) { rawToken = i + 1; rawStarts.push(i + 1); }
		// Socket options are parsed with URLSearchParams directly. Only
		// the first ? and subsequent & delimit fields, and # is data.
		if (socketQuery && char === '&') socketField = i + 1;
		else if (socketField !== -1 && char === '=') {
			if (isPasswordParameter(scan.slice(socketField, i))) {
				if (nextAmp <= i) {
					nextAmp = scan.indexOf('&', i + 1);
					if (nextAmp === -1) nextAmp = scan.length;
				}
				hide(i + 1, nextAmp);
			}
			socketField = -1;
		}
		if (!active) continue;
		if (char === '#') { fragment = true; query = false; pendingQuery = false; field = -1; }
		else if (char === '?' && (!query || pendingQuery) && !fragment) { query = true; pendingQuery = false; field = i + 1; }
		else if (char === '&' && query) field = i + 1;
		else if (char === '=' && field !== -1) {
			if (isPasswordParameter(scan.slice(field, i))) hide(i + 1, boundaries[boundary]);
			field = -1;
		}
	}
	if (!offsets) return ranges;
	return ranges.map(([start, end]) => [offsets[start], offsets[end] ?? url.length]);
}

/** @param {string} text */
function stripUrlControls(text) {
	return /[\t\n\r]/.test(text) ? text.replace(/[\t\n\r]/g, '') : text;
}

/** @param {string} text */
function isValidJsonContainer(text) {
	if (!/^\s*[\[{\"]/.test(text)) return false;
	try { JSON.parse(text); return true; }
	catch { return false; }
}

/**
 * Return `true` when removing `[\t\n\r]` controls from `raw` skipped at least
 * one control byte between `scanStart` and `scanEnd` (inclusive indices in
 * `stripUrlControls(raw)`).
 * @param {string} raw
 * @param {number} scanStart
 * @param {number} scanEnd
 */
function rangeHasUrlControl(raw, scanStart, scanEnd) {
	if (!/[\t\n\r]/.test(raw) || scanEnd <= scanStart) return false;
	let pos = 0;
	let origStart = -1;
	for (let i = 0; i < raw.length; i++) {
		const code = raw.charCodeAt(i);
		if (code === 9 || code === 10 || code === 13) continue;
		if (pos === scanStart) origStart = i;
		if (pos === scanEnd) return (i - origStart) !== (scanEnd - scanStart);
		pos++;
	}
	return false;
}

/**
 * Free text can wrap an address in punctuation or terminal formatting.
 * Recognize the address itself instead of enumerating diagnostic delimiters.
 * A slash after an ordinary path word belongs to that path.
 * @param {string} scan
 * @param {number} i
 */
function startsAddressPath(scan, i) {
	if (scan[i + 1] === '/') return scan[i - 1] !== ':';
	// Escaped slashes are decoded in the companion scan. Counting each
	// one as a socket start would misread JSON-quoted network URLs.
	if (!/[a-z0-9/\\]/i.test(scan[i - 1])) return true;
	// ANSI SGR (color/style) ends with a letter. Walk only its parameters.
	if (scan[i - 1] !== 'm') return false;
	let p = i - 2;
	while (p >= 0 && /[0-9:;]/.test(scan[p])) p--;
	return scan[p] === '\x9b' || (scan[p] === '[' && scan[p - 1] === '\x1b');
}

/**
 * Return `true` if `token` or any candidate start in `rawStarts` within
 * `[minStart, end)` begins a bare host / IPv6 / path address ending at `end`
 * (matching `/^(?:\[[\da-f:.]+\]|[^:/?#@&= ]+)(?::\d*)?(?:\/[^?#]*)?$/i`).
 * Sweeps backwards once in O(end - minStart) so internal controls or brackets
 * cannot clobber an earlier host start and total work across all `?` stays O(N).
 * @param {string} scan
 * @param {number[]} rawStarts
 * @param {number} token
 * @param {number} minStart
 * @param {number} end
 */
function hasBareQueryHost(scan, rawStarts, token, minStart, end) {
	if (minStart >= end) return false;
	let rIdx = rawStarts.length - 1;
	while (rIdx >= 0 && rawStarts[rIdx] >= end) rIdx--;
	let slash = end;
	let badHostChar = end;
	let nonDigit = end;
	let colonPos = -1;
	let validPortAtColon = false;
	let validIpv6Close = -1;
	let badIpv6 = end;
	for (let p = end - 1; p >= minStart; p--) {
		const ch = scan[p];
		if (ch === ']') {
			validIpv6Close = (p + 1 === slash || (p + 1 === colonPos && validPortAtColon)) ? p : -1;
			badIpv6 = p;
		} else if (ch !== '[' && !/[\da-f:.]/i.test(ch)) {
			badIpv6 = p;
		}
		if (ch === ':') {
			// pg also accepts opaque URLs such as db:main?host=...&password=...
			// with a non-numeric path after the colon instead of a port.
			if (p > minStart && /[a-z]/i.test(scan[p - 1]) && scan[p + 1] !== '\\' && badHostChar === slash) return true;
			colonPos = p;
			validPortAtColon = nonDigit >= slash;
		}
		// Whatever stands before an @ is the user of this host.
		if (ch === '@' && p + 1 < slash && (badHostChar === slash || (badHostChar === colonPos && validPortAtColon))) return true;
		if (ch === '/') slash = p;
		if (ch < '0' || ch > '9') nonDigit = p;
		if (':/?#@&= '.includes(ch)) badHostChar = p;

		let isStart = p === token;
		while (rIdx >= 0 && rawStarts[rIdx] >= p) {
			if (rawStarts[rIdx] === p) isStart = true;
			rIdx--;
		}
		if (isStart) {
			if (ch === '[') {
				if (validIpv6Close > p + 1 && badIpv6 === validIpv6Close) return true;
			} else if (badHostChar > p) {
				if (badHostChar === slash || (badHostChar === colonPos && validPortAtColon)) return true;
			}
		}
		if (ch === '[') badIpv6 = p;
	}
	return false;
}

const CONNECTION_TOKEN_BOUNDARY = /[ ('"\x60\u2018-\u201f\u200b=,;{<>|]/;
const HOST_START = /[^ /?#]/;
const SEPARATE_ADDRESS_USER_RE = /^[('"<]*(?:[._%+-]*[A-Za-z0-9][\w.%+-]*)?$/;
const MAIL_LOCAL_RE = /^[('"<]*[._%+-]*[A-Za-z0-9][\w.%+-]*$/;
const SINGLE_LABEL_HOST_RE = /^[A-Za-z0-9]+(?:[-_]+[A-Za-z0-9]+)*$/;
const MULTI_LABEL_HOST_RE = /^[A-Za-z0-9]+(?:[-_]+[A-Za-z0-9]+)*(?:\.[A-Za-z0-9]+(?:[-_]+[A-Za-z0-9]+)*)+$/;

/** @param {string} text */
function isValidIpv4Literal(text) {
	const parts = text.split('.');
	if (parts.length !== 4) return false;
	for (const part of parts) {
		if (!/^(?:0|[1-9]\d{0,2})$/.test(part)) return false;
		if (Number(part) > 255) return false;
	}
	return true;
}

/** @param {string} inner */
function isValidIpv6Literal(inner) {
	if (inner.length < 2 || inner.length > 45 || !inner.includes(':') || !/^[\da-f:.]+$/i.test(inner)) return false;
	if (inner.includes(':::') || inner.includes('..') || inner.startsWith('.') || inner.endsWith('.')) return false;
	const halves = inner.split('::');
	if (halves.length > 2) return false;
	let groups = 0;
	for (let h = 0; h < halves.length; h++) {
		const half = halves[h];
		if (half === '') continue;
		const items = half.split(':');
		for (let i = 0; i < items.length; i++) {
			const item = items[i];
			if (item === '') return false;
			if (item.includes('.')) {
				if (h !== halves.length - 1 || i !== items.length - 1 || !isValidIpv4Literal(item)) return false;
				groups += 2;
			} else if (/^[\da-f]{1,4}$/i.test(item)) {
				groups += 1;
			} else {
				return false;
			}
		}
	}
	return halves.length === 2 ? groups < 8 : groups === 8;
}

/**
 * Validate an address or email hostname with optional port and trailing prose
 * wrappers/punctuation. Never accepts trailing wrappers before `/`, `?`, `#`,
 * never accepts trailing `.` on a single-label host, and validates bracketed
 * IPv6 literals strictly.
 * @param {string} rawHost
 * @param {{ allowPort: boolean, allowSingleLabel: boolean, allowIpv6: boolean, allowTrailingPunct: boolean, allowLocalhost?: boolean }} opts
 */
function isValidProseHost(rawHost, opts) {
	let host = rawHost;
	let hadTrailingDot = false;
	if (opts.allowTrailingPunct) {
		const punct = /[.,;]$/.exec(host);
		if (punct) {
			hadTrailingDot = punct[0] === '.';
			host = host.slice(0, -1);
		}
		host = host.replace(/[)'">]+$/, '');
	}
	if (host.length === 0) return false;
	if (opts.allowPort) {
		const port = /:(\d+)$/.exec(host);
		if (port) {
			if (!/^(?:0|[1-9]\d{0,4})$/.test(port[1]) || Number(port[1]) > 65535) return false;
			host = host.slice(0, -port[0].length);
		}
	}
	if (host.startsWith('[') && host.endsWith(']')) {
		return opts.allowIpv6 && isValidIpv6Literal(host.slice(1, -1));
	}
	if (MULTI_LABEL_HOST_RE.test(host)) return true;
	if (hadTrailingDot) return false;
	if (opts.allowLocalhost && host.toLowerCase() === 'localhost') return true;
	return opts.allowSingleLabel && SINGLE_LABEL_HOST_RE.test(host);
}

/**
 * Shared classifier for prose-preceded addresses (`user:pass@host`) and emails
 * (`ops@example.org`) used by both the core diagnostic label rule and Lua
 * header stripping so both enforce identical control, delimiter and host bounds.
 * @param {string} scan
 * @param {number} wordBeforeAt
 * @param {number} lastAt
 * @param {number} hostEnd
 * @param {boolean} hasEarlierAt
 * @param {boolean} hasControl
 * @param {boolean} hasUrlTail
 */
function classifyProseAddress(scan, wordBeforeAt, lastAt, hostEnd, hasEarlierAt, hasControl, hasUrlTail) {
	if (hasEarlierAt || hasControl || lastAt <= wordBeforeAt || hostEnd <= lastAt + 1) {
		return { separateAddress: false, mailHost: false };
	}
	const word = scan.slice(wordBeforeAt, lastAt);
	const host = scan.slice(lastAt + 1, hostEnd);
	const wordColon = word.indexOf(':');
	const separateAddress = wordColon !== -1 && wordColon + 1 < word.length &&
		SEPARATE_ADDRESS_USER_RE.test(word.slice(0, wordColon)) &&
		isValidProseHost(host, { allowPort: true, allowSingleLabel: true, allowIpv6: true, allowTrailingPunct: !hasUrlTail });
	const mailHost = !hasUrlTail && wordColon === -1 &&
		MAIL_LOCAL_RE.test(word) &&
		isValidProseHost(host, { allowPort: false, allowSingleLabel: false, allowIpv6: false, allowTrailingPunct: true });
	return { separateAddress, mailHost };
}

/**
 * Return `true` when every redaction range found in `prefix + safeRest` under
 * `unescapeSlashes` starts inside `safeRest` and covers only an already-masked
 * `***` token (optionally closed by trailing JSON string/container punctuation).
 * @param {string} prefix
 * @param {string} safeRest
 * @param {boolean} unescapeSlashes
 */
function rangesAlreadyRedacted(prefix, safeRest, unescapeSlashes) {
	const ranges = collectRedactionRanges(prefix + safeRest, false, unescapeSlashes);
	for (const [start, end] of ranges) {
		if (start < prefix.length) return false;
		const slice = safeRest.slice(start - prefix.length, end - prefix.length);
		if (!/^\*\*\*(?:"[\s\}\]]*)?$/.test(slice)) return false;
	}
	return true;
}

/**
 * Return `true` when every escaped-slash redaction range in `prefix + rest`
 * falls within a single JSON string token and extends past that token only
 * across closing container punctuation. Caller has already verified every
 * string token in `rest` contains no escape sequences other than `\/` or
 * `\u002f`, so JSON decoding cannot diverge from the escaped-slash scan view.
 * @param {string} prefix
 * @param {string} rest
 * @param {Array<[number, number]>} tokens
 */
function escapedJsonRangesContained(prefix, rest, tokens) {
	const ranges = collectRedactionRanges(prefix + rest, false, true);
	for (const [start, end] of ranges) {
		if (start < prefix.length) return false;
		const s = start - prefix.length;
		const e = end - prefix.length;
		let matched = false;
		for (let i = 0; i < tokens.length; i++) {
			const [tStart, tEnd] = tokens[i];
			if (s > tStart && s < tEnd - 1) {
				if (e > tEnd - 1 && !/^[\s\}\]]*$/.test(rest.slice(tEnd, e))) return false;
				matched = true;
				break;
			}
		}
		if (!matched) return false;
	}
	return true;
}

/**
 * Verify that stripping a Lua error header before `rest` cannot expose a bare
 * ioredis credential (`<secret>@host`, `@host?password=`), a query password
 * that the header's own `@` marker would have activated, or any credential that
 * raw non-JSON scanning would have scrubbed on a JSON-shaped detail.
 * @param {string} head
 * @param {string} rest
 * @param {boolean} isCompile
 * @param {boolean} hasTrailer
 * @param {string} safeRest
 */
function canStripLuaHeader(head, rest, isCompile, hasTrailer, safeRest) {
	const isJson = isValidJsonContainer(rest);
	const headColon = head.indexOf(':');
	const headPg = headColon !== -1 && /(?:^|[\s('"=,;{<>|\[])postgres(?:ql)?:/i.test(head);
	const scanRest = stripUrlControls(rest);
	let authEnd = 0;
	let lastAt = -1;
	while (authEnd < scanRest.length && !'/#?'.includes(scanRest[authEnd])) {
		if (scanRest[authEnd] === '@') lastAt = authEnd;
		authEnd++;
	}
	if (isJson) {
		// Validate the raw JSON bytes directly against both the raw and
		// escaped-slash scanners so JSON decoding cannot hide bare colons,
		// escapes, socket paths, or open queries across string boundaries.
		const prefixes = ['_ '];
		if (headColon !== -1) {
			if ((hasTrailer || headPg) && lastAt !== -1) return false;
			prefixes.push('x: ');
			if (head.indexOf('@', headColon + 1) !== -1 || headPg) {
				prefixes.push('x://h/ ');
			}
		}
		const restHasEscapedSlash = /\\(?:\/|u002f)/i.test(rest);
		const safeHasEscapedSlash = /\\(?:\/|u002f)/i.test(safeRest);
		/** @type {Array<[number, number]>} */
		const tokens = [];
		if (restHasEscapedSlash) {
			const re = /"(?:[^"\\]|\\.)*"/g;
			for (let m = re.exec(rest); m !== null; m = re.exec(rest)) {
				const inner = m[0].slice(1, -1);
				if (inner.includes('\\') && inner.replace(/\\(?:\/|u002f)/gi, '').includes('\\')) return false;
				tokens.push([m.index, m.index + m[0].length]);
			}
		}
		for (const prefix of prefixes) {
			if (redactConnectionUrl(prefix + rest, undefined, true, true) !== prefix + rest) return false;
			if (!rangesAlreadyRedacted(prefix, safeRest, false)) return false;
			if (safeHasEscapedSlash && !rangesAlreadyRedacted(prefix, safeRest, true)) return false;
			if (restHasEscapedSlash && !escapedJsonRangesContained(prefix, rest, tokens)) return false;
		}
		return true;
	}
	if (headColon === -1) return true;
	if (lastAt !== -1) {
		if (!/[^ /?#]/.test(scanRest[lastAt + 1] ?? '')) {
			// A trailing `@` / `@ ` before a Lua trailer still reaches the
			// trailer's `@chunk:line.` in the raw scanner, and a `postgres:`
			// header activates bare-authority redaction even without a host.
			if (hasTrailer || headPg) return false;
		} else {
			let wordBeforeAt = lastAt;
			while (wordBeforeAt > 0 && scanRest[wordBeforeAt - 1] !== ' ') wordBeforeAt--;
			let hostEnd = lastAt + 1;
			while (hostEnd < authEnd && scanRest[hostEnd] !== ' ') hostEnd++;
			const beforeWord = scanRest.slice(0, wordBeforeAt);
			const hasUrlTail = hostEnd < scanRest.length && scanRest[hostEnd] !== ' ';
			const ctrlEnd = hasUrlTail ? hostEnd : hostEnd - 1;
			// Reject any earlier `@` anywhere before `lastAt` (inline or across a newline)
			// and any stripped control or invalid delimiter/host inside `[wordBeforeAt, ctrlEnd]`
			// so credentials cannot fuse into or impersonate an email or separate address.
			const hasEarlierAt = scanRest.slice(0, lastAt).includes('@');
			const hasControl = hostEnd > lastAt + 1 && rangeHasUrlControl(rest, wordBeforeAt, ctrlEnd);
			const { separateAddress, mailHost } = classifyProseAddress(scanRest, wordBeforeAt, lastAt, hostEnd, hasEarlierAt, hasControl, hasUrlTail);
			const hasProseBefore = /(?!\p{Default_Ignorable_Code_Point})[\p{L}\p{N}]/u.test(beforeWord);
			let compileNearAt = false;
			if (isCompile) {
				const nl = rest.search(/\r?\n/);
				const firstLine = nl === -1 ? rest : rest.slice(0, nl);
				const stackTail = nl === -1 ? '' : rest.slice(nl);
				// Only allow closed-vocabulary Lua 5.1 compiler diagnostics before ` near '@'`,
				// never arbitrary text that could carry a secret.
				if (/^(?:unexpected symbol|syntax error|malformed number|unfinished (?:long )?(?:string|comment)|no loop to break|ambiguous syntax \(function call x new statement\)|cannot use '\.\.\.' outside a vararg function|'(?:<name>|<eof>|<number>|<string>|and|break|do|else|elseif|end|false|for|function|if|in|local|nil|not|or|repeat|return|then|true|until|while|\.\.\.?|[^\w\s:@?])' expected(?: \(to close '(?:do|function|if|repeat|while|[(\[{])' at line \d+\))?) near '@'$/.test(firstLine)) {
					if (stackTail.length === 0) {
						compileNearAt = true;
					} else {
						const scanStack = stripUrlControls(stackTail);
						const sep = scanStack.search(/[/?#]/);
						compileNearAt = !(sep === -1 ? scanStack : scanStack.slice(0, sep)).includes('@');
					}
				}
			}
			if (!(separateAddress || (mailHost && hasProseBefore) || compileNearAt)) return false;
		}
	}
	if (rest.includes('?') && redactConnectionUrl('x://h/ ' + rest, undefined, true).slice(7) !== redactConnectionUrl('_ ' + rest, undefined, true).slice(2)) {
		return false;
	}
	return true;
}

/**
 * Use the scanner's exact authority, query and socket-path rules to verify that
 * splitting out a trailing ` script: <id>, on @<chunk>:<line>.` cannot hide an
 * unclosed URL/bare authority, an open query, or a cross-newline credential.
 * @param {string} head
 * @param {string} detail
 * @param {string} trailer
 * @param {string} tail
 * @param {string} safeTail
 * @param {string} safeDetail
 */
function canSplitLuaTrailer(head, detail, trailer, tail, safeTail, safeDetail) {
	if (!canSplitLuaTrailerView(head, detail, trailer, tail, safeTail, safeDetail, false)) return false;
	if (/\\(?:\/|u002f)/i.test(detail) && !canSplitLuaTrailerView(head, detail, trailer, tail, safeTail, safeDetail, true)) return false;
	return true;
}

/**
 * @param {string} head
 * @param {string} detail
 * @param {string} trailer
 * @param {string} tail
 * @param {string} safeTail
 * @param {string} safeDetail
 * @param {boolean} unescapeSlashes
 */
function canSplitLuaTrailerView(head, detail, trailer, tail, safeTail, safeDetail, unescapeSlashes) {
	const { scan, controlCount } = buildScan(detail, unescapeSlashes);
	const selfContainedJson = unescapeSlashes && tail.length === 0 && isValidJsonContainer(detail) &&
		safeDetail !== detail && /^ script: (?:[\da-f]{40}, )?on @/i.test(trailer);
	const detailRootSocket = scan[0] === '/' && !(scan[1] === '/' && !(controlCount !== null && controlCount[1] > controlCount[0]));
	let token = 0, rawToken = 0, lastColon = -1, lastQuestion = -1, lastHash = -1;
	const rawStarts = [];
	const headColon = head.indexOf(':');
	let headActive = headColon !== -1 && (head.indexOf('@', headColon + 1) !== -1 || /(?:^|[\s('"=,;{<>|\[])postgres(?:ql)?:/i.test(head));
	if (!headActive && headColon !== -1) {
		for (let end = 0; end < scan.length && !'/#?'.includes(scan[end]); end++) {
			if (scan[end] === '@' && HOST_START.test(scan[end + 1] ?? '')) { headActive = true; break; }
		}
	}
	let active = headActive, query = false, fragment = false, pendingQuery = headActive;
	let socketPath = detailRootSocket, socketQuery = false;
	let networkPath = -1, authorityEnd = -1, lastAt = -1, lastHostAt = -1;
	for (let i = 0; i < scan.length; i++) {
		const char = scan[i];
		const hadRawControl = controlCount !== null && i > 0 && controlCount[i] > controlCount[i - 1];
		if (hadRawControl) { rawToken = i; rawStarts.push(i); }
		const slashBoundary = char === '/' && (i === token || hadRawControl || (i !== networkPath && startsAddressPath(scan, i)));
		const scheme = char === ':' && scan.startsWith('//', i + 1);
		const validTokenScheme = scheme && lastColon < token && /^[a-z][a-z0-9+.-]*$/i.test(scan.slice(token, i));
		const relative = slashBoundary && scan[i + 1] === '/';
		const immediateDoubleSlash = scan[i + 1] === '/' && !(controlCount !== null && controlCount[i + 1] > controlCount[i]);
		if (slashBoundary && !immediateDoubleSlash) socketPath = true;
		let name = null;
		if (char === ':' && !scheme) {
			if (lastColon < token && lastQuestion < token && /^[^:/?# ]*$/.test(scan.slice(token, i))) {
				name = scan.slice(token, i);
			} else if (rawToken > token && lastColon < rawToken && lastQuestion < rawToken && /^[^:/?# ]*$/.test(scan.slice(rawToken, i))) {
				name = scan.slice(rawToken, i);
			}
		}
		const pgScheme = char === ':' && !scheme && /postgres(?:ql)?$/i.test(scan.slice(Math.max(0, i - 10), i));
		const bare = name !== null || pgScheme;
		if (char === ':') lastColon = i;
		if (scheme || relative || bare) {
			const start = scheme ? i + 3 : relative ? i + 2 : i + 1;
			if (start >= authorityEnd) {
				authorityEnd = start;
				lastAt = -1;
				lastHostAt = -1;
				while (authorityEnd < scan.length && !'/#?'.includes(scan[authorityEnd])) {
					if (scan[authorityEnd] === '@') {
						lastAt = authorityEnd;
						if (HOST_START.test(scan[authorityEnd + 1] ?? '')) lastHostAt = authorityEnd;
					}
					authorityEnd++;
				}
				// A bracketed IPv6 host or a trailing DNS dot can end in
				// punctuation just before the network URL's path.
				if ((scheme || relative) && !/\s/.test(scan.slice(start, authorityEnd))) networkPath = authorityEnd;
			}
			if ((scheme || relative) && authorityEnd === scan.length) {
				if (!selfContainedJson || lastAt < start) return false;
				const rawAt = detail.lastIndexOf('@');
				const hostTail = rawAt === -1 ? null : /^([^"\s\}\]]+)"[\s\}\]]*$/.exec(detail.slice(rawAt + 1));
				if (!hostTail || !isValidProseHost(hostTail[1], { allowPort: true, allowSingleLabel: true, allowIpv6: true, allowTrailingPunct: false, allowLocalhost: true })) {
					return false;
				}
			}
			if (bare && authorityEnd === scan.length) {
				if (lastAt < start) return false;
				// Validate the raw detail suffix after the final `@` so tab
				// characters cannot fuse a trailing secret into the hostname.
				const rawAt = detail.lastIndexOf('@');
				const host = rawAt === -1 ? '' : detail.slice(rawAt + 1);
				if (!/^ script: (?:[\da-f]{40}, )?on @/i.test(trailer) || !isValidProseHost(host, { allowPort: true, allowSingleLabel: false, allowIpv6: true, allowTrailingPunct: false, allowLocalhost: true })) {
					return false;
				}
			}
			if (scheme || relative || pgScheme || lastHostAt >= start) {
				active = true;
				pendingQuery = true;
				fragment = false;
				if (!detailRootSocket && validTokenScheme) socketPath = false;
			}
		}
		if (char === '?') {
			if (socketPath) { socketQuery = true; socketPath = false; }
			const minStart = Math.max(token, lastQuestion + 1, lastHash + 1);
			const leadingQuery = (i === token || i === rawToken) && i + 1 < scan.length && scan[i + 1] !== ' ' && scan[i + 1] !== '#';
			if (leadingQuery || hasBareQueryHost(scan, rawStarts, token, minStart, i)) {
				active = true;
				pendingQuery = true;
				fragment = false;
			}
			lastQuestion = i;
		}
		if (char === '#') lastHash = i;
		if (CONNECTION_TOKEN_BOUNDARY.test(char)) { token = i + 1; rawToken = i + 1; rawStarts.length = 0; }
		else if (char === '[') { rawStarts.push(i); rawToken = i + 1; rawStarts.push(i + 1); }
		else if (/[\s\x00-\x1f]/.test(char)) { rawToken = i + 1; rawStarts.push(i + 1); }
		if (!active) continue;
		if (char === '#') { fragment = true; query = false; pendingQuery = false; }
		else if (char === '?' && (!query || pendingQuery) && !fragment) { query = true; pendingQuery = false; }
	}
	if (socketQuery || (query && !selfContainedJson)) return false;
	if (tail.length > 0) {
		const scanTail = stripUrlControls(tail);
		const firstSep = scanTail.search(/[/?#]/);
		if ((firstSep === -1 ? scanTail : scanTail.slice(0, firstSep)).includes('@')) return false;
		if (redactConnectionUrl('x://h/ ' + tail, undefined, true) !== 'x://h/ ' + safeTail) return false;
		if (socketPath && (redactConnectionUrl('/s.' + tail, undefined, true) !== '/s.' + safeTail || redactConnectionUrl('/s ' + tail, undefined, true) !== '/s ' + safeTail)) return false;
	}
	return true;
}

/** @param {string} key */
function isPasswordParameter(key) {
	try { return /^(?:password|pass|pwd|sslpassword|sentinelpassword)$/i.test(decodeURIComponent(key.replace(/\+/g, ' '))); }
	catch { return false; }
}

const WARN_MAX_NODES = 1000;

/**
 * Create a one-shot warner for sensitive userData keys. The returned
 * function recursively scans up to depth 3 (within a bounded node budget,
 * skipping binary views), calls console.warn on the first match it finds,
 * and latches so subsequent calls are no-ops.
 *
 * @param {string} prefix - Module label, e.g. "redis/cursor".
 */
export function createSensitiveWarner(prefix) {
	let warned = false;
	function scan(data, depth, budget) {
		if (warned || !data || typeof data !== 'object') return;
		if (ArrayBuffer.isView(data) || data instanceof ArrayBuffer) return;
		if (depth > 3 || budget.n >= WARN_MAX_NODES) return;
		budget.n++;
		if (Array.isArray(data)) {
			if (depth >= 3) return;
			for (let i = 0; i < data.length; i++) {
				if (budget.n >= WARN_MAX_NODES) return;
				budget.n++;
				const item = data[i];
				if (item && typeof item === 'object') {
					scan(item, depth + 1, budget);
					if (warned) return;
				}
			}
			return;
		}
		for (const k in data) {
			if (!Object.hasOwn(data, k)) continue;
			if (budget.n >= WARN_MAX_NODES) return;
			budget.n++;
			if (SENSITIVE_WARN_RE.test(k)) {
				console.warn(
					`[extensions] [${prefix}] userData key "${k}" looks sensitive; ` +
					'use the select option to strip it before broadcasting\n' +
					'  See: https://svti.me/userdata-sensitive'
				);
				warned = true;
				return;
			}
			if (depth < 3) {
				const v = data[k];
				if (typeof v === 'object' && v !== null) {
					scan(v, depth + 1, budget);
					if (warned) return;
				}
			}
		}
	}
	function warn(data, depth) {
		if (warned || !data || typeof data !== 'object') return;
		scan(data, depth === undefined ? 0 : depth, { n: 0 });
	}
	return warn;
}

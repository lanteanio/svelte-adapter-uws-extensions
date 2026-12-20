// jsonb interprets Unicode escapes, including in keys. Count only the run
// immediately before each candidate: the runs are disjoint, even on a string
// made entirely of backslashes. JSON.rawJSON can also supply escaped pairs.
function unsupportedEscape(text) {
	// Escaped quotes and line breaks are common. Skip the regular expression
	// unless the text can hold one of the two escapes.
	if (!text.includes('\\') || !(text.includes('u0000') || text.includes('ud') || text.includes('uD'))) return false;
	const escapes = /\\u(0000|[dD][89a-fA-F][0-9a-fA-F]{2})/g;
	let match;
	while ((match = escapes.exec(text))) {
		let first = match.index;
		while (first > 0 && text.charCodeAt(first - 1) === 92) first--;
		if ((match.index - first) % 2) continue;
		const unit = parseInt(match[1], 16);
		if (unit === 0 || unit >= 0xdc00 || !text.startsWith('\\u', escapes.lastIndex)) return true;
		const next = parseInt(text.slice(escapes.lastIndex + 2, escapes.lastIndex + 6), 16);
		if (next < 0xdc00 || next > 0xdfff) return true;
		escapes.lastIndex += 6;
	}
	return false;
}

function wrapperText(value) {
	const field = value?.['svti:json'];
	if (typeof field !== 'string' || !field.startsWith('v1:')) return null;
	return Object.hasOwn(value, 'svti:json') && Object.keys(value).length === 1 ? field.slice(3) : null;
}

// Accept the exact JSON already checked against the store's byte limit.
// A second stringify of the application value could call toJSON twice.
export function encodeJsonb(text) {
	if (typeof text !== 'string') return text;
	// A raw JSON string can bypass stringify's escaping of lone code units.
	if (!text.isWellFormed()) text = text.replace(/[\ud800-\udfff]/gu, c => '\\u' + c.charCodeAt(0).toString(16));
	if (!unsupportedEscape(text)) {
		// Escape only actual collisions, keeping other paths queryable in SQL.
		if (!text.startsWith('{"svti:json":')) return text;
		const value = JSON.parse(text);
		if (decodeJsonb(value) === value) return text;
	}
	// Raw JSON may spell escapes or numbers differently. Use one canonical
	// spelling so old application strings remain distinguishable on read.
	return JSON.stringify({ 'svti:json': 'v1:' + JSON.stringify(JSON.parse(text)) });
}

export function decodeJsonb(value) {
	const text = wrapperText(value);
	if (text !== null) {
		try {
			// Old rows can contain arbitrary strings here, even valid JSON.
			// Unwrap only one layer, including for nested application wrappers.
			let json = text, decoded;
			while (json !== null) {
				const parsed = JSON.parse(json);
				if (JSON.stringify(parsed) !== json) return value;
				if (json === text) decoded = parsed;
				if (unsupportedEscape(json)) return decoded;
				json = wrapperText(parsed);
			}
		} catch { /* An application string that is not JSON. */ }
	}
	return value;
}

// An error has a fixed set of fields. Escape each affected field separately
// so SQL can still filter on message when code or cause needs a wrapper.
export function encodeErrorJsonb(text) {
	if (text.isWellFormed() && !text.includes('"svti:json":') && !unsupportedEscape(text)) return text;
	const error = JSON.parse(text);
	for (const key of Object.keys(error)) {
		const field = JSON.stringify(error[key]);
		const stored = encodeJsonb(field);
		if (stored !== field) error[key] = JSON.parse(stored);
	}
	return JSON.stringify(error);
}

export function decodeErrorJsonb(value) {
	if (!value || typeof value !== 'object') return value;
	const error = { ...value };
	for (const key of Object.keys(error)) error[key] = decodeJsonb(error[key]);
	return error;
}

export function displayText(text) {
	return text.toWellFormed().replaceAll('\0', '\ufffd');
}

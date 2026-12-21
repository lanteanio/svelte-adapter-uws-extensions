/**
 * Warn once for unsupported hook arguments. Never log frame contents.
 */
let _cursorHooksMessageBadShapeWarned = false;

/**
 * @param {any} data
 */
export function _warnCursorHooksMessageShape(data) {
	if (_cursorHooksMessageBadShapeWarned) return;
	_cursorHooksMessageBadShapeWarned = true;
	const got = Array.isArray(data) ? 'Array' : data === null ? 'null' : typeof data;
	console.warn(
		'[redis/cursor] hooks.message called with unexpected shape (' + got + '). ' +
		'Pass the adapter context unchanged, a parsed object in msg or data, ' +
		'or JSON bytes in data (ArrayBuffer or Uint8Array). ' +
		'This warning fires once per process.\n' +
		'  See: https://svti.me/cursor-hooks-message'
	);
}

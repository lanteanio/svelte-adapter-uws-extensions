import { userIdText } from './forget-identity.js';

// A shared topic names no tenant, so the stored owner of its record does.
// JSON keeps any two of these pairs apart, whatever a user id contains.
export function participantKey(tenantId, userId) {
	return JSON.stringify([tenantId, userId]);
}

// Extract before JSON conversion: a non-finite id must never silently
// turn into an explicit null. Freeze the bytes before waiting for I/O.
export function sharedCapture(snap, forgetUserId, forgetTenantId) {
	if (typeof snap.topic !== 'string' || !snap.topic.startsWith('@s/')) return null;
	if (!forgetUserId || !forgetTenantId) throw new Error('Shared dead letters require forgetUserId and forgetTenantId');
	const input = { topic: snap.topic, event: snap.event, data: snap.data };
	const named = forgetUserId(input);
	const userId = userIdText(named);
	let tenantId = null, key = null;
	if (named !== null) {
		if (userId === null) throw new TypeError('Shared forgetUserId must return a user id or explicit null');
		tenantId = forgetTenantId(input);
		if (tenantId !== null && (typeof tenantId !== 'string' || !/^[a-zA-Z0-9_-]{1,64}$/.test(tenantId))) {
			throw new TypeError('Shared forgetTenantId must return a valid tenant id or explicit null');
		}
		key = participantKey(tenantId, userId);
	}
	// An unserializable retry may still have a live receipt or an erasure fence.
	let json, serializationError;
	try { json = JSON.stringify(snap.data) ?? 'null'; } catch (error) { serializationError = { error }; }
	return { json, serializationError, userId, tenantId, key };
}

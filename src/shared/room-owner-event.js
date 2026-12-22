/**
 * The entries svelte-realtime writes when the owner of a room changes. They
 * name the owner by participant key and no application code builds them, so an
 * application's `forgetUserId` cannot read them. Stores recognize them instead.
 *
 * @module svelte-adapter-uws-extensions/shared/room-owner-event
 */

export const OWNER_TOPIC_SUFFIX = ':owner';

const textOrNull = value => value === null || typeof value === 'string';

/** Event `set` with exactly `{ key, reason }`, each a string or null, on a `:owner` topic. */
export function isRoomOwnerEvent(topic, event, data) {
	return event === 'set' && topic.endsWith(OWNER_TOPIC_SUFFIX)
		&& data !== null && typeof data === 'object'
		&& data.key !== undefined && textOrNull(data.key)
		&& data.reason !== undefined && textOrNull(data.reason)
		&& Object.keys(data).length === 2;
}

/**
 * The participant key of a user. A shared topic holds the users of all
 * tenants, so there the key names the tenant, and `__auth_` keeps an id that
 * starts with `@` apart from such a key.
 * @param {boolean} shared
 * @param {string | null} tenantId
 * @param {string} userId
 */
export function roomOwnerKey(shared, tenantId, userId) {
	if (!shared) return userId;
	if (tenantId !== null) return '@t/' + tenantId + '/' + userId;
	return userId.startsWith('@') ? '__auth_' + userId : userId;
}

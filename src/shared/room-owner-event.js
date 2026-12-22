/**
 * The entries svelte-realtime writes when the owner of a room changes. They
 * name the owner by participant key and no application code builds them, so an
 * application's `forgetUserId` cannot read them. Stores recognize them instead.
 *
 * @module svelte-adapter-uws-extensions/shared/room-owner-event
 */

import { TENANT_TOPIC_NS } from './tenant-topic.js';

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
 * The participant key svelte-realtime gives a signed-in user. `anon` and
 * `__guest_` keys belong to visitors, so an id of that form gets `__auth_` in
 * front, and so does one that already starts with it. A shared topic holds the
 * users of all tenants: there the key names the tenant, and `__auth_` also keeps
 * an id that starts with `@` apart from such a key.
 * @param {boolean} shared
 * @param {string | null} tenantId
 * @param {string} userId
 */
export function roomOwnerKey(shared, tenantId, userId) {
	const key = userId === 'anon' || userId.startsWith('__guest_') || userId.startsWith('__auth_') ? '__auth_' + userId : userId;
	if (!shared) return key;
	if (tenantId !== null) return TENANT_TOPIC_NS + tenantId + '/' + key;
	return key.startsWith('@') ? '__auth_' + key : key;
}

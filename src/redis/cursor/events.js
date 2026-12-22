/** Wire-protocol event names this module emits. */
export const EVENTS = Object.freeze({
	CATALOG: 'catalog',
	JOIN: 'join',
	// Between instances only: movers whose rows are in the room hash now.
	STORED: 'stored',
	ROSTER: 'roster',
	UPDATE: 'update',
	REMOVE: 'remove',
	BULK: 'bulk',
	TIME: 'time',
	YOU: 'you'
});

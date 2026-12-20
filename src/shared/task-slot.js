// Internal coordination between the task runner and the two result stores.
// Keep the hook when a store wraps a slot with object spread.
export const taskLease = Symbol.for('svti.idempotency.taskLease');

/** Reserved unsequenced external-source notice, adapter PROTOCOL.md section 4.1. */
export const GAP_EVENT = '__realtime.gap';
/** Source of the notice of a replay store that lost an event. */
export const REPLAY_GAP = 'replay';

// Space out reloads when a connection repeatedly drops and comes back.
export const GAP_HOLD_MS = 1000;
export const GAP_MIN_SPACING_MS = 10000;
// A round can reach many small topics together. Allow 1 ms per open
// connection on the worker or per topic subscriber, whichever is larger.
export const GAP_MAX_JITTER_MS = 2000;

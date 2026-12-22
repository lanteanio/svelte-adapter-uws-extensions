// Native breaker identity and scrape-time state; no tenant keys leave the process.
// Shared by every loaded copy of the package, so each recognizes such a breaker.
export const breakerStates = globalThis[Symbol.for('svelte-adapter-uws-extensions.breaker.states.v1')] ??= new WeakMap();

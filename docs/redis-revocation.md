# Redis identity revocation

A worker creates one registry for each identity namespace. Use this when logout, a ban or erasure must close an authenticated user's sockets across replicas. The adapter's worker-local `createRevocation` (`svelte-adapter-uws/plugins/revocation`) supplies the local revocation rules; `svelte-adapter-uws-extensions/redis/revocation` distributes commands across workers. Redis retains a digest and reason for each command until every registered worker has acknowledged it and `windowMs` has elapsed.

```js
import { createRevocation } from 'svelte-adapter-uws-extensions/redis/revocation';

const revocations = createRevocation(redis, {
	key: data => data.userId,
	workerId: process.env.REVOCATION_WORKER_ID,
	secret: Buffer.from(process.env.REVOCATION_KEY, 'base64'),
	windowMs: 60_000
});
await revocations.ready();

export const hooks = {
	open(ws) {
		if (!revocations.hooks.open(ws)) return;
		// Continue the application's authenticated open.
	},
	close(ws, ctx) {
		// Complete the application's presence close first.
		revocations.hooks.close(ws, ctx);
	}
};

export async function revokeAccess(identity, caller) {
	await deleteSession(identity);
	const closedHere = await revocations.revoke(identity, { reason: 'session_revoked', keep: caller });
	return closedHere;
}
```

Generate at least 32 cryptographically random secret bytes and distribute the same secret to all workers. The synchronous selector reads authenticated upgrade data. Returning null or undefined opts a socket out. A reason must be an adapter revocation token. Each matching socket receives close code 4403, and the client does not connect again. The optional keep socket stays open on the origin so it can return a response. The application must restrict its remaining actions.

Awaiting `revoke` confirms local close requests and Redis acceptance. Its result counts local sockets. Other workers receive commands on their next poll or reconnect. If erasure requires synchronous access denial, invalidate credentials and gate subsequent operations before starting it. A disconnected worker refuses new authenticated opens [with a code to retry](#what-a-page-gets) until it has caught up. Anonymous opens continue. A delayed command still closes existing sockets.

## Signing in again

For `windowMs` after a revocation each worker also refuses connections of that identity whose upgrade was already in flight, because their `upgrade` hook may have read the session just before it ended. Set `windowMs` at least as long as the adapter's `upgradeTimeout`. The window is measured on Redis, so a worker that reads the command late applies only what remains of it.

A connection whose upgrade starts later is admitted. A user who signs in again connects at once, and so does a new tab with a session you kept. This relies on two things in your app: end the session in your store before you call `revoke`, and read the authoritative session in the `upgrade` hook. Behind a cache that can still serve an ended session, the ended session gets in again.

A worker other than the origin counts from the moment it has read the command, normally within `pollIntervalMs` (100 ms by default). It closes a connection that was opened there before that, also one with a new session.

Past `maxRecent` recorded identities, a worker refuses every identified connection whose upgrade was in flight at the last revocation it could not record, with the reason `policy`. On an adapter without `upgradeStartedAt()` in its `connection` entry, every upgrade counts as in flight, so the identity stays refused for the whole window.

With `svelte-realtime`, `createRevocation` is a separate registry rather than a transport for `live.revoke` (`realtime({ revocation: { transport } })`): `live.revoke` supports user, session and tenant targets with `excludeSessionId` over a best-effort transport, whereas `createRevocation` revokes one identity per socket with durable stream catch-up, a window for upgrades in flight and a `keep` socket, so wiring both runs two registries that each close matching sockets with 4403.

## What a page gets

After 4403 the client stops for good. Only somebody who was revoked gets it, apart from the last two rows. After 1012 and 1013 the client connects again by itself, first after about 3 seconds, and passes your `upgrade` hook again.

| State | Connections with an identity |
| --- | --- |
| The identity was revoked | 4403 with your reason. The client stops and sets its `revoked` store. |
| The worker has not caught up: it just started, cannot reach Redis or retries a failed cleanup | New ones get 1013. Open ones stay. |
| [Redis lost history](#when-redis-loses-history) | All get 1013, on every worker. |
| `maxTracked` identities are tracked on the worker | A further identity gets 1013 until one has left. The log says so once, and again after a minute without a refusal ([message](errors.md#extensions-err-revocation-tracked-full)). |
| `destroy()` was called, or another process took the `workerId` | Open ones get 1012, new ones 1013. |
| More than `maxRecent` revocations inside the window | An upgrade that was in flight gets 4403 with `policy`. |
| `key` throws, or returns something other than a string of 1 to 256 bytes | 4403 with `policy`. |

Connections without an identity stay in all of them.

## When Redis loses history

Redis can come back without its last writes: after a restart from a snapshot or an append-only file with `everysec`, after a failover to a replica that was behind, or empty. It must not evict the four keys of a namespace either, because each eviction ends everybody's connection. Use `noeviction` or a `volatile-*` policy, as the keys have no expiry. The revocations it lost may include some that not every worker had read. A worker notices when the last entry it read or wrote, or its registration, is missing or different. Then all workers start anew, also those that noticed nothing:

1. Each worker closes its connections with an identity with 1013, calls `releaseHeld` for every hold and logs [one line](errors.md#extensions-err-revocation-history-lost).
2. It registers again and reads the revocations that Redis still has.
3. The clients come back and pass your `upgrade` hook. An upgrade that began before the new registration gets 1013 too, because its hook may have read a session that has ended since. On an adapter without `upgradeStartedAt()`, all upgrades are refused like this for `windowMs`.

From then on only your `upgrade` hook keeps out somebody whose revocation is gone. So end the session in your store before you call `revoke`, and read the authoritative session in the hook.

An entry that cannot be read, for example one written by hand, closes every worker with 1013 until you delete the four keys. Then all workers start anew. A restart alone does not help.

A loss stays unnoticed when no running process had read or written the lost revocation. That takes a worker that stops right after `revoke`, before any other worker has polled. Call `revoke` in a process that keeps running.

A server that still runs 0.6.0-next.66 does not start anew. It ends its identified connections with 4403 and refuses new ones until you restart it.

## Erasure and revocation

A plain `live.forget` call does not request revocation. Neither does deleting a
connection registry entry. When you need both operations, invalidate credentials
and block new work first. Then call `await revocations.revoke(identity)` before
`await live.forget(userId, { tenantId })`. Use the same identity your trusted
selector returned at open. If user IDs are tenant-local, include the tenant in
that identity on every worker, for example `JSON.stringify([tenantId, userId])`
within the 256-byte limit.

For an erasure request over WebSocket, pass `{ keep: ws }` only for the requesting
socket. Allow just the erasure response, then close that socket with
`ws.end(4403, 'session_revoked')`. If revocation rejects, handle the error before
proceeding with erasure. Some sockets may have closed already.

## Recovery

A receiving worker retries a failed close or hold release on its next poll. Later commands
can still close their own sockets, even across stream pages. Redis keeps the
worker's acknowledgement behind the first failed command so that a replacement
worker can recover it. Authenticated opens stay blocked on that worker while
cleanup fails. Call `ready()` to surface an outstanding failure. Shutdown retries failed
deliveries before retiring the worker slot. If cleanup still fails, `destroy()`
rejects and retains the slot. Retry `destroy()` after resolving the failure or
recover with a replacement using the same `workerId`.

To release presence holds, pass a synchronous `releaseHeld(identity)` that releases matching holds in this worker's rooms. Call the registry close hook after presence has processed close. Set `holdWindowMs` at least as long as the longest local hold and provide `heldIdentities()` when holds may survive restart or predate the hook. This callback enumerates locally held raw identities within `maxTracked`. Redis sees only namespace-scoped HMACs. Both callbacks must tolerate repeated delivery.

Use a durable Redis configuration and a stable unique `workerId` for every worker slot. A restarted slot reads the revocations still inside their window again. A previous owner that detects replacement closes its tracked sockets with 1012 and `ready()` rejects with `closed`. Of two processes with one id, the one that first registered later stays. The clock of Redis decides. If history is lost and that clock is set back while both are running, the older process can stay, and the newer one has to be restarted. Finish draining a retiring worker and await `destroy()` to close remaining tracked identities with 1012 and retire the slot. A crash leaves its slot available for recovery using the same id. Retiring a slot while it still has application-owned presence holds requires application cleanup.

Size `maxEvents` for both the peak rate over `windowMs` and the longest expected worker outage. A full stream whose oldest event is still needed refuses a new revocation with `stream_capacity`. Retry after readers catch up and the window elapses. Size `maxWorkers` for registered slots and `maxTracked` for each worker's live and held identities. Workers sharing a namespace must use the same secret, window, worker limit and stream limit. Drain and migrate to a fresh namespace when changing these settings. A transport error can follow a committed append. Retry with the same reason and keep socket, and handle repeated presence cleanup.

[Connection registry](extensions/registry.md)

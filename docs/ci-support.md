# CI support matrix

[Package overview](../README.md)

[The support matrix](https://github.com/lanteanio/svelte-adapter-uws-extensions/blob/dev/test/support-matrix.json)
selects the runtimes and service images used by CI. When changing a service
line, use its upstream support information and select a matching image digest.

## Node and clients

Every push and pull request runs the full unit/quality suite on Node 22.x, 24.x
and 26.x, following the latest patch, and on pinned Node 24.13.1. The onboarding
check also runs on the declared Node 22.0.0 floor. Existing Linux coverage is
retained. Node support dates come from the [Node release schedule](https://raw.githubusercontent.com/nodejs/Release/main/schedule.json).

| Node | Upstream EOL |
| --- | --- |
| 22 | 2027-04-30 |
| 24 | 2028-04-30 |
| 26 | 2029-04-30 |

Each push and pull request runs every service line below with locked clients on
Node 24.13.1. At 03:21 UTC daily, and on manual dispatch, the integration workflow
runs every Node 22.x/24.x/26.x and service combination with three client profiles:
locked, declared range floor, and latest. The scheduled workflow must be present
on the repository's default branch for GitHub to start scheduled runs.

The field-name tests compare the complete files and run the same names
through both copies. The published uWS adapter `0.6.0-next.98` and
`0.6.0-next.99` have two older comments and check the cache before the name
length. The test verifies both files by their SHA-256 digests for that exact
pair. Other adapter builds must match line for line.

The floor profile takes the minimum versions of ioredis, pg and the adapter
from their dependency ranges in [package.json](../package.json).

The latest profile resolves the current stable ioredis and pg
releases, including a new major, and the newest adapter release satisfying its
peer range (including prereleases). CI uses temporary installs without rewriting
the manifest or lockfile. Each job logs the installed versions and image digests.
These profiles exercise the real service suites; they do not widen published
client dependency ranges.

The packed consumer loads runtime imports from the migration guide with the
installed adapter, which supplies the testing helpers. For
TypeScript examples, only imports that remain in JavaScript run in that
consumer. The packed declaration test compiles the `RedisGroup` example
and checks that a subscription can ask the client to retry.

## Nightly Bun checks

The scheduled Integration workflow runs the standalone Redis and PostgreSQL
suites independently with the latest stable Bun and the locked ioredis
and pg drivers. A failure in one suite leaves the other running.
This covers lost Redis replies, a dropped Redis handshake, and notifications
after PostgreSQL terminates the listening session. Start Docker and run
the suites from the package root after `npm ci`.

```sh
export SVELTE_REALTIME_ADAPTER=svelte-adapter-uws
bun --bun node_modules/vitest/vitest.mjs run --config vitest.config.integration.redis.js
bun --bun node_modules/vitest/vitest.mjs run --config vitest.config.integration.postgres.js
```

The adapter selection identifies the installed helper package. Its test
server uses uWebSockets.js, which runs on Node only, so Bun skips the cases
that connect real WebSocket clients:

- all of Redis `coalesced-native`, `combined-hooks-example`,
  `cursor-empty-room`, `cursor-grant`, `cursor-message-native`,
  `cursor-movers-native`, `cursor-viewers`, `cursor-withdrawal`, `gap-notices`,
  `groups-pacing`, `guide-membership`, `join-turn-revoked`,
  `membership-orders`, `platform-inventory`, `presence-capacity`, `presence-grace-reconnect`,
  `presence-grant`, `presence-join-takeback`, `presence-observer-parity`,
  `presence-observers`, `registry-tabs`, `registry-tabs-cap`,
  `revocation-native`, `smooth-stalls`, `snapshot-after-join`, `snapshot-before-subscribe`,
  `snapshot-rate-limit`,
  `system-envelope`, `topic-generation`, `upgrade-admission-examples` and
  `watching-pages`, and of PostgreSQL `notify-subscribers`;
- single cases of Redis `breaker-compatibility`, `cursor-purge-native`,
  `doc-examples`, `presence`, `presence-recovery`,
  `ratelimit-doc-outage`, `relay-queue`, `replay`, `replay-outcome`,
  `replay-stream`, `session` and `sharded-pubsub`, and of PostgreSQL `notify` and `replay`.

## Server lines

Redis and Valkey run the standalone suite, the cluster-specific suite, and the
standalone suite mirrored onto a six-node cluster. Every applicable plugin test
runs on each line. Tests requiring a newer server capability are selected at the
documented feature floor, alongside real rejection and fallback tests:

- Redis 6.2 exercises ordinary pub/sub and the other compatible primitives; it
  verifies that sharded pub/sub and function libraries refuse activation.
- Presence requires Redis 7.4+ or Valkey 9.0+. Older lines verify its refusal
  before creating records, plus whole-key session and replay-dedup TTL fallback.
- PostgreSQL 15 verifies the real server-version refusal; the package requires
  PostgreSQL 16+. PostgreSQL 16/17/18/19 run the full database suite.
- PgBouncer runs session and transaction pool tests against each of PostgreSQL
  16/17/18/19. Its current stable release is recorded below.

Every service image is pinned by content digest in the support table. Compose
accepts INTEGRATION_REDIS_IMAGE, INTEGRATION_VALKEY_IMAGE,
INTEGRATION_POSTGRES_IMAGE and INTEGRATION_PGBOUNCER_IMAGE overrides. The default
local images stay pinned separately so a local baseline is reproducible.

| Service | Upstream-supported line | Upstream EOL |
| --- | --- | --- |
| redis | 6.2 | 2027-04-01 |
| redis | 7.2 | 2029-12-01 |
| redis | 7.4 | 2029-12-01 |
| redis | 8.2 | 2030-09-01 |
| redis | 8.4 | Not announced |
| redis | 8.6 | Not announced |
| redis | 8.8 | 2027-01-29 |
| redis | 8.10 | Not announced |
| redis | 8.12 | Not announced |
| valkey | 7.2 | 2029-04-16 |
| valkey | 8.0 | 2027-09-15 |
| valkey | 8.1 | 2030-03-31 |
| valkey | 9.0 | 2028-10-21 |
| valkey | 9.1 | 2031-05-19 |
| valkey | 9.2 | 2031-11-19 |
| postgres | 15 | 2027-11-11 |
| postgres | 16 | 2028-11-09 |
| postgres | 17 | 2029-11-08 |
| postgres | 18 | 2030-11-14 |
| postgres | 19 | 2031-11-19 |
| pgbouncer | 1.26 | Not announced |

Sources: [Redis security support](https://github.com/redis/redis/security),
[Redis lifecycle](https://redis.io/docs/latest/operate/oss_and_stack/install/version-mgmt/),
[Valkey release policy](https://valkey.io/topics/releases/),
[PostgreSQL version policy](https://www.postgresql.org/support/versioning/), and
[PgBouncer releases](https://www.pgbouncer.org/changelog.html). Redis 8.0 is excluded
because the security policy marks that branch unsupported; the security support
inventory takes precedence over its later lifecycle date. Redis 6.2 is explicitly
listed with extended security support. The community security policy still lists
Redis 8.4 and 8.6 as supported after their vendor lifecycle windows. Their
community end dates are unannounced. Redis's newest lines
have EOL listed as TBD. PgBouncer publishes a current stable release without a
calendar support schedule.

The nightly cross-product has 216 jobs and a concurrency limit of 12. Pull
requests use 24 service jobs; cluster and mirror suites run sequentially inside
each Redis/Valkey job. Each job has an isolated Compose stack. No backend service
is shared between GitHub runners.

# Contributing

Use the [issue forms](https://github.com/lanteanio/svelte-adapter-uws-extensions/issues/new/choose)
for bugs, feature requests and usage questions. Vulnerabilities use the private
route in [SECURITY.md](SECURITY.md). This is a small MIT project; the maintainer
accepts changes and there is no promised response time.

## Clone to a working demonstration

Install Node 22 or newer to run the package. For the contributor toolchain,
use Node.js 24.13.1. Install Git and
Docker with Compose v2. Start Docker before running a storage backend lane. The
NTP lane uses loopback UDP. From a fresh clone, run the following commands.

```sh
git clone --branch dev --single-branch https://github.com/lanteanio/svelte-adapter-uws-extensions.git
cd svelte-adapter-uws-extensions
npm ci
npm run preflight
npm run smoke
npm run verify:fast
```

On Linux, use glibc 2.38 or newer for uWS, for example `node:22-trixie`.
Stop if the preflight fails. It checks the installed adapter's Node, operating
system, architecture, Linux libc and native addon requirements. The
[first-success guide](docs/getting-started.md) includes expected output and
prerequisite fixes.

There is no build step: the package ships the JavaScript and adjacent declarations
under `src/`. `npm run smoke` exercises the same cursor join, move, read and remove
flow using the in-memory Redis double and a real Redis container. Two tracker
instances observe shared state; WebSocket connections use the public testing
helpers. It prints resolved package/backend versions and removes its own container
on success or failure. Docker allocates a free loopback port. The first run may
pull the Redis image. Docker absence fails the command rather than silently
substituting the mock. `npm run smoke -- --mock-only` is an explicit local-only
check, not evidence for backend behavior.

## Change-to-test map

Always run `npm run verify:fast`. Then choose the row covering the changed
behavior. A focused unit command is useful while editing; it does not replace
its corresponding real-backend lane before review.
Run one unit file with `npx vitest run test/<name>.test.js`.

Build temporary SvelteKit apps with `kitAppDirectory` from `test/helpers/kit-app.js`.
It uses the system temporary directory unless the checkout is on another
Windows drive. In that case it creates the app under the checkout so Kit
can name the linked layout relative to the app. Remove the app after the test.

In `test/adapter-loading.test.js`, each provider runs in a fresh Node process with the default flags and another with `--no-experimental-require-module`. Each process checks both Vite `noExternal` settings.

| Change | Required evidence beyond the fast lane |
|---|---|
| Prose, issue forms, contribution guide | `npm run verify:docs`; execute changed examples or commands. |
| Pure utilities, Prometheus, breaker or admission policy | `npm run verify:unit`; focused tests for every affected caller. |
| NTP clock source or UDP reply validation | `npm run verify:unit` and `npm run verify:ntp` against loopback UDP responders. |
| Redis commands, scripts, expiry, pub/sub or reconnect | `npm run verify:unit`, `npm run verify:redis`, `npm run verify:valkey`, `npm run verify:cluster`, `npm run verify:valkey-cluster`. |
| Redis keys, hash tags, routing or a shared multi-slot helper | Both cluster lanes above plus the standalone Redis and Valkey lanes. Each cluster lane includes its dedicated tests and the standalone suite mirrored onto a cluster. |
| Postgres SQL, transactions, notifications, tasks or jobs | `npm run verify:unit`, `npm run verify:postgres` and `npm run verify:pgbouncer`. |
| Dependency or lockfile changes | `npm run verify:dependencies`, a clean `npm ci`, full unit tests, and a full SBOM using the command below. |
| Public exports, declarations or package metadata | `npm run verify:unit` (includes a packed strict TypeScript consumer), the affected backend lanes, and `npm run gate:cross-repo -- --quick` when sibling contracts change. |
| Cursor/presence wire behavior or platform wrappers | Unit tests, smoke, Redis/Valkey/cluster lanes and matching lead-package wire fixtures. Coordinate sibling changes through their owning repository. |
| What a closed connection or a removed subscription must release: relay, presence, groups, replay | The affected correctness lanes plus `npm run verify:leak` (see the leak lane below). |
| Hot-path changes | Relevant correctness lanes plus a repeatable before/after benchmark from `bench/` under the same load and environment. |
| CI or verification tooling | `npm run verify:docs`, run the changed lane, and check failure as well as success behavior. |

`npm run verify:pr` combines the fast, unit and smoke lanes. It does not cover the
integration tiers. `npm run test:integration` runs every tier in sequence:
loopback NTP, standalone Redis, Postgres, Postgres behind PgBouncer, standalone Valkey, Redis
Cluster and Valkey Cluster, each cluster both natively and with the standalone
suite mirrored onto it. `npm run verify:full` is `verify:pr` plus that whole
matrix, and the release workflow runs the same matrix through `verify:release`.
A reviewer may accept a named exception when a lane is unrelated
or unavailable; record the missing claim and who accepted it in the PR. A skipped
lane is not a passing lane.

## Verification commands

Run `npm run` for the available commands. For documentation examples, use
`npm run verify:docs`. To test the adapter in the neighboring checkout,
run `npm run siblings` before `npm test`. Run `npm ci` to return to the
locked dependencies. See [Publishing the extensions](docs/releasing.md)
for release checks.

On pushes and pull requests, `Verify` runs the static, unit and smoke checks on
the pinned Node version and the latest patch of every supported Node major.
`Integration` runs every service line with locked clients on the pinned Node
version. Scheduled and manual runs cover every supported Node major and service
line with locked, minimum and latest client versions. Each backend job records
the runtime, installed clients and image digests. Onboarding runs preflight and
smoke on Node 22.0.0. See the [CI support matrix](./docs/ci-support.md) for all tested versions.

Plan for seconds for static checks, roughly 4-7 minutes for the unit suite, and
10-60 seconds for smoke after the image is cached. Standalone backend suites
usually take 1-5 minutes each, and each cluster lane 3-10 minutes. These are planning
ranges, not deadlines or pass criteria; record actual elapsed time with results.
A cold image pull, slow Docker storage or a large stress case can take longer.

## Testing

For seeded cross-instance faults, import `runRedisSim` or `runPgSim` from
`svelte-adapter-uws-extensions/sim`. The simulation backend controls delivery
loss, duplication, corruption and delay without a live server. Use it for
repeatable protocol tests, then run the real-backend lanes before deploying; simulation is not evidence for Redis or Postgres command behavior. See the [simulation declarations](src/sim.d.ts) for scenario and result shapes.

This repo runs tests in two layers; the integration layer additionally mirrors the Redis suites against a real Redis Cluster. All stay green; you can run each independently.

```bash
npm test                                  # mock layer (no services needed)
npm run test:integration                  # loopback UDP plus real storage backends in Docker
npm run test:integration:cluster-mirror   # the same Redis suites against a real 3-master Redis Cluster
```

### Mock layer (`test/`)

In-memory mocks for Redis and Postgres that mirror the public APIs closely enough to drive the extensions through their happy paths and edge cases. No Docker required.

The mocks live at `src/testing/mock-redis.js` and `src/testing/mock-pg.js` and are exported as `svelte-adapter-uws-extensions/testing` so consumers of this package can use them too. See [Testing your own code](docs/extensions/testing.md).

### Integration layer (`test/integration/`)

Exercises the same modules against real services in `docker compose`, plus NTP against ephemeral loopback UDP responders. Picks up cases the mocks can only approximate: Lua atomicity inside Redis EVAL, Postgres LISTEN/NOTIFY cross-connection delivery, real TTL/EXPIRE behaviour, partial-index plans on the job queue.

Each storage command runs one backend suite. The Redis-backed plugins (`redis/**`) and the Postgres-backed plugins (`postgres/**`) are independent - neither suite opens the other's connection - so they have separate commands and start only the container they need; NTP uses no container:

| Command | Suite | Backend |
| --- | --- | --- |
| `npm run test:integration:ntp` | `ntp-source.test.js` | loopback UDP |
| `npm run test:integration:redis` | `redis/**` | standalone Redis |
| `npm run test:integration:postgres` | `postgres/**` | standalone Postgres |
| `npm run test:integration:pgbouncer` | `pgbouncer/**` | Postgres through PgBouncer |
| `npm run test:integration:valkey` | `redis/**` | standalone Valkey |
| `npm run test:integration:cluster` | `redis-cluster/**` | Redis Cluster (native) |
| `npm run test:integration:cluster-mirror` | `redis/**` | Redis Cluster |
| `npm run test:integration:valkey-cluster` | `redis-cluster/**` | Valkey Cluster (native) |
| `npm run test:integration:valkey-cluster-mirror` | `redis/**` | Valkey Cluster |
| `npm run test:integration` | umbrella - runs every integration tier | loopback UDP and all storage backends |

The Redis-backed plugins are tested across `{Redis, Valkey} x {solo, cluster}` for backend parity; Postgres also runs through PgBouncer. Storage commands use the appropriate Compose stack under [`test/integration/`](https://github.com/lanteanio/svelte-adapter-uws-extensions/tree/dev/test/integration), starting only the services needed for that tier (standalone Redis on `26379`, Postgres on `25432` by default). Each storage tier's `global-setup-*.js` starts its stack, exports its connection variables, and tears the stack down with `docker compose down -v` afterwards. The NTP suite binds and closes its own loopback sockets without contacting public servers.

The host ports and compose project name are env-var overridable for running multiple stacks side-by-side on the same machine. The Redis and Postgres tiers use `INTEGRATION_COMPOSE_PROJECT` as given; the Valkey, Redis Cluster, Valkey Cluster and PgBouncer stacks append `-valkey`, `-cluster`, `-valkey-cluster` and `-pgbouncer`, so one exported value never names two compose projects:

```bash
INTEGRATION_REDIS_HOST_PORT=26380 \
INTEGRATION_COMPOSE_PROJECT=my-run \
npm run test:integration:redis
```

Project name auto-derives from the port when overridden, so unique ports also mean unique container names.

#### Adding a new integration test

1. Drop a `*.test.js` file under `test/integration/redis/` or `test/integration/postgres/`.
2. In `beforeAll`, build a client. For a Redis suite use `createBackendClient` (from `test/integration/helpers/backend.js`) so the suite also runs against the cluster mirror; it is a drop-in for `createRedisClient` that resolves the standalone URL or the cluster node list from the active backend:

   ```js
   import { createBackendClient, resetBackendKeys } from '../helpers/backend.js';
   // Postgres suites: import { createPgClient } from '../../../src/postgres/index.js';

   beforeAll(() => {
     client = createBackendClient({ keyPrefix: 'inttest-yourmodule:' }); // namespace per file
   });
   ```
3. In `beforeEach`, wipe state under your prefix. For Redis, call `await resetBackendKeys(client)` (a cluster-aware SCAN+UNLINK that also works on standalone); for Postgres, `TRUNCATE` your test tables or use distinct LISTEN/NOTIFY channels.
4. In `afterAll`, `await client.quit()` / `await client.end()`.

When a standalone Redis connection drops, `resetBackendKeys` retries the same scan during reconnect. It makes at most five attempts and throws the last error if cleanup still fails. Use a distinct prefix per suite so a retry can safely revisit earlier batches.

In the PostgreSQL replay removal tests, `await cleanup()` includes the follow-up passes that run when a pass reaches its time or row limit. Set `holdNextPass` before releasing a lock or starting a single pass to inspect an intermediate state. The fixture then holds even a faster follow-up until the next `cleanup()` call.

The integration layer is additive: the mock-based test for a module stays in place when you add the integration counterpart. They cover different failure modes.

### Cluster mirror (`test:integration:cluster-mirror`)

The Redis integration suites run a second time against a real 3-master + 3-replica Redis Cluster, through a DRY env-switched backend ([`test/integration/helpers/backend.js`](https://github.com/lanteanio/svelte-adapter-uws-extensions/blob/dev/test/integration/helpers/backend.js)): the same test bodies, with `createBackendClient` resolving to an `ioredis.Cluster` when `INTEGRATION_BACKEND=cluster`. This keeps an honest, continuously-verified map of cluster behaviour, and **every Redis-backed plugin is exercised on the mirror**. The [CI support matrix](docs/ci-support.md) records server lines, feature floors, client profiles and scheduled cross-products.

Getting there took a key-layout pass so a cluster routes each operation correctly:

- **Single-key / broadcast plugins** (`fence`, `lock`, `leader`, `idempotency`, `ratelimit`, `pubsub`, `publish-rate`) were cluster-safe from the start - single-key lease/bucket operations or broadcast pub/sub.
- **Multi-key plugins** (`presence`, `groups`, `replay`, `replay-stream`, `cursor`) co-locate each entity's keys on one slot via a `{hash-tag}`, so their multi-key Lua scripts no longer `CROSSSLOT`; cross-entity pipelines fan out per owning node via `execMultiSlot`.
- **Node-scoped plugins** load/subscribe per node: `functions` loads the library on every master, `sharded-pubsub` keeps a subscriber per master (and `SSUBSCRIBE`s each channel on its slot owner), and the `presence` keyspace-cleanup `psubscribe`s the del keyevent on every master (keyspace events are node-local).

A handful of timing-band assertions (a tight PTTL/refill/lease window, an acquire-order race) use backend-adaptive bounds on the cluster, where per-command latency variance is higher; the behaviour itself is asserted on every tier.

Every plugin works on a single Redis, a primary with replicas, and a Redis or Valkey Cluster; this mirror is how that stays true as the code evolves.

## Leak lane

`npm run test:leak` asks whether a Redis-backed deployment grows under a
workload it should sustain indefinitely. It brings up the standalone Redis stack
(`test:leak:cluster` the Redis Cluster stack, `verify:leak` both), forks three
server instances that reach each other only through Redis, and churns real
WebSocket clients against every instance at a fixed rate: each one connects as a
new user, subscribes, publishes through the replay buffer, waits for its own
event and closes. Held clients on every instance must receive the publishes made
on the others, so the cross-instance relay is under load the whole time.

After a one-minute warmup, a forced collection, an unsampled resettle and a wait
until every instance holds still, a window (`--minutes N`, default 3) samples
each instance's resident set, active handles and Redis connection listeners and
the deployment's Redis key count every two seconds. The verdict uses the trend
kernel from `svelte-adapter-uws/sim` with the adapter lane's rules: a slope
counts only when the fit explains the samples (r-squared at least 0.5), more than
0.5% failed churns or a p95 over 50% above the warmed baseline fail the run, and
settled heap plus external is compared at both ends. Just before the window
every client closes and a cooldown passes; the keys without an expiry are counted
at that quiet point, and the held clients reconnect. After the window every
client closes again and, after the same cooldown, no connection may still be
registered, no presence or group roster entry may remain in Redis (the
`presence:user` keys and the fields of the `presence:topic`, `presence:pending`
and group `members` hashes), and the keys without an expiry may not exceed the
quiet-point count by more than 8.

One instance is a self-check: once the window opens it leaks, per closed
connection, a 64 KiB buffer, a timer, a Redis listener, a key without an expiry
and a roster field, the keys under a prefix of their own. The run fails unless
each gate catches the leak planted for it: the resident-set and retained gates
the buffers, the handle gate the timers, the listener gate the listeners, the
key-count and expiry gates the keys, and the membership gate the roster fields.
Exit code 1 is a failed verdict and 2 a run that could not reach one it trusts.
An interrupt (SIGINT, SIGTERM or SIGHUP) stops the instances, tears the backend
stack down and exits 130, 143 or 129. Each run writes a JSON record with every
sample to the gitignored `.leak-lane/` directory (`--out <dir>` to write
elsewhere). The isolation variables above apply; a run takes about 6-10 minutes
per backend, so it is its own command rather than part of `verify:full`.

## Dependency graph

The dependency workflow uses Node 24.13.1 and npm 11.8.0 for lockfile generation
and verification. This is the dependency toolchain; the supported runtime minimum
remains Node 22. A dependency change uses that toolchain and commits the resulting
`package-lock.json` together with any intentional manifest change.

```sh
npm ci
npm run verify:dependencies
npm sbom --sbom-format cyclonedx --package-lock-only
```

`check:lockfile` copies the manifest, lockfile and project npm settings to a fresh
temporary directory, runs `npm install --package-lock-only --ignore-scripts`, and
requires an identical lockfile. It never changes the checkout or its installed
dependencies. `verify:dependencies` also requires a valid installed dependency tree
and a clean npm audit; registry access is required. The full lockfile SBOM includes
development, peer and optional packages for all platforms. The hosted dependency
job retains that CycloneDX file for 30 days and can be called by a release workflow
through `workflow_call`. CI workflow presence does not configure branch protection.

For a transitive update, check the dependency ranges of the selected release
before comparing lockfiles. Vite can require newer PostCSS and Rolldown
versions, including Rolldown's platform bindings. Keep Vite transitive and
check the resolved versions with `npm ls vite postcss rolldown semver`.

### Testing against the adapter's local head

`npm run siblings` packs the committed heads of the svelte-adapter-uws and
svelte-realtime checkouts beside this one and installs both tarballs locally.
To test just the adapter, run `npm run siblings -- --only svelte-adapter-uws`. It leaves
`package.json` and `package-lock.json` untouched; `npm ci` goes back to the
registry version, and `npm run siblings -- --status` shows which one is installed.

### Database client maintenance

Keep ioredis and pg on supported compatible releases and commit their resolved
versions in the lockfile. Check upstream releases and advisories before each
release and at least quarterly. ioredis uses best-effort maintenance; retain it
for the existing Redis API while its supported server versions, reliability and
security meet this package's requirements.

Start a client maintenance review when a supported Redis, Valkey or PostgreSQL
version cannot be used with the client, a reachable high or critical advisory has
no fixed compatible release, or six months pass without upstream activity while
a reproducible compatibility or security issue remains unresolved. Record the
upstream evidence and affected operations in the issue. Review remediation,
a maintained fork or client replacement according to compatibility and measured
performance; inactivity alone does not justify replacing a stable dependency.

For a client update, run the dependency checks above, the unit suite and affected
real-backend lanes. Redis client changes also exercise Cluster reconnects,
subscription recovery, bounded queues and command deadlines. Recheck any private
client integration seam and retain hot-path benchmark evidence before release.

## Supported CI combinations

The [CI support matrix](./docs/ci-support.md) lists the Node, client and server
lines exercised on pull requests and in scheduled runs. The dated support table
in `test/support-matrix.json` generates the workflow matrices; `npm run check`
refuses a stale table, EOL line, unpinned image or missing workflow lane.

## Backend setup and isolation

Integration commands create and tear down their own Compose stacks. Run tiers
sequentially on one machine. The Redis and Postgres defaults use ports 26379 and
25432; Valkey uses 26381. Redis Cluster uses 27000-27005 and subnet 10.249.0.0/24;
Valkey Cluster uses 27100-27105 and subnet 10.249.1.0/24. Both subnets sit
outside Docker's default address pools. The PgBouncer session and transaction
pools use 25433 and 25434 in front of their own Postgres on the Postgres port.
Check for conflicts with other stacks before starting cluster tests. Do not stop
another project's stack.

The stacks publish their ports on the loopback interface only: every mapping
reads `"127.0.0.1:<host port>:<container port>"`, and the setups and helpers
connect through 127.0.0.1. Docker publishes a mapping without a host address on
every interface and past a host firewall such as ufw, so `npm run check`
refuses one (`scripts/check-compose-ports.js`). The check reads the YAML files
git lists (tracked ones, and untracked ones that are not ignored), takes a file
as Compose by its name or by its root keys, and follows `include` and `extends`
from there; a file outside that list, or one given to `-f` without a `.yml` or
`.yaml` extension, is not read. It also refuses the host network, and a network
mode or network name that is interpolated, because it cannot know the value
the environment supplies.

For an isolated standalone run, choose both a free port and a unique project:

```powershell
$env:INTEGRATION_REDIS_HOST_PORT = '26390'
$env:INTEGRATION_COMPOSE_PROJECT = 'extensions-local-check'
npm run verify:redis
```

The Valkey, Redis Cluster, Valkey Cluster and PgBouncer stacks append `-valkey`,
`-cluster`, `-valkey-cluster` and `-pgbouncer` to that project name. The matching
variables are `INTEGRATION_POSTGRES_HOST_PORT`,
`INTEGRATION_PGBOUNCER_SESSION_PORT`, `INTEGRATION_PGBOUNCER_TRANSACTION_PORT`,
`INTEGRATION_VALKEY_HOST_PORT`, `INTEGRATION_REDIS_CLUSTER_HOST_PORT_BASE`, and
`INTEGRATION_VALKEY_CLUSTER_HOST_PORT_BASE`. Changing cluster host ports does not
change their bridge subnets; when a subnet overlaps another network, set
`INTEGRATION_REDIS_CLUSTER_SUBNET` or `INTEGRATION_VALKEY_CLUSTER_SUBNET` to a free
/24 prefix such as `10.250.0`. The setup files under `test/integration/`
and their Compose files are the source of truth. Every image there is pinned by
digest, with the exact release in the tag beside it; move a pin in every Compose
file together, then run the whole matrix. `npm run smoke` starts the Redis image
of `test/integration/docker-compose.yml`. If a run is interrupted, remove only
its named Compose project, using that setup's exact Compose file.

The Redis and Valkey Cluster mirror suites run with zero retries. A failed CI
run retains its JSON result as a Cluster mirror artifact. To save a comparable
local run, set `INTEGRATION_CLUSTER_MIRROR_REPORT` to a JSON output path before
running the mirror suite.

`gate:cross-repo` requires local adapter and realtime checkouts and package-manager
network access. It reports which checks used installed tarballs and which ran in
each repository's own checkout. Use `--strict` when missing prerequisites must fail.
The `--quick` gate packs and installs the three working trees, checks their peers
and declarations, then runs a native WebSocket contract from that clean consumer.
The gate installs the uWebSockets.js release archive of the version the adapter
declares as a root dependency of that consumer. Realtime's message hook routes
through two extension buses sharing the Redis test helper, and both local and
remote clients must receive the exact ordered values. This contract requires no
backend service; native backend lanes remain separate. Use `--rungs contracts` to
run only this contract and its packing and installation prerequisites.
The full gate also runs `smooth-contracts` against the packed realtime and Redis
coordinator. It checks that a continuing owner retains its epoch and that a
failed renewal, disconnect or reload ends the local tenure even while its Redis
lease survives. Set `INTEGRATION_REDIS_URL` to an isolated loopback Redis instance.
Use `--require-clean --strict` when recording exact committed source identities;
the default also permits uncommitted working-tree changes.

`oracle:real-cluster` is the same delivery contract on a real Redis Cluster: it
packs this checkout, installs it with the adapter and a named realtime tarball or
version, starts the cluster lane's Compose stack (same isolation variables), and
writes a JSON verdict with package integrities and topology. Pass
`--realtime <tarball>` when checking a realtime candidate. Inputs, cases and the
result format are in the [real-cluster oracle guide](./docs/real-cluster-oracle.md).
Never edit a sibling repository as part of this checkout's change; route the
required change to its owner with the expected contract and verification evidence.

## Source and generated-file ownership

| Area | Owner and corresponding tests |
|---|---|
| `src/redis/` | Redis modules; `test/redis/`, standalone and cluster integration. |
| `src/postgres/` | Postgres modules; `test/postgres/` and Postgres integration. |
| `src/shared/` | Shared primitives; `test/shared/` and every affected backend. |
| `src/prometheus/` | Metric registry; `test/prometheus/`. |
| `src/testing/`, `src/sim.*` | Public test helpers and deterministic simulation; `test/testing/` and `test/sim/`. |
| Adjacent `.d.ts` files | Public contract; export checks and the packed consumer test. |
| `docs/errors.md` | Keep operator guidance with the diagnostic it describes in `src/error-registry.js`. |

The adapter is the lead for mirrored APIs and wire contracts. Read its actual
implementation and tests before proposing a different option, default or field.
A sibling-only extension must first be agreed and implemented in the lead.

## Release notes

Start each release with a short summary of who is affected, what they need
to do, prerequisites, compatibility and a link to migration details. Group
breaking changes first. Keep setup instructions and examples in the guides.

## Contribution conventions

- Follow `.editorconfig`. `npm run check:format` parses it, checks UTF-8, committed
  line endings, final newlines, indentation and trailing whitespace, and never
  rewrites files. Literal string content is preserved. `.gitattributes` commits
  text as LF even on Windows.
- Keep commits small, with an imperative subject describing behavior, such as
  `Preserve the latest cursor position`. Explain a non-obvious reason in
  a short body. No required signoff, DCO trailer, CLA or commit-signing policy
  exists; submitting a contribution licenses it under the repository's MIT license.
- Keep code and documentation typography to straight quotes and ASCII hyphens.
  Preserve legitimate accented letters in names and human-language content.
- Change source and declarations together. Public API changes update README.
  Put user-visible changes under Unreleased in the Keep-a-Changelog format.
  Explain compatibility impact; the maintainer chooses and stamps the release
  version and npm channel. Do not change `package.json`'s version in a PR.
- Commit `package-lock.json` with dependency changes; use `npm ci` for verification.
  Do not hand-edit the lockfile or bundle unrelated dependency upgrades.
- Source uses `src/shared/runtime.js` for clocks, RNG and timers. A new public
  export needs its declaration and an `exports` entry. Keep secrets and personal
  deployment data out of tests, logs, metrics and issue attachments.

## Work lifecycle

Coordinate ownership on the public GitHub issue before starting a change. Describe
its observable outcome, owning repository, reproduction or supporting evidence,
acceptance criteria, required checks, dependencies and compatibility risks. Resolve
product decisions and missing evidence before implementation. Send security evidence
through the private reporting route in [SECURITY.md](./SECURITY.md).

Prioritize security and data loss, release-blocking regressions, confirmed correctness
problems, compatibility and operations, then convenience and documentation. Explain
priority changes on the issue. Within the same class, prefer the smallest complete
change that removes the most risk.

Keep no more than three independent changes under implementation per repository
unless the maintainer agrees to a larger group with distinct file ownership and
explicit dependencies. Each contributor owns one change or one coordinated group;
review is separate. Describe progress on the issue and say when work pauses so
another contributor can continue without duplicating it.

When a dependency prevents progress, link it from the issue and name its owner,
what is already complete and when to check it again. Difficulty alone is not a
dependency. Report changes needed in another package as an issue in its repository.

Maintainers review open issues every 30 days to revalidate evidence, ownership and
priority, merge duplicates and revisit dependencies. An issue unchanged across two
reviews may be closed with an explicit condition for reopening it. Record the
review date on the issue; this is a maintenance checklist, not a response-time promise.

Request pull-request review after implementation and the relevant checks are complete.
Acceptance requires the stated behavior, regression evidence, synchronized docs and
types, reviewed generated files and lockfile changes, relevant test results or an
accepted named exception, independent review and maintainer acceptance. Merging and
publishing are separate: link the release once publication happens.

The `good first issue` label is curated: a complete reproduction, named files,
a runnable test command, and bounded acceptance criteria must be present. Exclude
security, wire or concurrency design work. Remove the label when scope expands.
Use the [filtered issue list](https://github.com/lanteanio/svelte-adapter-uws-extensions/issues?q=is%3Aissue%20is%3Aopen%20label%3A%22good%20first%20issue%22)
to find candidates. If none are available, propose a small documentation example
or regression test through an issue form; there is no promise of a standing queue.

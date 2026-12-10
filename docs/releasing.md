# Releasing

A version of this package is published as one member of a set. The adapter, extensions and realtime tarballs are packed once, qualified together and then published back to back, the adapter first. Before a set is published, no file of this package names a version or a commit of the package published after it; its floor on the adapter is its own peer range.

`prepublishOnly` is the local gate. `node scripts/check-compatibility.js --release` holds this version to the release series the installed adapter declares, and `npm run check` runs the ordinary checks. Two further checks run on demand before a publication: `node scripts/check-release-ledger.js --registry` requires the registry to hold exactly the releases the ledger records, and `npm run verify:candidate` refuses unless this checkout publishes the qualified bytes. Development checks permit a version stamp outside the series, but still enforce the adapter's Node range, native build and wire protocol revision. The compatibility check reads `docs/compatibility.v2.csv` from the installed adapter when it ships that file and `docs/compatibility.v1.csv` otherwise, and from either only the series, `node`, `uwebsockets` and `wire_protocol` columns: no exact version or commit of this package or of `svelte-realtime` comes from the adapter.

This is the publication contract for `svelte-adapter-uws-extensions`. Release preparation does not authorize pushing, tagging or publishing a version. The checked-in path verifies a candidate; an authorized maintainer publishes it.

## Release scope and acceptance

The 0.6 line provides shared Redis and Postgres state for applications whose WebSocket clients can reach different workers or instances: fan-out and cursor/presence state for connected users, replay for reconnecting clients, and durable jobs/tasks, idempotency, sessions and locks for application handlers. Its acceptance criteria are the behavior of the exact packaged code and the operator's recovery path. This package does not supply application authorization, exactly-once delivery, a managed database, or deployment-specific backup, region and retention policy. A local mock pass does not establish cross-instance or failure-recovery behavior.

The ecosystem's current promotion requirements live in the adapter's [stable-promotion contract](https://github.com/lanteanio/svelte-adapter-uws/blob/dev/docs/releasing.md#stable-promotion). Before extensions promotes to `latest`, retain evidence for the exact candidate:

- Application consumers can install all declared exports and types from the candidate tarball: `verify:pr`, the packed declaration/consumer suites, `publint` and the packed type-resolution gate pass on every gated platform. The shipped examples and preflight run with the adapter of the set and its native build.
- Operators can run the affected modules against real services: `verify:release` passes every storage backend tier against real servers (standalone Redis, Postgres, Postgres behind PgBouncer, standalone Valkey, and Redis and Valkey Cluster both natively and with the standalone suite mirrored onto them) and the NTP tier against loopback UDP responders. The `Integration` workflow passes the same tiers on the Node floor and on the current line for the release commit; retain its job summaries, which record the Node version and the digest of every server image. Relevant disconnect, retry, erasure, lease-loss and recovery regressions must pass rather than relying on a throughput result alone.
- Operators have a measured capacity envelope for the changed hot paths: retain the baseline/candidate runs, workload shape, environment, throughput and latency distribution, errors and recovery under load. The affected benchmark must show no unexplained regression. Results from another workload or a shared noisy host are not proof of a speedup or fleet-wide capacity.
- Consumers receive a jointly qualified set: the three candidate tarballs of one `candidates.json` were installed and exercised together, `npm run gate:cross-repo -- --candidates <candidates.json>` is green for them, and wire/persistence revisions remain compatible. A compatibility row names a release series; it is not publication or qualification evidence.
- Maintainers can account for failures and changes: operational error references and diagnostics match the shipped code; README, MIGRATION and changelog describe the exact artifact; documented migration/rollback procedures cover its storage and wire changes. No known reachable defect is left without a documented workaround and an explicit acceptance decision.
- Publication and routing identities are reconciled: all published versions have their immutable registry row and changelog heading, the candidate has its `candidates.json` entry or, for a hosted publication, its retained artifact and provenance, and the required consumer checks pass before `next` or `latest` moves. A missing evidence item blocks promotion; do not weaken a gate in the change claiming readiness.

The [real-cluster oracle](./real-cluster-oracle.md) records cross-instance delivery evidence for exact packed extensions, adapter and realtime artifacts on a real Redis Cluster, with tarball integrities and topology in one JSON result.

These are release acceptance conditions, not claims that the current development checkout is ready for stable publication.

## Identity and branch roles

- `dev` contains development candidates; prerelease versions use `publishConfig.tag: next`.
- `main` contains stable releases; stable versions use `publishConfig.tag: latest`.
- A publication from the main checkout creates no Git tag. A hosted publication starts from an annotated immutable tag `svelte-adapter-uws-extensions@<version>` on the release commit; the tag must match package name/version exactly and its commit must belong to the corresponding remote branch.
- Record the source commit, npm integrity and shasum and the publication time from the registry; for a hosted publication also the tag and the workflow run URL. A dist-tag is a movable routing pointer, not artifact identity.

Never reuse a version or move a Git tag. The three packages of a series are published together: install the versions one dist-tag names (see the [compatibility table](../README.md#version-compatibility)) and follow each package's migration guide. A package passing its own suite does not certify a sibling's behavior.

## Publication

A release is published from the main checkout with `npm publish`, after the set it belongs to was qualified.

1. **Freeze.** Commit the version, its changelog heading and the regenerated blocks (`node scripts/check-compatibility.js --write`) on `dev` for a prerelease or on `main` for a stable version, with `publishConfig.tag` set to `next` or `latest`. From this commit until the release is recorded, nothing is committed.
2. **Pack once.** The adapter's coordinator writes `candidates.json` beside the tarballs as each package freezes and packs in dependency order. The adapter entry is available before the extensions freeze. Each entry names the version, commit, tarball, npm sha512 integrity and sha1 shasum.
3. **Qualify the candidates together.** Install all three tarballs for qualification. `npm run gate:cross-repo -- --candidates <candidates.json>` verifies the tarball identities and runs the cross-package checks. Retain the joint qualification reports with the candidate directory. A failure anywhere ends the freeze for all three packages. Pack and qualify again after the repair.
4. **Publish in order.** In the clean main checkout at the frozen commit, set `RELEASE_CANDIDATES` to the path of `candidates.json` and `RELEASE_QUALIFICATION` to the qualification report paths, separated by the platform path delimiter. Run the candidate verification with `npm run verify:candidate -- <candidates.json> --report <qualification-report.json>`. It checks that every retained tarball matches its recorded integrity, that each report passed against the same three versions, commits and integrities, that the adapter is already published with those bytes, that its registry `gitHead` matches the frozen adapter commit, and that this version is still free. It verifies the local checkout's package version, commit, clean status and packed bytes before an interactive `npm publish`.
5. **Record.** Once the registry holds the version, append its Published releases row from registry data as [Manifest maintenance](#manifest-maintenance) describes. That commit ends the freeze.

Publish from the main checkout only. npm records the registry `gitHead` for a directory whose `.git` is a directory, not for a linked worktree and not for a tarball file, and `verify:candidate` refuses a checkout where it is not. `git status` reports a clean tree from its stat cache, so `verify-candidate` reads the packed tarball instead: a file that kept other line endings from an older checkout, or an ignored file inside a packed directory, is named and refused.

When raising the floor to the adapter version in the set, generate the lock against the local adapter archive and set the manifest's exact development pin and peer floor to its candidate version. Run `node scripts/lock-train-adapter.js <candidates.json>` before freezing extensions. The script confirms the integrity of the local archive and lock entry, then writes the canonical registry address while preserving the generated dependency graph. After the adapter publishes, `npm run check:lockfile` requires registry regeneration to reproduce the frozen lock.

For read-only verification of the retained artifact, run `npm run verify:candidate -- <candidates.json> --report <qualification-report.json> --retained` from a clean checkout at the frozen commit. The verifier checks the retained bytes against both recorded digests and the frozen tree, alongside the joint reports and earlier registry identities. npm may omit `gitHead` for a tarball publication. If the registry supplies the field, its value must match the candidate commit. It also requires the archive paths to equal the inventory in an `npm pack --dry-run=true --ignore-scripts --json` receipt; this detects an omitted file without writing a replacement archive. For retained verification, npm runs in an isolated materialization of the frozen commit, using a temporary Git index and checkout prefix, so the working tree's manifest and ignore files cannot alter file selection. Before npm runs, a non-following scan requires every symbolic link to resolve within the materialization; absolute, escaping, broken and indirectly external links are rejected. The materialization is removed after the check. Linked worktrees are supported for this check. Directory publication still requires a primary checkout and compares a fresh pack with the candidate bytes.

Anyone can confirm a published version afterwards: `npm pack --ignore-scripts` in a clean clone at the registry `gitHead` yields the registry integrity.

Overriding npm lifecycle execution deliberately bypasses the local gate and is not a supported publication route.

## Hosted publication

The tag-only [release.yml](https://github.com/lanteanio/svelte-adapter-uws-extensions/blob/dev/.github/workflows/release.yml) has three jobs:

1. `pack` has only `contents: read` and installs no dependency. In a fresh checkout of the tag, Node 24.13.1 and npm 11.8.0 pack the candidate with scripts disabled, so no third-party code has run in the tree whose bytes become the candidate. `scripts/check-packed-tree.js` compares every packed file with the blob the tag holds, and the tarball is retained for 90 days. The filename and the npm integrity of the tarball are job outputs.
2. `verify` has only `contents: read`. It installs the committed lock. The identity guard checks the event, repository, annotated tag, checkout and branch lineage. `verify:release` checks isolated lock regeneration, the complete dependency graph and audit, preflight, the unit/check chain, smoke against a real Redis container, and every backend integration tier against real servers. `check-compatibility.js --release` holds the version to its release series. Last, the tree the suite ran in must still pack to the candidate's integrity.
3. `publish` runs in `npm-release` with `id-token: write`. It installs no repository dependency tree and executes no repository script. It checks the tag out again; a closed PowerShell body packs that checkout without writing a tarball and refuses unless npm reports the candidate's integrity, compared case-sensitively. npm then publishes that checkout with provenance and scripts disabled to the quarantine `candidate` dist-tag, which makes the registry record its `gitHead`. It does not move `next` or `latest`.

A job output reaches a later step through `env:` and is validated by the script that reads it; no `run:` script contains a workflow expression. `check-workflow-expressions.js` holds every workflow of the repository to that and runs in `npm run check`.

`check-release-workflow.js` checks closed workflow/job/step key inventories, exact commands and action commits, the pack and comparison bodies, and the complete package-script inventory. Script changes must update the explicit reviewed inventory in the same change.

Each storage integration tier starts and removes its own Docker Compose stack from digest-pinned images, one tier after another on the release runner; the NTP tier runs against loopback UDP responders. The lanes are listed in [CONTRIBUTING](https://github.com/lanteanio/svelte-adapter-uws-extensions/blob/dev/CONTRIBUTING.md#verification-inventory). A local pass of `check-release-workflow.js` checks the workflow definition only; it does not show that the hosted job ran or that npm received the package.

## External setup

Before the first authorized hosted release, configure the npm trusted publisher for package `svelte-adapter-uws-extensions`, GitHub owner `lanteanio`, repository `svelte-adapter-uws-extensions`, workflow filename `release.yml`, and environment `npm-release`. Configure that GitHub environment with required reviewers, prevent self-review, and restrict deployment to the package's version tags. Protect `dev`, `main`, and version tags against unreviewed updates/deletion. This repository cannot prove these account-level settings from local files.

Follow the [npm trusted-publisher setup](https://docs.npmjs.com/trusted-publishers/) for the account-side identity. Use public GitHub-hosted runners and npm trusted publishing/OIDC; there is no token fallback. The workflow fails closed if trust, environment approval, identity, tests, the integrity comparison, or provenance publication fails. Configure trust and review the concrete candidate before pushing a release tag.

Revoke automation tokens with publish access and disable token publication for this package in npm, so that a publication needs either a maintainer's interactive two-factor login or the hosted workflow's OIDC identity. Remove registry tokens from repository and environment secrets. A local lifecycle check does not prevent someone holding a valid token from publishing unrelated bytes.

## Hosted candidate promotion and recovery

A hosted publication lands on the quarantine `candidate` dist-tag. Install the exact `package@version` in a clean consumer, run preflight and the affected real-backend route, compare the registry integrity with the pack job's output and with `npm pack --ignore-scripts` in a clean clone at the registry `gitHead`, and confirm the other two packages of the set. Only then may an authorized maintainer move `next` or `latest` to that immutable version. A failed candidate stays out of those channels; fix it under a new version.

For an incident, capture the currently routed version and integrity before changing anything. Restore the intended dist-tag to the previously verified immutable version, reinstall that exact artifact, and follow [MIGRATION](../MIGRATION.md) for storage/wire compatibility. Moving a dist-tag does not roll back persistent data or already installed consumers. A stable hotfix starts from the recorded stable release commit, receives a new version and the same verification, and its source change is merged back to `dev` through review.

## Hosted candidate events

A hosted publication is recorded as a candidate lifecycle. Choose a canonical npm SemVer without build metadata. Freeze the reviewed source SHA and run the full release verification contract above. Append a `proposed` candidate event with its SHA, planned exact tag, target channel, UTC time and evidence. The development package version may still equal a previously published baseline; its value alone never proves publication or candidate readiness. Change version, lockfile and publication channel together before preparing an actual new candidate.

Once tagged, source changes require a new version and candidate. Append `tagged` only after the annotated tag actually exists. Never delete, reuse, or retarget a release tag. Do not invent future events, timestamps, digests or successful runs in order to prepare the manifest.

For a prerelease, freeze on `dev` and target `next`. The hosted workflow publishes the tagged tree to `candidate` first. Only after actual registry metadata exists, append the immutable published row and `published` candidate event. Preserve its npm `gitHead`, integrity, shasum and publication time from the primary registry record; link the exact workflow run in Notes. Append the corresponding `candidate` routing event. Every published identity that carries a version tag needs the complete `proposed -> tagged -> published` lifecycle and candidate quarantine route.

After exact-artifact consumer verification, append a forward routing event for moving `next`. Record the observed old and new versions and the operation's UTC time. Normal promotion must strictly increase npm SemVer precedence. Promote the packages of a set in publish order: adapter, extensions, then realtime. Each owner retains its own verification evidence.

## Stable promotion

Freeze the reviewed stable source on `main`, select a fresh stable version and set `publishConfig.tag` to `latest`. Run the same qualification and publication steps. Stable promotion publishes a new immutable version; it does not rename a prerelease or infer sibling compatibility from one package's suite. Move `latest` only after exact-artifact acceptance of the whole set. Record the previous and new immutable identities in the routing event.

## Abort

Before publication, a failed qualification ends the freeze: repair, change the version when the repair calls for it, then pack and qualify again. For a hosted candidate, append `aborted` to the proposed or tagged candidate, record the failure evidence and leave existing tags intact. After registry publication, retain the published identity even if acceptance fails. Record `routing-aborted` for a quarantined artifact, remove or restore the candidate pointer as recorded, and prepare fixes under a new version. Never use `npm unpublish` as an abort or rollback procedure.

## Stable hotfix

Fork from the recorded immutable stable release commit, apply the smallest reviewed repair, and choose a new stable version. Qualify and publish through the same gates. Merge the repair back to `dev` through review before resuming ordinary development promotion; retain links to both the stable change and merge-back. An unreviewed development head is not a substitute for the stable incident baseline.

## Dist-tag rollback

Record the actual current channel pointer and both registry identities before a rollback. Append a `rollback` event whose From version matches that pointer and whose To version is an already published, verified artifact. Restore the channel to that exact version, then reinstall and test it in the affected deployment. This routing operation does not revert persistent storage, wire changes or consumers which already installed another version; apply the migration/restore procedure separately when needed. Never rewrite an old published row to describe the new route.

## Manifest maintenance

[release-manifest.md](./release-manifest.md) is append-only. Candidate decisions, immutable published identities and routing events are separate tables. A row without a version tag (`legacy-none`: a historical publication, or one made with `npm publish` from the main checkout) must equal its entry in the identity baseline, which is observed from the registry again when such a row is added; no Git tags or routing movements are fabricated. Preserve every published row and append an identity only after registry confirmation, from the exact-version registry record. To correct an event, append a complete `correction` event with its own ID/time, the original event ID, corrected event/time and complete corrected payload; never edit the event in place. The state validator applies corrections and then checks route continuity and candidate identity.

Every published version has exactly one dated heading in CHANGELOG, and every heading has a published row. Two kinds of heading stand without one: a version that was superseded before release carries its not-published marker immediately under the heading, and the version `package.json` states is the one being prepared or the one whose row is still to be appended. Once the package version moves on, the previous heading needs its row or the marker, so a publication cannot stay unrecorded past the next version. `node scripts/check-release-ledger.js` validates this offline, including lifecycle transitions, immutable identities, quarantine, monotonic promotion and rollback continuity; it runs in `npm run check`. With `--registry` it also reads the registry and requires exactly the recorded identities there. Run it that way before a publication, so a release is not published while an earlier one is unrecorded. The ledger is evidence recorded after actions, not authorization to publish or move a channel.

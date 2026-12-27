# Storage recovery

[Package overview](../README.md) | [Public entry points](public-entries.md)

Use the [persistence manifest](./persistence.v1.json) from the same installed
package as the application. Its schema version describes the inventory format;
the enclosing package version identifies the implementation. The verifier reports
both the package version and the manifest's SHA-256 digest. The
[PostgreSQL schema guide](./postgres-support.md#schema-transitions-and-readiness)
describes upgrade and initialization behavior.

## Restore scope

| State | Restore boundary | Before traffic resumes |
| --- | --- | --- |
| PostgreSQL migration ledger | svti_schema_migrations in each store schema, together with all covered tables | Check version/checksum compatibility through store readiness. |
| PostgreSQL replay | Event rows, sequence/epoch rows, serial sequence and indexes | Confirm retained events never exceed their topic sequence. |
| Redis replay | Sorted-set or stream buffer, sequence, epoch, last-use and producer idempotency keys for each topic, plus the topic registry and seed state | Restore a topic's epoch with its sequence. An absent epoch means zero. |
| Jobs and tasks | Complete rows, serial sequences where used, ownership/fence state, and any application result cache | Stop old workers and reconcile effects that completed outside the database. |
| Idempotency and sessions | Results/session records, expiry and erasure indexes | Reapply erasures and revocations newer than the backup; reconcile pending owners. |
| Erasures on every worker | PostgreSQL `svti_forget_cluster`, `svti_forget_cluster_requests` and `svti_forget_cluster_documents` together; the Redis store of Realtime under its own namespace | Run erasures newer than the backup again before traffic resumes, or [pages from before them](extensions/erasure.md#erased-documents-and-open-pages) can bring documents back. Take the worker slots over from the stopped processes. |
| Aggregate reset generations | PostgreSQL namespace counters, retained topic marks and migration ledger; Redis `aggregate-generation:{<namespace>}:counter` and `aggregate-generation:{<namespace>}:marks` | Restore together. Switch every worker to a fresh namespace if a restored counter or mark could predate acknowledged work. |
| Alarms | Schedule, metadata and all retained generation authority; PostgreSQL also needs its migration ledger | Preserve watermarks for deleted and pending topics; reconcile executed callbacks before enabling due work. |
| Dead letters | Records, ordered index, tenant accounting, ID authority and erasure tombstones; PostgreSQL `svti_dead_letter`, `svti_dead_letter_purges` and `svti_dead_letter_scopes` together | Reapply later erasures before redelivery; old writers must not resume without fence support. |
| Lock fence counters | `lock-fences:` counters, together with each protected resource's accepted-fence history | Never restore a counter below a fence its resource accepted; set a lagging counter to at least that fence before fenced writers resume. See [monotonic fencing](./distributed-locks.md#monotonic-fencing). |
| Presence, routing, cursors and leases | Rebuild from current authenticated connections and processes | Isolate old owners and reconnect clients. Restoring bytes does not restore a socket. |
| Groups, smoothing and admission controls | Apply the manifest's family-specific reconciliation policy | Preserve closure decisions and expiry; establish current ownership and policy. |

A database snapshot is not a transaction with Redis, a webhook endpoint or an
application document store. Establish an application recovery barrier when those
systems jointly own an outcome. Redis CRDT persistence leases do not contain the
document; include the application's snapshot callback destination separately.
Redis Pub/Sub notifications are transient and are not a recovery archive.

Exclude the Redis DLQ sampler lease `dlq:metrics-owner:{dlq}` under the client key prefix from logical backups. After restoring a whole-database snapshot into an isolated destination, keep samplers stopped and clear this key or let its five-second lease expire. The DLQ verifier checks its absence before live samplers elect an owner.

## Create an artifact and rehearse it

For PostgreSQL, take a whole-database custom archive with the matching server
tools, then restore into an empty isolated database. Keep roles and other
cluster-global configuration in the host's separate configuration backup.
A custom archive preserves schema and sequence state; selecting only individual
table data can break the restore groups above. See the official
[pg_dump documentation](https://www.postgresql.org/docs/16/app-pgdump.html).

Keep the migration ledger with its store tables. An applied ledger whose covered
table is missing fails startup instead of recreating empty storage. Selective
restores must preserve compatible ledger rows; a schema installed without a ledger
can be checked with validateSchema or adopted through explicit migrate. The recovery
verifier checks ledger structure and row count; store readiness checks its versions
and checksums before serving traffic.

The following commands assume the operator configured PostgreSQL connection
environment variables for the source, then switched them to an empty recovery
database before the second command:

~~~text
pg_dump --format=custom --file=application.dump
pg_restore --exit-on-error --dbname=recovery_database application.dump
~~~

Review the restore log and ownership/privilege configuration before admitting
traffic. The [pg_restore reference](https://www.postgresql.org/docs/16/app-pgrestore.html)
describes archive selection and restore options.

For Redis, use the deployment's supported RDB/AOF or managed backup procedure
and include every Cluster primary in the coordinated restore. Preserve absolute
expiry deadlines. Coordinate writers across masters for coupled state; independently
copied snapshots do not establish a global application cut. Restore into isolated
servers with the same required features before connecting application workers.
See [Redis persistence](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/).

Use the [artifact record template](./recovery-artifact.v1.json). Retain the package tarball and lockfile, persistence manifest, private scope
configuration, backend versions, artifact digests, backup cut/time, restore logs,
verification report and application replay/erasure checks together. Backups
contain payloads and authentication material even though verifier output does not.
Apply the host's encryption, access and retention policy to the artifacts.

The repository's native recovery tests create a real PostgreSQL custom archive
and a bounded Redis DUMP/RESTORE fixture with absolute expiries. They restore into
isolated destinations and deliberately remove replay authority and alarm metadata.
Local artifacts and sanitized reports are written under source/recovery-drill.
The Redis fixture is a controlled stopped-writer test, not a live-cluster backup
implementation.

## Run the read-only verifier

Save a private JSON scope file describing the stores actually deployed. Omit a
backend that is not used. PostgreSQL names may be schema-qualified; all components
must be lowercase SQL identifiers. Replay requires both event and sequence tables;
dead letters require `dead-letter`, `dead-letter-erasure` and `dead-letter-tenants` together; tasks
require `tasks`, `task-receipts` and `task-pending` together; alarms
require the `alarms`, `alarm-generations` and `alarm-executions` tables together.
The verifier derives the execution counts and retired generation floor table names
from the alarm table, or accepts explicit `alarm-counts` and `alarm-floors` names.
The PostgreSQL store for erasures on every worker requires `forget-cluster`, `forget-cluster-requests` and `forget-cluster-documents` together.
Aggregate reset generations require `aggregate-generations` and `aggregate-marks` together on PostgreSQL, and the `aggregate-generations` family on Redis.
Redis keyPrefix is the client prefix. The optional prefixes map replaces each
family's store-level prefix, including empty strings.

~~~json
{
  "schemaVersion": 1,
  "timeoutMs": 60000,
  "postgres": {
    "stores": {
      "schema-migrations": "public.svti_schema_migrations",
      "replay": "public.svti_replay",
      "replay-sequence": "public.svti_replay_seq",
      "tasks": "public.svti_tasks",
      "task-receipts": "public.svti_tasks_receipts",
      "task-pending": "public.svti_tasks_pending",
      "idempotency": "public.svti_idempotency"
    }
  },
  "redis": {
    "keyPrefix": "application:",
    "families": ["replay", "alarms", "sessions"],
    "prefixes": { "sessions": "auth:" },
    "minimumKeys": { "replay": 2, "alarms": 5 },
    "maxKeys": 10000,
    "maxScanCalls": 10000,
    "maxMembers": 10000,
    "cluster": false
  }
}
~~~

Set RECOVERY_POSTGRES_URL and/or RECOVERY_REDIS_URL through the host's secret
environment, then run the installed tool:

~~~text
node node_modules/svelte-adapter-uws-extensions/docs/tools/recovery-verify.mjs recovery-scope.json
~~~

Use a PostgreSQL role with SELECT on the selected tables and sequences, and a
Redis ACL permitting the listed read commands. The PostgreSQL connection also
enforces default_transaction_read_only and uses a READ ONLY transaction.
The tool never constructs stores, migrates schema, refreshes TTLs, claims work
or repairs data. Its connections have finite command and connection deadlines.
Redis Cluster mode starts from the configured seed and scans every primary that
owns slots. If one cannot be reached, the result is `complete: false` with the
reason `incomplete_topology`, `backend_read_failed` or `deadline_reached`. The
time limit `timeoutMs` starts before the first connection, on any backend.
If the seed cannot supply the slot map, the command writes `backend_read_failed`
to stderr unless the time limit expires first.

PostgreSQL checks table presence, column types, valid index leading columns,
serial counters, replay sequence authority, dead-letter scope counts, alarm generation
authority, retained alarm execution authority and aggregate issuance counters against their topic counts and high-water marks using exact integer comparisons.
It takes one repeatable-read snapshot. It does not certify every constraint,
partial-index predicate, row payload or external side effect.

Redis checks selected family key types, optional minimum key counts, replay
sequence authority, exact membership pairing for alarms and dead letters, and
canonical alarm generation watermarks and current membership, and retained alarm
executions against their order index and committed generation, and retry attempt
entries against a committed generation of their topic.

Redis alarm restores also need the persistent retired-bucket floors. An older unresolved execution can remain behind a retired floor after the latest generation settled. Keep writers stopped until transient clear preparation keys have expired or remove the three keys as documented in [alarm generations](alarm-generations.md#redis-rollout-and-recovery). Retained generation hashes and executions must not expire, even after
all schedules are deleted. Legacy alarms without
generation authority fail this package version's verification; use the matching
pre-upgrade manifest when restoring an older artifact.

For the erasures on every worker, `request_states` requires each request to be pending, completed or retired, `request_workers` a row of workers for each namespace that has requests, `erasure_times` valid times for each erased document, and `schema_versions` the complete migration history if the ledger is in the scope. Rows that a backup never contained cannot be noticed: compare the row counts under `observations` with the source. A database that never had the table of erased documents fails with `forget-cluster-documents table_present` and `forget-cluster schema_versions`: run `migrate(pg, { store: 'forget-cluster' })` first.

For PostgreSQL tasks, `pending_triggers` checks the installed capacity triggers and their function definitions, and `pending_capacity` reconciles their counters against the restored rows.

The verifier scrubs each retained replay buffer and reports, without topics or payloads,
`observations.replayEntries`: buffers and entries read, `corruptEntries` (entries
the replay readers cannot decode, sorted-set members whose seq differs from their
score, and stream entries whose id is not `<seq>-0`; any fails the
`decodable_entries` check) and
`missingEntries` (seqs between the oldest retained entry and the sequence counter
with no entry, which `purgeUser` erasure also leaves).

Resuming clients receive a
`truncated` frame for an entry the readers cannot decode and for a missing seq.
Undecodable members or a wrong-type key under `replay:buf` or `replay:streambuf`
also cause `replay.purgeUser()` to reject with `ERASURE_INCOMPLETE` on every retry.
Repair a topic with `replay.clearTopic(topic)`, which drops its buffer and rotates
its epoch so clients reload, or `DEL` a wrong-type buffer key, then retry erasure.

The Redis verifier reads SCAN, TYPE, PTTL, GET, ZREVRANGE, XREVRANGE, HLEN, ZCARD, HKEYS, HMGET,
ZRANGE, XLEN and XRANGE; Cluster mode also reads CLUSTER SLOTS. Driver handshake commands are
required too. It may read individual stored replay entries to obtain sequence
metadata, but never includes them in the report.

Run against isolated restored state with writers stopped. Redis SCAN is not a
snapshot. A topology change or disappearing key makes verification incomplete;
stable topology alone cannot prove that writers were stopped. Per-field expiry
is preserved by the backend's backup format, but the verifier's expiry summary
counts whole-key TTLs only. Session records (`sess:`) and registry session
routing (`regsess:`) have separate default namespaces; a key of the wrong Redis
type in either fails verification. Configured prefixes that place one key in two
families, and ambiguous hash roles, fail verification too.

## Interpret the report

Exit 0 means every selected check completed and passed, and the report on stdout
says `ok: true`. Exit 1 means at least one failed or could not complete, or the
command ended before it could write a report. complete: false and a bounded reason such as
key_limit_reached, member_limit_reached, topology_changed, incomplete_topology or
backend_read_failed never certify recovery. Raise a limit deliberately, resolve the reported
condition, and rerun against the same isolated restore.

The key cap applies to distinct keys scanned under the client prefix, including
unselected families. SCAN COUNT is a hint, so a single backend response can exceed
that count; retained key metadata is capped. Member checks are capped separately.
Unselected and application-owned keys are outside the checks. Missing expected
records cannot be inferred from an empty backup; set minimumKeys from the
backup inventory and compare PostgreSQL row counts with its recorded baseline.

Reports contain fixed family/check names, counts, completion state, package
identity and manifest digest. They omit URLs, raw backend errors, configured
table names, key names, topics and payloads. The report is evidence about the
selected storage invariants, not a certificate of complete application recovery.

Measure RPO from the newest restored committed application checkpoint relative
to the incident cut. Measure RTO through restored storage, reconciliation,
authenticated client reconnect and successful application work. Record both in
the host drill; repository fixture timings are not host recovery objectives.

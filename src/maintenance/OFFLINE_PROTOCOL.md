# Offline maintenance protocol (6.9.2–6.10 implementation boundary)

`OfflineMaintenance` implements the controller-side state sequence:

`preflight → network_quarantined → writers_drained → mongo_recovered → complete/aborted`

`backup` remains unimplemented. The 6.10 reconciler is connected to the
ephemeral `OfflineWindow` capability: it shares that window's journal and
`run_id`, serializes approved actions, checks remaining window time, and
revalidates before each mutation. The scanner remains read-only. The reconciler
is still not wired to an API, CLI, or operational maintenance entrypoint.
Every 6.9 adapter result must name exactly the requested known operation.
Evidence flags and required detail fields are strict booleans; precondition
evidence is bound to the phase being checked, and the connection census must
explicitly report `unexpected_connections: false`.

`safe_to_mutate` remains unconditionally `False`; the controller returns only
the in-memory window object on a successful protocol pass, not a durable
authorization. The reconciler can consume that ephemeral object internally,
but no operational entrypoint currently wires the two. Adapter claims alone do
not establish real isolation.

## Exclusive window capability

Reconciliation must not accept a detached boolean/result as authorization. The
internal reconciler accepts only the ephemeral window contract; the controller
does not issue a persistent authorization:

- owns the exclusive operator lock for the full action and checks its owner
  identity before use and release;
- has a monotonic expiry bounded by the configured total window timeout;
- revalidates current preconditions immediately before **each** action;
- durably journals the action intent before invoking it and records completion
  only after an unambiguous result; and
- aborts on expiry, lock loss, timeout, cancellation, journal failure, or
  ambiguous result. No authorization remains usable after lock release.

`OfflineWindow` implements the local capability contract, but tests inject
window test doubles and typed evidence from test adapters. These tests verify
control flow and lock/journal behavior; they do not prove Docker/network
isolation or authorize an operational run. No runtime entrypoint is wired.

## 6.10 inventory and internal action components

`OfflineInventoryScanner` scans bounded keyset batches from `documents`,
`fs.files`, and `fs.chunks`, and reuses the upload-integrity and completed
cleanup inspectors and bounded incremental GridFS hashing from 6.7/6.8. BSON
dates are compared as UTC millisecond timestamps, and BSON integer widths are
accepted without treating booleans as integers. Its report classifies active uploads, complete
recoverable originals, identifiable short partials, ambiguous writes, uploading
reservations without a file, completed cleanup pending (including confirmed
physical absence awaiting metadata confirmation), unreferenced files, chunks
without file metadata, shared references, and failed/historical/unknown
records. Each item includes a deterministic candidate ID/identity hash; raw
Mongo IDs, owner/fencing values, and checksums are not rendered in the report.
Completed-original candidates bind the observed GridFS file ID, length,
metadata, and upload date. An absence-only candidate may confirm continued
absence but cannot authorize deleting a file that reappears.
Inventory does not write to MongoDB or GridFS.

`OfflineReconciler` exposes individual internal operations only for:

- associating a complete file after exact document/file metadata, owner/fencing,
  length, checksum, stable identity and current ownership checks; it uses the
  repository's atomic ownership acquisition and conditional finalization;
- deleting an identifiable partial only after exact identity, expired upload
  lease and no document reference are revalidated, then verifying both
  `fs.files` and `fs.chunks` are absent; the `uploading` reservation remains; or
- cleaning a completed original only after revalidating its completion cycle,
  file identity and non-shared references, verifying physical absence, and
  conditionally confirming cleanup in the document.

Every mutating sub-operation journals a candidate-hash intent before invoking
Mongo/GridFS and a separate observed outcome after it. A failed intent write
prevents the mutation. Lost acknowledgements are resolved only by fresh reads;
unresolved outcomes remain ambiguous. After a process restart, unmatched intent
is never replayed: a new inventory and individual operator approval are
required. In particular, a completed cleanup whose file/chunks are already
absent but whose document marker is still pending is inventoried for
confirmation, without deleting again.

Reservations `uploading` with no file are preserved for a POST with the same
checksum. Failed, shared, ambiguous, unreferenced, and historical/unknown
artifacts are preserved; no action is defined for those classes. A short,
identity-matching file is only a partial candidate, not proof that its writer
has ceased. These classifications/actions do not demonstrate the effective
writer isolation required by 6.9.1.

The action tests use isolated fake collections/repositories for race and
acknowledgement faults, plus disposable records in `pdf_database_test` with real
MongoDB/GridFS repositories for association, partial deletion, cleanup,
millisecond BSON timestamps and references. The MongoDB interruption test
performs ownership acquisition against MongoDB, injects a failure before the
repository finalization call, waits for that ownership lease to expire, then
checks the document, original file, chunks, ambiguous classification, and
journal. The injected failure is not a network partition/cancellation test.
Those repository integration cases inject a `TestWindow`; they prove repository
and GridFS effects in the isolated test database, not real window authorization.

The separately opted-in `tests/test_offline_reconciliation_docker_lab.py`
completed once: **1 passed in 392.96 seconds**. It used a dedicated Docker
Engine in Ubuntu WSL2 with a private socket and data-root, and reused the
approved disposable 6.9.2 Compose lab and real Docker adapter. In one process it
ran `OfflineMaintenance`, opened the actual ephemeral `OfflineWindow`, and
executed `OfflineReconciler` against the recovered MongoDB using only its
internal Docker-network address (no published MongoDB port). It verified the
same MongoDB container identity and data volume after recovery, stopped writers,
the persisted association, exact GridFS bytes and chunk presence, a single
shared `run_id`/journal with the acquire/finalize results, and window
revocation/close. The disposable project and its images/build cache were removed
afterward.

The test is marked `docker_lab` and requires `PDF_OFFLINE_DOCKER_LAB=1` plus
the dedicated WSL `DOCKER_HOST`. It collects normally and skips at invocation
before loading the sibling infrastructure test module unless explicitly opted
in; ordinary regressions do not require Ubuntu WSL, that daemon, or the sibling
checkout.

This demonstrates effective writer exclusion and one real reconciliation
sequence in that disposable topology. It is not a production invocation:
there is no runtime command wired and `safe_to_mutate` remains `False`.
Window expiry, concurrent close, and a cancellation-ignoring operation are
covered by unit tests with test adapters; a real external Mongo timeout or
cancellation ambiguity was not induced. Unknown/ambiguous artifact preservation
is covered by synthetic scanner/reconciler fixtures, not a real-Mongo unknown
artifact case.

### Recovery after interruption

On timeout, cancellation, ambiguous result, or journal failure, the window is
revoked and the persistent operator lock is retained for recovery. Do not retry
the action, delete/recreate the lock file, or infer rollback from task
cancellation. Recovery requires an operator to:

1. stop/contain the maintenance process and verify that no non-cooperative task
   or external operation can still mutate MongoDB/GridFS;
2. preserve the lock and journal, then review the complete hash-chained journal
   for unmatched intents and ambiguous outcomes;
3. using read-only inspection, compare the exact document, GridFS file,
   chunks, references, checksums, and ownership/lease state; preserve artifacts
   if any identity or result remains uncertain; and
4. proceed only after a separately approved recovery operation establishes a
   valid lock state and performs a fresh offline preflight/inventory. Never
   replay the journaled mutation automatically.

There is no CLI recovery command. The only supported transition from
`recovery_required` is the operator-only
`FileOperatorLock.recover_explicitly` method. It requires the existing journal, an exact explicit
confirmation that the journal and external quiescence were reviewed, exclusive
advisory ownership of the existing lock file, a valid history ending in
`recovery_required`, a journal path/run/checkpoint hash bound into that lock
record by the interrupted run, and no journal intent lacking a durable
terminal result. A different valid journal, even one with the same `run_id`, is
rejected.
It appends a recovery decision to the journal and then appends `released` to the
existing lock history; it never deletes, rewrites, or truncates that history.
Call it only after steps 1–3 above. It does not independently prove external
quiescence or resolve an ambiguous mutation. Every later maintenance run starts
with a complete fresh preflight; recovery never replays an operation. Direct
editing/replacement of the lock file is not a supported procedure.

### Block V acceptance status (6.10)

The checked 6.10 criteria in `PLAN_DESARROLLO_ETAPA_6.md` require classification
and preservation of unknowns, individually approved/revalidated actions,
isolated Mongo/GridFS integration, and no duplicate association or damage on
rerun. Synthetic fixtures cover classifications, unknown/shared/ambiguous
preservation, races, and idempotence. Real MongoDB testing records cover
association, partial deletion, completed cleanup, shared references, and
interrupted ownership/finalization with an expired lease. The real Mongo fixture
verifies documents/files/chunks and durable journal records. Unknown-artifact
preservation has no real-Mongo integration case.

The real integration criterion for one individually approved 6.10 association
through the exclusive window is demonstrated by the opt-in run above.
Operational use remains **implemented-disabled**: no runtime command is wired,
`safe_to_mutate` remains `False`, and this lab result does not authorize
mutations outside its disposable topology. Real external timeout/cancellation
ambiguity and a real-Mongo unknown-artifact case remain unvalidated.

## Adapter contract still required from infrastructure (6.9.1)

The production adapter must establish and return independently verifiable,
non-simulated evidence for:

- effective network quarantine of every known writer, including existing
  connections and external clients;
- disabled/suspended restart policies and schedulers;
- completed drain and controlled MongoDB restart/recovery on the same volume;
- MongoDB readiness after recovery;
- allowed offline-client probe and denied writer-network probe; and
- no unexpected connections at the final census.

The adapter's typed evidence must include explicit fields (not merely
`verified=True`): complete writer inventory; all writer routes blocked,
existing sessions blocked, and external writers enumerated; restart disabled;
writers drained; same-volume journal recovery with no writers; Mongo readiness;
successful offline-client probe; denied writer probe; and an explicit
`unexpected_connections: false` census.

The fields are an adapter contract, not cryptographic attestations: a fake or
misbehaving adapter can self-assert them. The gate therefore stays closed until
6.9.1 supplies independently inspected effective configuration and real probes,
and the integration has been reviewed. `currentOp`, an empty session list,
stopped containers, a local lock, and fake probe results are auxiliary or
simulated evidence, never sufficient proof.
Compose, shared networks, host firewall, privileges, and preserved environments
are not changed by this module.

## Lock, journal and timeout guarantees

The lock is a persistent local append-only JSONL file protected by an OS
advisory exclusive lock: `flock` on Linux and a one-byte `msvcrt.locking` lock
on Windows. Each record has exactly `state`, `owner_token`, `pid`, and
`timestamp`. A newly created file starts with `active`; normal release appends
`released`; an operation that outlives cancellation appends
`recovery_required`. The only permitted transitions are `active` to `released`
or `recovery_required`, and `released` to `active`. The first record must be
`active`; the entire bounded history is validated, including its final newline.

Cooperating operators must use this implementation and the same filesystem
path; the OS releases the advisory lock when a process closes its descriptor or
exits. Release validates the token and file identity, appends/fsyncs `released`,
then closes the handle; it never unlinks the file. A write/fsync failure while
releasing poisons the history where possible and always closes the descriptor;
the still-active, invalid, or poisoned state cannot authorize acquisition. A
process that terminates unexpectedly leaves `active`, which requires explicit
operator recovery. Empty, incomplete, invalid, oversized, or recovery-pending
histories are never initialized automatically. This does not exclude
non-cooperating processes, and advisory-lock guarantees depend on the filesystem
honoring these primitives.

The JSONL journal loops over short writes, fsyncs each record, requires a final
newline, and validates sequence/hash links. On append/fsync error the in-memory
journal is poisoned and no subsequent adapter operation is started. Rollback of
a partial append is best-effort; a prior durable `operation_started` record is
retained as ambiguous evidence. An invocation always starts from a fresh
preflight and never replays an operation from journal state. Incomplete or
invalid records stop the run for manual review. If cancellation or timeout
reaches an adapter operation that ignores cancellation, the controller leaves
the lock file in place even if that task later finishes: external effects may
still be running or ambiguous. Explicit operator recovery is required;
cancelling a subprocess/task is not evidence that a Docker action was rolled
back. No further mutation is authorized when durable intent or outcome evidence
cannot be written.

File `fsync` is the filesystem/OS durability boundary, not an absolute
power-loss guarantee: hardware write caches, filesystem bugs, network/synced
folders, and directory-entry persistence may weaken it. Keep the journal on a
protected local filesystem with storage semantics appropriate to the operator.
The unkeyed hash chain detects accidental corruption or edits that do not
recompute the chain; it does not authenticate the writer or resist an attacker
who can rewrite the complete journal.

The controller loads `MAINTENANCE_OFFLINE_OPERATION_TIMEOUT_SECONDS` (default
30) and `MAINTENANCE_OFFLINE_TOTAL_TIMEOUT_SECONDS` (default 900) through
`MaintenanceSettings`. Each adapter call is bounded by the smaller of its
operation timeout and remaining total window. A timed-out task is cancelled and
its later result is discarded; a still-running, non-cooperative adapter retains
the lock and leaves an ambiguous operation requiring explicit operator
recovery, fresh preflight and review, never automatic replay. Cancellation
cannot undo an external side effect (including a Docker operation).

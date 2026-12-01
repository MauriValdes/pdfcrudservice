# Offline maintenance protocol (6.9.2 implementation boundary)

`OfflineMaintenance` implements the controller-side state sequence:

`preflight → network_quarantined → writers_drained → mongo_recovered → complete/aborted`

`reconcile` and `backup` are named protocol phases only; this component does not
implement either operation. Every adapter result must name exactly the requested
known operation. Evidence flags and required detail fields are strict booleans;
precondition evidence is bound to the phase being checked, and the connection
census must explicitly report `unexpected_connections: false`.

The production gate is **unconditionally closed in this unit**. The result
always has `safe_to_mutate=False`, and no authorization/capability is returned.
Neither configuration nor adapter-supplied `verified`/`simulated` claims can
open it. A successful protocol pass is not authorization for a future operation.

## Exclusive window contract for future actions

Reconciliation and backup must not accept a detached boolean/result as
authorization. When those actions are implemented after validated 6.9.1, each
must execute through an active window that:

- owns the exclusive operator lock for the full action and checks its owner
  identity before use and release;
- has a monotonic expiry bounded by the configured total window timeout;
- revalidates current preconditions immediately before **each** action;
- durably journals the action intent before invoking it and records completion
  only after an unambiguous result; and
- aborts on expiry, lock loss, timeout, cancellation, journal failure, or
  ambiguous result. No authorization remains usable after lock release.

This is a contract only; this unit does not implement those actions or issue the
window capability.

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

The exclusive lock serializes operators using the same local filesystem only.
It stores a random owner token and file identity; release refuses to unlink a
missing/replaced/foreign lock. Failed acquisition cleans up only a file identity
created by that attempt. Stale locks are never auto-removed; operator recovery
must establish ownership and inspect the journal first.

The JSONL journal loops over short writes, fsyncs each record, requires a final
newline, and validates sequence/hash links. On append/fsync error the in-memory
journal is poisoned and no subsequent adapter operation is started. Rollback of
a partial append is best-effort; a prior durable `operation_started` record is
retained as ambiguous evidence. An invocation always starts from a fresh
preflight and never replays an operation from journal state. Incomplete or
invalid records stop the run for manual review.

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
its later result is discarded; cancellation cannot undo an external side effect,
so a non-cooperative adapter may leave an ambiguous operation that requires
preflight/review, never automatic replay.

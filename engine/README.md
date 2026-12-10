# Engine

Engine is MBV's execution subsystem. It combines Solana transaction execution,
account storage, retained history, subscriptions, and recovery behind one handle.
MBV owns external-chain integration and commit policy; Engine owns local execution
and the resulting state. Its blocks delimit execution history, not consensus or
confirmation.

## Execution flow

Transaction ingress parses and sanitizes inputs before submission; ordinary
execution verifies signatures. The [processor](../processor/README.md) schedules
account dependencies and runs SVM workers. [Keeper](../keeper/README.md) coordinates
account writeback, history, caches, and notifications.

`Engine::new` gives the sequencer a local block timer. `Engine::new_external`
starts without a timer: followers submit upstream block boundaries through the
same FIFO as transactions. The sequencer drains preceding execution before
advancing the Clock and blockhash. A local tick closes the work already admitted
to execution; requests still in the FIFO can fall into the next block.

## Submitting transactions

`execute` waits for admission rejection or a committed execution result.
`schedule` acknowledges queueing only. `simulate` runs against account copies
without committing. Execution completion doesn't imply disk synchronization.

Ordinary execution and scheduling verify signatures before queueing.
`simulate(true)` verifies signatures too; `simulate(false)` skips verification,
allowing unsigned inputs or a replaced blockhash. Sanitization and
private-transaction authority checks still apply in both modes.

Signature subscriptions report execution results, not admission rejections.
Scheduled work rejected during admission can be dropped without a signature
notification. Results and duplicate protection are bounded by retention.

Submitted work is independent of its waiter: cancellation doesn't cancel
execution, and Engine imposes no execution deadline. A lost reply or infrastructure
failure isn't evidence of rollback. The host must stop on execution infrastructure
failure rather than continue with an unknown outcome, keeping the runtime alive
through coordinated shutdown. Use the receiving Engine's verifier for replication:
it checks private transactions against that Engine's configured authority before
their signatures are trusted by the submission path.

## Account replacement

External account images enter execution through privileged
[MagicRoot](../programs/magic-root-program/README.md) transactions. Replacement and
follow-up actions are atomic, so account activation uses the same ordering and
rollback machinery as ordinary work rather than a separate storage-write path.

Account accessors serialize materialization for a key, not ordinary transactions.
Their presence, mode, and slot observations are captured after lease acquisition
and can be superseded by execution. `missing_accounts` retains leases only for
accounts still absent after acquisition; `account` also supports existing state.

Materialization skips an image older than the observation or matching its mode
and slot, without running follow-up actions. Success can therefore mean applied
or skipped as already handled or superseded. A different mode at the same slot
still reaches [lifecycle validation](../solana/account/README.md#account-lifecycle).

MBV validates source freshness, replacement eligibility, and action provenance.
Engine enforces lifecycle transitions. Undelegating redelegation requires a new
delegation at a strictly newer slot, not a newer observation of the old delegation.
Delegated state can't be replaced in the same mode. Replacing Magic state with
Delegated state requires the caller to validate application-specific eligibility
and reconcile live local state atomically. `require` conditions materialization
on the complete expected account image, checked in the replacement transaction
before patches and actions. Skipped materializations do not compare the image or
report conflicts. A conflict returns `AccountChanged`; the caller must reread and
recompute rather than resubmit a stale replacement. The serialized comparison
instruction, including the expected image, must fit within 65,535 bytes; larger
images are unsupported and must not fall back to unconditional replacement.
Other Magic state remains authoritative until explicitly closed. Materialization
and deletion require the local signer to match the effective authority.

After submission, the operation retains its lease through completion even if the
waiter is cancelled. An uncertain outcome requires reacquiring the accessor and
reconciling state before retrying. A definitive execution failure rolls back the
replacement and follow-up account changes.

## Startup and recovery

[Keeper](../keeper/README.md#startup-and-recovery) opens and validates the stores,
restoring a retained snapshot when needed. Engine replays the remaining history
before live execution, without duplicating ledger entries or live notifications.
State mismatches refuse startup; recovery depends on valid retained snapshots and
history. If the recovered ledger ends partway through a block, the live sequencer
rebuilds that block's hash state from the stored transaction signatures.

Full superblocks pair account snapshots with history boundaries. Optional checksum
checkpoints check persisted state between snapshots without snapshotting or forcing
disk synchronization. Their interval is independent of superblocks; full superblocks
take precedence when both are due. Followers consume upstream boundaries.

## Shutdown

The host calls `ShutdownManager::terminate` while Engine and the Tokio runtime
remain alive. `wait` is optional: it tells the host that an OS signal or early
service exit occurred, not how shutdown finished. Stop any ingress outside the
manager and release any execution barriers held by the host before waiting for
termination. There is no tier deadline; dropping the manager requests an abort
instead of waiting for the ordered stop.

Ingress, including the replication client, joins before the sequencer closes its
queue. The sequencer disables the timer, drains queued execution, and closes one
final block on a successful locally paced stop. Followers do not manufacture a
block. The simulator may discard queued simulations: they have no committed state
to flush.

Keeper syncs after execution workers join and saves volatile accounts for follower
restart. The ledger stops next, with the indexer still available for the appender's
final fence. The [replication dispatcher](../replicator/README.md#shutdown) joins
last so established streams can send through the final published cursor. The
manager derives the shutdown outcome from the services' join results.

See [startup](src/lib.rs), [local replay](src/replay.rs),
[transaction verification](src/transaction.rs), and the
[sequencer](../processor/src/sequencer/mod.rs).

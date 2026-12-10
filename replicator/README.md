# Replicator

Replicator streams a source engine's ordered execution history over TCP. Followers
re-execute transaction inputs locally and validate the resulting history and
persisted state. This replicates execution, not just result records, and assumes a
configured source authority rather than consensus between peers.

## Stream processing

The source dispatcher serves published [ledger bytes](../ledger/README.md).
Follower ingest collects transactions through their signed block boundary and
verifies them before handing the block to the client. The client schedules the
transactions and submits the closing block in queue order. The sequencer checks
the parent and transaction hash against the local chain. Replicated records
retain their upstream signatures.

Not every signed record closes a block. **Metadata** means a superblock seal, a
reset, or a checksum checkpoint. All three apply at their position in the stream,
with execution and simulation paused. A seal checks persisted state and rotates
the ledger; a reset installs the recorded rent and features and clears mirrored
volatile accounts; a checkpoint checks persisted state without snapshotting or
forcing a sync. Metadata arriving after buffered transactions stays with them
until the block is complete. Between blocks it can be handed off on its own.

State checks exclude volatile accounts, and matching checksums are not proof of
identical state. Invalid signatures or detected divergence stop replication.
Whole-block buffering is a handoff rule, not rollback: an error during application
can leave entries already applied in local storage.

## Connecting a follower

A follower owns its storage and local identity, with the source configured as its
effective authority. External pacing makes execution follow upstream boundaries
instead of generating independent blocks. The source uses an explicit follower
allowlist: an empty list admits nobody, and each identity can hold only one active
stream. Authenticated handshakes require synchronized peer clocks.

A dispatcher must hold the canonical authority key, including when serving from a
relay. A follower with a different local key is a terminal leaf and doesn't start
a dispatcher. Shared-key relays share the source's compromise and key-rotation
boundary. Peers must agree on record formats and execution semantics.

## Follower recovery

Fresh followers install the newest available snapshot before streaming. If no
snapshot is available, they replay retained history from the first segment and
must start with the same initial account state as the source. Followers of migrated
sources must wait externally until the first snapshot is available: replay alone
cannot reconstruct imported initial accounts.

If the connection drops mid-block, the follower discards the incomplete block.
Already accepted work finishes before the follower requests its synchronized local
ledger cursor. If the source accepts the cursor for streaming, the follower receives
only the remainder of any partially stored block. The sequencer restores the block's
hash state from the durable prefix. Both peers must encode the same records
identically, including the transaction compression policy.

The source prefers an available snapshot for any cursor in superblock 1, even at a
nonzero offset with history still retained. A snapshot can also replace pruned
history. The follower stages the snapshot and returns `ShutdownReason::RestartRequired`
to the host. Stop the services and reopen the same storage to install the snapshot
before streaming its tail. Snapshot progress can exceed locally retained transaction
history.

## Shutdown

The follower stops accepting handoffs, finishes any work it already accepted,
and syncs the resulting cursor. It does not wait for the source to send another
block boundary.

During coordinated source shutdown, the appender publishes the final cursor and
closes the cursor stream. The dispatcher joins established streams after they send
through that cursor or fail. Socket I/O timeouts still apply; there is no additional
drain deadline or acknowledgement from the follower. Stopping the dispatcher on
its own does not wait for the appender to produce a final cursor.

The [client](src/client.rs) owns ordered ingestion and recovery; the
[server](src/server.rs) selects streams or snapshots. [Protocol framing](src/protocol.rs)
also defines the authentication handshake.

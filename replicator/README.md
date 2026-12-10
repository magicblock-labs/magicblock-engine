# Replicator

Replicator streams a source engine's ordered execution history over TCP. Followers
re-execute transaction inputs locally and validate the resulting history and
persisted state. This replicates execution, not just result records, and assumes a
configured source authority rather than consensus between peers.

## Stream processing

The source dispatcher serves retained [ledger history](../ledger/README.md).
The follower authenticates inputs, schedules transactions in stream order, and
submits upstream blocks through Engine's ordered execution queue. Block validation checks
ordered transaction history; superblocks and checksum checkpoints also compare
persisted state. Source signatures are retained unchanged.

State checks exclude volatile accounts and don't prove collision-free state identity.
Checkpoints create neither snapshots nor forced disk synchronization. Invalid
signatures and detected divergence are terminal replication errors.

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

Reconnect resumes after already applied work if the source accepts the synchronized
ledger cursor for streaming. The source prefers an available snapshot for any
cursor in superblock 1, even at a nonzero offset with history still retained.
A snapshot can also replace pruned history. The follower stages the snapshot and
requests a host restart. Reopening the same storage after shutdown installs the
snapshot before streaming its tail. Snapshot progress can exceed locally retained
transaction history.

Upstream resets discard mirrored volatile state while preserving internal system
accounts and authoritative state.

The follower buffers incoming transactions until their authenticated block
boundary arrives. On shutdown or transport loss it drops the incomplete buffer,
finishes any block already accepted, and resumes from the resulting durable
cursor. If startup recovers a durable prefix of a block and the source accepts
the cursor for streaming, the sequencer restores the hash state and the client
receives only the remainder. Application errors stop replication and preserve
both local stores.

The appender publishes the final durable cursor and closes the cursor stream.
Established connections drain through that cursor using the normal TCP I/O
timeouts. The dispatcher stops accepting and joins its workers, reporting
transfer failures observed during the drain.

The [client](src/client.rs) owns ordered ingestion and recovery; the
[server](src/server.rs) selects streams or snapshots. [Protocol framing](src/protocol.rs)
also defines the authentication handshake.

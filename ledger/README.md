# Ledger

The ledger retains transaction inputs, execution results, blocks, and authenticated
state boundaries. It supports historical queries, recovery replay, and replication
from a stream position. [Accountsdb](../accountsdb/README.md) holds current state;
the ledger supplies the history needed to reconstruct or inspect that state.

## Superblocks and replay

History is partitioned into superblocks to align snapshot recovery with retention.
A full seal records a snapshot boundary and opens the next history segment. Sealed
segments can be retired without removing the active stream. Replay starts after
the last sealed superblock already represented in the consumer's state; consumers
behind retention need a snapshot or another recovery source.

Checksum-only checkpoints compare persisted state between full snapshots without
creating snapshots or rotating history. They are divergence checks, not additional
recovery points.

## Append and read paths

The appender preserves execution-history order and producer signatures. A separate
indexer makes records searchable by transaction, account, and block. Replay includes
state boundaries; block queries return the transactions belonging to each block.
Storage retains signatures without authenticating them; that belongs to the
replication consumer.

Publication, indexed visibility, and durability are separate boundaries. Asynchronous
indexing means live state can reflect an execution before historical queries find
it. Ordinary blocks and checksum checkpoints publish buffered bytes without
forcing disk synchronization. `LedgerHandle::subscribe_positions` provides the
latest published `(superblock, byte offset)`, not a queue of per-block events.
Replication sends all bytes since its previous offset, even if the subscription
coalesces intermediate positions.

An explicit sync drains earlier writes and fences the index without stopping the
appender. At shutdown, the ledger queues stop requests even if callers still hold
handles. The appender syncs and fences the index before exiting and closing the
cursor stream. Stream closure alone does not report success; check the service's
join outcome. A crash can leave published data without indexes, and startup
doesn't automatically rebuild crash-tail indexes. Account-state recovery therefore
doesn't imply complete queryable history.

Account-history indexes use compact public-key prefixes. Collisions can share
results; a prefix match isn't proof of full-key identity.

## Retention

Retention removes sealed history and preserves the active superblock. In-flight
readers can delay physical reclamation. The size limit measures used space on the
ledger filesystem, so a dedicated filesystem is expected: unrelated files can
trigger earlier retention.

Record encoding and semantics must agree across storage and replication participants,
including persisted format changes. The [schema](src/schema.rs) defines records;
[appending](src/appender.rs), [indexing](src/indexer.rs), and [reading](src/reader.rs)
are separate services. [Ledger lifecycle](src/lib.rs) owns opening and retiring segments.

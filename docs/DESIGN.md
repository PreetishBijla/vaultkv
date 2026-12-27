# VaultKV design notes

Short records of the main choices: what was chosen, what else was possible, and what it costs.

## 1. Storage: append-only log with a hash index

**Decision.** Follow the Bitcask design. Every write is appended to a log, and an in-memory index maps each key to the position of its latest value.

**Alternatives.** A B-tree updates pages in place and keeps keys sorted. An LSM tree buffers sorted data in memory and merges sorted files on disk.

**Why.** Writes are sequential, a read needs one positional disk read, and recovery is a replay of the log. It is also small enough to build and test completely.

**Cost.** Every key must fit in memory, there are no range queries, and startup reads every record.

## 2. Record format: length-prefixed binary with CRC32C

**Decision.** A 29-byte header (CRC32C, LSN, timestamp, operation, key size, value size), then key and value. The checksum covers everything after itself. Sizes are limited to 64 KiB per key and 1 MiB per value.

**Alternatives.** A text format, or Protocol Buffers on disk.

**Why.** Sizes are checked against the limits before any buffer is allocated, so a damaged header cannot request gigabytes. Replication sends the same bytes, so the follower verifies the same checksum.

**Cost.** The format has no version field, so changing it needs a migration. CRC32C detects accidents, not tampering.

## 3. Durability: sync before replying, with group commit

**Decision.** The server calls `fdatasync` before it updates the index or replies. Writes that arrive while a sync is running wait in a queue and share the next one. A lone writer does not wait for others. Followers batch the records they have received in the same way.

**Alternatives.** One sync per write, sync on a timer, or leave it to the operating system.

**Why.** A confirmed write is still on disk, within what the OS and hardware guarantee, and concurrent writers split the cost of a sync.

**Cost.** A single client gains nothing. A write may wait for the sync already in progress before its own begins. An I/O error fails every write in the batch.

## 4. Recovery: truncate a torn tail, refuse other damage

**Decision.** A bad record at the end of the newest segment is cut off. If a valid, newer record follows it, or the damage is in a sealed segment, startup fails.

**Alternatives.** Truncate at the first bad record, or skip bad records and continue.

**Why.** A crash during an append leaves a partial record at the end. Damage before good data means something else went wrong, and discarding it silently would lose confirmed writes.

**Cost.** An operator has to intervene. A power cut during a batch could leave a later record on disk without an earlier one. Startup then refuses, although none of those writes was confirmed; batch commit markers would fix this. Recovering the newest segment also loads it into memory (segments are capped at 64 MiB).

## 5. Concurrency: one committer, many readers

**Decision.** One lock covers the append, the sync and the index update. Whichever writer holds it commits the whole queue. Reads never take it. A separate read-write lock stops files from being closed while in use.

**Alternatives.** Reserve log positions and write in parallel, or a dedicated writer thread.

**Why.** Index order always equals log order, which replay and replication depend on, and no extra thread has to be managed.

**Cost.** Appends are not parallel, so one disk sync at a time limits throughput.

## 6. Compaction: rewrite, then one atomic rename

**Decision.** Copy the live records from the old compacted file and all sealed segments into a temporary file, sync it, and rename it. The index is updated with compare-and-replace.

**Alternatives.** Edit segments in place, or merge only the segments with the most dead data.

**Why.** The rename is a single commit point. A concurrent client write wins, because the compare fails. The newest record is always kept so LSNs do not go backwards.

**Cost.** Each run rewrites all live compacted data. Removing old files blocks requests briefly.

## 7. Replication: asynchronous, leader to followers

**Decision.** Each follower opens a gRPC stream to the leader, asks for everything after its last LSN, and then receives new records as they arrive. The leader does not wait for followers.

**Alternatives.** Synchronous replication, or consensus such as Raft.

**Why.** Writes do not depend on follower speed or availability, and the protocol is small. Both ends send keepalive pings, because a network partition can leave a connection that looks open but delivers nothing.

**Cost.**
- Losing the leader's disk can lose confirmed writes that no follower received.
- Followers can return stale data.
- There is no leader election or failover.
- A follower ahead of the leader is refused, but there is no term or epoch number. If a leader loses data and then writes past a follower's LSN, the divergence goes undetected.

## 8. Catch-up after compaction: copy everything again

**Decision.** If a follower is older than the point compaction has reached, it deletes its data and copies from the start.

**Alternatives.** Keep delete markers until all followers have seen them, or send a separate snapshot.

**Why.** Compaction drops delete markers. Without a full copy, a follower could keep a key that was deleted.

**Cost.** The copy can be large, and the follower serves incomplete data while it runs.

## 9. Network API: gRPC

**Decision.** gRPC with Protocol Buffers, with request handlers on virtual threads.

**Alternatives.** HTTP with JSON, or a custom TCP protocol.

**Why.** Typed messages, binary values without encoding tricks, and built-in streaming for replication.

**Cost.** Harder to try by hand than HTTP, and there is no authentication or TLS yet, so the server listens only on localhost unless `VAULTKV_BIND` is set.

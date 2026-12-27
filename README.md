# VaultKV

[![CI](https://github.com/PreetishBijla/vaultkv/actions/workflows/ci.yml/badge.svg)](https://github.com/PreetishBijla/vaultkv/actions/workflows/ci.yml)

A persistent, replicated key-value store written from scratch in Java, based on the Bitcask design: an append-only log on disk and a hash index in memory.

It is a learning project, not a production database. See [Limitations](#limitations).

## Features

- `PUT`, `GET` and `DELETE` over gRPC
- Segmented write-ahead log with a CRC32C checksum on every record
- `fdatasync` before the server confirms any write, with group commit
- Crash recovery that truncates a torn final write, and refuses to start on damage in the middle of the log
- Background compaction that lets reads and writes continue while it copies data
- Asynchronous leader-follower replication with catch-up and live tailing
- Prometheus metrics, and a three-node Docker Compose cluster
- JUnit tests (including concurrent group commits and silently dead connections), process-kill crash tests, a Docker partition test and JMH benchmarks

In a k6 load test on the three-node cluster (32 clients, one laptop), group commit raised writes from 145 to 1,064 requests per second. See [Load test over gRPC](#load-test-over-grpc).

## Architecture

```mermaid
flowchart LR
    C[Client] -- gRPC --> L
    subgraph L[Leader]
        S[gRPC service] --> E[StorageEngine]
        E --> K[KeyDir: in-memory index]
        E --> W[(WAL segments)]
        X[Compactor] --> W
    end
    L -- log stream --> F1[Follower 1]
    L -- log stream --> F2[Follower 2]
```

**Write:** one thread at a time appends every queued record to the active segment, syncs once, then updates the index. This keeps index order equal to log order.

**Read:** the index gives the file and position, and one positional read fetches the record and verifies its checksum.

**Record format** (big-endian, 29-byte header):

| CRC32C | LSN | Timestamp | Op | Key size | Value size | Key | Value |
|---|---|---|---|---|---|---|---|
| 4 B | 8 B | 8 B | 1 B | 4 B | 4 B | up to 64 KiB | up to 1 MiB |

## Getting started

You need a JDK that can run Gradle (21 works). Gradle downloads JDK 25 to compile if it is missing. The commands below are for PowerShell; on Linux or macOS use `./gradlew`.

```powershell
.\gradlew.bat build                                     # compile and test
.\gradlew.bat run                                       # leader on port 9090
.\gradlew.bat run --args="9091 data-f1 localhost:9090"  # follower, in another terminal
```

```powershell
.\gradlew.bat client --args="put name Preetish"
.\gradlew.bat client --args="--port 9091 get name"
.\gradlew.bat client --args="delete name"
```

Followers reject writes. Each node serves metrics at `http://localhost:<port + 1000>/metrics`.

### Docker cluster

Stop any local servers first, because the ports are the same.

```powershell
docker compose up --build -d   # leader, two followers, Prometheus
docker compose down            # stop; data is kept in volumes
```

Nodes listen on ports 9090 to 9092, and Prometheus is at http://localhost:9095.

## Testing

```powershell
.\gradlew.bat test       # unit and integration tests
.\gradlew.bat chaosTest  # kills writing processes and checks recovery
.\gradlew.bat jmh        # benchmarks
```

To test a network partition against the Docker cluster:

```powershell
powershell -ExecutionPolicy Bypass -File scripts\partition-test.ps1
```

The crash tests check that every acknowledged write survives a process kill, with one writer and with 16. They do **not** simulate power loss, because the operating system keeps written data after a process dies.

## Benchmarks

Storage engine only (no gRPC), 100-byte values, 10,000 keys, JDK 25 on a Windows laptop. Figures are rounded operations per second.

| Operation | 1 thread | 8 threads |
|---|---|---|
| Read | 447,000 | 292,000 |
| Write, sync on | 330 | 310 |
| Write, sync off | 231,000 | 179,000 |

- These engine figures were measured before group commit, when each write had its own sync.
- The sync-off results varied widely between iterations (error margins close to the score), so treat them as rough.
- The data set is small enough to sit in the OS page cache, so reads do not measure the disk.

### Load test over gRPC

k6 against the three-node Docker cluster, everything on one Windows laptop. 32 clients, 100-byte values, 1,000 keys, writes and reads run separately for 30 seconds each, all sent to the leader.

| Operation | Requests per second | p50 | p95 | p99 |
|---|---|---|---|---|
| Write, before group commit | 145 | 198 ms | 373 ms | 488 ms |
| Write, with group commit | 1,064 | 25 ms | 62 ms | 94 ms |
| Read | 11,201 | 1.7 ms | 7.6 ms | 14 ms |

No requests failed. Group commit raised write throughput about 7 times and cut p99 write latency about 5 times, because writes that arrive during a disk sync now share the next one. These are single-run figures, and each client waits for a reply before sending the next request.

```powershell
docker compose up --build -d
docker compose --profile load run --rm k6
```

## Design decisions

The alternatives and costs behind each choice are in the [design notes](docs/DESIGN.md).

- **Compaction commits with one atomic rename.** After a crash, startup either ignores the unfinished file or removes the files it replaced.
- **Concurrent writes beat compaction.** The index is repointed with compare-and-replace, so a newer value is never overwritten.
- **A follower that is too far behind copies everything again.** Compaction may have dropped delete markers it never saw.
- **A follower ahead of its leader is refused**, not wiped.

## Limitations

- No automatic failover or leader election
- Replication is asynchronous, so losing the leader's disk can lose the newest writes
- Followers can return stale data, or incomplete data during a full re-copy
- No authentication or TLS
- Every key must fit in memory, and there are no range queries
- No `.hint` files, so startup reads every record
- Each compaction rewrites all compacted data
- A power cut during a group commit can stop startup until someone repairs the log, although those writes were never confirmed
- No term or epoch number, so a leader that loses data and takes new writes can silently diverge from a follower

## License

MIT

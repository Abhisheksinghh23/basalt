# Basalt

**Live browser demo:** https://abhisheksinghh23.github.io/basalt/ . The real engine compiled to WebAssembly, running on an in-memory filesystem in your browser tab (data is lost on reload). Built from `cmd/basalt-wasm` and `web/` by the Pages workflow.

A small embedded key-value database in Go, written from scratch with the standard library only (no dependencies). It is a learning-grade LSM-tree engine built to be well tested, not to compete with RocksDB.

## What it does
- **Write-ahead log**: every commit is one checksummed record; optional fsync per commit. On open, a torn or corrupt tail is detected by CRC and truncated.
- **Memtable + SSTables**: sorted immutable files with a sparse index, a bloom filter and a CRC on every entry. Corruption is reported as an error, never returned as data.
- **Flush and compaction ordering**: fsync SSTable, fsync directory, write checksummed manifest to a temp file (fsync), rename it over MANIFEST, fsync directory, then reset the WAL. Survives a *process* crash at each of those steps (tested). Orphan files from a crashed flush are removed on open; a missing or corrupt manifest, or a corrupt SSTable footer/index/bloom, makes `Open` fail instead of dropping data.
- **Single opener**: an exclusive lock file (`flock` on Unix, a zero-share handle on Windows) rejects a second opener in any process and is released by the OS if the holder is killed.
- **Fail-stop on I/O errors**: after a WAL write/fsync error the DB refuses further writes (reads still work) until reopened.
- **Atomic batches**: all of a batch is visible after a crash, or none of it.
- **Transactions**: optimistic concurrency control with commit-time read validation (see semantics below).
- **Range scans** across memtable and all tables, with tombstones respected.
- **TCP server** with a line protocol (`SET/GET/DEL/SCAN/BEGIN/COMMIT/ROLLBACK`), and a benchmark tool.

## Run
    go test -race ./...                 # full suite
    go run ./cmd/basalt-server -dir ./data
    go run ./cmd/basalt-bench -n 100000 [-sync]

## Transaction semantics (exact)
- `Get` inside a transaction sees the latest committed value (or the transaction's own pending write). It is **not a snapshot**: before commit, a transaction can observe a mix of old and new values.
- At `Commit`, every key the transaction **read** (including keys that were absent) is checked; if any was committed by someone else since `Begin`, `Commit` returns `ErrConflict` and nothing is written. Writes apply atomically as one WAL record.
- Consequences, each covered by a test: write skew is prevented; a concurrent insert of a key the transaction found absent conflicts; a read-only transaction either commits (its reads were all still current) or conflicts.
- **Blind writes are not validated**: two transactions that write the same key without reading it both commit, last committer wins.
- `Scan` is not available inside a transaction, so there is no range/phantom protection. The guarantee is serializability for transactions made only of point `Get`/`Put`/`Delete`; I do not claim more.

## Durability, stated precisely
- **Tested:** survival of a *process* crash (SIGKILL, and snapshots of the directory at 8 internal cut points of flush/compaction, 405 snapshots), WAL torn at every byte, and on-disk corruption detection.
- **Not tested:** power loss or a disk that lies about fsync. Un-fsynced data is not simulated as lost. With `SyncWrites: true` (default) each commit is fsynced before it is acknowledged; the code also fsyncs the directory after creating an SSTable and after the manifest rename (Unix). On Windows the directory fsync is a no-op, so rename durability there relies on NTFS journaling. The Windows build is vetted/cross-compiled but the tests were only run on Linux.

## How it is tested
| Test | What it proves |
|---|---|
| Torn WAL at every byte offset | After truncating the log at each of its byte positions, the DB opens and shows exactly a prefix of committed batches, never half a batch |
| `kill -9` crash test | A writer process is SIGKILLed 12 times at random points (with flushes and compactions running); every acknowledged batch is present and atomic after reopening |
| Crash cut points | Directory snapshots at every internal flush/compaction step (incl. before/after dir fsync, manifest tmp, rename, WAL reset, partway through deleting old tables) reopen to exactly the acknowledged state |
| Process lock | Second opener rejected in-process and cross-process; lock free after SIGKILL |
| Metadata corruption | Corrupt/missing/empty manifest, missing table, flipped bytes in index, bloom, footer, magic, truncated file: `Open` errors and no table is deleted; 500 random garbage/bit-flip files never panic and never return a wrong value |
| Transaction semantics | Write skew prevented, absent-key phantom conflict, blind-write last-writer-wins, read-only/mixed-view behaviour, delete read-your-writes |
| Randomised model check | 5 seeds x 3000 ops with random flush, compact and reopen, compared with a plain map |
| Corruption tests | Flipped bytes in the WAL or an SSTable are detected |
| Bank-transfer transactions | 8 goroutines, thousands of retried conflicts, total balance conserved (run with the race detector) |
| Batch visibility | Concurrent scans never see half a batch |

## Honest limitations
- Crash tests cover process crashes, not power loss (see Durability).
- Compaction is a simple full merge of all tables (high write amplification, no levels). Scans and compaction load whole key ranges/tables into memory.
- The memtable is a Go map sorted at flush time, not a skiplist.
- Transactions: see semantics above. The conflict map grows with distinct keys written since open.
- Single process, single writer lock, no replication, no auth on the server (binds to loopback).
- Benchmark numbers vary by machine, so run the benchmark yourself.

# Durable write acknowledgement costs

The workload updates existing NornicDB nodes with one node per transaction
and independent keys per writer. The same payload, transaction API, and
concurrency apply to all three modes. Each mode acknowledges after its
storage recovery barrier.

| Mode | Boundary measured |
| --- | --- |
| Direct sync | Commit the physical NornicDB transaction to HBDB, then explicitly sync HBDB before acknowledging. |
| HBDB group sync | Commit through HBDB with `WithSyncWrites(true)`. Ready transactions can share native value-log and memtable-WAL syncs. |
| Write-behind and WAL sync | Use NornicDB's graph write-behind admission, then sync its replay journal before acknowledging. Draining into Badger can happen later. |

The write-behind mode's explicit WAL sync is the benchmark's equivalent
durability boundary. The production write-behind option retains its
existing acknowledgement policy.

## Linux ext4 results

The Linux arm64 guest had three virtual CPUs and an ext4 volume. The table
gives the median across five runs of 120 commits. Throughput cost is wall
time divided by total operations. P95 is the median of per-run P95
acknowledgement latency, measured for each caller. Smaller is faster.

| Value | Writers | Metric | Direct sync | HBDB group sync | Write-behind and WAL sync |
| --- | ---: | --- | ---: | ---: | ---: |
| 128 B | 1 | µs/op | 204.91 | 181.32 | 491.11 |
| 128 B | 1 | P95 µs | 466.75 | 456.79 | 1,633.34 |
| 128 B | 8 | µs/op | 125.77 | 104.71 | 437.18 |
| 128 B | 8 | P95 µs | 2,129.29 | 1,861.92 | 5,252.46 |
| 8 KiB | 1 | µs/op | 701.99 | 407.12 | 330.86 |
| 8 KiB | 1 | P95 µs | 1,788.87 | 482.61 | 433.00 |
| 8 KiB | 8 | µs/op | 124.53 | 112.16 | 243.39 |
| 8 KiB | 8 | P95 µs | 1,378.04 | 1,088.58 | 2,847.05 |

HBDB group sync led both throughput and acknowledgement P95 in the two
eight-writer Linux tests. Write-behind led the single-writer test at 8 KiB.
In the narrower macOS 128 B comparison at eight writers, direct sync
measured 28.25 µs/op and 335.17 µs P95, and group sync measured 29.71 µs/op
and 374.00 µs P95. These are separate platform results with their own
storage and sync paths.

```sh
go test -tags noui,nolocalllm ./pkg/storage -run '^$' \
  -bench '^BenchmarkHBDBGroupCommit$' -cpu=1,8 -benchtime=120x -benchmem -count=5
```

The benchmark runs in the NornicDB consumer. Timed writes use one node per
transaction. The fixture drains the buffered path after timing and checks
every node's final version in the physical store.

[Linux raw samples](group-commit-linux-before.txt) ·
[macOS raw samples](group-commit-macos.txt)

## NornicDB integration

The [NornicDB consumer commit](https://github.com/orneryd/NornicDB/commit/26cd5491f4aa60caa9ae16fa91b8dfb787b09db3)
routes journal acknowledgements through HBDB. Strict NornicDB startup already sets Badger's `SyncWrites` and the graph
journal's immediate sync policy. HBDB now also owns the journal's
acknowledgement batching. The NornicDB consumer encodes records, handles
journal rotation, and supplies the physical barrier. Flush-only callers
are released after their flush. Durable callers wait for the sync that
covers their prefix. Requests arriving during a sync join a separate batch.

The existing options keep their roles. Strict mode still uses the durable
direct path. Async write-behind keeps its existing opt-in and recovery
semantics. There is no added batching window or timer.

The same Linux comparison on the integrated build again favored group
sync in both eight-writer runs. At 128 B, group sync and direct sync had
median P95 latencies of 2.33 ms and 3.39 ms, with throughput costs of
193.23 µs/op and 198.43 µs/op. At 8 KiB they had median P95 latencies of
1.13 ms and 5.81 ms, with throughput costs of 108.26 µs/op and 227.57
µs/op. Run-to-run absolute timings varied. The [integrated raw samples](group-commit-linux-integrated.txt) include the write-behind control and
the single-writer runs. Both async and quorum real-server promotion and
rejoin fixtures passed.

To reproduce the strict process-loss test, build a NornicDB server with
`-tags noui,nolocalllm` and run:

```sh
python3 docs/replication/ac30-strict-group-recovery.py \
  /path/to/nornicdb "$(mktemp -d)"
```

With eight concurrent HTTP clients and strict mode enabled, three
SIGKILL runs each recovered all 24 observed acknowledgements after
restart. This is process-loss evidence.

[Strict recovery results](ac30-strict-group-recovery-results.jsonl)

## WAL sizing

HBDB already writes recovery records. Turning on strict sync moves the
acknowledgement to the durable write boundary. Grouping lets several
callers share that sync under load. The end-to-end response still includes
NornicDB's graph validation and its own journal work.

Set WAL and retention sizes around recovery time and storage capacity.
Smaller active segments can increase rotation, file creation, directory
sync and flush work. Retention changes how long recovery and replication
history is available. It leaves the sync needed for a successful strict
commit in place.

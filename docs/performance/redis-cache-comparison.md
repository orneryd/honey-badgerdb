# HBDB replicated memory cache compared with Redis

HBDB's ephemeral group took **687 µs** per tuned single-key commit. Redis 8.4.0
took **64 µs** for a primary acknowledgement and **76 µs** with one replica
acknowledgement in the same loopback fixture. That puts HBDB at **10.8×** the
default Redis write time and **9.0×** the Redis replica-acknowledged write time.
The test compares two different acknowledgement protocols.

## Replicated cache

Each write changed one 256-byte value in a 256-key working set, with one
in-flight operation at a time. HBDB used three in-memory Paxos voters on
loopback HTTPS with HTTP/2, an embedded Go client, and fresh process voter IDs.
Redis used one primary and two replicas, with RDB scheduling and AOF off,
Redis's plain RESP connection, and the upstream Redis 8.4.0 jemalloc build.
The WAIT client pipelined SET and WAIT on one connection and verified that a
replica acknowledged. `WAIT` confirms reception and does not provide the
same failure semantics as a Paxos decision.
[Redis WAIT](https://redis.io/docs/latest/commands/wait/)

| Operation | Median | Scope |
| --- | ---: | --- |
| HBDB submit before tuning | 710 µs | Before-and-after paired run |
| HBDB submit after tuning | 687 µs | Same workload, seven alternating pairs |
| Redis SET | 63.9 µs | Primary acknowledgement |
| Redis SET plus WAIT 1 | 76.2 µs | Primary plus at least one replica |
| HBDB Get | 1.41 µs | Embedded local read at the applied revision |
| Redis GET | 31.0 µs | Localhost TCP round trip |
| HBDB batch of 16 | 1.09 ms/batch · 68.0 µs/key | One atomic Paxos decision per batch |
| Redis MSET plus WAIT 1, 16 keys | 106 µs/batch · 6.64 µs/key | Atomic batch on the primary with one replica acknowledgement |

The paired single-key change reduced median write time by **3.2%**, going
from 710 to 687 µs. Six of seven pairs improved. The sample ranges overlapped. The Go fixture allocated about 4.7 KB less per write. The tuning
removes a local Learn RPC after that replica has already applied the slot and
avoids rereading the request receipt when its first commit is known. The
prepare and accept majorities and remote Learn notifications remain in place.

The baseline HBDB CPU profile spent 33% of sampled CPU in Linux system calls.
HTTP/2 request handling and JSON decoding were prominent allocation sources.
The embedded read avoids the application TCP hop, so the two read rows do not
establish a faster network cache server. Batching improved HBDB's observed
per-key cost about 10× at the cost of waiting for the whole batch. Redis also
benefited from batching.

## Projected property streaming

A separate fixture scanned 64 records with a 256 KiB payload and two small
properties, `kind` and `rank`. Each implementation applied the same filter to
the returned fields and verified the aggregate. The NornicDB variants
used the real `StreamNodesWithOptions` API with an explicit property selection
on HBDB's projected format. The Redis variants used pipelined reads of the same
known set of keys, with filtering in the client. The whole-value variant parsed
each returned JSON string. Durations are medians of five runs.

| Scan | Median per 64 records | Payload or allocation |
| --- | ---: | --- |
| NornicDB/HBDB projected fields, disk-backed and warm | 0.807 ms | 99 KB allocated |
| NornicDB/HBDB full records, same disk store | 3.97 ms | 16.9 MB allocated |
| NornicDB/HBDB projected fields, in memory | 3.84 ms | 1.17 MB allocated |
| NornicDB/HBDB full records, same memory store | 5.20 ms | 17.9 MB allocated |
| Redis HMGET for two hash fields | 0.091 ms | 182 B returned |
| Redis GETRANGE over a fixed header | 0.083 ms | 320 B returned |
| Redis GET and client-side decode | 29.8 ms | 16.8 MB returned |

Allocations are Go allocations inside the NornicDB fixture. Redis returned
bytes count response payloads before RESP framing. These columns describe
different resources. Physical device reads and writes were not measured.

NornicDB's disk-backed projected read took about **one fifth** of the time
and allocated **99.4% less memory** than its own full scan. Redis hash-field
selection and fixed ranges were about **9× and 10× faster** than that
projected scan on this fixture. Redis can select named properties from hashes
and byte ranges from strings. `GETRANGE` requires the layout's byte offsets.
`JSON.GET` can select nested paths from RedisJSON documents. The Redis build
used here did not have the JSON module loaded, so this report has no RedisJSON
timings. HBDB's generic Paxos KV accepts opaque byte values. The
property-aware scan measured here belongs to NornicDB's graph storage layer.
[HMGET](https://redis.io/docs/latest/commands/hmget/) ·
[GETRANGE](https://redis.io/docs/latest/commands/getrange/) ·
[JSON.GET](https://redis.io/docs/latest/commands/json.get/)

## Follow-up CPU and allocation profiles

In the tuned Linux single-key write profile, Linux system calls accounted for
32% of sampled CPU. TLS writes accounted for 25% of cumulative sampled CPU,
including time in those system calls. The profiles include the HBDB voters and
the client in one Go process. Peer message framing, serialization and write
batching are the places to investigate next. The two Redis write timings
above include different acknowledgement semantics and use plain RESP.

A follow-up profile on an Apple M2 Max, with Go 1.27.4 and GOMAXPROCS=4, found
that HBDB's embedded read copied the value into a temporary buffer and then
copied it to the caller-owned result. An experiment copied non-prefetched,
inline values directly into the caller's buffer. The value-log path and its
validation stayed on the existing implementation during the experiment.

| Embedded 256-byte Get | Original | Inline-copy experiment |
| --- | ---: | ---: |
| Median across six alternating pairs, 400,000 reads per binary | 1,090 ns | 991 ns |
| Allocated per read | 1,153 B | 873 B |
| Allocations per read | 12 | 10 |

Five pairs improved and one regressed. The ranges overlapped. The allocation
reduction appeared in all six pairs. The experiment remains outside the PR's
product code.

On the same Mac, one warm, disk-backed property projection run took 0.162 ms
and allocated 99 KB per scan of 64 records. The full-record run took 0.985 ms
and allocated 16.8 MB. In the full-record process profile, the MessagePack
string decoder accounted for 94% of allocated bytes. Projection avoided that
payload decode. The projected allocation profile still identified work in
assembling the small projected node frame and decoding its selected fields.
These runs used the existing projection settings and are separate from the
Linux Redis timing comparison.

To capture these profiles, use the existing benchmark fixtures below. Profile
`BenchmarkCacheHBDBLocalRead` for four seconds and
`BenchmarkProjectedNornicDiskSelected` and
`BenchmarkProjectedNornicDiskFull` for 500 scans each. Read the allocation
profile with `go tool pprof -alloc_space -top <memory-profile>`. The
process-wide profiles include fixture setup. Benchmark allocation counters
exclude setup.

## Reproduce

The machine was Linux amd64 on a Ryzen 5 3600. The benchmark and Redis were
pinned to four physical cores with Go 1.27.4 and GOMAXPROCS=4. The Redis
source build used the upstream 8.4.0 archive and `make OPT=-O3 redis-server`
with the bundled jemalloc. All tests used loopback on one machine. These
medians characterize the serial local fixture.

- HBDB baseline `cd01f377edba6e9e8ffb45c7b4c6af64b8b949ea` and tuned source `e81d3b0b5a747adb7e35c45b389534254b00f0ae`.
- NornicDB projection source `1ebdb7b59df3cbb13835a4cfd170d3bd76dd16c6`, using the HBDB version pinned by that checkout.
- Start an isolated Redis primary and two replicas on loopback. Disable
  scheduled saves and AOF and wait for both replicas to come online. Set
  `HBDB_BENCH_REDIS` to the primary's address.
- Put [the cache fixture](redis-cache/compare_cache_test.go.txt) in
  `replication/paxos/compare_cache_test.go` in the HBDB checkout. Run
  `go test ./replication/paxos -run '^$' -bench '^BenchmarkCache(HBDBWrite|RedisWriteAsync|RedisWriteWait)$' -benchtime=2000x -count=5`.
  Use 30,000 operations for the two read methods and 1,000 for batch methods.
  Run baseline and tuned binaries in alternating order for the paired test.
  `-cpuprofile` and `-memprofile` capture the Go benchmark and embedded peer work.
- Put [the projection fixture](redis-cache/compare_projection_test.go.txt)
  in `pkg/storage/compare_projection_test.go` in the NornicDB checkout. Run
  `go test -tags noui,nolocalllm ./pkg/storage -run '^$' -bench '^BenchmarkProjected(Nornic(Selected|Full|DiskSelected|DiskFull)|Redis(Hash|Range|Full))$' -benchtime=40x -count=5`.

[Raw samples](redis-cache/results.tsv)

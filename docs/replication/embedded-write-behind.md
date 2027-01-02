# Embedded graph write-behind

HBDB coordinates the active generation, sealed FIFO, timer and size-triggered
rotation, drain retries and flush barriers. NornicDB still prepares graph
transactions, appends recovery records under its existing WAL policy, and
publishes the graph overlay and MVCC state at acknowledgement. NornicDB also
owns indexes, counts, notifications, and generation memory leases.

This is a second queue alongside the
[replication journal FIFO](embedded-journal-writer.md). The journal queue
orders replication records. The write-behind queue orders already-accepted
graph commits for application to the KV store.

```mermaid
flowchart TB
    Commit["NornicDB validates and journals a graph commit"]
    Visible["NornicDB updates the read overlay and publishes the MVCC cut"]
    Active["HBDB tracks the active generation under the same lock"]
    Ack["NornicDB acknowledges the graph write"]
    Read["NornicDB reads pending state through the graph overlay"]
    Seal["HBDB seals the generation at the existing timer, size or flush boundary"]
    Drain["HBDB claims the oldest sealed generation"]
    Apply["NornicDB applies it to KV and updates derived state"]
    Retire["HBDB retires the FIFO head as NornicDB updates its overlay"]
    Notify["NornicDB delivers and settles notifications"]
    Commit --> Active --> Visible --> Ack --> Read
    Active --> Seal --> Drain --> Apply --> Retire --> Notify
    Flush["NornicDB requests a flush"] --> Seal
```

The integration uses the same visibility lock for publication, rotation and
retirement. Fresh reads can still find acknowledged graph writes while they
are waiting to drain. A cancellable flush can stop waiting without canceling
accepted replay. NornicDB keeps its existing settlement and notification
boundaries after the queue drains. Timer defaults, adaptive sizing, config
flags, journal records, and on-disk format require no migration.

## Queue API

| HBDB API | NornicDB integration |
| --- | --- |
| `Queue.ActiveLocked`, `AddOpsLocked` | Append accepted graph state and track its size while holding the visibility lock. |
| `Queue.Rotate`, `SignalDrain` | Capture the generations covered by a flush and wake the existing replay worker. |
| `Queue.Flush` | Drain the queue or wait for the selected frontier. A request can cancel its wait while accepted writes continue replaying. |
| `Queue.RetireFrontLocked` | Remove the FIFO head atomically with updates to the overlay and pending indexes. |
| `Queue.Close` | Join the background worker. The NornicDB engine orders its own final flush and listener settlement. |

## Verification

Apply the [replication journal patch](nornicdb-journal-writer.patch) to both
NornicDB checkouts at `04a8e161b6025023bb4eabc26b27b90932eaa7c3`.
Apply the [write-behind patch](nornicdb-write-behind.patch) to the candidate
only. Both patches use `git apply --unidiff-zero`. The baseline HBDB revision
is `159080b750a473fc830f615218e1176a768ca56b`. Build
`./pkg/storage` against the matching HBDB checkout as described in the
[embedded journal guide](embedded-journal-writer.md#reproduce).
Copy `pkg/storage/hbdb_writebehind_test.go` from the patched checkout into
the baseline before compiling both storage test binaries.

Run the child and parent with any pairing of the test binaries.

```sh
NORNIC_HBDB_WRITEBEHIND_CHILD_BIN=/absolute/path/to/writer.test \
  ./reader.test -test.run='^TestHBDBWriteBehindCrash$' -test.v -test.count=5
```

The child acknowledges three successive versions through the actual buffered
transaction path. It reads each acknowledged version through the graph
overlay and checks that the physical node is still absent before the parent
kills it. The reopened engine must recover all three writes, show the last
acknowledged version, count the node once, and skip the same records on a
second replay. The fixture uses the normal buffered acknowledgement with no
extra WAL sync. It tests process death on the existing disk format.

### Benchmark commands

Use the same builds, a quiet host, the same CPU affinity within each pair, and
local disk for both fixtures. Alternate which build runs first. Use the read
and write selectors in separate invocations so the nested write selector
does not filter out the leaf read benchmarks.

```sh
export GOMAXPROCS=4
./storage.test -test.run='^$' -test.bench='^BenchmarkHBDBWriteBehindReadWrite$' \
  -test.benchtime=12000x -test.benchmem
./storage.test -test.run='^$' \
  -test.bench='^BenchmarkNOR136WriteBehindCost$/^nodes=1$/^(buffered-ack|buffered-ack-drain)$' \
  -test.benchtime=12000x -test.benchmem
```

The pending-read fixture reads the same acknowledged overlay entry. The
mixed fixture performs seven reads per update and flushes every 64 updates.
The write fixture distinguishes acknowledgement from acknowledgement plus
an explicit drain. The fixtures use the same WAL settings on both sides.

### Recorded results

All four baseline and candidate reader/writer combinations passed five
Linux attempts each. The storage test also passed locally alongside the
existing flush-admission, cancellation, retry, and notification regressions.
[Process-kill samples](write-behind-crash-recovery.txt).

The matched benchmark ran on Radeon with Go 1.27.4, Linux amd64, a Ryzen 5
3600, and an ext4 volume on a Samsung SSD 860. Each workload has ten paired
samples of 12,000 operations per build. Each pair used the same two physical
cores and SMT siblings, and the order alternated. Before every pair, the
selected CPUs and SSD had at least 85% measured idle time over five seconds.
The busiest accepted CPU and SSD were 14.31% and 14.48% busy. The initial
90%-idle preflight found no eligible window.

| Workload | Previous median | Candidate median | Previous range | Candidate range | Allocations/op, both |
| --- | ---: | ---: | ---: | ---: | ---: |
| Read a pending node | 1.17 µs | 1.01 µs | 0.64–1.50 µs | 0.63–1.18 µs | 5 |
| Seven reads per write | 16.59 µs | 15.67 µs | 13.40–36.76 µs | 12.35–22.93 µs | 26 |
| Buffered write acknowledgement | 111.81 µs | 108.20 µs | 102.04–129.15 µs | 100.64–114.44 µs | 141 |
| Buffered write acknowledgement and drain | 165.56 µs | 164.35 µs | 157.64–181.71 µs | 156.60–175.60 µs | 317 |

All timing ranges overlapped. No regression was observed in these fixtures.
The CPU profiles were collected after timing. See the
[raw samples](write-behind-benchmarks.tsv) and
[ambient load measurements](write-behind-host-load.jsonl).

The companion branch also has an authenticated standby-only promotion and
reseed procedure. The current process results are in the
[native two-node HA guide](native-two-node-ha.md).

## Direct-write comparison and snapshot ownership

The [NornicDB consumer branch][ac30-consumer] pins HBDB's durable snapshot
and private recovery-file publishers. The same snapshot publisher handles
materialized snapshots, streamed snapshots, and native standby staging.
NornicDB still supplies the graph and schema codec, write-behind visibility
rules, and operator fencing decisions. HBDB owns physical file publication,
physical WAL operations, journal scheduling, and the queue and drain
barriers. HBDB receives typed options and callbacks at initialization.
The test-only corpus and footprint controls use HBDB-prefixed names.

The benchmark ran on an Apple M2 Max with Go 1.27.4 and GOMAXPROCS=4.
Each entry is the median of five runs with 250 fixed-population update
transactions. Both paths use the same WAL configuration. The sync rows
include explicit WAL and Badger sync calls for both paths. The acceptance
rows time the caller's return, with retention drains outside the timer.

| Update batch | Buffered ACK | Buffered ACK and drain | Direct commit | Buffered drain and sync | Direct and sync |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 node | 72.70 µs | 98.59 µs | 42.73 µs | 4.852 ms | 4.081 ms |
| 64 nodes | 589.48 µs | 1,027.38 µs | 831.65 µs | 7.142 ms | 6.926 ms |

Write-behind shortened the measured acknowledgement time for 64-node
updates. Direct writes were faster for the single-node fixture and for
both workloads when each transaction drained and synced individually.
The benchmark verifies that every node has its final version in the
physical store after timing.

```sh
GOMAXPROCS=4 go test -tags noui,nolocalllm ./pkg/storage -run '^$' \
  -bench '^BenchmarkNOR136WriteBehindCost$' -benchtime=250x -benchmem -count=5
```

[Raw direct-write comparison](write-behind-direct-benchmarks.txt) · [Matched-barrier group commit results](group-commit.md)

The updated consumer passed standalone crash recovery, Raft leader
failover, both regional layouts, and async and quorum HA promotion and
rejoin on real servers with write-behind enabled. Both HA standbys
recovered their eight verified writes and the post-checkpoint constraint.

A three-server Raft probe attempted concurrent Cypher writes at every
endpoint. A follower rejected transaction commit with `not leader` in
both the earlier build and the updated consumer. The graph transaction
path still performs validation through its leader admission route.
HBDB's standalone Paxos KV API accepts submissions at any voter. Enabling
that path for Cypher needs ordered graph transaction validation, graph
application and a durable retry receipt across restart and catch-up.

[ac30-consumer]: https://github.com/orneryd/NornicDB/commit/d8aad2ac2c54ee3330c4fcc5604c4baef87e8b2e

## Real NornicDB server failover

The [NornicDB integration candidate](https://github.com/orneryd/NornicDB/commit/431287b743f98adea5081f9e4b13d1bb993f7b43)
ports the handoff to the active `release/v1.5.7` code and pins HBDB
`3947c85b9129cec2cb349ae5722d877d365e1d93`. The comparison baseline is
NornicDB `d9d23b62ad7d7c820bfa9d6f31dbd47d01363283` with HBDB v1.0.0.

The [server probe](check-server-failover.py) launches Linux processes on
loopback using their normal HTTP transaction endpoint. It enables
`NORNICDB_ASYNC_WRITES_ENABLED`, checks the write-behind startup line on each
server, and sends each write identifier once. It kills the primary or leader
after a client acknowledgement while clients are still writing. The rejoin
check reads the original data directory after restart and verifies the
pre-crash acknowledgements and five writes from the replacement leader.

| NornicDB mode | Baseline | Integration candidate |
| --- | --- | --- |
| Standalone | Recovered 188 acknowledgements after restart | Recovered 175 acknowledgements after restart |
| HA async | Four of 75 acknowledgements were absent from the standby immediately after the crash. Promotion refused. | Six of 137 acknowledgements were absent from the standby immediately after the crash. Promotion refused. |
| HA quorum | All eight acknowledgements were on the standby. Promotion refused. | All six acknowledgements were on the standby. Promotion refused. |
| Raft | Three of three single-attempt runs kept all acknowledgements and verified rejoin and catch-up | Three of three single-attempt runs kept all acknowledgements and verified rejoin and catch-up |
| Multi-region | Local Raft vote RPC had no registered handler. No leader elected. | Same election failure |

The first probe used retryable seed writes and reported duplicate probe IDs
on one candidate Raft follower before failover. The duplicate did not recur
in the three candidate runs with single-attempt writes. Its cause remains
unconfirmed. The [raw results](write-behind-server-failover.jsonl) retain the
initial probe and all six single-attempt Raft outcomes.

At this revision the HA storage adapter lacked a verified data-and-schema cut for promotion.
Async HA acknowledges before the replica catches up. Both conditions are
present in the unmodified baseline. Multi-region startup registers its
wrapper as the handler owner, while vote handlers live on the embedded local
Raft replicator. Standalone and Raft passed at this checkpoint. Later
sections cover the regional fix and the native HA qualification.

## Follow-up on PR #30

The [NornicDB consumer at `14863acf7`](https://github.com/orneryd/NornicDB/commit/14863acf7344ff4bbdf23c92f0e94816e4a76bca)
routes vote, append and forwarding RPCs to local Raft. It streams applied
local graph transactions to each destination's Raft leader and advances
that destination only after acknowledgement. Imported entries carry a
Raft log marker to keep them out of the outbound stream. A follower returns
an empty acknowledgement so the sender can try the next coordinator.

```mermaid
flowchart TB
    Local["Local Raft quorum applies graph transaction"]
    Send["Regional sender streams the applied window"]
    Check["Destination coordinator checks local leadership"]
    Owner["Destination Raft leader commits and applies"]
    Ack["Sender advances that destination cursor"]
    Local --> Send --> Check --> Owner --> Ack
    Check -->|"Follower replies with zero"| Send
```

| Mode | Final write-behind-enabled Linux evidence |
| --- | --- |
| Standalone | All 172 crash-window acknowledgements survived a restart on the original disk. |
| Raft | All 92 acknowledgements survived. The old leader rejoined and saw the five later writes. |
| Multi-region with one remote voter | Three of three source leader kills preserved all 306 acknowledged writes. The former leaders and the remote region caught up each time. |
| Multi-region with a three-voter destination | Three of three source leader kills preserved all 300 acknowledged writes. Each run started with a follower as the first destination coordinator. The old leader and all destination voters caught up. |
| HA async | Six of 155 acknowledged writes were absent from the standby immediately after the kill. The promotion guard refused the transition. |
| HA quorum | The standby had all eight acknowledged writes. The promotion guard refused the transition because it could not verify the primary's complete data and schema. |

The regional runs cover committed graph transactions and loss of one source
leader. Cross-region transfer rejects command types without an established
idempotent application path. A total regional outage, mixed-version regional
peers, and destination-region promotion were outside these fixtures.

HA async acknowledges before the standby applies the write. Preserving that
policy permits a lagging tail at failover. Automatic HA promotion also needs
a verified data-and-schema cut and independent proof that the old primary
has lost write authority. Two-node quorum additionally needs a second live
durable copy before it can acknowledge new writes after one server is lost.
At this checkpoint the HA guard rejected both promotion attempts. The
later [native two-node qualification](native-two-node-ha.md) exercises
promotion with operator-confirmed fencing and a standby-only recovery cut.

The [raw server evidence](ac30-server-failover.jsonl) records acknowledgement
IDs, coordinator choice and the five writes observed after rejoin. The full
NornicDB replication package and focused race tests passed. The real-server
binary was built on Linux amd64 with Go 1.27.4 and
`go build -p 3 -tags noui,nolocalllm ./cmd/nornicdb`.

### Queued journal comparison

Eight alternating pairs on Linux compared the batching-only draft at
`a254805fab9e951fb50bf0c731d03f71a0630d4e` with the journal and physical WAL
handoff at `6324e160ce5d7486aaddea59554c3610c1652de8`. Both used NornicDB
`04a8e161b6025023bb4eabc26b27b90932eaa7c3`, their matching integration
patches, Go 1.27.4 and `GOMAXPROCS=4`. The pair used an AMD Ryzen 5 3600,
ext4 and a Samsung SSD 860. The selected cores and disk were at least 90%
idle over the five-second preflight. The post-run disk sample was 18.04%
busy.

| Queued create | Median | Observed range | Allocations/op |
| --- | ---: | ---: | ---: |
| Batching-only | 49.13 µs | 47.87–51.52 µs | 207 |
| Journal and physical WAL handoff | 49.15 µs | 46.98–58.18 µs | 207 |

This fixture showed no observed regression. Each timed sample ran 30,000
operations. [Raw timings](ac30-queued-writes.tsv) ·
[Host preflight and post-run samples](ac30-queued-host-load.jsonl).

### HA acknowledgement policy

The NornicDB consumer at [`2738736cc`](https://github.com/orneryd/NornicDB/commit/2738736cc695eae0c2fb3d5609c272e06db8f1fd)
uses the existing `NORNICDB_CLUSTER_HA_SYNC_MODE` server setting. The
NornicDB server resolves the environment into typed replication configuration
at startup. A Go embedder supplies the same policy as
`replication.Config.HAStandby.SyncMode` to [`nornicdb.OpenWithReplication`](https://github.com/orneryd/NornicDB/blob/dd93b8b55bfbde1622e6f831f6daa5d50e6f516b/docs/user-guides/clustering.md#go-initialization).

HBDB is configured through its storage and journal constructors. NornicDB
applies the HA policy and calls the HBDB storage API to sync the standby.
An embedded HBDB Paxos group has its own typed configuration via
[`paxos.Open`](paxos.md).

| Mode | When the primary acknowledges | With the standby offline |
| --- | --- | --- |
| `async` (default) | After local acceptance, without waiting for standby replay | Writes can succeed. A lagging standby can miss recent acknowledgements if the primary is lost. |
| `quorum` | After the primary publishes its record and the standby confirms it has synced the replication journal and native graph storage | The request can return an acknowledgement error after local commit. Resolve the transaction outcome before retrying a write that is unsafe to repeat. |

Upgrade both peers before enabling durable quorum. An applied-only reply
from an older peer does not satisfy the durable barrier.

Three Linux amd64 runs used Go 1.27.4 and real NornicDB server processes with
persistent storage, write-behind enabled, and graph strict durability disabled.
In each async run, the primary acknowledged 12 writes while the standby was
offline. The original primary recovered all 12 after SIGKILL and restart.
In each quorum run, the standby recovered all 12 acknowledged writes after
both processes were killed and the standby restarted alone. The quorum
primary also returned a transaction acknowledgement error when asked to write
with the standby offline. The standby's local acknowledgement setting was
`async` in both fixtures. The primary's request controlled the standby sync.

See the [raw results](ac30-ha-ack-results.jsonl). These fixtures cover process
loss. The later [native two-node qualification](native-two-node-ha.md)
covers promotion and rejoin with a verified standby-only cut and
operator-confirmed fencing.

### NornicDB operator UI

The [NornicDB control-plane guide](https://github.com/orneryd/NornicDB/blob/1ebdb7b59df3cbb13835a4cfd170d3bd76dd16c6/docs/operations/distribution-control-plane.md)
covers the Replication and Sharding dashboards and maps their components to
operator intent and Nielsen Norman usability heuristics. In two-node HA, an
authenticated operator can record independently verified power-off in the
server's audit log. Promotion still requires the verified graph and schema cut.
Raft reports its configured local majority and election state. Sharding shows
NornicDB composite database routes and constituent telemetry.

### Standby-only recovery qualification

The Linux disk-loss probes recovered eight acknowledged graph writes on the
standby in each mode with write-behind enabled. Both standbys lacked a
uniqueness constraint accepted by the primary. Both refused promotion.
[Raw observations](ac30-standby-only-results.jsonl)

The [follow-up native HA fixture](native-two-node-ha.md) verified promotion
with the primary volume unavailable in both acknowledgement modes. Both
standbys restored the constraint from their own native journal, persisted
their primary role across restart, then accepted and caught up the returning
server after an explicit reseed.

<p align="center">
  <img src="images/honey-badgerdb/shield.jpg" alt="HBDB amber circuit shield and HBDB wordmark" width="240">
</p>

<h1 align="center">HBDB</h1>

<p align="center"><strong>Embedded Go storage for NornicDB and anyone else who has opinions about compaction.</strong></p>

<p align="center">
  <a href="#quick-start">Quick start</a> ·
  <a href="#performance-vs-upstream-badger">Benchmarks</a> ·
  <a href="#what-changed-from-upstream">What changed</a> ·
  <a href="NORNIC.md">Architecture and options</a> ·
  <a href="docs/brand.md">Brand reference</a>
</p>

HBDB is a maintained fork of [Badger v4.9.6](https://github.com/dgraph-io/badger/tree/v4.9.6), developed for [NornicDB](https://github.com/orneryd/NornicDB). It keeps Badger's embedded key-value API, concurrent transactions, sorted iteration, and LSM tree plus value log. The fork concentrates on the work underneath the API: how much memory table reads retain, how many bytes compaction rewrites, and what happens when a write fails.

The package is still `badger`. Your imports have enough problems.

## Quick start

Use Go 1.24 or newer, as declared in [go.mod](go.mod). Start in an existing Go module or run `go mod init example.com/hbdb-demo` in a new directory. Install the HBDB module in the application.

```sh
go get github.com/orneryd/hbdb@v1.0.0
```

Save this as `main.go`, then run `go mod tidy` and `go run .`.

```go
package main

import (
	"fmt"
	"log"

	"github.com/orneryd/hbdb"
)

func run() error {
	db, err := badger.Open(badger.DefaultOptions("./data").WithSyncWrites(true))
	if err != nil {
		return err
	}
	defer db.Close()

	key := []byte("hello")
	if err := db.Update(func(txn *badger.Txn) error {
		return txn.Set(key, []byte("hello from HBDB"))
	}); err != nil {
		return err
	}
	return db.View(func(txn *badger.Txn) error {
		item, err := txn.Get(key)
		if err != nil {
			return err
		}
		return item.Value(func(value []byte) error {
			fmt.Println(string(value))
			return nil
		})
	})
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}
```

The example uses a persistent, unencrypted store and enables synchronous writes. See the [options guide](NORNIC.md#options-and-defaults) before changing storage formats. For applications using an earlier HBDB replacement pin, see [Migrating to the HBDB module](NORNIC.md#migrating-to-the-hbdb-module).

To build the `badger` CLI from the same revision:

```sh
git clone https://github.com/orneryd/hbdb.git
cd hbdb
git checkout 9fcda6623eccb11b9e3b92b1aeb9e304ff2e1589
go install ./badger
```

## Performance vs. upstream Badger

Compared with [Badger v4.9.6](https://github.com/dgraph-io/badger/releases/tag/v4.9.6), HBDB `7c5822b` showed two gains through the existing Badger APIs. Figures are medians from five matched Linux runs on one Ryzen 5 3600 with an SSD.

| Workload | Badger → HBDB | What it means |
| --- | --- | --- |
| Warm 128-byte point read | **3.12 → 2.52 µs** and **15 → 10 allocations** | About 19% less time per lookup with the usual `Txn.Get` API. |
| Delete a prefix outside the Level 0 key ranges | **106.53 → 47.63 ms** and **4.18 MiB → 0 B of SST compaction output** | Maintenance can skip rewriting unrelated tables. If the prefix overlaps Level 0, both engines write compaction output. |

Projected reads with whole-value checksum verification were about 0.53 ms in both engines. The scan and synced-write timings also overlapped across runs. The scan median was about 4% slower and the synced-write median about 5% lower on HBDB in these fixtures. The numbers describe embedded storage operations on these workloads. See the [full comparison, raw samples, and reproduction commands](docs/performance/upstream-comparison.md) for settings and adoption trade-offs.

## What changed from upstream

| Area | What HBDB adds | Activation |
| --- | --- | --- |
| Compaction and writes | Bounded builder work, less scratch and index allocation, a wake-up for a stalled Level 0 flush, and a `DropPrefix` fast path that avoids forcing a merge when L0 key bounds are disjoint. | Engine behavior |
| Fault handling | Keeps SST inputs when compaction output fails, surfaces unreadable tables, and handles additional log-recovery and Linux disk-full cases. | Engine behavior |
| SST read caches | A shared budget for decoded blocks and encrypted indexes across attached stores, with table identities isolated per open. | `NewReadCache` and `WithSharedReadCache` |
| Storage visibility | Compaction outcome callbacks and approximate LSM bytes grouped by the first key byte. | `WithCompactionObserver` and `ApproximateSizeByFirstByte` |
| Live data-file encryption | Optional XChaCha20-Poly1305 for new SST data and log records. Older AES files can remain readable in the fork. | Select the algorithm and supply a 32-byte key |
| Value-range reads | A transaction-scoped callback for a bounded logical byte range, with path-specific I/O and integrity behavior. | `Item.ValueRange` |
| Experimental codecs | Whole-block SST byte-column compression and separately framed property payloads for NornicDB experiments. | Opt-in codec or experiment flag |

This table describes the pinned [NornicDB working revision](https://github.com/orneryd/hbdb/commit/9fcda6623eccb11b9e3b92b1aeb9e304ff2e1589) compared with Badger v4.9.6. See the [architecture diagrams and option details](NORNIC.md) for the read/write paths, format boundaries, and measurement scope.

## Documentation

- [Embedded Paxos KV deployment](docs/replication/paxos.md)
- [NornicDB journal handoff and failover verification](docs/replication/embedded-journal-writer.md)
- [Architecture, configuration, and compatibility](NORNIC.md)
- [Transactions, iterators, TTL, and backup/restore](docs/quickstart.md)
- [Data-file encryption algorithms and key requirements](docs/encryption-algorithms.md)
- [Experimental property codecs and workload reports](experimental/nornic/README.md)
- [Upstream design](docs/design.md) and [Go API reference for the upstream surface](https://pkg.go.dev/github.com/dgraph-io/badger/v4)
- [Troubleshooting](docs/troubleshooting.md)

HBDB retains upstream history and Apache-2.0 notices. Thanks to the Badger contributors who built the engine this fork runs on.

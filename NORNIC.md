# HBDB architecture and options

This guide describes HBDB's current behavior compared with [Badger v4.9.6](https://github.com/dgraph-io/badger/tree/v4.9.6). When assessing a particular NornicDB build, check that build's `go.mod` for the HBDB version or historical replacement pin.

## Storage path

Badger owns transaction visibility, key ordering, and value placement. NornicDB owns graph semantics, query planning, and application-level record layouts. A key can resolve to an inline value or a pointer into the value log. Compaction merges sorted tables into new SSTs. Value-log garbage collection reclaims value-log space separately.

```mermaid
flowchart LR
    APP["Go application or NornicDB"] --> TXN["Badger transaction API"]
    TXN --> MEM["Memtable"]
    MEM --> WAL["Memtable recovery log"]
    MEM --> FLUSH["Flush to Level 0"]
    FLUSH --> L0["Level 0 SSTs"]
    L0 --> COMPACT["Compaction planner and table builders"]
    COMPACT --> LEVELS["Lower-level SSTs"]
    TXN --> VLOG["Value log for larger values"]
    L0 -. "May hold value pointers" .-> VLOG
    LEVELS -. "May hold value pointers" .-> VLOG
    STALL["HBDB stalled-flush notification"] --> COMPACT
    COMPACT -. "Optional outcome callback" .-> OBS["Application metrics"]
```

HBDB coalesces stalled-flush notifications to the dedicated L0 worker, while the normal schedule still handles retries and lower levels. During memtable rotation, slow log sync and replacement preparation run outside the memtable list lock. The flush queue and list still publish together. SST readers reuse immutable index information during seeks, and the table builder and checksum reader retain less scratch.

The `DropPrefix` shortcut applies when all L0 table bounds are disjoint from the requested prefixes. A possible overlap keeps the normal compaction path, including different versions of the same logical key. When building an output table fails, inputs remain available. See [compaction](compaction.go), [level handling](levels.go), the [disjoint-L0 regression](compaction_work_test.go), and the [output-failure regression](compaction_failure_test.go).

## Read paths and cache ownership

```mermaid
flowchart TD
    A["Application read in a transaction"] --> B["Resolve the visible key version"]
    B --> C["Memtable or SST lookup"]
    SST["Optional shared SST index and block caches"] -.-> C
    C --> D{"Value location"}
    D -->|"Inline"| E["Read from the loaded value"]
    D -->|"Value-log pointer"| F{"Read path"}
    F -->|"Item.Value or whole-value verification"| G["Ordinary value-log read"]
    F -->|"Supported ValueRange path"| H["Return selected bytes from the log mapping"]
    E --> I["Callback while bytes are borrowed"]
    G --> I
    H --> I
```

Each `ReadCache` shares block and encrypted index budgets only among attached databases. A table-open identity keeps independent stores and recycled table IDs apart. The first database open allocates the cache and the last close releases it. Both capacities passed to `NewReadCache` must be positive and are expressed in bytes. These are cache budgets, with process memory also including memtables, mappings, metadata, and other allocations.

`Item.ValueRange(start, length, fn)` uses offsets within the selected logical value. Inline and prefetched values are sliced after loading. The reader validates the full value-log entry before slicing when whole-value checksum verification is enabled or when the entry uses authenticated XChaCha20-Poly1305. The selective value-log path is available for plaintext and legacy AES-CTR records when whole-value checksum verification is disabled. Preserve the read integrity and write sync settings required by the application. When reading several regions from a record that requires whole-value validation, use one `Item.Value` call and slice inside its callback. Keep the transaction open and copy bytes you need beyond the callback. A logical range is not a guarantee about device reads, mmap page faults, or how many compressed SST bytes must be decoded.

## Options and defaults

| Goal | Option or API | Default and scope |
| --- | --- | --- |
| Sync commits | `WithSyncWrites(true)` | `false` in Badger's default options. Select deliberately for the caller's durability requirements. |
| Tune value placement | `WithValueThreshold(n)` | Values below the threshold can stay inline. Threshold changes affect new writes. |
| Share SST read budgets | `NewReadCache(blockBytes, indexBytes)` and `WithSharedReadCache(cache)` | Nil uses standalone caches. Attach the same owner to each participating database before open. |
| Observe compaction | `WithCompactionObserver(func(level int, duration time.Duration, err error))` | Nil disables callbacks. The hook runs on the compactor after an attempt and should return promptly. |
| Estimate space by key family | `DB.ApproximateSizeByFirstByte()` | Explicit query over SST and unflushed memtable bytes. Useful for comparing storage families. It does not count value-log bytes or measure live logical data. |
| Encrypt live data files | `WithEncryptionKey(key)`, optionally `WithEncryptionAlgorithm(EncryptionXChaCha20Poly1305)` | Stores created without a key are unencrypted. AES is the default when a key is supplied. XChaCha requires 32 bytes and applies to new encrypted files. |
| Pick standard SST compression | `WithCompression(options.None)`, `options.Snappy`, or `options.ZSTD` | Snappy is the default. The persisted codec identifies each table's reader. |
| Try SST column compression | `WithCompression(options.NornicColumnar)` and optional `WithColumnarValueLayout(fn)` | Experimental. Each block chooses raw, Zstd, or byte-column Zstd. Reads still reconstruct a complete block. |
| Try property payload compression in NornicDB | `NORNICDB_EXPERIMENTAL_PROPERTY_STORAGE_ENABLED` on the experimental integration branch | Default off in that integration. The application chooses the property payload codec and controls new experimental writes. New frames use S2 with CRC32C and declared output size. Legacy Zstd property frames remain readable. |

See [Badger options](options.go), the [encryption guide](docs/encryption-algorithms.md), and [property codec evidence](experimental/nornic/README.md). The [storage experiment plan](PLAN.md) records earlier research and proposed designs, including column segments and adjacency experiments.

## Compatibility and rollout

- GitHub redirects existing `orneryd/nornic-badger` and `orneryd/honey-badgerdb` URLs to `orneryd/hbdb`. Use `orneryd/hbdb` for new clones. [GitHub repository rename behavior](https://docs.github.com/en/repositories/creating-and-managing-repositories/renaming-a-repository)
- Rebranding itself does not migrate data. When moving between engine revisions, keep a backup and exercise reopen, recovery and restore on a copy with your actual options. Stock Badger cannot read the fork's experimental SST codec or XChaCha data files. Disabling an option for future writes does not convert existing tables or logs. Use a compatible reader and a tested backup/restore into the target format before downgrading.
- The existing [compaction review](https://github.com/orneryd/hbdb/pull/19) records a matched 24-table selection fixture moving from 56 to 2 allocations and from 1,304 to 216 B/op. Its disjoint-L0 fixture avoided 4,376,496 bytes of compaction output per operation. These are fixture results from that review, with SST output accounting rather than device write counters. Re-measure with your workload, codec, key distribution and durability settings.

## Migrating to the HBDB module

Starting with v1.0.0, use `github.com/orneryd/hbdb` for the library and its subpackages.
The root package name remains `badger`.

1. Rewrite imports of `github.com/dgraph-io/badger/v4` and its subpackages in your application.
2. Remove the old Badger replacement directive if it was used solely to select HBDB.
3. Run `go get github.com/orneryd/hbdb@v1.0.0` and `go mod tidy`, then rebuild your application.

Update all packages that use HBDB together. Values from the two import paths
have distinct Go types, and linking both engines into one binary can cause
duplicate protobuf registrations. Existing applications can keep using their
previous replacement pin.

The import change requires no store migration. Reopen existing HBDB stores with
the same paths and options, including the same key for encrypted stores.


## Embedded replication

HBDB owns the embedded journal’s FIFO, batching, flush barriers, shutdown
admission, and physical WAL files. NornicDB retains the graph adapter, frame
codec, sync policy, segment manifest policy, and existing cluster configuration. [Journal path and lifecycle](docs/replication/embedded-journal-writer.md).

An application can also opt into an independent replicated HBDB KV group.
Any voter accepts submissions through the Paxos API and a majority chooses
each ordered slot. Each voter publishes its contiguous applied revision on
its own durable HBDB volume. See the [deployment guide and write path
diagrams](docs/replication/paxos.md).

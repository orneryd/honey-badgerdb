# Native two-node HA with NornicDB

NornicDB can rebuild and promote an authenticated standby using its own graph,
schema checkpoint and journal when the primary volume is unavailable.
An operator confirms the old primary is powered off before requesting
promotion. Keep the old primary fenced until it is provisioned to run in
the standby role.

This path covers two nodes backed by a single physical native store per
node. An installation with separately mounted database stores needs a
checkpoint for each physical store. Older peers retain their graph replication
protocol and cannot grant native standby promotion authority.

## Acknowledgements

| Existing HA policy | What a successful write acknowledgement means |
| --- | --- |
| Async | The primary can acknowledge before the standby receives the write. Promotion recovers the standby's verified cut. The acknowledged primary-only tail may be absent. |
| Quorum | For authenticated native peers, graph writes wait for the existing graph acknowledgement and a durable native journal receipt. Transactional schema changes also wait for their native receipt. A timeout after local commit reports an acknowledgement failure. |

Checkpoint traffic uses a separate authenticated peer connection. Enable
TLS on the replication transport when peers communicate over a network
where traffic can be observed. The standby stages a verified checkpoint and the later journal records. Each
record is associated with the checkpoint's source epoch. During promotion,
NornicDB rebuilds and syncs the graph and schema before it persists the
primary role.

```mermaid
flowchart TD
    A[Primary graph and schema WAL] --> B[Authenticated checkpoint and journal stream]
    B --> C[Standby durable archive]
    C --> D[Operator confirms primary power-off]
    D --> E[Rebuild and verify graph and schema]
    E --> F[Persist new primary role]
    F --> G[Returning node requests a paired checkpoint]
    G --> H[Install the checkpoint and resume projection after its cursor]
```

## Configure the pair

Set these existing options at NornicDB startup. Use a stable, distinct node
ID and persistent store directory for each server.

| NornicDB setting | Primary | Standby |
| --- | --- | --- |
| `NORNICDB_CLUSTER_MODE` | `ha_standby` | `ha_standby` |
| `NORNICDB_CLUSTER_HA_ROLE` | `primary` | `standby` |
| `NORNICDB_CLUSTER_NODE_ID` | The primary's stable ID | The standby's stable ID |
| `NORNICDB_CLUSTER_BIND_ADDR` | Local replication listener | Local replication listener |
| `NORNICDB_CLUSTER_ADVERTISE_ADDR` | Reachable primary replication address | Reachable standby replication address |
| `NORNICDB_CLUSTER_HA_PEER_ADDR` | Standby's advertised replication address | Primary's advertised replication address |
| `NORNICDB_CLUSTER_REPLICATION_SECRET` | Shared secret from your secret store | Same secret |
| `NORNICDB_CLUSTER_HA_SYNC_MODE` | `async` or `quorum` | Policy to use if this node becomes primary |
| `NORNICDB_ASYNC_WRITES_ENABLED` | `true` to enable write-behind | Same setting |

Write-behind controls local graph write buffering. The HA sync mode controls
when the primary acknowledges replication. NornicDB reads these settings
and passes its storage options through the HBDB API.

## Promote and rejoin

1. Configure the existing HA standby mode and peer authentication on both
   nodes. Use the configured acknowledgement policy. Verify the old primary
   is powered off through the infrastructure console.
2. Call `POST /admin/replication/promote` on the standby as an administrator.
   Provide the configured peer endpoint, infrastructure resource, evidence
   reference and confirmation that the old primary is off. A current heartbeat
   refuses promotion. The observation endpoint remains available for recording
   evidence without changing roles.

   ```sh
   curl --fail-with-body --user "$ADMIN_USER" \
     -H 'Content-Type: application/json' \
     -d '{"peer":"old-primary:7000","resource":"server-123","reference":"change-456","powered_off":true}' \
     https://standby.example/admin/replication/promote
   ```

3. Start the returning node configured as standby with the promoted server as
   its peer. Call `POST /admin/replication/reseed` from the returning standby.
   The new primary captures a fresh checkpoint and pairs it with the graph
   projection cursor. The returning standby installs that checkpoint and
   catches up from the paired cursor.

   ```sh
   curl --fail-with-body --user "$ADMIN_USER" -X POST \
     https://returning-node.example/admin/replication/reseed
   ```

4. Read `GET /admin/replication` on both nodes. On the primary,
   `native_recovery.local_target` is the current native journal cut and
   `native_recovery.standby_durable` is the standby's confirmed cut for
   that history when `native_recovery.ready` is true. Check expected data and
   constraints through the query API. In quorum mode a write can time out
   until the returning node resumes durable replication.

A restart of the active primary creates a new projection epoch. A standby
that previously installed a reseed checkpoint rejects the new epoch until
the operator runs the reseed endpoint again. This prevents replay against
a cursor from the previous primary process.

## Run the process fixture

Build the server from the [NornicDB companion commit][companion] and run
the fixture against the binary. It starts real loopback servers with authenticated peer
transport, encrypted storage and write-behind. Use a fresh disposable
artifact directory for each run.

```sh
go build -tags noui,nolocalllm -o /tmp/nornic-ha ./cmd/nornicdb
python3 /path/to/hbdb/docs/replication/ac30-native-ha-fixture.py \
  /tmp/nornic-ha "$(mktemp -d)"
```

The fixture checks a constraint created after the initial checkpoint, disk
loss, an authenticated promotion, restart in the promoted role, and
catch-up after the original primary is reseeded. Before killing the primary,
the fixture waits for the durable standby receipt of the captured primary
journal cut. It writes during rejoin,
then checks catch-up after another standby restart. It isolates an
acknowledged primary-only tail in async mode and kills the quorum primary
while a local write is still awaiting an acknowledgement.

Both modes recovered all eight acknowledged writes and enforced a
uniqueness constraint created after checkpointing. Both promoted servers
restarted as primary, and the returning server caught up through three more
writes across reseed and restart. Async omitted the intentionally isolated
primary-only write. The quorum process was killed with an unacknowledged
write in flight. These are process and volume-availability tests on a
single host. [Raw process results](ac30-native-ha-results.jsonl)

## Abrupt Linux guest reboot

The [guest fixture](ac30-native-ha-guest-reboot.py) starts an async pair and
a quorum pair on the guest filesystem. It captures eight acknowledged
writes per mode on the host and waits for each standby's native archive.
The harness syncs its own metadata before issuing the tested writes.
The controller then triggers an immediate Linux kernel reboot using SysRq
`b`, with the database processes still running. The recovery phase checks
that the guest boot ID changed, makes both primary stores unavailable,
starts each standby and promotes it from its local archive.

Run the fixture in a disposable Linux VM with no host data mounts. Copy the
two Python fixtures and a Linux server build from the companion commit to
the guest. Persist those harness files before starting the prepare phase.
Keep a copy of prepare-phase output outside the guest.

```sh
python3 ac30-native-ha-guest-reboot.py prepare ./nornic-ha ./guest-recovery
# After the armed record appears, reset the disposable guest from its
# controller without flushing filesystems or stopping the database.
python3 ac30-native-ha-guest-reboot.py recover ./nornic-ha ./guest-recovery
```

Both modes promoted with all eight expected writes and the uniqueness
constraint added after checkpointing. The tested guest was Ubuntu 24.04
arm64 on Lima/VZ with a virtual disk. On the final run, the server executable
had to be recopied after reboot before starting the standby. Recovery used
the original standby data from the interrupted guest. The physical host
and SSD remained powered. Async recovery in this fixture waited for the standby archive to
reach the tested cut before resetting the guest.

[Raw guest recovery results](ac30-native-ha-guest-reboot-results.jsonl)

## Docker process-kill simulation

The same harness accepts `--reset container`. Start its `prepare` phase
as the container entry point with a fresh named volume and an architecture-
matched Linux image containing Python and glibc. Mount the server binary
and both Python files read-only. Keep the generated container hostname.
After the host observes 16 acknowledgement records and the `armed` marker,
run `docker kill --signal=KILL <test-container>` and check for exit 137.
Run the harness's `recover` phase in a new container on the same volume,
with a different generated hostname and the same files and arguments.
Leave the fixture network isolated and keep a writable `/tmp`.

Recovery ran in the replacement container. Each standby promoted after
its primary store was made unavailable and recovered all eight verified
writes plus the constraint created after checkpointing. This is the Docker
process-kill simulation. The separate guest test exercises an abrupt Linux
kernel reboot with a virtual disk. Both simulations keep the underlying
physical disk powered.

[Raw Docker results](ac30-native-ha-docker-results.jsonl)

## Other modes and rolling upgrades

The [initial qualified NornicDB build][initial-candidate] passed the [existing real-server process
fixture](check-server-failover.py) with write-behind in all four additional
layouts tested. Standalone recovered 114 acknowledged writes from the
original store. Raft, multi-region 3+1, and multi-region 3+3 recovered 11,
10, and 37 acknowledgements respectively, then rejoined the old leader and
caught it up through five new writes in each layout.

```sh
python3 docs/replication/check-server-failover.py /tmp/nornic-ha \
  "$(mktemp -d)" standalone raft multi_region multi_region_remote_raft
```

With one peer on the previous NornicDB revision and one on the companion
commit, each of four trials replicated eight graph writes. The trials
covered async and quorum with the upgraded peer in either role. No mixed
pair created a native checkpoint. An upgraded standby with an older
primary refused native promotion after the test stopped the primary. All
trials used write-behind and authenticated peer transport. This covers the
two specific revisions in the latency comparison.

[Other mode process results](ac30-native-ha-other-modes.jsonl) ·
[Mixed-version smoke results](ac30-native-ha-mixed-versions.jsonl)

## Write acknowledgement latency

A local Apple M2 Max ran the matched server workloads on loopback with Go
1.27.4. Both versions used peer authentication, encrypted storage and
write-behind. Each pair ran 20 warm-up writes and 100 timed single-row
HTTP transactions with one writer. Trial order alternated across the
three pairs. The table reports the median of the three trial summaries.

| Policy | Previous p50 | Native p50 | Previous p95 | Native p95 |
| --- | ---: | ---: | ---: | ---: |
| Async | 0.622 ms | 0.589 ms | 1.101 ms | 0.942 ms |
| Quorum | 20.334 ms | 47.274 ms | 31.215 ms | 66.528 ms |

The async medians were within 0.04 ms. Quorum took about 2.3× as long in
this fixture. It now waits for the durable native graph and schema receipt
in addition to the existing graph acknowledgement. These timings apply
to the loopback fixture, including its heartbeat and batching settings.

Build the previous [NornicDB revision][previous] and the
[initial qualified build][initial-candidate] with the same tags. Use the [latency
runner](ac30-native-ha-latency.py) and a fresh directory.

```sh
python3 docs/replication/ac30-native-ha-latency.py \
  docs/replication/ac30-native-ha-fixture.py \
  /tmp/nornic-ha-previous /tmp/nornic-ha "$(mktemp -d)"
```

[Raw latency samples](ac30-native-ha-latency.jsonl)

[previous]: https://github.com/orneryd/NornicDB/commit/a15d9b3c53443736b54b9281ca2cb2f162c0dc15

[initial-candidate]: https://github.com/orneryd/NornicDB/commit/115583adebefd3fa20d53881c29c50b784b966fb
[companion]: https://github.com/orneryd/NornicDB/commit/ffbd971df76a6453e7d2e4acf06221b26c6bddf5

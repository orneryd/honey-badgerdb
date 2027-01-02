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

4. Read `GET /admin/replication` on both nodes. Check expected data and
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
catch-up after the original primary is reseeded. It writes during rejoin,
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

[companion]: https://github.com/orneryd/NornicDB/commit/115583adebefd3fa20d53881c29c50b784b966fb

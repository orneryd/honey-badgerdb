# Deploy embedded HBDB Paxos

Use `github.com/orneryd/hbdb/replication/paxos` when several application
instances must accept writes into one ordered key-value group. Each instance
embeds HBDB and opens a private replica. The default HBDB open,
transaction, and iterator APIs continue to operate locally. NornicDB’s
existing cluster flags and modes continue to select its current runtime.

[Redis and HBDB cache measurements](../performance/redis-cache-comparison.md)

## Choose a storage mode

| `paxos.Config.StorageMode` | Use it when | Restart and resource behavior |
| --- | --- | --- |
| `paxos.Durable` (default) | Values need to survive crashes, and you want HBDB to manage read caching. | Each voter persists its consensus state and values. Reopen on the same directory, then catch up. |
| `paxos.DurableMemoryReads` | You need memory-backed local reads and the value population fits in each voter’s RAM. | Votes, decisions, and values stay on disk as in durable mode. Startup rebuilds a local value map. Writes still pay the durable quorum cost. |
| `paxos.Ephemeral` | The application can regenerate cache values and can rebuild the whole cache after voter loss exhausts the quorum. | Votes and values live in memory. Survivors continue while a majority of the original processes remains alive. A restarted voter cannot rejoin that cohort. Start a new empty group when replacing it. |

Both durable modes can use the same on-disk format and peer protocol. Set
`StorageMode: paxos.DurableMemoryReads` in the deployment example to enable the
memory view. Reads remain local at the applied revision. Use the existing
read-barrier operation when you need a fresh position. The memory view keeps
an additional copy of live values and returns detached values to callers.

Ephemeral mode is for disposable application data. The group retains its
ordered decision log and request receipts in memory, in addition to live
values. Budget memory for all of that state and rotate the group with a
bounded workload. Implement expiration and eviction in the application using
replicated deletes.

### Start an ephemeral cohort

Create a process-local voter in each instance. Exchange the generated IDs
through authenticated deployment discovery before opening any replica.
`members` must contain all the same IDs on each instance, and `transport`
must authorize those IDs for this cohort.

```go
voter := paxos.NewEphemeralVoter()
// Exchange voter.ID() with the other running instances.
replica, err := paxos.Open(hbdb.DefaultOptions(""), paxos.Config{
    Group:          cohortName,
    Node:           voter.ID(),
    Members:        members,
    StorageMode:    paxos.Ephemeral,
    EphemeralVoter: voter,
}, transport)
if err != nil {
    return err
}
defer replica.Close()
```

Keep the voter handle in its original process. Each handle can open only one
replica. A process restart generates a new ID and cannot recover the old
member’s votes. Keep serving the existing cohort while it has a majority.
When replacing the cohort, stop routing to the previous group, use a fresh
group name, distribute the new IDs, and repopulate the empty cache. Keep
ephemeral and durable groups separate.

## What runs on each node

```mermaid
flowchart TB
    Clients["Application clients"]
    Clients --> A["App A<br/>HBDB voter A"]
    Clients --> B["App B<br/>HBDB voter B"]
    Clients --> C["App C<br/>HBDB voter C"]
    A <-->|Authenticated peer RPC| B
    B <-->|Authenticated peer RPC| C
    A <-->|Authenticated peer RPC| C
    A --> AD["Local state A"]
    B --> BD["Local state B"]
    C --> CD["Local state C"]
```

Any replica can propose a write. Each slot runs a prepare round and an accept
round. The sequence below shows durable mode. Ephemeral voters retain their
promises and accepted values in process memory. Majority intersection preserves already accepted values during a
retry. A losing proposer adopts the highest-ballot value it learns about,
applies that slot, and tries the next slot for its own request. A slot becomes
visible in order when the replica atomically records its applied position and
the key changes. This is repeated Paxos over one ordered log. Each slot uses
both rounds. Concurrent ingress still serializes conflicting writes in that
log. There is no leader lease or wall-clock agreement protocol.

```mermaid
sequenceDiagram
    participant Client
    participant A as Voter A
    participant B as Voter B
    participant C as Voter C
    Client->>A: Submit request ID and atomic mutations
    A->>A: Persist next ballot and local promise
    A->>B: Prepare the next slot
    B-->>A: Durable promise and previous accepted value
    A->>A: Persist local accept
    A->>B: Accept chosen proposal value
    B-->>A: Durable accept completes majority
    A->>A: Apply the contiguous slot and store retry outcome
    A->>C: Publish decision when reachable
    A-->>Client: Original applied slot
    C->>A: Fetch missing decided slots after restart
```

## Consume chosen decisions locally

An embedded consumer can call `ReadDecisions(lastConsumedSlot, 64)` to
read a page of the local chosen prefix. Call `CatchUp` separately to
receive missing decisions. Process entries in slot order. A slot whose
`FirstForRequest` field is false repeats a previously chosen request ID
and advances the consumer cursor without applying the command again.
Persist the cursor with any effects that must survive restart. The HBDB
watermark covers the HBDB key-value state. The consumer owns the
durability and visibility of its own materialized state.

[NornicDB graph commit integration and validation gates](nornicdb-paxos-handoff.md)

## Provision a durable three-voter group

1. Pick one immutable group name, for example `customer-kv-v1`, and voter IDs
   `a`, `b`, and `c`. Configure the identical membership on all three nodes.
   Keep one dedicated durable data directory per voter. Never share, clone,
   roll back, or recreate a voting volume under an existing voter identity.
   Use stable hostnames for the HTTPS origins and avoid load balancing the peer
   endpoints.
2. Install a private CA and a certificate for each voter. Set certificate
   DNS SANs for its peer origin. Put its voter identity in an agreed URI SAN
   and configure the server to require and verify client certificates. The
   authorizer must match that verified SAN to the request's voter ID.
   Configure the outgoing client with the group CA and the local client
   identity. Keep the peer listener private. It trusts group members to
   implement the protocol and assumes crash faults.
3. Start each application with the configuration below, initializing the
   empty group with `Bootstrap: true` only on the first provision of each
   voter. On subsequent starts use `Bootstrap: false`. A blank or wrong volume
   then fails to open. Mount `paxos.PeerPath` on the authenticated peer server.
   Expose application operations through the application’s usual API.

```go
import (
    "net/http"
    "time"

    hbdb "github.com/orneryd/hbdb"
    "github.com/orneryd/hbdb/replication/paxos"
)

peers := map[string]string{
    "a": "https://a.storage.example:7443",
    "b": "https://b.storage.example:7443",
    "c": "https://c.storage.example:7443",
}
transport, err := paxos.NewHTTPTransport(peerClient, peers)
if err != nil {
    return err
}
replica, err := paxos.Open(hbdb.DefaultOptions(replicaDir), paxos.Config{
    Group: "customer-kv-v1", Node: localID, Members: []string{"a", "b", "c"},
    Bootstrap: firstProvision, RPCTimeout: 500 * time.Millisecond,
}, transport)
if err != nil {
    return err
}
mux := http.NewServeMux()
mux.Handle(paxos.PeerPath, replica.PeerHandler(authorizeVoter))
server := &http.Server{
    Addr: ":7443", Handler: mux, TLSConfig: serverTLS,
    ReadHeaderTimeout: 2 * time.Second,
    ReadTimeout: 5 * time.Second, WriteTimeout: 5 * time.Second,
}
```

Here `peerClient` uses a client-only TLS configuration, and `serverTLS` uses
`tls.RequireAndVerifyClientCert` and the private CA. `authorizeVoter` checks
`request.TLS.VerifiedChains` and the verified leaf’s URI SAN. Run
`server.ListenAndServeTLS` and supply the configured server certificate. Start
serving application writes after a majority of voters is reachable.

4. Use `replica.Submit(ctx, paxos.Command{ID: requestID, Mutations: batch})`
   with a deadline and a stable ID. Reuse the same ID and mutations after
   an uncertain result. Success returns the original applied slot.
   `ErrRequestConflict` means the ID was already used with different
   mutations. A batch supports up to 512 puts and deletes and 128 KiB
   encoded. Use the default HBDB memtable size or a size large enough to
   hold the full replicated batch and its metadata. Decided records and retry outcomes are retained.
5. `Get` reads the local applied view, which can lag. For a fenced read, submit
   an empty command with a **fresh** request ID, wait for success, and read
   from that same replica. `Applied` returns the local contiguous watermark.
   Use `CatchUp` with a deadline on startup and periodically thereafter.
   It only installs known decisions and can return before a peer reconnects.
6. Before shutdown, stop accepting application work, cancel background
   catch-up, shut down the peer HTTP listener, and join this work before
   calling `replica.Close`. For an ordinary restart, reuse the original
   persistent volume, group, identity, and membership. Existing replicas
   supply missing decided slots. If a quorum cannot be reached, commits wait
   for the caller’s deadline. Restore of a lost voting volume, membership
   changes, and log compaction require a separate recovery design.

## Acceptance checks

```sh
go test -race ./replication/... -count=5
go test ./replication/paxos -run '^TestTLSProcessKillAndRejoin$' -count=5 -v
```

The process fixture starts three HBDB replicas on loopback HTTPS with distinct
voter identities and persistent directories. It kills one writer under load,
checks the acknowledged writes on a surviving voter, writes through the
remaining quorum, and starts the killed voter on the same volume to catch up.
Other tests cover concurrent ingress, durable accepted-value recovery, and
refusal by a minority. These are process-failure tests. Separate deployment
qualification is required for hardware power loss and production networks.

This package exposes a replicated KV API. The NornicDB graph adapter in this
draft uses the [embedded journal writer](embedded-journal-writer.md) with
NornicDB’s existing replication protocols. Graph-to-Paxos integration,
cross-group transactions and running Paxos as a new NornicDB startup mode
remain separate from this KV API.

Protocol reference [Paxos Made Simple](https://lamport.azurewebsites.net/pubs/paxos-simple.pdf).

## Durable quorum process qualification

The deployment fixture runs three durable voters as separate TLS processes
with distinct storage directories. It verifies 60 contending commits across
all three voters and 40 more through the surviving majority after one voter
is killed during writes. Each commit writes its own key and updates a shared
key atomically. All three voters must agree that the shared key contains the
value from the highest acknowledged slot once the failed voter rejoins.

The fixture then kills the three voters and reopens each original volume
with bootstrap disabled. Every voter must recover all 100 independently
acknowledged keys and the same shared value. Retrying the last competing
request at each voter must return its original slot.

```sh
go test -race ./replication/paxos -run '^TestTLSProcessKillAndRejoin$' -count=3 -v
```

Three macOS arm64 race runs and three Ubuntu 24.04 arm64 guest runs passed.
This is a bounded process-level qualification using loopback TLS and one
host. Deployment limits still depend on network RTT, storage latency,
concurrent request volume, and retained log size.

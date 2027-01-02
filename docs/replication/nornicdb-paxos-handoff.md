# NornicDB graph writes over HBDB Paxos

HBDB exposes the chosen prefix through `Replica.ReadDecisions`.
NornicDB's Cypher write path still uses its existing replication mode.
With Raft, the leader owns graph transaction admission and followers apply
the accepted result. A Paxos quorum can order competing proposals, but the
graph transaction still needs a deterministic conflict and constraint
decision at its assigned position.

## Graph commit contract

1. **Stage at the ingress server.** The supported Cypher path produces a
   graph transaction intent, its read dependencies, and a stable request
   identity. Preserve dependencies from matches and scans as well as
   individually read records. Resolve nondeterministic expressions once at
   ingress. Bind the proposal and its retry identity to the database.
2. **Order in durable HBDB Paxos.** All graph mutations and schema changes
   for one replication group share the same order. One elected order of
   graph decisions governs all ingress servers. Keep transaction limits
   explicit. HBDB currently limits an encoded command to 128 KiB, so a
   graph transaction exceeding that boundary needs an atomic representation
   before the transport can cover the existing graph transaction contract.
3. **Decide in graph storage.** Consume slots in order and check the
   proposal against the graph and schema at the preceding slot. A stale
   dependency or active uniqueness constraint yields a deterministic
   rejection. Missing local storage or an I/O error pauses application at
   that slot and requires recovery. Use the canonical graph validator so
   a retry cannot bypass the checks used by the normal commit path.
4. **Persist the outcome with the graph.** A successful commit must make
   its effects and request outcome recoverable together. A deterministic
   rejection also records its outcome. Advance the consumer cursor with
   that durable terminal decision or use an idempotent recovery mechanism
   backed by the same durable decision, including graph and schema state.
5. **Respond after the durable graph decision.** A chosen slot alone says
   which intent won ordering. Success requires the durable graph outcome
   at that position. A transport interruption preserves the caller's
   ability to retry with the same request identity. A returning node replays
   the missing chosen suffix and makes reads available according to its
   applied graph position.

The existing NornicDB `SubmitEntityCommit` entry point calls
`CheckEntityCommitAdmission` and passes the accepted leader payload to
the replication transport. The follower replay path
`ApplyAcceptedEntityTransaction` stages with `acceptedApplication`
enabled because the proposal was already validated by the admitting
leader. Using that replay path for independently prepared proposals would
allow two ingress servers to validate against the same stale graph. The
Paxos integration needs an ordered validation entry point before that
accepted replay contract can be reused.

## Server qualification

Run real NornicDB servers through Bolt with strict durability and
identical graph and schema. Submit from every voter. Verify the results and
constraints from every voter after catch-up.

| Scenario | Required result |
| --- | --- |
| Two writers update a record after reading the same old value | Effects are serializable or a stale transaction receives a retryable conflict. |
| Two servers create the same unique value | One value is committed. Every voter has the same uniqueness constraint and outcome. |
| Retry after a lost acknowledgement | The stable request ID resolves to the original terminal outcome and the graph effect appears once. |
| Kill an ingress server during writes | Reachable voters keep taking writes with quorum. Every acknowledged graph write survives. A minority cannot acknowledge a write. |
| Restart and rejoin the old process | It recovers its cursor, applies missing graph and schema decisions, and accepts a new Bolt write. |
| Switch back to existing modes | Their existing flags, defaults, durability and graph behavior remain compatible. |

The ordered-log tests in HBDB exercise durable restart and rejoin of the
chosen KV prefix. They do not qualify a NornicDB server's Cypher write path.

# Replication & CDC

Milvus supports multi-cluster WAL replication via a star topology: one PRIMARY cluster (origin of all writes) and one or more SECONDARY clusters (replicas receiving WAL messages). Replication operates per-PChannel.

## ReplicateConfig

`ReplicateConfiguration` (protobuf), stored in the [WALCheckpoint](../wal/recovery-storage.md) and updated atomically via `AlterReplicateConfig` broadcast message (see [Cluster Messages](../message/message-semantic-cluster.md)), contains a **Clusters** list (`ClusterID`, `PChannels` ordered list, `ConnectionParam`) and a **CrossClusterTopology** edge list (`SourceClusterID → TargetClusterID`). Only **star topology** is supported: one PRIMARY center node (out-degree=N-1, in-degree=0) and N-1 SECONDARY leaf nodes (in-degree=1, out-degree=0). All clusters must have the same number of PChannels; cross-cluster PChannel mapping is **by index position**: `Source.PChannels[i] → Target.PChannels[i]`.

## Roles

- **PRIMARY**: Accepts client writes (DML/DDL/DCL). The Replicate Interceptor **rejects** any message carrying a replicate header.
- **SECONDARY**: Only accepts replicated messages forwarded from the primary. The Replicate Interceptor **rejects** any message without a replicate header, with two exceptions: WAL self-controlled messages like TimeTick/CreateSegment/Flush, which bypass the interceptor entirely since they are locally generated regardless of role, and messages carrying the `Unreplicable` (`_ur`) property, which are local to the cluster: the secondary WAL appends them and CDC never forwards them. The broadcaster issues them through `StartUnreplicableBroadcastWithResourceKeys`, which skips the primary check (used for resource group DDL and local Flush/FlushAll, see [Cluster Messages](../message/message-semantic-cluster.md)).

## Component placement

The CDC ChannelReplicator runs in the CDC component, a separate role from
StreamingNode. The two are started independently: the `streamingnode` server
type starts StreamingNode, while the `cdc` server type starts the CDC component
(`components.NewCDC` in `cmd/roles/roles.go`). The Milvus Operator deploys CDC
as dedicated pods (`spec.components.cdc`, see the CDC user docs under
`docs/design-docs/design_docs/cdc/user_docs/`). Standalone and StreamingNode
processes never start CDC themselves.

- **StreamingNode** owns the WAL on both sides: appending local writes on the
  primary, and validating and acking replicated appends through the Replicate
  Interceptor on the secondary.
- **CDC** owns outgoing replication: its controller watches the replicate
  PChannel metadata in etcd and runs one ChannelReplicator per PChannel whose
  source cluster is the current one.

A cluster with no running CDC component does not replicate, even when every
StreamingNode is up.

## Data Flow

1. **Primary WAL** → **CDC ChannelReplicator** (per-PChannel, runs in the CDC component of the primary cluster): reads messages from the primary WAL starting at the secondary's `ReplicateCheckpoint`. Self-controlled messages (TimeTick, CreateSegment, Flush) and messages carrying the `Unreplicable` (`_ur`) property are skipped.
2. **ChannelReplicator** → **Secondary Proxy** via `CreateReplicateStream` gRPC bidirectional stream: sends each message with its original `MessageID`, `Properties`, and `Payload`, along with the `SourceClusterID`.
3. **Secondary Proxy** → **Secondary WAL**: the Proxy remaps VChannel names and appends to the local WAL. The **Replicate Interceptor** validates the incoming message (cluster ID match, TimeTick deduplication) and tracks checkpoint.

## Message-Level Replication Skip

CreateSnapshot, DropSnapshot and in-cluster RestoreSnapshot use a stable
snapshot generation across clusters. On RestoreSnapshot the secondary maps
`Collection.PhysicalChannelNames` and `Collection.VirtualChannelNames`, keeps
`CollectionHeader` intact and derives start positions from its own WAL append
results. Each cluster pins and copies from its local snapshot. External restore
is restricted to standalone clusters and sets `_ur`. See [restore ordering and
recovery](../message/message-semantic-collection.md#restore-ordering-and-recovery)
for the shared source locks, callback retries and failed-target cleanup.

Some DDL/control messages cannot be safely replayed on a SECONDARY until their replay contract is deterministic across clusters. Producers mark those concrete WAL messages with the `Unreplicable` (`_ur`) message property. The CDC sender treats them like ignored messages and advances replication progress without sending them. The SECONDARY replicate interceptor also ignores replicated messages that carry `_ur`, which protects mixed-version or already-forwarded traffic.

This is a **message property**, not a static `MessageType` rule. Future support for one of these DDLs should stop setting `_ur` on newly generated messages; old WAL messages that already carry `_ur` remain skipped for rolling-upgrade compatibility.

## Checkpoint & Consistency

The secondary maintains a `ReplicateCheckpoint` per PChannel: `{ClusterID, PChannel, MessageID, TimeTick}`.

- **Non-transactional messages**: checkpoint advances immediately after successful append.
- **Transactional messages**: checkpoint advances only on **CommitTxn** — not on BeginTxn or body messages. This ensures that on recovery, uncommitted transactions can be re-replicated without data loss.
- **Deduplication**: messages with `TimeTick ≤ checkpoint.TimeTick` are ignored. Txn body messages for the current in-flight transaction keep the equality case for the txn helper to deduplicate by message ID, since all messages within a transaction share the same TimeTick.

The checkpoint is persisted in the [WALCheckpoint](../wal/recovery-storage.md) and can be queried by the primary via `GetReplicateInfo` to resume replication from the correct position after restart.

## Transaction ordering and replay identity

CDC receives an assembled, committed source transaction and sends Begin, every body
in that transaction's source order, then Commit. The pending queue retains the
whole transaction until acknowledgment; reconnect replays it from Begin. The Proxy
waits for each append before processing the next message on that stream, and the
SN ReplicatesManager holds its mutex through append and acker completion, including
across overlapping connections. One current receiving transaction per PChannel
is sufficient; the transaction itself still belongs to a single VChannel.

Source MessageIDs identify the immutable bodies across every replay and CDC restart.
An auto-commit message can be deduplicated by the source TimeTick checkpoint, but
the Begin, bodies and Commit of an assembled transaction share its Commit TimeTick.
The receiving prefix therefore needs its existing source-ID set, not TimeTick-only
body deduplication. A nonzero Commit body count equal to that set's size establishes
completeness because the accepted IDs are drawn from the same source transaction.
No complete ID manifest, predecessor chain, per-attempt key or ReplicateTerm is needed.

A duplicate Begin preserves an intact prefix. Successful local exclusive operations
clear the scoped prefix through the replicate acker and abort sessions through
the lock interceptor after successful append, all before releasing the WAL lock. The next replayed Begin
starts fresh. Failed and deduplicated operations do not discard the prefix. Repeated Commit is covered by the checkpoint once committed. CDC
restart resumes from the existing checkpoint and immutable source WAL; there is no
additional replication-term high-water mark to allocate or recover. Existing WAL
assignment terms and fencing retain their separate writer-ownership role.

## Unified row-write format

CDC forwards Upsert rows, partition identities, explicit delete effects, CAS proof,
and original request mapping. The secondary preserves these decisions and assigns
its own segments. It does not query a local PK index to infer deletes. Transaction
replay retains Commit visibility and the existing source-ID prefix rules.

3.1 produces Insert V2 and Upsert without a format setting, and SN always chunks
oversized physical payloads when the backend has a configured chunk budget.
Readers always reassemble before CDC sends logical records. The prerequisite
latest 3.0 release must support final-format decoding, consumption and chunk
reading. The reader-only [backport #55375](https://github.com/milvus-io/milvus/pull/55375)
keeps existing producers and append handlers and adds no chunk writer; it does not
enable new-format appends through a 3.0 SN. Deployment management keeps the secondary
ahead of its primary and prohibits switchover during upgrades. Mixed-version
appends may fail, wait or time out until the owner upgrades or moves. No automatic
target negotiation or retained-history downgrade guarantee is provided.
See [Unified Insert and Upsert WAL format](../../../design-docs/design_docs/wal/upsert_message.md).

### Deployment-managed message size budget

Deployment management must keep primary and secondary size-limit configurations
consistent and provision the secondary Proxy's `proxy.grpc.serverMaxRecvSize`
for the complete serialized `ReplicateRequest`. WAL backend chunking does not
split CDC transport messages: CDC sends the reassembled logical record.

Equal configuration alone does not prove that every record fits. Proxy's
`quotaAndLimits.limits.maxInsertSize` bounds the materialized InsertRequest at
that stage, not the final replication envelope. The transport budget must also
cover later function outputs, encoded delete effects, encryption, message
properties and the envelope. Disabling the write limit or setting it close to
the receive limit removes that headroom. Milvus does not negotiate a target
receive limit or automatically adapt to mismatched deployment configurations.
An oversized record cannot advance replication while the receive limit remains
too small; reconnect replays the pending record rather than dropping it.

## Recovery

On WAL open, `RecoverReplicateManager` loads the `ReplicateConfig` and `ReplicateCheckpoint` from the [RecoveryStorage](../wal/recovery-storage.md) snapshot. For SECONDARY clusters, it also recovers in-progress transaction state from the `TxnBuffer` (uncommitted replicated transactions), so that the secondary can continue receiving body/commit messages for the interrupted transaction.

## Topology Changes

All topology changes are triggered by `AlterReplicateConfig` broadcast messages, which require **ExclusiveCluster** [resource lock](../coordination/broadcaster.md) — acting as a global barrier across all PChannels.

- **AddNewMember**: Add a new cluster and topology edge. Replication starts from the current WAL position of new incoming `AlterReplicateConfig` message. Existing cluster attributes are immutable.
- **AddNewPChannel**: Not supported via config change — all clusters must have equal PChannel count set at initial configuration.
- **SwitchOver**: Update topology edges to reverse roles (e.g., PRIMARY A → SECONDARY B becomes PRIMARY B → SECONDARY A). After a successful WAL append, the new primary drops its secondary state. If the receiving PChannel already has the promoted configuration, it skips the replayed promotion before append, including after WAL recovery. On the old primary, which becomes a secondary, it creates a new secondary state that points to the new source. A secondary also creates a new secondary state when its source cluster changes.
- **FailOver**: Remove the failed primary from topology edges and designate a secondary as the new primary by updating the topology. The CDC ChannelReplicator on the old primary stops when it detects its topology edge is removed.
- **RemoveMember**: Remove topology edges pointing to the target cluster. The CDC ChannelReplicator detects the edge removal via `AlterReplicateConfig` message and cleans up the replicate PChannel metadata from etcd.

## Key Packages

- `pkg/util/replicateutil/` — `ConfigHelper`, `ConfigValidator`, role definitions
- `internal/streamingcoord/server/balancer/` — `ChannelManager` replication config persistence, `AvailableInReplication`, CDC task creation
- `internal/streamingnode/server/wal/interceptors/replicate/` — Replicate interceptor, `ReplicateManager`, secondary state
- `internal/cdc/replication/` — CDC `ChannelReplicator`, `ReplicateStreamClient`

## Local flush and transaction replay

Local Flush/FlushAll use `_ur`, abort incomplete receiving transactions in their
scope, and do not advance the source checkpoint. CDC resends complete transactions;
the persisted Commit `body_cnt` is checked against the accepted source-ID set size
to prevent incomplete Commit across overlapping streams. Zero skips validation.
CDC forwards the original Commit count, including zero. Historical transactions
remain unchecked even after upgrade; CDC does not backfill counts.
See [Local Flush Control](../wal/local-flush.md)
for recovery, final append failure and the operator-managed upgrade boundary.

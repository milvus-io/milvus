# Cluster Messages

Messages operating at cluster scope — global barriers and cluster-wide configuration.

The Broadcaster adds `SharedCluster` when the caller supplies no cluster resource key.

| Message | Dispatch | ExclusiveRequired | ResourceKey |
|---------|----------|-------------------|-------------|
| CreateAllSnapshots (standalone) | All PChannels, local (`_ur`), FastAck (`NONE`) | Yes (all PChannels) | ExclusiveCluster |
| CreateAllSnapshots (CDC admission) | All PChannels, replicated (`BARRIER`) | Yes (all PChannels) | ExclusiveCluster |
| CreateAllSnapshots (CDC page) | CChannel only, replicated (`NONE`) | Yes (shared lock on CChannel) | SharedCluster, batch name and member keys |
| FlushAll | Broadcast: all PChannels, Unreplicable (`_ur`) | Yes (all PChannels) | ExclusiveCluster |
| AlterReplicateConfig | Broadcast: all PChannels | Yes (all PChannels) | ExclusiveCluster |
| AlterWAL | Broadcast: all PChannels | Yes (all PChannels) | ExclusiveCluster |
| AlterResourceGroup | Broadcast: CChannel, Unreplicable (`_ur`) | No | ExclusiveCluster |
| DropResourceGroup | Broadcast: CChannel, Unreplicable (`_ur`) | No | ExclusiveCluster |
| AddFileResource | Broadcast: CChannel | No | ExclusiveCluster |
| RemoveFileResource | Broadcast: CChannel | No | ExclusiveCluster |

- **FlushAll**: Issued through the unreplicable broadcast entrance on either replication role, affecting only the receiving cluster. Aborts incomplete transactions in each PChannel after the local WAL append succeeds (see [Local Flush Control](../wal/local-flush.md)). Flushes ALL growing segments and required L0 Delete output across ALL collections on ALL PChannels. Uses AckSyncUp; the RPC waits for consuming-side completion on every PChannel. Follow-up GetFlushAllState returns true without polling channel checkpoints. Returned ImmutableMessage copies omit `_ur` so Backup can explicitly replicate them for secondary position alignment; the persisted WAL records retain the marker.
- **AlterReplicateConfig**: Changes replication topology — enabling, disabling, or switching PRIMARY/SECONDARY roles.
- **AlterWAL**: Switches WAL backend implementation across the entire cluster.
- **AlterResourceGroup**: Creates, updates, or transfers nodes between query resource groups.
- **DropResourceGroup**: Removes a resource group after verifying no replicas are loaded in it.
- **AddFileResource**: Persists the source-allocated resource ID, name and object path, then notifies the file resource observer. The source API retains its synchronous node-sync attempt; node downloads retry independently of callback completion.
- **RemoveFileResource**: Removes the exact resource ID and name after request-side reference validation, then notifies the observer. Replay is idempotent and cannot remove a newer registration under the same name.

## CreateAllSnapshots

The feature is off by default. Enable `dataCoord.snapshot.batchCreateEnabled`
after upgrading all participating clusters. The header carries only `job_id`.
The replication topology at admission determines how the job runs.

- **Standalone.** DataCoord reserves the job locally. For a nonempty batch,
  the broadcast has an empty body and uses FastAck. Workers wait for each
  collection's V2 WAL checkpoints to reach the recorded PChannel positions.
  Adding a replica later leaves this job local.
- **CDC admission.** Only the primary accepts the RPC. Replicated snapshots
  require StorageV3 on each cluster. One `BARRIER` establishes the snapshot
  cut. Its body carries the snapshot parameters, collection count, IDs of
  unpublished restore targets to exclude, and deadline. Each cluster's
  `AckAll` callback saves the job and its local WAL positions. The primary
  returns the job ID after this local write. Snapshot creation and secondary
  replay proceed asynchronously.
- **CDC pages.** The primary sends up to 64 collections per CChannel message
  with cursor bounds and the first snapshot ID. For entry `i` in the ordered
  collection list, each cluster builds snapshot `first_snapshot_id + i`
  from its own StorageV3 data at the original cut. A retry reuses that ID. The
  cursor advances only after all outcomes in the page are known. A promoted
  primary resumes from its saved cursor.

Use `IsPChannelLevel()` to distinguish the initial broadcast from a page.
Both use the same message type with `ExclusiveRequired` set. The initial
broadcast takes the exclusive append lock on every PChannel, including the
one hosting the CChannel. A page takes the shared CChannel append lock and
skips shard flushes. The batch name key orders pages and timeout decisions,
even across disjoint sets of collections.

Poll `GetCreateAllSnapshotsState` on each cluster to check progress. The
primary can finish before a secondary. See the [batch snapshot design](../../../design-docs/design_docs/20261126-create-all-snapshots.md#cdc-admission-page-publication-and-replay)
for replay and recovery details.

## Key Invariants

- FlushAll, AlterReplicateConfig, AlterWAL act as **global barriers**: no other messages can be in flight on any PChannel.
- AlterResourceGroup, DropResourceGroup are serialized via ExclusiveCluster but are CChannel-only (no PChannel-level exclusive lock). Resource groups describe the nodes of one cluster, so these messages are issued through `StartUnreplicableBroadcastWithResourceKeys` on any replicate role, written to the local WAL, and never replicated.
- AddFileResource and RemoveFileResource use the ordinary primary-only broadcast API and are eligible for CDC. ExclusiveCluster orders their metadata callbacks against schema callbacks. It does not guarantee resource download readiness on other PChannels.

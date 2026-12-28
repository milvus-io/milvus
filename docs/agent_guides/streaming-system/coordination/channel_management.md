# Channel Management

Singletons running inside StreamingCoord that manage [PChannel/VChannel/CChannel](../channel/channel.md) assignment and metadata.

## Functionality

- **PChannel assignment**: Selects one writer per PChannel via a pluggable balance policy (default: `vchannelfair`). Rebalancing is triggered by node join/leave, VChannel count change, periodic timer, or manual `Trigger()`.
- **Node health monitoring**: Watches StreamingNode status. Unhealthy nodes have their PChannels marked UNAVAILABLE and reassigned. StreamingNode file-resource consumers prepare their own inventories through the pull path; QN file-resource push acknowledgments are not a prerequisite for SN assignment.
- **VChannel allocation**: `AllocVirtualChannels()` assigns new VChannels to the least-loaded `AvailableInReplication` PChannels.
- **CChannel management**: Persists which PChannel hosts the singleton CChannel. The coordinator initializes the immutable binding. Streaming clients read its PChannel from the configured streaming catalog and cache the derived control VChannel.
- **Assignment publishing**: Each StreamingNode advertises its serving replicas in its leased session. A writer advertisement contains the replica ID and writer term. Clients select the unique live owner at the highest observed term. A stopping node keeps serving until handoff seals the writer. The node reconciles unavailable replicas and reports the resulting role to StreamingCoord over the topology stream. The coordinator also supplies the streaming version and replication configuration.
- **Replication config**: Persists `ReplicateConfiguration` and maintains the per-PChannel `AvailableInReplication` flag. When false, the PChannel is excluded from VChannel allocation and DDL broadcasts. `UpdateReplicateConfiguration()` recomputes this flag for all PChannels and creates CDC tasks for newly added target clusters. `AvailableInReplication` works as below:
  - **No replication config** or **not joined**: All PChannels are available.
  - **Joined replication**: Only PChannels listed in the current cluster's `ReplicateConfiguration.pchannels` are available.

## PChannel placement and confirmation

The balancer persists a `WALReplicaTopology` per PChannel. Each nonempty
topology identifies the members, one writer replica and its term. Membership
changes advance the revision and preserve the term when the writer stays
in place. Coord broadcasts the complete topology set over Sync. The routing
view in `ChannelManager.ObserveWriters` reflects matching RW reports from
live registrations. A granted writer can still be opening.

For a voluntary move, keep the confirmed eligible writer serving while the
destination warms as RO. Grant the next term when the destination confirms
RO and its QueryViews are ready. Older replica-aware nodes omit the readiness
bit, so their RO report suffices. Automatic moves share a per-destination
concurrency limit across both phases. Cold starts, lost or ended writers and
evacuation of stopping or frozen nodes bypass this admission step.
See [WAL replica reconciliation](../../../design-docs/design_docs/wal/wal-replica-state-machine.md).

## Manual WAL migration

`TransferChannel` RPC and Coordinator `POST /management/streaming/transfer`
move whole PChannels through `Balancer.TransferChannels`. They do not consult
QueryCoord's legacy replica, target or delegator distribution. A VChannel name
selects its owning PChannel, including all other VChannels on that PChannel.
An omitted channel selects all PChannels currently owned by the source SN.
An omitted destination selects healthy, unfrozen SNs from the normal WAL
resource-group eligibility set, excluding the source. Explicit destinations
must satisfy the same eligibility checks. Copy mode is unsupported.

The serialized balance loop validates the selected channels and destinations.
It keeps each requested destination, source term and caller context in memory
across rounds, including when automatic rebalancing is disabled. The request
overrides policy during RO warm-up and promotion. It bypasses concurrency,
interval and retry backoff for graceful moves. The RO readiness check still
applies while the source remains a confirmed, eligible writer.

The caller waits outside the loop until all destinations report RW at a
higher term than their respective sources. This does not guarantee that
in-flight queries have drained. Each intent expires on confirmation, caller
cancellation or loss of destination eligibility. A newer request can replace
it. Cancellation leaves already persisted topology changes in place. After a
Coord restart, normal balancing resumes from the catalog and fresh inventories.

The legacy Proxy REST `/management/querycoord/transfer/channel` is a deprecated
successful no-op: it always responds HTTP 200 with a `msg` stating that it is
deprecated, no migration was performed, and callers should use the Coordinator
Streaming endpoint. It neither parses migration parameters nor invokes the RPC.

## Streaming management REST

Coordinator `/management/streaming/*` reports and controls WAL state only. It
does not merge QueryNode delegator distribution or change QN scheduling state.

- `balance/status` GET reads
  `streaming.walBalancer.balancePolicy.allowRebalance`. PUT persists this setting
  through AlterConfig's etcd write and synchronous local-refresh path. The
  `UpdateWALBalancePolicy` RPC uses the same write path. Neither writes a temporary
  override; later AlterConfig writes and resets remain effective. Missing config
  storage or a failed write is an error, not a successful local-only change.
  Disabling optimization leaves new WAL assignment, failure recovery, frozen-node
  evacuation and manual transfer enabled. An already running balance round may
  finish with its previous configuration.
- `nodes/status` GET reports `active` or `suspended` for a registered SN. This is
  scheduling eligibility, not a health assessment. PUT freezes or unfreezes the
  SN through the WAL Balancer. A freeze excludes it from new placement and
  schedules its existing WALs for evacuation, but the response does not wait for
  evacuation. All requested node identities are validated before the mutation.
  Freeze state remains process-local and is removed when sessions disappear;
  it is not restored across Coordinator restart.
- `nodes` lists SN sessions, annotated with freeze state. No QN lookup or
  per-QN distribution RPC is involved.
- `nodes/distribution` combines SN identity with confirmed WAL assignments.
  A registered node with no WALs returns empty arrays; an unknown node returns
  HTTP 404. The same unknown-node distinction applies to node status. Discovery
  or service-readiness failures are errors rather than fabricated empty/active
  states. These reads are observation snapshots, not shutdown or drain barriers.

The redundant QueryCoord channel-balance methods and WAL management wrapper's
Suspend/Resume/IsSuspended methods are removed. Configuration is the sole source
of the WAL automatic-balance switch.

## Key Packages

- `internal/streamingcoord/server/balancer/` — `Balancer`, `ChannelManager`, `PChannelMeta`, balance policy
- `internal/streamingcoord/server/service/` — gRPC `AssignmentDiscover` server
- `internal/streamingcoord/client/` — Client-side assignment watcher

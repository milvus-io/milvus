# Broadcast ACK ordering modes

A broadcast copy carries its ordering policy in `BroadcastHeader.ack_mode`.
The copy's local WAL TimeTick T sets the inclusive upper bound of its prefix.

| Mode | Coordinator ACK | Following L1/L0 persistence |
| --- | --- | --- |
| NONE | FastAck is allowed after durable append | May pass T |
| SYNC_UP | Wait for consuming-side dependencies and ACK | May pass T |
| BARRIER | Wait for consuming-side dependencies and ACK | Work through T may run. Work beyond T in scope waits for the copy's successful ACK |

## Scope and completion

RecoveryStorage installs a BARRIER fence before dispatching the message to
local consumers. A business copy fences its VChannel. A copy marked
`IsPChannelLevel()`, including the FlushAll copy addressed to the control
channel, fences every VChannel on its PChannel. An ordinary CChannel copy
participates in ACK ordering and installs no data fence.

Growing segment registration, L1 buffer flush, L1 final commit and WAL L0
materialization check every applicable fence. L1 final commit checks both its
commit tick and its flush tick. Work through T can finish, including any
dependencies retained by the broadcast itself. Work beyond T yields to the
scheduler. Each successful local ACK releases only its own fence. Overlapping
fences can complete independently. Neither the global recovery checkpoint nor
the all-channel callback is a prerequisite for local fence release.

## Message-specific boundaries

Append locks, transaction aborts and segment-allocation fences follow the
message type. Likewise, message-specific consumers request prefix L1/L0 flush
or seal. Selecting BARRIER on CreateIndex, for example, only orders subsequent
persistence relative to its consuming ACK. A caller requiring a fully closed
data prefix must establish it through the message's own handlers.

[TruncateCollection and DropPartition](broadcast_ack_module.md#truncate-and-partition-drop)
combine prefix flush with SYNC_UP. Business ACKs record local positions.
Suffix flushes may proceed while CChannel-ordered AckAll waits for all
checkpoints and retires the affected segments.

Historical CommitImport business copies run their compatibility RPC before
ACK, independently of the ordering mode. The active WAL L0 materializer checks
the fence. Wiring the Summary L0 materializer is tracked by #56601.

## Recovery and replication

WAL replay reconstructs fences in observation order and repeats unfinished
ACKs. A poisoned dependency keeps its lane and fence blocked. Closing the
module cancels retries and preserves incomplete ownership for recovery.
Replication carries the mode in the broadcast header. The receiving cluster
uses its own WAL ticks for ordering.

Historical UNSPECIFIED headers decode as NONE or SYNC_UP according to the
deprecated `ack_sync_up` bool (tag 4). An explicit enum (tag 5) takes precedence.
Go callers read the normalized mode from `message.BroadcastHeader.AckMode`.
Unknown values fail closed. New writers mirror SYNC_UP and BARRIER to the old
bool. Older consumers therefore enforce SYNC_UP for either value. Deploy
BARRIER-capable consumers before relying on suffix isolation.

See [Broadcast ACK module](broadcast_ack_module.md) for lane ordering and retry.

## DataView references

CreateSnapshot selects BARRIER on each business VChannel.
Every BARRIER business ACK pins a local DataView for the collection identified
by its VChannel. Control copies and PChannel-level broadcasts skip pinning. The
checkpoint persists the local version with the ACK. Retry after an uncertain
save retains the same pin. MixCoord restores exact references before GC starts.
Pins survive AckAll retries until TOMBSTONE is durable. Each cluster
selects its own cuts and versions. CreateSnapshot AckAll reads the pinned
StorageV3 bases, imports committed before the cut but published after the pin,
and overlapping L0 inputs as described in [Snapshot selection](snapshot.md).

Key packages: `pkg/streaming/util/message`, `streamingcoord/server/broadcaster`,
`wal/interceptors/lock`, `wal/interceptors/shard`, `wal/recovery`,
`wal/vchannel`, `wal/vchannel/l0materializer` and `wal/moduleapi`.

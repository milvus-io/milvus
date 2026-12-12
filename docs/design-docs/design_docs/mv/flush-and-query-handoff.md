# Flush and QueryView handoff

A materialized view owns its growing and sealed segments. Historical publication makes the target eligible for loading. Flush makes online data durable. QueryView handoff determines when a loaded target serves that data from sealed segments.

## First load

The target can appear in the catalog and accumulate online segments while [backfill](backfill.md) is running. QueryCoord checks the pending target ID under the source collection lock before admitting LoadCollection, automatic load or LoadPartitions. A pending request receives a retryable not-ready error. Refresh requires an existing, fully loaded configuration. A query cannot acquire a serving view of an incomplete target.

DataCoord stages historical L1s outside the loadable set. One publication adds the complete historical membership to the latest target DataView and records completion, including when every input produced zero rows. DataCoord clears the load gate before notifying Create callers. Create can finish with the target unloaded.

The first load uses the ordinary [load configuration](../qviews/collection_load_info.md). Each requested shard and replica prepares its QueryView against the published history and online data. Queries require a serving Up version. The source can stay unloaded.

## Online handoff

| Stage | Target shard | Query visibility |
| --- | --- | --- |
| Ingest | The target SegmentView consumes the projected rows using the segment ID assigned before WAL append. | A growing segment serves the new rows. |
| Flush | The target seals and persists its own segment. The sealing DataVersion records the transition to the sealed set. | An earlier serving version can still read the growing snapshot. |
| Prepare | The coordinator derives a new QueryView from the shard's DataView and waits for workers to prepare it. | The current Up version continues to serve. |
| Handoff | The new QueryView becomes Up and the previous Up version becomes Down. | A query on the new version sees the sealed segment alongside any subsequent growing writes. |

Each request uses one representation of each segment. A sealed-only read can therefore lag a successful Flush until handoff. [DataView](../qviews/data_view.md) · [QueryView state machine](../qviews/query_view_state_machine.md)

## Query MVCC and recovery

The target VChannel selects the QueryView, partitions and segments. Its binding maps the MVCC wait to the source VChannel. Both consume the same ordered WAL input. The target advances its own progress through source query barriers, including batches where no rows match. Queries apply deletes from the shared [TransformLog](../qviews/pure_transform_subscription.md). Reading retained L0 files is an offline backfill operation.

On restart, the target checkpoint and shard binding restore the predicate, projected field IDs and partition mapping. Replay uses the original Insert V1, Insert V2 or Upsert V2 assignments. The target's delete frontier suppresses completed delete effects independently of outstanding inserts. An upsert that leaves the predicate still deletes the previous version at the source commit TimeTick.

MixCoord restores pending jobs and installs the load check before QueryCoord initialization. Published targets recover their existing load intent and use the normal QueryView lifecycle. [WAL recovery](../wal/wal-recovery-architecture.md) · [Shard and catalog protocol](protocol.md)

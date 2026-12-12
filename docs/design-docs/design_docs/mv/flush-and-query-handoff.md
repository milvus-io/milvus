# Flush and QueryView handoff

A materialized view owns the growing and sealed segments for its collection. Flushing the target makes segment data durable. A loaded target can serve that data from sealed segments once the coordinator publishes a QueryView whose workers have prepared them. These events can complete at different times.

## Segment ownership across a handoff

| Stage | Target shard | Query visibility |
| --- | --- | --- |
| Ingest | The target SegmentView consumes matching rows and projected fields from the source WAL body using the target segment ID fixed at append. | The target's growing segment serves the new rows. |
| Flush | The target seals and persists its own segments. The sealing DataVersion identifies the version at which a segment moves to the sealed set. | A request using an earlier serving version can still read the segment through its growing snapshot. |
| Prepare | The coordinator derives a new QueryView from the target shard's DataView and waits for workers to prepare the required resources. | The current Up version continues to serve during preparation. |
| Handoff | The new QueryView becomes Up and the previous Up version becomes Down. | Each query uses its selected version to determine which segments to read. The new version can combine sealed data with subsequent growing writes. |

The DataVersion boundary gives a query one representation of each segment across the transition. This allows the collection to stay loaded throughout a flush. A sealed-only read can observe the change after handoff. [DataView](../qviews/data_view.md) · [QueryView state machine](../qviews/query_view_state_machine.md)

## Query MVCC and recovery

For a query against the MV, the target VChannel selects the QueryView, partitions, and segments. The shard binding maps the target VChannel to the source VChannel for the MVCC wait. Source and target changes originate from the same ordered WAL input, so both can use the source visibility clock. The target uses its own consumption progress to process barriers, including batches where its filter selects zero rows.

On restart, the shard binding and target checkpoint restore the predicate, projected field IDs, and partition mapping. Replay uses the target segment IDs stored in the original Insert V1, Insert V2 or Upsert V2 header. The target recovers row persistence and L0 deletion independently. Its durable delete frontier suppresses completed delete effects while outstanding inserts still replay. An upsert that moves a key out of the filter still deletes the previous version at the source commit TimeTick. The coordinator restores the target collection and its load state, allowing a query to use the ordinary growing and sealed read paths. [WAL recovery architecture](../wal/wal-recovery-architecture.md) · [Shard and catalog protocol](protocol.md)

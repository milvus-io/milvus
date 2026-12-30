# Materializing QueryView Search hits by row offset

The existing PK requery already reuses the Search shard plan, including the
view version, MVCC snapshot and WAL replica. Two physical rows can still share
a primary key in that snapshot. If one supplies the winning score, looking up
the key can return fields from the other.

For Search requests that need a second projection, carry the winning row
through reduction and ranking. Request fields only from workers that produced
selected rows. Segment IDs and row offsets remain internal coordinates. This
change leaves the public Search response unchanged and defines no virtual columns.

## Preconditions for offset reads

This design relies on two existing QueryView contracts.

1. A worker gets a new worker ID on restart. A QueryNode read targets the
   original node ID. For a StreamingNode, the proxy retains the original
   server ID and WAL replica when routing the PChannel. If ownership changes
   or the worker disappears, the old offsets cannot follow the new owner.
2. For the same worker, shard, QueryView version and segment ID, each existing
   offset keeps identifying the same physical row, including when the worker
   reopens the view. A sealed binding retains its read layout. Growing inserts
   append rows and deletes change visibility without renumbering earlier rows.
   A layout change that remaps offsets must invalidate the old binding or use
   a different version before serving reads.

For example, if Search selects offset 10 in segment 1001, a new manifest
can serve a newer view while the original view still reads the same row at
offset 10. If the original view is gone, the proxy must discard the location.
Any change that permits worker ID reuse or row remapping under the same view
must revisit these contracts before enabling offset reads.

## Lifetime and validation

Search uses the existing [QueryView lease](../query_view_lease.md) and releases
its read handles normally. The serving lease can expire during ranking. No
handle spans both RPCs. The proxy records the original worker, WAL replica,
shard, view version, MVCC, collection and schema once per source.

`ReadHitsOnView` reopens that exact scope and pins the selected resources for
the projection. The worker checks segment membership, physical offset bounds
and field load scope, then returns fields in `ReadHitsOnViewResponse.legacy_results`.
A physical bound counts all inserted rows, including rows later deleted.

Search evaluates visibility and filters at the original snapshot. The trusted
proxy carries only winning coordinates from that search. The offset gather
does not evaluate predicates or visibility again. Bounds checks prevent invalid
access but cannot detect a valid offset copied from a different hit. Reducers
must preserve the association between each score and its source row. This
requires no per-row authentication, worker session or cleanup RPC.

## Ordering and retries

Locations follow flattened NQ order, including stream chunks and advanced
subresults. The proxy assigns a request-local source index before reduction.
A reducer copies the selected row alongside its score. Rank and group operators
preserve row identity, including the element index for element hits. Hybrid
fusion on the physical path combines contributions to the same row and may
keep distinct rows with the same PK. Projection batches group by source and
segment, then scatter back into ranked order, including repeated offsets.

Deploy workers before enabling the new proxy. An older worker can omit locations.
Reject incomplete winners to avoid silently fetching another row by PK. Discard any
partial projections. A lost snapshot or unavailable owner goes through the
existing whole-request QueryView retry policy. Iterator snapshots must not
silently advance.

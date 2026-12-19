# Materializing QueryView Search hits by row offset

The existing PK requery already reuses the Search shard plan, including the
view version, MVCC snapshot and WAL replica. Two physical rows can still share
a primary key in that snapshot. If one supplies the winning score, looking up
the key can return fields from the other.

For Search requests that need a second projection, carry the winning row
through reduction and ranking. Request fields only from workers that produced
selected rows. Segment IDs and row offsets remain internal coordinates. This
change leaves the public Search response unchanged and defines no virtual columns.

The goal is to return fields from the scored row. Comparing end-to-end latency
with PK requery requires measuring the extra bytes and proof verification
alongside any reduction in worker fan-out.

## Lifetime and validation

Use the existing [QueryView lease](../query_view_lease.md). Search releases its
read handles normally. The proxy keeps only the issuing worker, WAL replica,
shard, view version, MVCC, collection and schema for each source. `ReadHitsOnView`
reopens this exact scope and acquires fresh read references for the duration of
the projection. The worker returns projected fields in
`ReadHitsOnViewResponse.legacy_results`. No per-search worker registry, cleanup
RPC or independent TTL is required. The lease can expire during ranking.

A live view binds sealed reads and the growing runtime. Appends and deletes
do not renumber existing growing rows. A rebuilt view may reuse the same IDs,
so each local view incarnation has a private random key. Workers authenticate
each emitted segment ID and offset under this key and the original snapshot.
The native offset gather does not reevaluate visibility. Verify every row before
gathering fields, including projection load scope. Reject a missing segment,
lost view or invalid proof. Never apply offsets against a replacement view.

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

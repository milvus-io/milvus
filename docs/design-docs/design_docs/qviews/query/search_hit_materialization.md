# Materialize Search hits by segment offset

Search workers already retain the source segment and row offset while selecting
their local hits. A QueryView Search that needs fields later can request
`retain_hit_locations`. This proposal carries those locations through reduction
and uses the physical rows that contributed the hits for field reads.

## Placement and output aliases

The public placement expressions are `$seg_id` and `$seg_offset`. A request
such as `$seg_id AS source, $seg_offset AS row_in_segment` asks for two Int64
columns. The binder assigns each virtual projection a request-local output ID
and applies its served name at the output boundary. Worker reduction derives
both values from the winning source: the segment behind `InputIdx` and its
`SegOffset`. The offset identifies the document row, including for element
hits; the element index identifies the match within that row.

The internal locator uses that same winning pair plus worker, snapshot and
pin ownership. Aliasing one or both outputs, omitting them, or requesting
different served names for a placement value must preserve the locator. Public
placement columns grant no read capability. On the pinned path, even when a
later projection reads stored fields, any requested placement values must
describe the originally selected row in final output order. Integrating the
two open features means sharing the winning-source conversion and applying
the projection binder's output IDs and aliases to copies of those values.
The PK-based requery in the projection prototype is an integration point.

See [output projection design](https://github.com/milvus-io/milvus/pull/55688)
and [implementation](https://github.com/milvus-io/milvus/pull/55950).

## Worker ownership

Publish the pin before returning the local Search result, while the task still
owns the sealed read states or growing segment handles. Its token identifies
one worker execution and its snapshot. Bind the collection, shard, View,
schema, MVCC and issued row locations to that token. Validate these bindings
and the field projection before reading. An element hit carries the document
offset alongside its existing element index.

The worker transfers ownership for the winning segments only. Explicit release
closes admission to new reads. Reads already holding a reference finish before
cleanup. Expire abandoned pins at the request deadline, or five minutes after publication when no deadline is available. The QueryView migration lease is independent. Drain pins on worker shutdown.
Pins and physical offsets are process-local, including on clusters using CDC.

## Reduction and reads

Both location columns have one value per returned hit in flattened NQ order.
Each nonempty worker result or stream chunk identifies its pin. Empty hits need
no pin. Bind the responding worker and token to each row before shard reduction.
Apply the winning row selection to the locations at every merge, grouping step,
rerank and page slice. Hybrid sub-results may own different pins. Drop partial
results and their pins on a failed or losing attempt.

At each materialization stage group the selected rows by worker, pin and
segment. Read the projection from the bound resources at those offsets and
scatter the returned fields to their original output slots. Multiple slots can
share one read. Preserve element identity, nulls, dynamic field selection and
the existing output-size accounting. When multiple rows have the same primary
key, the fields come from the physical hit selected by Search. Finish all
stages before releasing the pins, including field reads used for reranking.

Pinned Hybrid Search fuses scores per query vector by (segment ID, row offset).
Element-level fusion also includes the element index. Document-level element
collapse groups elements by physical row. Two rows with the same primary key
can occupy two output slots, each with its own score and stored fields. The
public ID remains the original primary key, including for string keys. The
ranker carries the physical pair through sorting and limits. Read the final
row through a contributing pin issued for that pair in this query.

## View service and client coordination

`ViewQueryService` owns Search, Query, pinned reads and release on both worker
roles. `ReadSearchHits` and `ReleaseSearchHits` run on the same Framework as
`SearchOnView`. Route both to the worker that issued the pin; replanning a
read against a different owner can select a different physical row.

For a pinned Search, the Proxy calls `QueryViewClient.SearchAndMaterialize`.
The client runs a single
retry budget from Search through final projection and releases the pins after
each attempt. The client tracks which physical rows contributed to reduced
and fused results, and projects their fields in final output order. The Proxy supplies its cross-shard reducer, reranker and output
pipeline as a callback. Ordinary Search and Query still use the split Legacy
execution and post-processing entry points. The
QueryViewClient target is one collection Search operation that owns the
attempt from planning through final projection, including stream draining,
fanout, hybrid fusion, offset fetch, pin cleanup and retry. Proxy supplies
bound projections, reranking semantics and response formatting. Migrate the
production path, including batch and streaming, before retiring Legacy.
Changing the generic client alone does not switch the Proxy entry point.

The next wire revision should carry required projections and their earliest
consumer, the participating shard/worker counts (or an unknown estimate),
and which result shapes the client understands. The collection client knows
the resolved channel count and each shard plan lists its selected work nodes;
forward those counts with the execution plan, including after replanning.
A work node can inline all
required fields for small fanout or return pinned locations for an expensive
projection. Each result/chunk must explicitly identify its shape and covered
projections. The client must accept mixed worker choices in one attempt, keep
inline values aligned through reduction, fetch only missing winner fields,
and release every issued pin. Hybrid fusion must retain enough provenance
even for inline rows to group contributions by physical location. Empty
rows and filter-only probes need no pin. Enable adaptive choices only after
both worker shapes, mixed-version negotiation, retry after pin loss and
parity across unary/streaming and ordinary/hybrid execution are verified.
The current opt-in is a migration contract, not the final policy.

## Compatibility and verification

Roll out readers before requesting locations in Proxy. If a required worker
omits locations, release any acquired pins and use the existing retained-plan
PK query. A malformed location vector is an internal protocol error. An
expired or lost pin invalidates that attempt and follows the existing
whole-request retry policy. A new plan must acquire fresh locations.

Exercise ordinary and hybrid Search, chunk boundaries, multiple NQs, repeated
PKs with different fields, element hits, retries, cancellation and mixed
versions. Pause between Search and materialization, replace the View and verify
the fields from the original sealed and growing hits, no PK term evaluation,
and release of every retained resource.

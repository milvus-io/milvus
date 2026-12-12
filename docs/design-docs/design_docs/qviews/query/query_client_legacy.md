# QueryView shard execution

`Client.Legacy()` exposes shard operations to callers with a planned internal request. It shares its router and subscriptions with the public `ViewQueryClient`. This interface remains available for indexed shard statistics, execution primitives and tests. The public frontend and its caller contracts are described in [QueryView query client](query_client.md).

## Shard results

`LegacySearchRequest` carries an internal SearchRequest and an optional fixed barrier. `LegacyQueryRequest` carries the corresponding retrieve request. The client resolves the collection's virtual channels, obtains plans from the primary StreamingNode and dispatches work to the participants named by each plan. Each operation returns reduced worker data and the successful shard plans. Request-level ranking, projection, aggregation and response assembly run in the standalone request graph.

A shard retry clears the previous attempt's results and waits for its workers to finish. For retained requery the client keeps the original plans, selected rows, read schema and per-channel MVCC. A failure that invalidates this selection returns to the enclosing request's recovery scope.

Runtime row statistics use the shard statistics operation. Expression-based `count(*)` runs the Query planner and aggregation under normal Query visibility.

### Partial-update read snapshots

Internal Partial Update uses ordinary Strong planning. The primary WAL returns
Growing and Transform frontiers from one atomically published complete ACK
prefix. The query client records `ReadTs = max(G,T)` for every successful shard, including
empty results, and binds each candidate write channel to that read timestamp.
This is not a maximum assembled from independently sampled executor progress.

Let P be the complete published prefix and R=max(G,T). There is no query-visible
channel mutation in (R,P]: any such mutation would have advanced G or T before
publication. Thus the returned data snapshot is valid at R even when an idle
channel's R is older than the read's begin timestamp. This argument relies on the
paired-prefix publication invariant; arbitrary supplied pairs do not acquire a
CAS proof merely by taking their maximum.

The write path still checks the WAL owner term, recovery-history boundary,
incomplete transactions, conflicting PK versions and collection/channel fences.
PK-history expiry advances the validation floor only to actually forgotten or
omitted writes, not wall-clock age. Equality with that floor is valid; an earlier
read retries. A new CAS reread gets fresh shard results/frontiers. Phase 2 retries
retain their plan; full replanning replaces the results and recorded timestamps.
There is no separate read-certificate RPC or requirement that ReadTs reach a new
local TSO. Iterator's fixed scalar BarrierMVCC remains a distinct contract. See
[query MVCC](query_plan.md#three-distinct-timestamp-contracts).

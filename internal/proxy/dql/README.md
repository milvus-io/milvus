# Proxy DQL tasks

`SearchTask` and `QueryTask` adapt Milvus RPC requests to the standalone
[ViewQueryClient](../../../docs/design-docs/design_docs/qviews/query/query_client.md).
The Proxy owns admission, API validation, request timing, access logs, usage
reports, Prometheus metrics and feature tracking. The client owns schema binding,
compilation, execution, recovery and result formatting.

## Request flow

1. The Proxy constructs a task with `NewSearchTask`, `NewHybridSearchTask` or
   `NewQueryTask`. `PreExecute` checks the external envelope and unpacks options
   into `queryclient.SearchRequest` or `queryclient.QueryRequest`. A hybrid
   request retains its list of paths even when the list has one item.
2. `Run` installs `RetryHooks.WrapAttempt` and calls the client. Each attempt
   gets a fresh task ID and completion condition on `scheduler.DqQueue`.
   The request goroutine handles readiness and retry backoff outside the queue.
3. The admitted attempt binds the read, compiles its
   [execution DAG](../../../docs/design-docs/design_docs/qviews/query/query_dag.md),
   runs it and decodes the response. Search-by-PK lookup, retained field fetch,
   highlighting, distance reference lookup and percentile rescans run inside
   this admission. Only a new top-level attempt enters the queue again.
4. The Proxy observes compilation and execution through request callbacks.
   `QueryTask` calls `querymeter.SplitReadBytes` with the merged read usage
   and returned bytes. Search and HybridSearch share one request-scoped
   `SearchUsage` across ANN attempts and secondary reads. The Proxy reports
   usage once on success using the winning schema.

`ExecuteDQL` uses the same Search path for each item. Batch admission, error
isolation and response byte limits stay in the Proxy. `ExplainSearch` validates
and unpacks the envelope and calls the client's plan-only compiler directly,
without queue admission or search execution.

## Related reads

| Caller | Read contract |
| --- | --- |
| `GetStatisticsTask` | Runs on `DdQueue`. Calls `ViewQueryClient.Statistics` for loaded partitions and combines the count with metadata counts for unloaded partitions. |
| `GetCollectionStatisticsTask` and `GetPartitionStatisticsTask` | Run on `DdQueue` and call the corresponding MixCoord RPCs. |
| Complex Delete | Calls `ViewQueryClient.Query` with `DeleteRead` and `RequireComplete` before scheduling any writes. A truncated shard fails the read even when it returned no rows. |
| Partial or AutoID Upsert | Calls `Query` with `UpsertRead`, validates the read schema against the write, and uses `taskmodel.RunDMLReadRetry` to release the DML slot during waits. Partial updates use the winning channel snapshots for CAS. |

## Integration

`internal/distributed/proxy/query_view_client.go` constructs the client and
installs it on the Proxy. `StandaloneQueryClient` obtains it from the host's
`ViewQueryClient()` method. The shared `taskmodel.TaskNode` contract stays
independent of concrete task and scheduler types. Neither `dql` nor the client
imports the Proxy root. The client and `internal/util/searchutil/agg` also
remain independent of every Proxy subpackage.

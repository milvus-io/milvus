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
2. `Run` installs a per-request `queryclient.AdmissionFunc`. Readiness and
   backoff run on the request goroutine. Each `AcquireAttempt` gets a fresh
   task ID and completion condition on `scheduler.DqQueue`. The client may
   restart for AutoLoad, a non-iterator view refresh or an inconsistent
   retained read.
3. The admitted task binds metadata, compiles a logical graph and runs
   `plan.Optimize` and `plan.Lower`. One admission includes the entire
   [execution DAG](../../../docs/design-docs/design_docs/qviews/query/query_dag.md),
   including PK lookup, optional fallback and recall, retained field reads,
   highlighting, distance reference lookup and percentile rescans.
4. `SearchObserver.OnReport` runs before admission ends. It updates the
   fallback, insufficient-result and recall counters once per logical read,
   including when a view refresh interrupts an extra scan. A failed fallback
   counts as a retry. Only a completed fallback with a short result counts
   as insufficient. The queue task sees the compact ANN page for metrics.
   The outer task receives the logical result with NULL positions restored.
   An all-NULL PK lookup has no physical ANN page.
5. The Proxy records parse and reduce latency, sparse-vector statistics,
   feature usage and actual consistency through the read observers.
   `QueryTask` calls `querymeter.SplitReadBytes` with the merged read usage
   and returned bytes. Search and HybridSearch share one request-scoped
   `SearchUsage` across ANN scans and secondary reads. The Proxy reports
   usage once on success using the winning schema.

`ExecuteDQL` uses the same Search path for each item. Batch admission, error
isolation and response byte limits stay in the Proxy. `ExplainSearch` validates
and unpacks the envelope and runs the single-path frontend and optimizer
without queue admission, timestamp allocation or search execution.

## Related reads

| Caller | Read contract |
| --- | --- |
| `GetStatisticsTask` | Runs on `DdQueue`. Calls `ViewQueryClient.Statistics` for loaded partitions and combines the count with metadata counts for unloaded partitions. |
| `GetCollectionStatisticsTask` and `GetPartitionStatisticsTask` | Run on `DdQueue` and call the corresponding MixCoord RPCs. |
| Complex Delete | Calls `ViewQueryClient.Query` with `DeleteRead` and `RequireComplete` before scheduling any writes. Each complete shard reports retrieve count, remote bytes and total bytes. Truncation fails the read even on an empty shard. |
| Partial or AutoID Upsert | Calls `Query` with `UpsertRead`, validates the read schema against the write, and uses `dmlSlotAdmission` with `taskmodel.RunDMLReadRetry` to release the DML slot during waits and reacquire it per attempt. Partial updates use the winning channel snapshots for CAS. |

## Integration

The five client layers are `dag` for scheduling, `frame` for data contracts
and reports, `nodes` for operators, `plan` for optimization and lowering, and
`queryclient` for the public API, read policy and scanner. Only the outer
layer calls the host's `Admission`. A request can override the client default.
Standalone callers use direct execution when neither supplies one.

`internal/distributed/proxy/query_view_client.go` constructs the client and
installs it on the Proxy. `StandaloneQueryClient` obtains it from the host's
`ViewQueryClient()` method. The shared `taskmodel.TaskNode` contract stays
independent of concrete task and scheduler types. Neither `dql` nor the client
imports the Proxy root. The client and `internal/util/searchutil/agg` also
remain independent of every Proxy subpackage.

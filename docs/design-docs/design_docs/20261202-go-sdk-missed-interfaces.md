# MEP: Implement Missed Go SDK Facade Interfaces

- **Created:** 2026-12-02
- **Author(s):** @yhmo
- **Status:** In Progress
- **Component:** SDK
- **Related Issues:** #56297
- **Implemented by:** #56298

## Summary

The Go SDK (`client/v3/milvusclient`) is missing several facade interfaces that
the pymilvus, Java and C++ SDKs already expose. Parity gap documents
(`go_cpp_master_gaps`, `go_java_master_gaps`, `go_pymilvus_master_gaps`) list
the missing APIs, parameters and outputs. This MEP tracks implementing the
missing client facades as a batch. Each interface is a thin wrapper over an
existing Milvus server RPC — no server behavior changes.

The first batch adds `FlushAll` and `GetFlushAllState`.

## Motivation

Milvus users writing Go cannot express operations that are first-class in the
other SDKs, forcing workarounds:

- `FlushAll` / `GetFlushAllState`: flush every collection in a database and wait
  for completion. Go callers previously had to loop over `ListCollections` +
  `Flush` per collection, losing the single server-side flush-all timestamp.

Implementing these closes the facade gap without touching the server.

## Public Interfaces

### Go SDK APIs (first batch)

```go
// FlushAllOption configures Client.FlushAll.
type FlushAllOption interface {
    Request() *milvuspb.FlushAllRequest
    CheckInterval() time.Duration
}

// NewFlushAllOption returns an option that flushes all data in the current
// database. The returned FlushAllTask polls the flush-all state every
// CheckInterval (default 5s, matching pymilvus / Java / C++).
func NewFlushAllOption() *flushAllOption

// FlushAll flushes all data in the current database and returns a task that
// can be awaited until the server reports everything flushed.
func (c *Client) FlushAll(ctx context.Context, option FlushAllOption, callOptions ...grpc.CallOption) (*FlushAllTask, error)

// FlushAllTask tracks a flush-all issued by Client.FlushAll.
type FlushAllTask struct { /* flushAllTs, interval, client */ }
func (t *FlushAllTask) Await(ctx context.Context) error  // poll GetFlushAllState until flushed
func (t *FlushAllTask) GetFlushAllTs() uint64

// GetFlushAllStateOption configures Client.GetFlushAllState.
type GetFlushAllStateOption interface {
    Request() *milvuspb.GetFlushAllStateRequest
}
func NewGetFlushAllStateOption(flushAllTs uint64) *getFlushAllStateOption

// GetFlushAllState reports whether the flush-all issued at flushAllTs has
// completed.
func (c *Client) GetFlushAllState(ctx context.Context, option GetFlushAllStateOption, callOptions ...grpc.CallOption) (bool, error)
```

```go
// GetCompactionPlansOption / ListCompactionTasksOption, matching pymilvus.
func NewGetCompactionPlansOption(compactionID int64) *getCompactionPlansOption
func NewListCompactionTasksOption(collectionName string) *listCompactionTasksOption

// GetCompactionPlans returns the compaction plans for a compaction job.
func (c *Client) GetCompactionPlans(ctx context.Context, option GetCompactionPlansOption, callOptions ...grpc.CallOption) (*entity.CompactionPlans, error)

// ListCompactionTasks returns the compaction tasks for a collection.
func (c *Client) ListCompactionTasks(ctx context.Context, option ListCompactionTasksOption, callOptions ...grpc.CallOption) (*entity.CompactionPlans, error)

// entity.CompactionPlans mirrors the pymilvus / C++ CompactionPlans result.
type CompactionPlans struct {
    CompactionID   int64
    CollectionName string
    State          CompactionState
    Plans          []*CompactionPlan
}
```

Both wrap the server's `GetCompactionStateWithPlans` RPC (the current proto has no
`GetCompactionPlans` / `ListCompactionTasks` RPC), matching pymilvus which
implements `get_compaction_plans` / `list_compaction_tasks` the same way.

All interfaces listed in issue #56297 are now implemented; no remaining follow-ups from the batch.

## Design Details

- **Option pattern.** Each new facade follows the SDK's `XxxOption` interface +
  `NewXxxOption` + typed result convention, so request building stays decoupled
  from transport and remains testable without a server.
- **Task handle.** `FlushAll` returns a `FlushAllTask` (mirroring the existing
  `FlushTask` / `LoadTask`) instead of blocking, which is the SDK's language-
  typical shape. `Await` polls `GetFlushAllState` every `CheckInterval`
  (default 5s, matching the other SDKs' wait loops) and honors a context
  deadline.
- **Database routing.** The request carries the current database via the
  (deprecated) `DbName` field, matching pymilvus / Java / C++ which set it
  explicitly, and the client's `dbname` metadata header is always sent. Note the
  modern server flushes at cluster level and the proto marks the per-db fields
  deprecated.
- **Retry policy.** `FlushAll` / `GetFlushAllState` go through the standard
  client retry policy (the unified `RetryInterceptor`), matching pymilvus /
  Java / C++ which wrap these RPCs with their retry decorators. No special
  backoff is applied (unlike the 1s pacing used for per-collection `Flush`).

## Compatibility, Deprecation, and Migration Plan

- Additive client-surface APIs only. No existing signatures change, no
  deprecations.
- No server-side or wire change; existing `FlushAll` / `GetFlushAllState` RPCs
  are reused.

## Implementation Status

- [x] `Client.FlushAll` + `FlushAllTask` + `Client.GetFlushAllState` (PR #56298)
- [x] `Client.Optimize` + `OptimizeTask` + `OptimizeResult` (PR #56298)
- [x] `Client.GetCompactionPlans` + `Client.ListCompactionTasks` (PR #56298)
- [x] `Client.AlterCollectionFunction` (PR #56298)
- [x] `Client.UpdateUser` (PR #56298)
- [x] `Client.ListQuerySegments` (PR #56298)
- [x] `Client.DropCollectionFieldProperties` (PR #56298)
- [x] `Client.BatchDescribeCollections` (PR #56298)
- [x] `Client.TransferNode` (PR #56298)

## Test Plan

### Unit Tests

- `TestFlushAll`: success (task carries the flush-all ts; `Await` polls until
  `GetFlushAllState` reports flushed) and RPC failure.
- `TestGetFlushAllState`: flushed / not-flushed / RPC failure.

### Integration Tests

- E2E (`tests/go_client/testcases`), verified against a live standalone server:
  - `TestOptimize`: insert, index, load, `Optimize` ("2GB"), assert result,
    `GetCompactionPlans`, `ListCompactionTasks`.
  - `TestListQuerySegments`: insert, flush, index, load, `ListQuerySegments`.
  - `TestBatchDescribeCollections`: batch describe two collections; missing
    collection errors.
  - `TestUpdateUser`: create user, `UpdateUser` description, assert described.
  - `TestAlterCollectionFunction`: BM25 alter surfaces the server error (the CI
    server has no embedding provider, so BMP alter is not e2e-tested).
  - `TestDropCollectionFieldProperties`: set then drop `mmap.enabled` on the
    vector field.

`FlushAll` / `GetFlushAllState` are covered by the unit tests and the design
note below; no dedicated e2e, because the current server flushes at cluster
level and ignores the deprecated per-db request fields.

## Rejected Alternatives

- **Blocking `FlushAll`** (pymilvus `flush_all` blocks, Java/C++ block): Go
  would diverge from its `FlushTask`/`LoadTask` task-handle idiom; a
  `FlushAllTask.Await` keeps both a non-blocking trigger and an explicit wait.

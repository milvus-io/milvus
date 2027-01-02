# MEP: Go SDK ExecuteDQL — Typed Batch DQL Requests

- **Created:** 2026-12-30
- **Author(s):** @yhmo
- **Status:** In Progress
- **Component:** SDK
- **Related Issues:** #41791 (feature), server `#55472`, proto `milvus-proto#701`
- **Implemented by:** (this PR)

## Summary

Milvus exposes the extensible `ExecuteDQL` RPC (`milvus-proto#701`, server
`milvus#55472`) so callers can run an ordered batch of independent read-only
DQL operations — across collections and databases — in a single RPC with shared
concurrency and execution-budget controls. The Go SDK (`client/v3/milvusclient`)
currently exposes only the raw gRPC stub (`client.GetService().ExecuteDQL`);
callers have no typed batch entry point.

This change adds a first-class `Client.ExecuteDQL` API that reuses the existing
`*searchOption` (the type behind `NewSearchOption`) as the per-item request
model, so a single search option works identically in `Client.Search` and inside
an `ExecuteDQL` batch. Server v1 `ExecuteDQL` accepts one `SearchRequest` per
item, so `SearchOption` is the only supported `DQLRequest` today.

## Public Interfaces

```go
// client/milvusclient/execute_dql.go

// DQLRequest is a single typed, read-only DQL operation in an ExecuteDQL batch.
type DQLRequest interface {
    SearchOption
    DatabaseName() string // per-request db override; "" resolves to the client db
}

// DQLResult is the per-item outcome of an ExecuteDQL batch.
type DQLResult struct {
    Result []ResultSet // parsed search result; nil when Err is set
    Err    error       // per-item error; the batch call itself still succeeds
}

type ExecuteDQLOption interface{ /* private */ }

func WithExecuteDQLMaxConcurrency(maxConcurrency uint32) ExecuteDQLOption
func WithExecuteDQLTimeout(timeout time.Duration) ExecuteDQLOption
func WithExecuteDQLCallOptions(callOptions ...grpc.CallOption) ExecuteDQLOption

func (c *Client) ExecuteDQL(ctx context.Context, requests []DQLRequest, opts ...ExecuteDQLOption) ([]DQLResult, error)

// client/milvusclient/read_options.go (additive)
func (opt *searchOption) WithDatabaseName(dbName string) *searchOption
func (opt *searchOption) DatabaseName() string
```

`Client.Search` also honors `WithDatabaseName` so the same option carries the
same meaning in single and batch execution.

## Semantics

- **Ordered batch, one RPC.** `ExecuteDQLRequest{requests, max_concurrency,
  timeout_ms}` is built from the typed options and sent once. The batch is never
  resent after the server returns a response (outer failures propagate without
  replay). Per-item `DQLResult.Status` is authoritative and does not fail the
  batch.
- **Per-item error model.** A failed item yields `DQLResult{Err}` at its
  position; valid siblings are returned normally. `DQLResult.Result` is parsed
  with the existing `handleSearchResult`, so aggregation, group-by, and
  element-level search outputs behave exactly like `Client.Search`.
- **Database resolution.** Item `db_name` > client current database > server
  default. Distinct `(db, collection)` targets have their schema fetched once
  (deduplicated) and used to parse results and derive guarantee timestamps;
  fetches run concurrently with a bounded width (4) so a large batch does not
  fan out unbounded `DescribeCollection` calls.
- **Timeout mapping.** `timeout_ms` is the server-side shared execution budget:
  positive `time.Duration` maps to `max(1, milliseconds)`, `0` maps to `0`,
  omitting the option leaves the field unset. It is intentionally not a client
  deadline, so completed items and per-item timeout statuses are still
  delivered.
- **Batch validation.** An empty request slice, a negative timeout, or a
  per-item option build error fails fast locally as a parameter-invalid error
  (`merr` code 1100) and no RPC is sent.
- **Telemetry.** A batch that fails at the outer level, or whose items fail,
  is recorded as a failed operation; the collection label is the single
  collection name or the `batch` placeholder for multi-collection batches.

## Compatibility

- Additive public API. `Client.Search`, `Client.Query`, ORM and iterator paths
  are unchanged; `searchOption` only gains an optional db field defaulting to
  the current behavior.
- Against proxies without `ExecuteDQL`, the call surfaces gRPC `UNIMPLEMENTED`
  (not retried).
- The server v1 protocol supports only `SearchRequest` per item; `QueryRequest`
  / `HybridSearchRequest` batch items are future extensions of the same
  `DQLRequest` interface.

## Verification

- Unit/mocked tests cover: ordered multi-item success, per-item error
  isolation, db override, `max_concurrency`/`timeout_ms` mapping (including the
  unset, zero, positive and negative-rejection cases), result-count mismatch,
  outer error propagation, and the batch-not-replayed guarantee.
- Lint: `gofumpt`, `gci`, `golangci-lint` (`client/.golangci.yml`).
- Full `client/` unit suite (`-tags dynamic,test -gcflags="all=-N -l"`).

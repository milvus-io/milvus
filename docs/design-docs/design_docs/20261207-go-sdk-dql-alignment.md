# MEP: Go SDK DQL Alignment — Highlighter, Guarantee Timestamp, and Param Parity

- **Created:** 2026-12-07
- **Author(s):** @yhmo
- **Status:** In Progress
- **Component:** SDK
- **Related Issues:** #56297 (follow-up batch)
- **Implemented by:** (this PR)

## Summary

The Go SDK (`client/v3/milvusclient`) closes the remaining high-frequency
DQL/DML parity gaps with pymilvus / Java / C++ listed in the master-snapshot gap
reports (`go_cpp_master_gaps`, `go_java_master_gaps`, `go_pymilvus_master_gaps`).
This batch covers search/hybrid-search/query inputs and outputs that are already
on the wire and need no server behavior change:

- **Highlighter** input (`common.Highlighter` on `SearchRequest`) and output
  (`SearchResultData.highlight_results`) for standalone and hybrid search.
- **Guarantee timestamp** override honored under customized consistency.
- **Search**: `round_decimal` (incl. hybrid legs), standalone `timezone` and
  `order_by_fields`.
- **Query**: `timezone`, `ignore_growing`, `group_by_fields` params.
- **Outputs**: `SessionTs` exposed on `ResultSet` for search / hybrid / query.
- **BulkImport**: plural `objectUrls`, `dbName`, and the Zilliz Cloud volume /
  project-database fields (`volumeName`, `dataPaths`, `projectId`, `regionId`,
  `token`).

Cost / ScannedRemoteBytes / CacheHitRatio outputs are intentionally **not**
implemented: the `milvus-proto` wire messages carry no such fields in any
current version (server tracks the bytes internally for observability but never
serializes them to the client), so that gap requires a milvus-proto + server
change first. It stays a documented proto-level follow-up.

## Public Interfaces

### Highlighter

```go
// client/entity/highlighter.go
type HighlightType commonpb.HighlightType // Lexical=0, Semantic=1

// Two distinct types, mirroring pymilvus's LexicalHighlighter / SemanticHighlighter
// and the Java builders (each type exposes only its own parameters; pre/post tags
// are shared):
type Highlighter interface {
    ProtoMessage() (*commonpb.Highlighter, error)
}

type LexicalHighlighter struct{ /* ... */ }
func NewLexicalHighlighter() *LexicalHighlighter
func (h *LexicalHighlighter) WithPreTags(...string) *LexicalHighlighter
func (h *LexicalHighlighter) WithPostTags(...string) *LexicalHighlighter
func (h *LexicalHighlighter) WithFragmentOffset(int) *LexicalHighlighter
func (h *LexicalHighlighter) WithFragmentSize(int) *LexicalHighlighter
func (h *LexicalHighlighter) WithNumOfFragments(int) *LexicalHighlighter
func (h *LexicalHighlighter) WithHighlightSearchText(bool) *LexicalHighlighter
func (h *LexicalHighlighter) WithHighlightQuery(field, text, queryType string) *LexicalHighlighter // accumulates
func (h *LexicalHighlighter) WithParam(key string, value any) *LexicalHighlighter                  // escape hatch
func (h *LexicalHighlighter) ProtoMessage() (*commonpb.Highlighter, error)

type SemanticHighlighter struct{ /* ... */ }
func NewSemanticHighlighter(queries, inputFields []string) *SemanticHighlighter
func (h *SemanticHighlighter) WithQueries(...string) *SemanticHighlighter
func (h *SemanticHighlighter) WithInputFields(...string) *SemanticHighlighter
func (h *SemanticHighlighter) WithPreTags(...string) *SemanticHighlighter
func (h *SemanticHighlighter) WithPostTags(...string) *SemanticHighlighter
func (h *SemanticHighlighter) WithThreshold(float64) *SemanticHighlighter
func (h *SemanticHighlighter) WithHighlightOnly(bool) *SemanticHighlighter
func (h *SemanticHighlighter) WithModelDeploymentID(string) *SemanticHighlighter
func (h *SemanticHighlighter) WithMaxClientBatchSize(int) *SemanticHighlighter
func (h *SemanticHighlighter) WithParam(key string, value any) *SemanticHighlighter // escape hatch
func (h *SemanticHighlighter) ProtoMessage() (*commonpb.Highlighter, error)

// ResultSet gains:
type HighlightResult struct {
    FieldName string
    Datas     []*HighlightData // one per hit (row)
}
type HighlightData struct {
    Fragments []string
    Scores    []float32
}
```

Params are sent as `KeyValuePair` with JSON-encoded values (HTML escaping
disabled, matching pymilvus `json.dumps`). The server decodes them in
`internal/proxy/dql/highlighter.go`.

### DQL options

```go
// Search + search iterator (standalone):
WithRoundDecimal(n int)          // default -1
WithTimezone(tz string)          // IANA ID, default collection timezone
WithOrderByFields("f:desc", ...) // search hits ordering
WithHighlighter(h *entity.Highlighter) // standalone search only
// (no WithGuaranteeTimestamp: deprecated in Java/C++, pymilvus keeps it but
//  does not encourage direct setting; the client derives it from consistency)

// Hybrid search legs (AnnRequest):
WithRoundDecimal(n int)          // default -1
// (no WithTimezone / WithOrderByFields / WithHighlighter: the server reads
//  timezone from the hybrid main request params only, and order_by is
//  rejected / not propagated on the hybrid path, so these would be silent
//  no-ops or errors on a leg)

// Query / Get:
WithTimezone(tz string)
WithIgnoreGrowing(bool)          // default false
WithGroupByFields("category", ...)
WithGuaranteeTimestamp(ts uint64)
```

The caller's search limit is passed through untouched (no injected default):
the server validates the `[1, 16384]` range, and the Go SDK's e2e suite pins
that invalid limits surface the server error. Query output fields are likewise
intentionally not defaulted to `["*"]`: the established Go SDK semantics (and
its e2e suite) treat an unset output-fields as "return the primary key only",
so overriding it would be a breaking behavior change.

### BulkImport

```go
type BulkImportOption struct {
    // new fields
    DbName     string     `json:"dbName,omitempty"`
    ObjectUrls [][]string `json:"objectUrls,omitempty"` // plural, preferred
    VolumeName string     `json:"volumeName,omitempty"`
    DataPaths  [][]string `json:"dataPaths,omitempty"`
    ProjectID  string     `json:"projectId,omitempty"`
    RegionID   string     `json:"regionId,omitempty"`
    Token      string     `json:"token,omitempty"`
    // ObjectURL stays for backward compatibility (deprecated)
}
func (opt *BulkImportOption) WithDbName(string) *BulkImportOption
func (opt *BulkImportOption) WithObjectUrls(...[]string) *BulkImportOption
func (opt *BulkImportOption) WithVolumeSource(name string, paths ...[]string) *BulkImportOption
func (opt *BulkImportOption) WithProjectDatabase(projectID, regionID string) *BulkImportOption
func (opt *BulkImportOption) WithToken(string) *BulkImportOption
func NewCloudBulkImportOptionV2(uri, collectionName, apiKey string, objectUrls [][]string, clusterID, accessKey, secretKey string) *BulkImportOption
```

## Design Details

- **Guarantee timestamp — not exposed.** Java and C++ mark the guarantee
  timestamp deprecated in favor of consistency levels (C++ `SetGuaranteeTimestamp`
  is `@deprecated` "not used anymore"), and pymilvus retains the kwarg but does
  not encourage direct setting. The Go SDK aligns by **not** providing
  `WithGuaranteeTimestamp`: `Client.Search/Query/HybridSearch` keep deriving
  `req.GuaranteeTimestamp` from the consistency level / collection cache
  (`guaranteeTimestamp` helper), which is unchanged. Search iterators pin the
  server's own `session_ts` snapshot for every page, matching the Java and C++
  internals.
- **Highlight scope.** The server returns one `HighlightResult` per field,
  with `Datas` indexed across the hits of all queries in the response. The
  result handler slices `Datas` to each query's `[offset, offset+rc)` range and
  `ResultSet.Slice` re-slices rows, so per-query result sets stay row-aligned.
- **Standalone-search-only inputs.** `WithHighlighter`, `WithTimezone` and
  `WithOrderByFields` are exposed on standalone search (and the search
  iterator) only, mirroring how the server actually reads them:
  `convertHybridSearch` does not copy `Highlighter` into the sub-search, the
  proxy resolves `timezone` from the hybrid main request params only
  (`task_search.go`), and `order_by` is rejected for hybrid search
  (`"order_by is not supported for hybrid search"`) and otherwise comes from
  the main params. `round_decimal` is parsed per sub-search
  (`parseSearchInfo(subReq.GetSearchParams())`), so it stays available on
  hybrid legs. Hybrid highlighter / timezone / order_by are server-side
  follow-ups.
- **Default limit.** Not applied: the caller's search `topk` is passed through
  untouched and the server validates the `[1, 16384]` range. Injecting a
  default of 10 would mask invalid limits (`-1` / `0`) that the e2e suite
  (`TestSearchInvalidTopK`) pins as server errors.
- **No server change.** Every parameter maps onto an existing server-parseable
  key (`timezone`, `ignore_growing`, `group_by_fields`, `order_by_fields`,
  `round_decimal`) verified against `internal/proxy/dql/task_search.go` and
  `task_query.go`.

## Compatibility, Deprecation, and Migration Plan

- Additive client-surface APIs only; no existing signatures change.
- `BulkImportOption.ObjectURL` is kept and documented as deprecated in favor of
  the plural `ObjectUrls`.
- No wire or server change.

## Implementation Status

- [x] `entity.Highlighter` + standalone-search input + `ResultSet.HighlightResults` output
- [x] Guarantee timestamp: kept as consistency-derived default (no `WithGuaranteeTimestamp`, aligning with Java/C++ deprecation)
- [x] Search: `round_decimal` (incl. hybrid legs), standalone `timezone`,
  standalone `order_by_fields`
- [x] Query: `timezone`, `ignore_growing`, `group_by_fields`
- [x] `ResultSet.SessionTs` output
- [x] BulkImport cloud fields (objectUrls / dbName / volume / project / token)

## Test Plan

- `TestNewDQLParams`: search params (round_decimal/timezone/order_by/limit
  passthrough), lexical + semantic highlighter wire encoding (typed helpers +
  WithParam), query params.
- `TestLexicalHighlighterTypedHelpers` / `TestSemanticHighlighterTypedHelpers`:
  typed setter wire encoding.
- `TestSearchHighlightAndSessionTs`: mocked search returns highlight + session
  ts; asserts `ResultSet.HighlightResults` rows and `Slice` carry-over.
- `TestSearchHighlightMultiQuery`: `NumQueries>1` response; asserts the
  cumulative-offset highlight slicing per query.
- `TestNextPinsSessionTs`: iterator pages pin the server session snapshot.
- `TestQuerySessionTs`: mocked query returns session ts.
- `TestBulkImportCloudOptions`: JSON contract for the new cloud fields.

Full `client/` suite + lint green.

## Rejected Alternatives

- **Exposing cost outputs now.** The go-api wire proto has no
  `Cost`/`ScannedRemoteBytes`/`CacheHitRatio` fields (verified against every
  published go-api version and upstream `milvus-proto` master); implementing
  them requires a proto + server change and is tracked as a follow-up.
- **Changing `ListCollections` to return shard counts.** Would break the public
  `[]string` signature; deferred pending a deprecation cycle.
- **Defaulting query/get output fields to `["*"]`.** The Go SDK deliberately
  sends empty output fields (server returns the primary key only); its e2e
  suite pins that behavior. Overriding to `["*"]` would be a breaking behavior
  change, so it was dropped from the batch.
- **Defaulting the search limit to 10.** The Go SDK passes the caller's `topk`
  through untouched; its e2e suite (`TestSearchInvalidTopK`) pins that invalid
  limits (`-1` / `0`) surface the server's `[1, 16384]` validation error.
  Injecting a default masks that contract, so it was dropped from the batch.

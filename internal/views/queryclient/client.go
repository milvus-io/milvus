// Package queryclient coordinates two-phase QueryView reads and shard retries.
package queryclient

import (
	"context"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/searchutil/optimizers"
	"github.com/milvus-io/milvus/internal/views/queryclient/reranker"
	"github.com/milvus-io/milvus/internal/views/queryclient/resolver"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

// Config holds configuration for the ViewQueryClient.
type Config struct {
	// SelectionConfig is sampled once per shard. Nil keeps uniform selection.
	SelectionConfig func() SelectionConfig
	// QueryHook is initialized and owned by the hosting process.
	QueryHook optimizers.QueryHook
	// LoadInfoClient confirms current load intent when no usable View exists.
	LoadInfoClient LoadInfoClient
	MaxRetries     int // Maximum per-shard execution attempts; zero defaults to 4.
	// CircuitBreaker can be shared by multiple clients in the same Proxy.
	CircuitBreaker *CircuitBreaker
}

// Client exposes QueryView query client domains.
type Client interface {
	Close()
	Legacy() LegacyClient
}

// LegacyClient returns batch results or the final ReduceStream.
// Errors are business merr errors; ViewError and StreamingError remain internal.
type LegacyClient interface {
	// Statistics uses the outer BarrierMVCC; zero selects ordinary Strong sampling.
	Statistics(ctx context.Context, collectionID int64, req *viewpb.StatisticsRequest, barrierMVCC uint64) (int64, error)

	Search(ctx context.Context, req *LegacySearchRequest) (*LegacySearchResult, error)
	Query(ctx context.Context, req *LegacyQueryRequest) (*LegacyQueryResult, error)
	MaxRetries() int
}

// New shares one WAL router between planning and execution. The host owns
// both transports and the shard resolver. Each client has independent LB state.
func New(cfg Config, sn StreamingNodeTransport, qn QueryNodeTransport, shards resolver.ShardResolver) Client {
	return &legacyOnlyClient{legacy: newLegacyClient(cfg, sn, qn, shards)}
}

// ViewQueryClient executes queries using the two-phase query process.
//
// Execution stages: Plan → Search → [RerankQuery] → [Rerank] → [Requery] → Render
//
// It provides separate entry points for Search and Query, both orchestrating
// Plan + Search across all shards with streaming reduce and shard-level retry.
// Public query methods return business merr errors; protocol errors remain internal.
// Reranking is handled internally via the reranker.Builder injected at construction time.
// It applies to both single search (e.g., decay, model-based rerank) and HybridSearch
// (e.g., RRF/weighted across multiple sub-searches).
type ViewQueryClient interface {
	Close()
	// Legacy returns the raw legacy execution domain used by Proxy's existing pipelines.
	Legacy() LegacyClient

	// Search executes a vector search with optional reranking.
	// Single Search: Req.IsAdvanced=false, may still have reranking (e.g., decay, model-based).
	// HybridSearch: Req.IsAdvanced=true with SubReqs, typically requires reranking (RRF/weighted).
	Search(ctx context.Context, req *SearchRequest) (*SearchResult, error)

	// Query executes a single expression-based retrieve.
	Query(ctx context.Context, req *QueryRequest) (*QueryResult, error)
}

// SearchRequest wraps an internal search request with orchestration metadata.
// For HybridSearch, Req.IsAdvanced=true and Req.SubReqs contains the sub-searches.
// For single search, Req.IsAdvanced=false.
//
// Metadata fields (OutputFieldNames, RankParams, FunctionScore, OrderByFields)
// are populated by the Proxy from the API-level request and collection schema.
type SearchRequest struct {
	Req *internalpb.SearchRequest
	// MVCC optionally supplies fixed executor read frontiers across retries.
	MVCC *viewpb.QueryPlanMVCC
	// BarrierMVCC fixes a scalar snapshot and actively establishes WAL coverage.
	// Mutually exclusive with MVCC. Zero preserves ordinary consistency sampling.
	BarrierMVCC uint64

	// OutputFieldNames are the user-requested output field names,
	// resolved from Req.OutputFieldsId by the Proxy using the collection schema.
	OutputFieldNames []string

	// RankParams from HybridSearch API (legacy rank params).
	// Used by the reranker builder to construct the appropriate reranker.
	RankParams []*commonpb.KeyValuePair

	// FunctionScore from the search request schema.
	// Used for score-function-based reranking.
	FunctionScore *schemapb.FunctionScore

	// OrderByFields parsed from the search request.
	// When non-empty, results are sorted by these fields instead of by score.
	OrderByFields []reranker.OrderByField
}

// SearchResult contains the final search result after reduce and optional reranking.
type SearchResult struct {
	Results *internalpb.SearchResults
}

// QueryRequest wraps an internal retrieve request with orchestration metadata.
type QueryRequest struct {
	Req *internalpb.RetrieveRequest
	// MVCC optionally supplies fixed executor read frontiers across retries.
	MVCC *viewpb.QueryPlanMVCC
	// BarrierMVCC fixes a scalar snapshot and actively establishes WAL coverage.
	// Mutually exclusive with MVCC. Zero preserves ordinary consistency sampling.
	BarrierMVCC uint64

	// OutputFieldNames are the user-requested output field names,
	// resolved from Req.OutputFieldsId by the Proxy using the collection schema.
	OutputFieldNames []string
}

// QueryResult contains the final retrieve result after reduce.
type QueryResult struct {
	Results *internalpb.RetrieveResults
}

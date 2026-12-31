package queryclient

import (
	"context"

	queryreducestream "github.com/milvus-io/milvus/internal/util/queryutil/reduce_stream"
	searchreducestream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/views/queryclient/ha"
	"github.com/milvus-io/milvus/internal/views/queryclient/routing"
	"github.com/milvus-io/milvus/internal/views/queryclient/wal"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

// StreamingNodeTransport exposes discovery and one fail-fast RPC per WAL assignment.
type (
	StreamingNodeTransport = wal.Transport
	SelectionConfig        = ha.SelectionConfig
	CircuitBreaker         = routing.CircuitBreaker
	CircuitBreakerConfig   = routing.CircuitBreakerConfig
)

func NewCircuitBreaker(cfg CircuitBreakerConfig) *CircuitBreaker {
	return routing.NewCircuitBreaker(cfg)
}

// SearchHitClient addresses the worker that returned the selected rows.
type SearchHitClient[T any] interface {
	ReadHitsOnView(context.Context, T, *viewpb.ReadHitsOnViewRequest) (*viewpb.ReadHitsOnViewResponse, error)
}

// QueryNodeTransport dispatches once to an explicit QueryNode. Missing sessions
// carry a NodeSessionUnavailable with the picker revision captured for dispatch.
type QueryNodeTransport interface {
	// UnavailableNodes returns a snapshot and signals membership or readiness changes.
	UnavailableNodes() ([]int64, <-chan struct{})
	SearchHitClient[int64]
	StatisticsOnView(ctx context.Context, nodeID int64, req *viewpb.StatisticsOnViewRequest) (*viewpb.StatisticsOnViewResponse, error)

	SearchOnView(ctx context.Context, nodeID int64, req *viewpb.SearchOnViewRequest) (*viewpb.SearchOnViewResponse, error)
	SearchOnViewStream(ctx context.Context, nodeID int64, req *viewpb.SearchOnViewRequest) (searchreducestream.ReduceStream, error)
	QueryOnView(ctx context.Context, nodeID int64, req *viewpb.QueryOnViewRequest) (*viewpb.QueryOnViewResponse, error)
	QueryOnViewStream(ctx context.Context, nodeID int64, req *viewpb.QueryOnViewRequest) (queryreducestream.ReduceStream, error)
}

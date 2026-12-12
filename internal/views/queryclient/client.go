package queryclient

import (
	"context"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/util/querymeter"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/queryclient/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
)

type ViewQueryClient interface {
	Client // Close() + Legacy() LegacyClient

	Search(ctx context.Context, req *SearchRequest) (*SearchResponse, error)
	HybridSearch(ctx context.Context, req *HybridSearchRequest) (*SearchResponse, error)
	Query(ctx context.Context, req *QueryRequest) (*QueryResponse, error)
	ExplainSearch(ctx context.Context, req *milvuspb.SearchRequest) (*planparserv2.PlanExplanation, error)
	Statistics(ctx context.Context, req *StatisticsRequest) (*StatisticsResponse, error)
}

type SearchResponse struct {
	Results *milvuspb.SearchResults
	Meta    ExecutionMeta
}

type QueryResponse struct {
	Results *milvuspb.QueryResults
	Meta    ExecutionMeta
}

type StatisticsResponse struct {
	RowCount int64
}

type ExecutionMeta struct {
	CollectionID int64
	DBName       string
	ReadSchema   *schemapb.CollectionSchema

	PartitionIDs           []int64
	VChannels              []string
	BarrierMVCC            uint64
	Plans                  []ShardPlan
	ChannelSnapshots       map[string]uint64 // Includes empty shards at their sampled MVCC.
	ActualConsistencyLevel commonpb.ConsistencyLevel
	GuaranteeTimestamp     uint64
	SessionTs              uint64

	StorageCost     segcore.StorageCost
	RelatedDataSize int64
	AllCount        int64
	ReadUsage       *internalpb.QueryReadUsage
	UsageBytes      int64
	Usage           querymeter.ReadBytes

	ColdSearch                bool
	FallbackSearchCount       int
	FallbackStillInsufficient bool
	RecallSearchCount         int
	NumQueries                int64
}
type (
	RuntimeConfig       = model.RuntimeConfig
	CollectionMeta      = model.CollectionMeta
	MetadataProvider    = model.MetadataProvider
	TimestampAllocator  = model.TimestampAllocator
	AnalyzerClient      = model.AnalyzerClient
	AutoLoadPolicy      = model.AutoLoadPolicy
	RequestOptions      = model.RequestOptions
	SearchRequest       = model.SearchRequest
	HybridSearchRequest = model.HybridSearchRequest
	QueryRequest        = model.QueryRequest
	StatisticsRequest   = model.StatisticsRequest
	QueryPhase          = model.QueryPhase
	PhaseEvent          = model.PhaseEvent
	QueryObserver       = model.QueryObserver
)

const (
	PhaseReadinessStart = model.PhaseReadinessStart
	PhaseReadinessDone  = model.PhaseReadinessDone
	PhaseRetryWait      = model.PhaseRetryWait
)

// Package model contains the inputs shared by query frontends and query execution.
package model

import (
	"context"
	"time"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/schemautil"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
)

type ReplicaSelectionConfig struct {
	LatencyWeighted bool
	Decay           time.Duration
	MinShare        float64
	HedgeEnabled    bool
	HedgeMinDelay   time.Duration
}
type RuntimeConfig struct {
	ReplicaSelection       ReplicaSelectionConfig
	EnableReduceStream     bool
	ReduceStreamChunkBytes int
	EnableResultLimitCheck bool
	PartitionNameRegexp    bool
	MustUsePartitionKey    bool
	UseLoonFFI             bool
	TopKLimit              int64
	LargeTopKLimit         int64
	MaxOutputSize          int64
}

type CollectionMeta struct {
	CollectionID          int64
	DBID                  int64
	DBName                string
	Name                  string
	Schema                *schemautil.SchemaInfo
	VChannels             []string
	ConsistencyLevel      commonpb.ConsistencyLevel
	PartitionKeyIsolation bool
	QueryMode             string
	UpdateTimestamp       uint64
	CollectionTTL         time.Duration
	Properties            []*commonpb.KeyValuePair
}

type MetadataProvider interface {
	GetCollectionMeta(ctx context.Context, dbName, collectionName string, collectionID int64) (*CollectionMeta, error)
	GetPartitions(ctx context.Context, dbName, collectionName string) (map[string]int64, error)
	GetPartitionsIndex(ctx context.Context, dbName, collectionName string) ([]string, error)
	InvalidateCollection(ctx context.Context, dbName, collectionName string)
}

type TimestampAllocator interface {
	AllocOne(ctx context.Context) (uint64, error)
}

type AnalyzerClient interface {
	RunAnalyzer(ctx context.Context, req *streamingpb.StreamingNodeRunAnalyzerRequest) (*streamingpb.StreamingNodeRunAnalyzerResponse, error)
}

type AutoLoadPolicy interface {
	Enabled() bool
	EnsureCollectionReady(ctx context.Context, meta *CollectionMeta) (readinessPath string, err error)
}

type RequestOptions struct {
	Username            string
	QueryLabel          string
	CollectReadUsage    bool
	ExtraReadFields     []string
	MustUsePartitionKey bool
	SkipFeatureCount    bool
	Observer            QueryObserver

	// OnSearchPass observes each successful pass before null vectors or recalls
	// are added. The result is read-only and valid only during the callback.
	// Later passes or the enclosing request may still fail.
	OnSearchPass func(result *milvuspb.SearchResults, relatedDataSize int64, cost segcore.StorageCost, groundTruth bool)

	// WrapReadRetry lets scheduled DML release its slot during readiness and retry waits.
	WrapReadRetry func(context.Context, func(context.Context, func(context.Context) error) error, func(context.Context) error) error
	WrapRetry     func(ctx context.Context, run func(context.Context) error) error
}

type SearchRequest struct {
	Req     *milvuspb.SearchRequest
	Options RequestOptions
}

type HybridSearchRequest struct {
	Req     *milvuspb.HybridSearchRequest
	Options RequestOptions
}

type QueryRequest struct {
	Req *milvuspb.QueryRequest

	IDs *schemapb.IDs

	BarrierMVCC uint64
	// BarrierMVCCOnRetry supplies a fresh snapshot for a restarted delete read.
	BarrierMVCCOnRetry func(context.Context) (uint64, error)
	// RequireComplete rejects truncated shard results before any IDs reach the mutation.
	RequireComplete bool

	ValidateReadSchema func(schema *schemautil.SchemaInfo) error

	Options RequestOptions
}

type StatisticsRequest struct {
	CollectionID int64
	PartitionIDs []int64
	BarrierMVCC  uint64
}
type QueryPhase int

const (
	PhaseReadinessStart QueryPhase = iota
	PhaseReadinessDone
	PhaseRetryWait
)

type PhaseEvent struct {
	Phase         QueryPhase
	ReadinessPath string
	ColdSearch    bool
}

type QueryObserver interface {
	BeginAttempt(ctx context.Context) (context.Context, func())
	OnPhase(ctx context.Context, ev PhaseEvent)
	OnConsistencyResolved(ctx context.Context, level commonpb.ConsistencyLevel)
}

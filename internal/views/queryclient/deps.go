package queryclient

import (
	"github.com/milvus-io/milvus/internal/util/searchutil/optimizers"
	"github.com/milvus-io/milvus/internal/views/queryclient/resolver"
)

type Config struct {
	MaxRetries       int
	MaxViewRefreshes int
	NodeID           int64
	ClusterID        string

	RuntimeConfig func() RuntimeConfig
}

type Dependencies struct {
	Metadata           MetadataProvider
	TimestampAllocator TimestampAllocator
	QueryPlanClient    QueryPlanClient
	QueryServiceClient ViewQueryServiceClient
	LoadInfoClient     LoadInfoClient

	ShardResolver  resolver.ShardResolver
	AnalyzerClient AnalyzerClient
	AutoLoad       AutoLoadPolicy
	QueryHook      optimizers.QueryHook
	Observer       QueryObserver
}

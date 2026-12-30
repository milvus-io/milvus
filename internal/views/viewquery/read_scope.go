package viewquery

import (
	"context"

	"github.com/milvus-io/milvus/internal/views/optimizer"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/sqscheduler"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

type ReadScope struct {
	ShardID       qviews.ShardID
	Version       qviews.QueryViewVersion
	MVCC          *viewpb.QueryPlanMVCC
	PartitionIDs  []int64
	Selection     *viewpb.SegmentSelection
	SchemaVersion *int32
	SkipGrowing   bool
}

type SegmentHandleProvider interface {
	OpenScope(context.Context, ReadScope) (*OpenedReadScope, error)
	// Prewarm borrows an exact serving View without opening an MVCC read.
	Prewarm(context.Context, *viewpb.PrewarmOnViewRequest) error
}

// OpenedReadScope holds the topology lease through local planning and pinning.
// Pin acquires independent read references. Release the scope even when Pin fails.
type OpenedReadScope struct {
	Local   optimizer.LocalSegmentScope
	Pin     func(context.Context, *viewpb.SegmentSelection) (*sqscheduler.PinnedSegments, error)
	Release func()
}

func readScope(shard *viewpb.ShardID, version *viewpb.QueryViewVersion, mvcc *viewpb.QueryPlanMVCC, partitions []int64) ReadScope {
	return ReadScope{ShardID: qviews.FromProtoShardID(shard), Version: qviews.FromProtoQueryViewVersion(version), MVCC: mvcc, PartitionIDs: partitions}
}

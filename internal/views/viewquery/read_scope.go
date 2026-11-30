package viewquery

import (
	"context"

	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/segmentscheduler"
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
	// KeepViewLease retains topology through a physical row-count sample.
	KeepViewLease bool
}

type SegmentHandleProvider interface {
	Acquire(context.Context, ReadScope) (*segmentscheduler.PinnedSegments, error)
}

func readScope(shard *viewpb.ShardID, version *viewpb.QueryViewVersion, mvcc *viewpb.QueryPlanMVCC, partitions []int64) ReadScope {
	return ReadScope{ShardID: qviews.FromProtoShardID(shard), Version: qviews.FromProtoQueryViewVersion(version), MVCC: mvcc, PartitionIDs: partitions}
}

// BindRelease transfers the selected segments to a read set. Sampling keeps the
// topology lease until RowNum has been read from every segment.
func (s ReadScope) BindRelease(releaseView, releaseSegments func()) func() {
	if !s.KeepViewLease {
		releaseView()
		return releaseSegments
	}
	return func() { releaseSegments(); releaseView() }
}

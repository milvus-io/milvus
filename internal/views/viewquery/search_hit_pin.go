package viewquery

import (
	"context"
	"time"

	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/sqscheduler"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/internal/views/viewquery/hitpin"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

type HitPinProvider interface {
	SearchHitPins(context.Context, qviews.ShardID) (*hitpin.Store, error)
}

func (s *Framework) releaseUnsentHits(ctx context.Context, req *viewpb.SearchOnViewRequest, result *internalpb.SearchResults) {
	token := result.GetHitLocations().GetPinToken()
	if len(token) == 0 || s.pins == nil {
		return
	}
	shard := qviews.FromProtoShardID(req.ShardId)
	if store, err := s.pins.SearchHitPins(ctx, shard); err == nil {
		store.Release(shard, token)
	}
}

// A Search without a caller deadline still needs a bound for abandoned pins.
// View migration leases are independent of the time spent in proxy reranking.
const abandonedSearchHitTimeout = 5 * time.Minute

func searchHitDeadline(ctx context.Context, search *internalpb.SearchRequest) time.Time {
	if ts := search.GetTimeoutTimestamp(); ts != 0 {
		return tsoutil.PhysicalTime(ts)
	}
	if deadline, ok := ctx.Deadline(); ok {
		return deadline
	}
	return time.Now().Add(abandonedSearchHitTimeout)
}

func pinSearchHits(ctx context.Context, req *viewpb.SearchOnViewRequest, search *internalpb.SearchRequest, reads *sqscheduler.PinnedSegments, result *internalpb.SearchResults) error {
	if reads.HitStore == nil {
		return viewerror.NewUnknownError("worker cannot retain Search hit handles")
	}
	shard := qviews.FromProtoShardID(req.ShardId)
	snapshot := hitpin.Snapshot{
		View:          qviews.QueryViewKey{ShardID: shard, QueryViewVersion: qviews.FromProtoQueryViewVersion(req.Version)},
		SchemaVersion: search.GetSchemaVersion(), CollectionID: search.GetCollectionID(),
		GrowingTS: req.Mvcc.GetGrowingTimetick(), TransformTS: req.Mvcc.GetTransformingTimetick(),
	}
	token, err := reads.HitStore.Publish(ctx, snapshot, result.HitLocations, reads, searchHitDeadline(ctx, search))
	if err != nil {
		return err
	}
	result.HitLocations.PinToken = token
	return nil
}

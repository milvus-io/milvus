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
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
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

func pinSearchHits(ctx context.Context, req *viewpb.SearchOnViewRequest, search *internalpb.SearchRequest, reads *sqscheduler.PinnedSegments, result *internalpb.SearchResults) error {
	if reads.HitStore == nil {
		return viewerror.NewUnknownError("worker cannot retain Search hit handles")
	}
	shard := qviews.FromProtoShardID(req.ShardId)
	deadline, hasDeadline := ctx.Deadline()
	if ts := search.GetTimeoutTimestamp(); ts != 0 {
		deadline = tsoutil.PhysicalTime(ts)
	} else if !hasDeadline {
		window := paramtable.Get().QueryViewCfg.LeaseDuration.GetAsDurationByParse()
		if window <= 0 {
			result.HitLocations = nil
			return nil
		}
		deadline = time.Now().Add(window)
	}
	snapshot := hitpin.Snapshot{
		View:          qviews.QueryViewKey{ShardID: shard, QueryViewVersion: qviews.FromProtoQueryViewVersion(req.Version)},
		SchemaVersion: search.GetSchemaVersion(), CollectionID: search.GetCollectionID(),
		GrowingTS: req.Mvcc.GetGrowingTimetick(), TransformTS: req.Mvcc.GetTransformingTimetick(),
	}
	token, err := reads.HitStore.Publish(ctx, snapshot, result.HitLocations, reads, deadline)
	if err != nil {
		return err
	}
	result.HitLocations.PinToken = token
	return nil
}

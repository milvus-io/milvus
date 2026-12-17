package meta

import (
	"context"
	"time"

	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
)

// StageMaterializedViewSegment registers a private L1. A large write can
// span multiple catalog batches. The unit follows the segment and its logs.
func (m *Meta) StageMaterializedViewSegment(ctx context.Context, seg *datapb.SegmentInfo, stats *datapb.Statistics, unit *datapb.MaterializedViewBackfillUnit) error {
	defer m.LockSegments(seg.ID)()
	if err := m.installReportedStats(seg, stats); err != nil {
		return err
	}
	actions := append(metastore.AddSegment(seg), metastore.UpdateAction{Type: metastore.ActionUpdate, Entry: unit})
	if err := m.Catalog.Update(ctx, actions...); err != nil {
		return err
	}
	m.Segments.SetSegment(seg.ID, NewSegmentInfo(seg))
	return nil
}

// PublishMaterializedView merges a complete prefix into the current online
// membership. The job marker and DataView share the final transaction even
// when the record-only SegmentInfo updates require several batches.
func (m *Meta) PublishMaterializedView(ctx context.Context, target int64, ids []int64) error {
	event := dataview.ChangeGroupDataViewEvent{CollectionID: target}
	for _, id := range ids {
		seg := m.Segments.GetSegment(id)
		if seg == nil || seg.GetCollectionID() != target || !IsFlush(seg) || !seg.GetIsImporting() || !seg.GetIsInvisible() {
			return merr.WrapErrDataIntegrityMsg("missing private materialized view segment %d", id)
		}
		member, err := loadableSegmentOf(seg)
		if err != nil {
			return err
		}
		event.NewSegments = append(event.NewSegments, member)
	}
	next, commit, abort, err := m.DataViewManager.PublishChange(ctx, event)
	if err != nil {
		return err
	}
	defer abort()
	if next.GetDataVersion() == nil {
		return merr.WrapErrServiceNotReadyMsg("missing target DataView for materialized view %d", target)
	}

	defer m.LockSegments(ids...)()
	outputs := make([]*SegmentInfo, 0, len(ids))
	actions := make([]metastore.UpdateAction, 0, len(ids))
	for i, id := range ids {
		seg := m.Segments.GetSegment(id)
		if seg == nil || !IsFlush(seg) || !seg.GetIsImporting() {
			return merr.WrapErrDataIntegrityMsg("materialized view segment %d was retired", id)
		}
		member, err := loadableSegmentOf(seg)
		if err != nil {
			return err
		}
		if member != event.NewSegments[i] {
			return merr.WrapErrDataIntegrityMsg("materialized view segment %d changed during publication", id)
		}
		visible := seg.Clone()
		visible.IsImporting = false
		visible.IsInvisible = EnableSortCompaction()
		outputs = append(outputs, visible)
		actions = append(actions, metastore.UpdateSegment(visible.SegmentInfo))
	}
	if len(actions) > 0 {
		if err := m.Catalog.Update(ctx, actions...); err != nil {
			return err
		}
	}

	// An uncertain final write must be retried under the same view lock. A
	// subsequent flush must never reuse the version for another membership.
	marker := &datapb.MaterializedViewBackfillJob{TargetId: target, State: datapb.MaterializedViewBackfillJob_Published}
	if err := retry.Do(ctx, func() error {
		return m.Catalog.UpdateAtomic(ctx, metastore.SaveDataView(next), metastore.UpdateAction{Type: metastore.ActionUpdate, Entry: marker})
	}, retry.AttemptAlways(), retry.MaxSleepTime(10*time.Second), retry.RetryErr(func(error) bool { return true })); err != nil {
		return err
	}
	m.publishUpdatedSegments(outputs)
	commit()
	return nil
}

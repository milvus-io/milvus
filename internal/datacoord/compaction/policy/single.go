// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package policy

import (
	"context"
	"fmt"
	"time"

	"github.com/samber/lo"
	"golang.org/x/time/rate"

	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/view"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// singleCompactionPolicy is to compact one segment with too many delta logs
// support l2 single segment only for now
// todo: move l1 single compaction here
type SingleCompactionPolicy struct {
	Meta      *meta.Meta
	IndexMeta *index.IndexMeta
	allocator allocator.Allocator
	handler   meta.Handler
}

// Ensure singleCompactionPolicy implements CompactionPolicy interface
var _ CompactionPolicy = (*SingleCompactionPolicy)(nil)

func NewSingleCompactionPolicy(mt *meta.Meta, indexMeta *index.IndexMeta, allocator allocator.Allocator, handler meta.Handler) *SingleCompactionPolicy {
	return &SingleCompactionPolicy{Meta: mt, IndexMeta: indexMeta, allocator: allocator, handler: handler}
}

func (policy *SingleCompactionPolicy) Enable() bool {
	return Params.DataCoordCfg.EnableAutoCompaction.GetAsBool()
}

func (policy *SingleCompactionPolicy) Name() string {
	return "SingleCompactionPolicy"
}

func (policy *SingleCompactionPolicy) Trigger(ctx context.Context) (map[CompactionTriggerType][]view.CompactionView, error) {
	events := make(map[CompactionTriggerType][]view.CompactionView)
	views := make([]view.CompactionView, 0)
	// Invisible segments, which a flush or a clustering compaction just wrote,
	// wait for their sort to become visible, so their sorts go first: under
	// dataCoord.compaction.maxTaskNum only the first sorts may be submitted.
	invisibleSortViews := make([]view.CompactionView, 0)
	visibleSortViews := make([]view.CompactionView, 0)

	candidateCollIDs := typeutil.NewUniqueSet()
	if Params.DataCoordCfg.EnableSortCompaction.GetAsBool() {
		candidateCollIDs.Insert(policy.Meta.Segments.GetUnsortedFlushedCollectionIDs()...)
	}
	candidateCollIDs.Insert(policy.Meta.Segments.GetL2SegmentCollectionIDs()...)
	if candidateCollIDs.Len() == 0 {
		events[TriggerTypeSingle] = views
		events[TriggerTypeSort] = visibleSortViews
		return events, nil
	}

	for collID := range candidateCollIDs {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		rawColl := policy.Meta.GetCollection(collID)
		if rawColl == nil || !rawColl.IsCreated() {
			continue
		}
		collection, err := policy.Meta.CollectionForPreparation(ctx, rawColl)
		if err != nil {
			mlog.Debug(ctx, "collection schema target is not ready for compaction planning", mlog.FieldCollectionID(collID), mlog.Err(err))
			continue
		}
		if collection == nil {
			continue
		}
		if collection.IsExternal() {
			mlog.Info(ctx, "skip single compaction trigger for external collection", mlog.FieldCollectionID(collection.ID))
			continue
		}
		if policy.Meta.IsCollectionCompactionBlocked(collection.ID) {
			mlog.Info(ctx, "skip single compaction for collection due to unloaded protected snapshot RefIndex",
				mlog.FieldCollectionID(collection.ID))
			continue
		}
		collectionViews, collectionInvisibleSortViews, collectionVisibleSortViews, _, err := policy.TriggerOneCollection(ctx, collection.ID, false)
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nil, ctxErr
			}
			// not throw this error because no need to fail because of one collection
			mlog.Warn(ctx, "fail to trigger single compaction", mlog.FieldCollectionID(collection.ID), mlog.Err(err))
		}
		views = append(views, collectionViews...)
		invisibleSortViews = append(invisibleSortViews, collectionInvisibleSortViews...)
		visibleSortViews = append(visibleSortViews, collectionVisibleSortViews...)
	}
	events[TriggerTypeSingle] = views
	events[TriggerTypeSort] = append(invisibleSortViews, visibleSortViews...)
	return events, nil
}

func (policy *SingleCompactionPolicy) TriggerSegmentSortCompaction(
	ctx context.Context,
	segmentID int64,
) view.CompactionView {
	log := mlog.WithLazy(mlog.FieldSegmentID(segmentID))
	if !Params.DataCoordCfg.EnableSortCompaction.GetAsBool() {
		log.RatedInfo(ctx, rate.Limit(20), "stats task disabled, skip sort compaction")
		return nil
	}
	segment := policy.Meta.GetHealthySegment(ctx, segmentID)
	if segment == nil {
		log.Warn(ctx, "fail to apply triggerSegmentSortCompaction, segment not healthy")
		return nil
	}
	if !segment.GetIsInvisible() && !segment.GetIsImporting() && HasPendingSnapshot(segment.GetCollectionID()) {
		return nil
	}
	if policy.Meta.SegmentChangeCompactionExclusions(segment.GetCollectionID()).Contain(segmentID) && !policy.Meta.GroupSortCandidates(segment.GetCollectionID())[segmentID] {
		return nil
	}

	collection, err := policy.handler.GetCollection(ctx, segment.GetCollectionID())
	if err != nil {
		log.Warn(ctx, "fail to apply triggerSegmentSortCompaction, unable to get collection from handler",
			mlog.Err(err))
		return nil
	}
	if collection == nil {
		log.Warn(ctx, "fail to apply triggerSegmentSortCompaction, collection not exist")
		return nil
	}
	if collection.IsExternal() {
		log.Info(ctx, "skip sort compaction for external collection", mlog.FieldCollectionID(collection.ID))
		return nil
	}
	if !meta.NewPKLookupPolicy(collection).AllowsSort(segment, policy.Meta.IndexCatalog) {
		return nil
	}
	if !canTriggerSortCompaction(segment) {
		log.Warn(ctx, "fail to apply triggerSegmentSortCompaction",
			mlog.String("state", segment.GetState().String()),
			mlog.String("level", segment.GetLevel().String()),
			mlog.Bool("isSorted", segment.GetIsSorted()),
			mlog.Bool("isImporting", segment.GetIsImporting()),
			mlog.Bool("isCompacting", segment.IsCompacting),
			mlog.Bool("isInvisible", segment.GetIsInvisible()))
		return nil
	}
	if policy.Meta.IsSegmentCompactionProtected(segment.GetID()) {
		log.Info(ctx, "skip sort compaction for snapshot-protected segment",
			mlog.FieldSegmentID(segment.GetID()))
		return nil
	}

	collectionTTL, err := common.GetCollectionTTL(collection.Properties)
	if err != nil {
		log.Warn(ctx, "failed to apply triggerSegmentSortCompaction, get collection ttl failed")
		return nil
	}

	newTriggerID, err := policy.allocator.AllocID(ctx)
	if err != nil {
		log.Warn(ctx, "fail to apply triggerSegmentSortCompaction, unable to allocate triggerID", mlog.Err(err))
		return nil
	}

	segmentViews := view.GetViewsByInfo(segment)
	cv := &MixSegmentView{
		Label:         segmentViews[0].Label,
		Segments:      segmentViews,
		CollectionTTL: collectionTTL,
		TriggerID:     newTriggerID,
	}

	log.Info(ctx, "succeeded to apply triggerSegmentSortCompaction",
		mlog.Int64("triggerID", newTriggerID))
	return cv
}

// triggerSortCompaction returns the sort views of the collection's invisible
// and of its visible unsorted segments.
func (policy *SingleCompactionPolicy) triggerSortCompaction(
	ctx context.Context,
	triggerID int64,
	collectionID int64,
	collectionTTL time.Duration,
) ([]view.CompactionView, []view.CompactionView, error) {
	return policy.triggerSortCompactionLazy(ctx, func() (int64, error) {
		return triggerID, nil
	}, collectionID, collectionTTL)
}

func (policy *SingleCompactionPolicy) triggerSortCompactionLazy(
	ctx context.Context,
	ensureTriggerID func() (int64, error),
	collectionID int64,
	collectionTTL time.Duration,
) ([]view.CompactionView, []view.CompactionView, error) {
	if !Params.DataCoordCfg.EnableSortCompaction.GetAsBool() {
		mlog.RatedInfo(ctx, rate.Limit(20), "stats task disabled, skip sort compaction", mlog.FieldCollectionID(collectionID))
		return nil, nil, nil
	}
	invisibleViews := make([]view.CompactionView, 0)
	visibleViews := make([]view.CompactionView, 0)
	if !policy.Meta.Segments.HasUnsortedFlushedSegment(collectionID) {
		return invisibleViews, visibleViews, nil
	}

	collection, err := policy.handler.GetCollection(ctx, collectionID)
	if err != nil {
		mlog.Warn(ctx, "fail to apply triggerSegmentSortCompaction, unable to get collection from handler", mlog.FieldCollectionID(collectionID),
			mlog.Err(err))
		return nil, nil, err
	}
	if collection == nil {
		mlog.Warn(ctx, "fail to apply triggerSegmentSortCompaction, collection not exist", mlog.FieldCollectionID(collectionID))
		return nil, nil, merr.WrapErrCollectionNotFound(collectionID)
	}
	if collection.IsExternal() {
		mlog.Info(ctx, "skip triggerSegmentSortCompaction for external collection", mlog.FieldCollectionID(collectionID))
		return nil, nil, nil
	}
	excluded := policy.Meta.SegmentChangeCompactionExclusions(collectionID)
	groupSort := policy.Meta.GroupSortCandidates(collectionID)
	pk := meta.NewPKLookupPolicy(collection)
	triggerableSegments := policy.Meta.SelectSegments(ctx, meta.WithCollection(collectionID),
		meta.SegmentFilterFunc(func(seg *meta.SegmentInfo) bool {
			return (!excluded.Contain(seg.GetID()) || groupSort[seg.GetID()]) && canTriggerSortCompaction(seg) && pk.AllowsSort(seg, policy.Meta.IndexCatalog) &&
				!policy.Meta.IsSegmentCompactionProtected(seg.GetID())
		}))
	if len(triggerableSegments) == 0 {
		return invisibleViews, visibleViews, nil
	}

	triggerID, err := ensureTriggerID()
	if err != nil {
		return nil, nil, err
	}

	gbSegments := lo.GroupBy(triggerableSegments, func(seg *meta.SegmentInfo) bool {
		return seg.GetIsInvisible()
	})
	invisibleSegments, ok := gbSegments[true]
	if ok {
		for _, segment := range invisibleSegments {
			segmentViews := view.GetViewsByInfo(segment)
			cv := &MixSegmentView{
				Label:         segmentViews[0].Label,
				Segments:      segmentViews,
				CollectionTTL: collectionTTL,
				TriggerID:     triggerID,
			}
			invisibleViews = append(invisibleViews, cv)
		}
	}

	visibleSegments, ok := gbSegments[false]
	if ok {
		for i, segment := range visibleSegments {
			if i > Params.DataCoordCfg.SortCompactionTriggerCount.GetAsInt() {
				break
			}
			segmentViews := view.GetViewsByInfo(segment)
			cv := &MixSegmentView{
				Label:         segmentViews[0].Label,
				Segments:      segmentViews,
				CollectionTTL: collectionTTL,
				TriggerID:     triggerID,
			}
			visibleViews = append(visibleViews, cv)
		}
	}

	mlog.Info(ctx, "succeeded to apply triggerSortCompaction", mlog.FieldCollectionID(collectionID),
		mlog.Int64("triggerID", triggerID),
		mlog.Int("triggered view num", len(invisibleViews)+len(visibleViews)))
	return invisibleViews, visibleViews, nil
}

// triggerOneCollection returns the collection's single compaction views, the
// sort views of its invisible and of its visible segments, and the trigger ID.
func (policy *SingleCompactionPolicy) TriggerOneCollection(ctx context.Context, collectionID int64, manual bool) ([]view.CompactionView, []view.CompactionView, []view.CompactionView, int64, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, nil, 0, err
	}
	if HasPendingTruncate(collectionID) {
		return nil, nil, nil, 0, nil
	}
	collection, err := policy.handler.GetCollection(ctx, collectionID)
	if err != nil {
		mlog.Warn(ctx, "fail to apply singleCompactionPolicy, unable to get collection from handler", mlog.FieldCollectionID(collectionID),
			mlog.Err(err))
		return nil, nil, nil, 0, err
	}
	if collection == nil {
		mlog.Warn(ctx, "fail to apply singleCompactionPolicy, collection not exist", mlog.FieldCollectionID(collectionID))
		return nil, nil, nil, 0, nil
	}
	if collection.IsExternal() {
		mlog.Info(ctx, "skip single compaction for external collection", mlog.FieldCollectionID(collectionID))
		return nil, nil, nil, 0, nil
	}

	collectionTTL, err := common.GetCollectionTTL(collection.Properties)
	if err != nil {
		mlog.Warn(ctx, "failed to apply singleCompactionPolicy, get collection ttl failed", mlog.FieldCollectionID(collectionID))
		return nil, nil, nil, 0, err
	}

	var newTriggerID int64
	ensureTriggerID := func() (int64, error) {
		if newTriggerID != 0 {
			return newTriggerID, nil
		}
		id, err := policy.allocator.AllocID(ctx)
		if err != nil {
			mlog.Warn(ctx, "fail to apply singleCompactionPolicy, unable to allocate triggerID", mlog.FieldCollectionID(collectionID), mlog.Err(err))
			return 0, err
		}
		newTriggerID = id
		return newTriggerID, nil
	}

	invisibleSortViews, visibleSortViews, err := policy.triggerSortCompactionLazy(ctx, ensureTriggerID, collectionID, collectionTTL)
	if err != nil {
		mlog.Warn(ctx, "failed to apply singleCompactionPolicy, trigger sort compaction failed", mlog.FieldCollectionID(collectionID), mlog.Err(err))
		return nil, nil, nil, 0, err
	}
	// Earlier imports and staged change groups can depend on private sorts.
	if HasPendingSnapshot(collectionID) {
		return nil, invisibleSortViews, nil, 0, nil
	}
	if !IsCollectionAutoCompactionEnabled(collection) {
		mlog.RatedInfo(ctx, rate.Limit(20), "collection auto compaction disabled", mlog.FieldCollectionID(collectionID))
		return nil, invisibleSortViews, visibleSortViews, 0, nil
	}

	views := make([]view.CompactionView, 0)
	if !policy.Meta.Segments.HasL2Segment(collectionID) {
		return views, invisibleSortViews, visibleSortViews, newTriggerID, nil
	}
	partSegments := meta.GetSegmentsChanPart(policy.Meta, collectionID, meta.SegmentFilterFunc(func(segment *meta.SegmentInfo) bool {
		return meta.IsSegmentHealthy(segment) &&
			meta.IsFlushed(segment) &&
			!segment.IsCompacting && // not compacting now
			!segment.GetIsImporting() && // not importing now
			segment.GetLevel() == datapb.SegmentLevel_L2 && // only support L2 for now
			!segment.GetIsInvisible() &&
			!policy.Meta.IsSegmentCompactionProtected(segment.GetID()) // not protected by snapshot
	}))

	for _, group := range partSegments {
		if err := ctx.Err(); err != nil {
			return nil, nil, nil, 0, err
		}
		if Params.DataCoordCfg.IndexBasedCompaction.GetAsBool() {
			group.Segments = index.FilterInIndexedSegments(ctx, policy.handler, policy.IndexMeta, false, group.Segments...)
			if err := ctx.Err(); err != nil {
				return nil, nil, nil, 0, err
			}
		}

		for _, segment := range group.Segments {
			if HasTooManyDeletions(segment) {
				triggerID, err := ensureTriggerID()
				if err != nil {
					return nil, nil, nil, 0, err
				}
				segmentViews := view.GetViewsByInfo(segment)
				cv := &MixSegmentView{
					Label:         segmentViews[0].Label,
					Segments:      segmentViews,
					CollectionTTL: collectionTTL,
					TriggerID:     triggerID,
				}
				views = append(views, cv)
			}
		}
	}

	if len(views) > 0 {
		mlog.Info(ctx, "succeeded to apply singleCompactionPolicy", mlog.FieldCollectionID(collectionID),
			mlog.Int64("triggerID", newTriggerID),
			mlog.Int("triggered view num", len(views)))
	}
	return views, invisibleSortViews, visibleSortViews, newTriggerID, nil
}

var _ view.CompactionView = (*MixSegmentView)(nil)

type MixSegmentView struct {
	Label         *view.CompactionGroupLabel
	Segments      []*view.SegmentView
	CollectionTTL time.Duration
	TriggerID     int64
}

func (v *MixSegmentView) GetGroupLabel() *view.CompactionGroupLabel {
	if v == nil {
		return &view.CompactionGroupLabel{}
	}
	return v.Label
}

func (v *MixSegmentView) GetSegmentsView() []*view.SegmentView {
	if v == nil {
		return nil
	}

	return v.Segments
}

func (v *MixSegmentView) GetTotalSize() float64 {
	if v == nil {
		return 0
	}
	return view.SumSegmentSize(v.Segments)
}

func (v *MixSegmentView) GetCollectionTTL() time.Duration {
	if v == nil {
		return 0
	}
	return v.CollectionTTL
}

func (v *MixSegmentView) Append(segments ...*view.SegmentView) {
	if v.Segments == nil {
		v.Segments = segments
		return
	}

	v.Segments = append(v.Segments, segments...)
}

func (v *MixSegmentView) String() string {
	strs := lo.Map(v.Segments, func(segView *view.SegmentView, _ int) string {
		return segView.String()
	})
	return fmt.Sprintf("label=<%s>,  segments=%v", v.Label.String(), strs)
}

func (v *MixSegmentView) Trigger() (view.CompactionView, string) {
	return v, ""
}

func (v *MixSegmentView) ForceTrigger() (view.CompactionView, string) {
	panic("implement me")
}

func (v *MixSegmentView) ForceTriggerAll() ([]view.CompactionView, string) {
	panic("implement me")
}

func (v *MixSegmentView) GetTriggerID() int64 {
	return v.TriggerID
}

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

package meta

import (
	"context"
	"slices"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func (m *Meta) compactionStatsUpdate(t *datapb.CompactionTask, deltas []*datapb.GlobalStatsDelta, outputs []*datapb.CompactionSegment, backfill *datapb.CompactionSegment) (*model.GlobalStatsUpdate, error) {
	if len(deltas) == 0 && (m.globalStats == nil || !typeutil.HasBM25Function(t.GetSchema())) {
		return nil, nil
	}
	update := &model.GlobalStatsUpdate{
		CollectionID: t.GetCollectionID(), VChannel: t.GetChannel(),
		Kind: model.GlobalStatsCompaction, OperationID: t.GetPlanID(), InputSegmentIDs: t.GetInputSegments(),
	}
	var nonempty []int64
	for _, out := range outputs {
		update.OutputSegmentIDs = append(update.OutputSegmentIDs, out.GetSegmentID())
		if out.GetNumOfRows() > 0 {
			nonempty = append(nonempty, out.GetSegmentID())
		}
	}
	update, err := m.buildCompactionStats(update, t.GetPartitionID(), t.GetSchema(), deltas, nonempty, backfill, false)
	if err != nil || update == nil {
		return nil, err
	}
	ids := t.GetPreAllocatedSegmentIDs()
	for _, id := range update.OutputSegmentIDs {
		if ids == nil || id < ids.GetBegin() || id >= ids.GetEnd() {
			return nil, merr.WrapErrIllegalCompactionPlan("global stats output is outside the allocated segment range")
		}
	}
	for _, id := range t.GetInputSegments() {
		segment := m.Segments.GetSegment(id)
		if segment == nil || segment.GetCollectionID() != t.GetCollectionID() || segment.GetPartitionID() != t.GetPartitionID() || segment.GetInsertChannel() != t.GetChannel() {
			return nil, merr.WrapErrDataIntegrityMsg("global stats compaction inputs do not match task scope")
		}
		// Use the parents even if sorting discards the last row or the entire segment.
		update.DmlTs = max(update.DmlTs, SegmentEffectiveDmlTs(segment.SegmentInfo))
	}
	return update, nil
}

func (m *Meta) buildCompactionStats(update *model.GlobalStatsUpdate, partition int64, schema *schemapb.CollectionSchema, deltas []*datapb.GlobalStatsDelta, outputs []int64, backfill *datapb.CompactionSegment, replay bool) (*model.GlobalStatsUpdate, error) {
	fields, err := typeutil.BM25OutputFieldIDs(schema)
	if err != nil {
		return nil, err
	}
	// Each instance can accept one result. Distinct instances may share its immutable file IDs.
	reported := make(map[model.GlobalStatsKey]*datapb.GlobalStatsDelta)
	for _, delta := range deltas {
		field := delta.GetFieldId()
		if !slices.Contains(fields, field) || delta.GetFormat() != model.GlobalStatsFormatMap || len(delta.GetTargetGlobalIds()) == 0 {
			return nil, merr.WrapErrDataIntegrityMsg("compaction returned an unknown or untargeted BM25 diff for field %d", field)
		}
		instances := m.globalStats.fieldInstances(update.CollectionID, update.VChannel, field)
		if len(instances) == 0 {
			// DROP FUNCTION can retire the entire field while the worker is running.
			c := m.GetCollection(update.CollectionID)
			if c.IsCreated() && c.Schema.GetVersion() > schema.GetVersion() && typeutil.GetField(c.Schema, field) == nil {
				continue
			}
		}
		for _, id := range delta.GetTargetGlobalIds() {
			info := instances[id]
			// A reset can supersede the target even before it finishes building.
			if info == nil && id > 0 && id < instances.maxID() {
				continue
			}
			if info == nil || info.Format != delta.GetFormat() || reported[info.Key] != nil {
				return nil, merr.WrapErrDataIntegrityMsg("invalid or duplicate Global stats result target for field %d Global %d", field, id)
			}
			reported[info.Key] = delta
		}
	}
	// A backfill leaves other fields of the same segment untouched.
	var materialized []int64
	if backfill != nil {
		materialized = legacyMaterializedFieldIDs(backfill)
	}
	for _, field := range fields {
		for id, info := range m.globalStats.fieldInstances(update.CollectionID, update.VChannel, field) {
			d := model.GlobalStatsDelta{PartitionID: partition, FieldID: field, Format: info.Format, TargetGlobalIDs: []int64{id}}
			result := reported[info.Key]
			if backfill == nil {
				// READY replay can see partially removed input markers after validation.
				if !replay {
					result, err = m.globalStats.matchCompactionDiff(info, update.InputSegmentIDs, result)
					if err != nil {
						return nil, err
					}
				}
				if result == nil {
					// Uncovered inputs leave no markers to retire. New IDs start uncovered.
					continue
				}
				d.RetiredSegments = update.InputSegmentIDs
				d.MergedSegments = outputs
			} else if result != nil {
				// Replaying a stats-only backfill must not add the same rows after consolidation.
				if len(result.GetMergedInputSegmentIds()) > 0 && m.globalStats.isMerged(info, backfill.GetSegmentID()) {
					continue
				}
				d.MergedSegments = []int64{backfill.GetSegmentID()}
			} else if slices.Contains(materialized, field) && m.globalStats.isMerged(info, backfill.GetSegmentID()) {
				if info.CompleteVersion > 0 {
					return nil, merr.WrapErrIllegalCompactionPlanMsg("missing backfill stats for field %d", field)
				}
				// A previous marker covered the segment before this column existed.
				d.RetiredSegments = []int64{backfill.GetSegmentID()}
			} else {
				continue
			}
			d.FileIDs = result.GetFileIds()
			update.Deltas = append(update.Deltas, d)
		}
	}
	if len(update.Deltas) == 0 {
		return nil, nil
	}
	return update.Canonical()
}

// UpdateBackfillGlobalStatsOperator stages a diff owned by the compaction plan.
// The manifest update reuses its input segment, so the update has no replacement outputs.
func UpdateBackfillGlobalStatsOperator(t *datapb.CompactionTask, result *datapb.CompactionPlanResult, segment *datapb.CompactionSegment) UpdateOperator {
	return func(pack *UpdateSegmentPack) bool {
		// First registration must see either the old manifest and this update, or the new manifest.
		pack.backfillStats = func() (*model.GlobalStatsUpdate, error) {
			return pack.Meta.compactionStatsUpdate(t, result.GetGlobalStats(), nil, segment)
		}
		return true
	}
}

func (m *Meta) commitCompactionStatsLocked(t *datapb.CompactionTask, result *datapb.CompactionPlanResult, actions, retirements []metastore.UpdateAction, segments ...*SegmentInfo) error {
	update, err := m.compactionStatsUpdate(t, result.GetGlobalStats(), result.GetSegments(), nil)
	if err != nil {
		return err
	}
	return m.commitWithGlobalStatsLocked(m.Ctx, update, append(actions, retirements...), len(actions), segments...)
}

func (m *Meta) commitSegmentReplacementLocked(t *datapb.CompactionTask, result *datapb.CompactionPlanResult, source, replacement *SegmentInfo) error {
	input, output := source.SegmentInfo, replacement.SegmentInfo
	// Import sort replaces an unpublished segment. Only CommitImport may adopt its contribution.
	if output.GetIsImporting() && (typeutil.HasBM25Function(t.GetSchema()) || len(result.GetGlobalStats()) > 0) {
		if err := m.commitImportSortLocked(input, output, result.GetGlobalStats()); err != nil {
			return err
		}
		m.Segments.PublishSegments([]*SegmentInfo{source, replacement})
		return nil
	}
	update, err := m.compactionStatsUpdate(t, result.GetGlobalStats(), result.GetSegments(), nil)
	if err != nil {
		return err
	}
	if update == nil {
		if err := metastore.AlterSegments(m.Ctx, m.Catalog, []*datapb.SegmentInfo{input, output}, metastore.BinlogsIncrement{Segment: output}); err != nil {
			return err
		}
		m.Segments.PublishSegments([]*SegmentInfo{source, replacement})
		return nil
	}
	actions := metastore.AddSegment(output)
	retirements, err := metastore.AlterSegmentActions(m.Ctx, m.Catalog, []*datapb.SegmentInfo{input})
	if err != nil {
		return err
	}
	return m.commitWithGlobalStatsLocked(m.Ctx, update, append(actions, retirements...), len(actions), source, replacement)
}

// A replacement publishes new segments before Global and retires inputs afterwards.
// An in-place backfill has no new segment and publishes its diff before its schema version.
func (m *Meta) commitWithGlobalStatsLocked(ctx context.Context, update *model.GlobalStatsUpdate, actions []metastore.UpdateAction, outputCount int, segments ...*SegmentInfo) error {
	var infos []*model.GlobalStatsInfo
	var globalActions []metastore.UpdateAction
	if update != nil {
		if m.globalStats == nil || ctx == nil {
			return merr.WrapErrServiceNotReadyMsg("global stats metadata has not been recovered")
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		var err error
		infos, globalActions, err = m.prepareGlobalStats(update)
		if err != nil {
			return err
		}
		actions = slices.Insert(slices.Clip(actions), outputCount, globalActions...)
	}
	if err := m.Catalog.Update(ctx, actions...); err != nil {
		return err
	}
	if update != nil {
		defer m.globalStats.lockPublication(update.CollectionID)()
		m.globalStats.publish(infos, globalActions)
	}
	if len(segments) > 0 {
		m.Segments.PublishSegments(segments)
	}
	return nil
}

// Only the original plan owns the contribution. A private sort can remove
// expired or deleted rows, so keep its signed files with that same owner.
func appendGroupSortDiffs(group *model.SegmentChangeGroup, deltas []*datapb.GlobalStatsDelta) error {
	if len(group.GlobalStats) != len(deltas) {
		return merr.WrapErrIllegalCompactionPlanMsg("sort result is missing Global stats for group %d", group.GroupID)
	}
	// The worker returns one delta per target in plan order, including computed zeroes.
	for i, pending := range group.GlobalStats {
		d := deltas[i]
		if pending.FieldId != d.GetFieldId() || pending.Format != d.GetFormat() ||
			!slices.Equal(pending.TargetGlobalIds, d.GetTargetGlobalIds()) || len(d.GetMergedInputSegmentIds()) != 0 {
			return merr.WrapErrIllegalCompactionPlanMsg("sort result does not match Global stats for group %d", group.GroupID)
		}
		pending.FileIds = append(pending.FileIds, d.FileIds...)
	}
	return nil
}

func (m *Meta) prepareGroupCompactionStats(g *model.SegmentChangeGroup, pack *UpdateSegmentPack) ([]*model.GlobalStatsInfo, []metastore.UpdateAction, error) {
	// The chunked visibility write retires parents before saving Global edits.
	// Use the original DML range even when recovery only has dropped parents.
	var channel string
	var dmlTs uint64
	replay := true
	for _, id := range g.SupersededSegmentIDs {
		if parent := m.Segments.GetSegment(id); parent != nil {
			replay = replay && parent.GetState() == commonpb.SegmentState_Dropped
			channel = parent.GetInsertChannel()
			dmlTs = max(dmlTs, SegmentEffectiveDmlTs(parent.SegmentInfo))
		}
	}
	if channel == "" {
		return nil, nil, nil
	}
	collection := m.GetCollection(g.CollectionID)
	if !collection.IsCreated() {
		return nil, nil, nil
	}
	schema, err := m.globalStatsSchema(m.Ctx, collection)
	if err != nil {
		return nil, nil, err
	}
	var nonempty []int64
	for _, id := range g.NewSegmentIDs {
		if pack.Segments[id].GetNumOfRows() > 0 {
			nonempty = append(nonempty, id)
		}
	}
	// Staging validated the plan. DROP FUNCTION can retire an output field before publication.
	deltas := slices.DeleteFunc(slices.Clone(g.GlobalStats), func(d *datapb.GlobalStatsDelta) bool {
		return typeutil.GetField(schema, d.GetFieldId()) == nil
	})
	update, err := m.buildCompactionStats(&model.GlobalStatsUpdate{
		CollectionID: g.CollectionID, VChannel: channel, Kind: model.GlobalStatsCompaction,
		OperationID: g.SourceJobID, DmlTs: dmlTs, InputSegmentIDs: g.SupersededSegmentIDs, OutputSegmentIDs: g.NewSegmentIDs,
	}, g.PartitionID, schema, deltas, nonempty, nil, replay)
	if err != nil || update == nil {
		return nil, nil, err
	}
	return m.prepareGlobalStats(update)
}

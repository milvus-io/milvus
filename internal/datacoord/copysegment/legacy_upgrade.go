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

package copysegment

import (
	"context"
	"slices"
	"time"

	"github.com/samber/lo"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// LegacyRestoreFailure also applies to old WAL messages replayed after startup.
const LegacyRestoreFailure = "restore started before upgrade lacks a certified replay boundary and delete materialization; retry RestoreSnapshot with a new collection name"

// LegacyCopyRecovery is built before DataViews and workers start. Only old
// copy jobs can own independent L0s whose deletes are absent from the target WAL.
type LegacyCopyRecovery struct {
	Retired map[int64]typeutil.UniqueSet
	L0IDs   map[int64][]int64
}

// RecoverLegacyCopyJobs runs after segment change recovery resolves interrupted
// commits. A completed subtask proves a copy, not publication of the whole job.
func RecoverLegacyCopyJobs(ctx context.Context, mt *meta.Meta, copies CopySegmentMeta) (*LegacyCopyRecovery, error) {
	recovery := &LegacyCopyRecovery{Retired: make(map[int64]typeutil.UniqueSet), L0IDs: make(map[int64][]int64)}
	legacy := copies.GetJobBy(ctx, func(job CopySegmentJob) bool { return !job.GetCreatesCollection() })
	for collectionID, jobs := range lo.GroupBy(legacy, CopySegmentJob.GetCollectionId) {
		// Decide L0 ownership only after retiring every unfinished copy on
		// this collection. A sibling job cannot act as a surviving base.
		targets, committed, err := legacyCopyTargets(ctx, mt, copies, jobs)
		if err != nil {
			return nil, err
		}
		retired, err := retireLegacyTargets(ctx, mt, collectionID, targets, committed)
		if err != nil {
			return nil, err
		}
		if len(retired) > 0 {
			recovery.Retired[collectionID] = retired
		}
		for id := range targets {
			if liveLegacyL0(mt.GetSegment(ctx, id), collectionID) {
				recovery.L0IDs[collectionID] = append(recovery.L0IDs[collectionID], id)
			}
		}
		for _, job := range jobs {
			switch job.GetState() {
			case datapb.CopySegmentJobState_CopySegmentJobCompleted, datapb.CopySegmentJobState_CopySegmentJobFailed:
				continue
			}
			if err := copies.UpdateJobStateAndReleaseRef(ctx, job.GetJobId(),
				UpdateCopyJobState(datapb.CopySegmentJobState_CopySegmentJobFailed),
				UpdateCopyJobReason(LegacyRestoreFailure)); err != nil {
				return nil, err
			}
		}
	}
	return recovery, nil
}

func legacyCopyTargets(ctx context.Context, mt *meta.Meta, copies CopySegmentMeta, jobs []CopySegmentJob) (typeutil.UniqueSet, typeutil.UniqueSet, error) {
	targets, committed := typeutil.NewUniqueSet(), typeutil.NewUniqueSet()
	for _, job := range jobs {
		completed := job.GetState() == datapb.CopySegmentJobState_CopySegmentJobCompleted
		collect := func(mappings []*datapb.CopySegmentIDMapping) {
			for _, mapping := range mappings {
				targets.Insert(mapping.GetTargetSegmentId())
				if completed {
					committed.Insert(mapping.GetTargetSegmentId())
				}
			}
		}
		collect(job.GetIdMappings())
		for _, task := range copies.GetTasksByJobID(ctx, job.GetJobId()) {
			collect(task.GetIdMappings())
			if completed {
				continue
			}
			group := mt.ProducerChangeGroup(model.SegmentChangeSourceCopySegment, task.GetTaskId(), "")
			if group == nil {
				// 3.0.8 had no groups. An experimental master that already
				// collected its group leaves no independent publication proof.
				continue
			}
			if group.State == model.SegmentChangeStateCommitted {
				targets.Insert(group.NewSegmentIDs...)
				committed.Insert(group.NewSegmentIDs...)
				continue
			}
			// Group persistence can retry until its context expires. Return to
			// the bounded startup retry loop without exposing partial metadata.
			abortCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			err := mt.AbortProducerChange(abortCtx, group, LegacyRestoreFailure)
			cancel()
			if err != nil {
				return nil, nil, err
			}
		}
	}
	return targets, committed, nil
}

func retireLegacyTargets(ctx context.Context, mt *meta.Meta, collectionID int64, targets, committed typeutil.UniqueSet) (typeutil.UniqueSet, error) {
	retired := targets.Complement(committed)
	var bases, deletes []int64
	for id := range retired {
		seg := mt.GetSegment(ctx, id)
		if seg == nil {
			continue
		}
		if seg.GetCollectionID() != collectionID {
			return nil, merr.WrapErrDataIntegrityMsg("legacy copy target %d does not belong to collection %d", id, collectionID)
		}
		// A completed compaction can still serve its old inputs through
		// DataView's index-readiness fallback. They were not retired here.
		if seg.GetState() == commonpb.SegmentState_Dropped && seg.GetCompacted() && !seg.GetIsImporting() {
			retired.Remove(id)
			continue
		}
		if seg.GetLevel() == datapb.SegmentLevel_L0 {
			deletes = append(deletes, id)
		} else {
			bases = append(bases, id)
		}
	}
	// Preserve parent evidence across a crash. Dropping a parent first could
	// turn a partial output into an apparently complete compaction on restart.
	for _, id := range incompleteCopyOutputs(ctx, mt, collectionID, bases) {
		if committed.Contain(id) {
			continue
		}
		if err := setLegacyTargetState(ctx, mt, id, commonpb.SegmentState_Dropped); err != nil {
			return nil, err
		}
		retired.Insert(id)
	}
	for _, id := range bases {
		if err := setLegacyTargetState(ctx, mt, id, commonpb.SegmentState_Dropped); err != nil {
			return nil, err
		}
	}
	if len(deletes) == 0 {
		return retired, nil
	}

	retained := retainedLegacyBases(ctx, mt, collectionID, targets)
	for _, id := range deletes {
		l0 := mt.GetSegment(ctx, id)
		state := commonpb.SegmentState_Dropped
		if meta.IsSegmentHealthy(l0) && slices.ContainsFunc(retained, func(seg *meta.SegmentInfo) bool {
			return legacyL0Applies(l0, seg)
		}) {
			has, err := hasCopiedL0Deletes(l0)
			if err != nil {
				return nil, err
			}
			if has {
				state = commonpb.SegmentState_Flushed
				retired.Remove(id)
			}
		}
		if err := setLegacyTargetState(ctx, mt, id, state); err != nil {
			return nil, err
		}
	}
	return retired, nil
}

// Ordinary writes and their compactions cannot justify publishing a failed
// restore's deletes. Keep them if a surviving base traces to a copy target
// or GC already removed the ancestors needed to rule out restored rows.
func retainedLegacyBases(ctx context.Context, mt *meta.Meta, collectionID int64, targets typeutil.UniqueSet) []*meta.SegmentInfo {
	seen := make(map[int64]bool)
	var mayContainCopy func(*meta.SegmentInfo) bool
	mayContainCopy = func(seg *meta.SegmentInfo) bool {
		if seg == nil || targets.Contain(seg.GetID()) {
			return true
		}
		if len(seg.GetCompactionFrom()) == 0 {
			return seg.GetCreatedByCompaction()
		}
		id := seg.GetID()
		if result, ok := seen[id]; ok {
			return result
		}
		seen[id] = true // Treat cyclic lineage as unknown.
		seen[id] = slices.ContainsFunc(seg.GetCompactionFrom(), func(parent int64) bool {
			return mayContainCopy(mt.GetSegment(ctx, parent))
		})
		return seen[id]
	}
	return mt.SelectSegments(ctx, meta.WithCollection(collectionID), meta.SegmentFilterFunc(func(seg *meta.SegmentInfo) bool {
		return meta.IsFlushState(seg.GetState()) && seg.GetLevel() != datapb.SegmentLevel_L0 &&
			!seg.GetIsFake() && !seg.GetIsImporting() && mayContainCopy(seg)
	}))
}

func setLegacyTargetState(ctx context.Context, mt *meta.Meta, id int64, state commonpb.SegmentState) error {
	seg := mt.GetSegment(ctx, id)
	if seg == nil || (seg.GetState() == state && !seg.GetIsImporting()) {
		return nil
	}
	return mt.UpdateSegmentsInfo(ctx, meta.UpdateStatusOperator(id, state), meta.UpdateIsImporting(id, false))
}

// Match RetrieveSegment's all-parents-present rule against a single snapshot.
// Post-order also handles shared descendants in multi-output compactions.
func incompleteCopyOutputs(ctx context.Context, mt *meta.Meta, collectionID int64, bases []int64) []int64 {
	live := func(seg *meta.SegmentInfo) bool {
		return seg != nil && seg.GetLevel() != datapb.SegmentLevel_L0 && meta.IsFlushState(seg.GetState()) &&
			!seg.GetIsImporting() && !seg.GetIsInvisible() && !seg.GetIsFake()
	}
	if len(bases) == 0 {
		return nil
	}
	children := make(map[int64][]int64)
	for _, seg := range mt.SelectSegments(ctx, meta.WithCollection(collectionID)) {
		parents := seg.GetCompactionFrom()
		// A crash can leave the old DataView pointing to an output we
		// already retired. Include it in the check on the next restart.
		retired := seg.GetState() == commonpb.SegmentState_Dropped && !seg.GetCompacted() && !seg.GetIsImporting()
		if !retired && (!live(seg) || slices.ContainsFunc(parents, func(id int64) bool { return !live(mt.GetSegment(ctx, id)) })) {
			continue
		}
		for _, parent := range parents {
			children[parent] = append(children[parent], seg.GetID())
		}
	}
	seen := typeutil.NewUniqueSet()
	var outputs []int64
	var visit func(int64)
	visit = func(id int64) {
		for _, child := range children[id] {
			if !seen.Contain(child) {
				seen.Insert(child)
				visit(child)
				outputs = append(outputs, child)
			}
		}
	}
	for _, id := range bases {
		visit(id)
	}
	return outputs
}

func legacyL0Applies(l0, base *meta.SegmentInfo) bool {
	return (l0.GetInsertChannel() == "" || base.GetInsertChannel() == "" || l0.GetInsertChannel() == base.GetInsertChannel()) &&
		(l0.GetPartitionID() == common.AllPartitionsID || l0.GetPartitionID() == base.GetPartitionID())
}

func hasCopiedL0Deletes(seg *meta.SegmentInfo) (bool, error) {
	for _, field := range seg.GetDeltalogs() {
		if len(field.GetBinlogs()) > 0 {
			return true, nil
		}
	}
	return meta.HasCommittedManifest(seg)
}

func liveLegacyL0(seg *meta.SegmentInfo, collectionID int64) bool {
	return seg != nil && seg.GetCollectionID() == collectionID && seg.GetLevel() == datapb.SegmentLevel_L0 &&
		meta.IsFlushState(seg.GetState()) && !seg.GetIsImporting() && !seg.GetIsInvisible()
}

func ownsLegacyDeletes(seg *meta.SegmentInfo, collectionID int64) bool {
	if !liveLegacyL0(seg, collectionID) {
		return false
	}
	has, err := hasCopiedL0Deletes(seg)
	return has || err != nil // Never forget a manifest whose contents are unknown.
}

func (c *Checker) legacyDeleteTargets(job CopySegmentJob) typeutil.UniqueSet {
	if job.GetCreatesCollection() || c.Meta == nil {
		return nil
	}
	ids := typeutil.NewUniqueSet()
	for _, mapping := range job.GetIdMappings() {
		id := mapping.GetTargetSegmentId()
		if ownsLegacyDeletes(c.Meta.GetSegment(c.Ctx, id), job.GetCollectionId()) {
			ids.Insert(id)
		}
	}
	return ids
}

// LegacyCopyL0s captures only the still-live inputs of old restores, before
// reading the corresponding base segments. Ordinary WAL-backed L0s never enter it.
type LegacyCopyL0s []*meta.SegmentInfo

func SnapshotLegacyCopyL0s(ctx context.Context, mt *meta.Meta, collectionID int64, ids []int64) LegacyCopyL0s {
	var result LegacyCopyL0s
	for _, id := range ids {
		if seg := mt.GetSegment(ctx, id); liveLegacyL0(seg, collectionID) {
			result = append(result, seg)
		}
	}
	return result
}

func (targets LegacyCopyL0s) HasDeletesFor(segment *meta.SegmentInfo) (bool, error) {
	if segment.GetLevel() == datapb.SegmentLevel_L0 {
		return false, nil
	}
	pending := false
	for _, l0 := range targets {
		if legacyL0Applies(l0, segment) {
			has, err := hasCopiedL0Deletes(l0)
			if err != nil {
				return false, err
			}
			pending = pending || has
		}
	}
	return pending, nil
}

// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package index

import (
	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type segmentIndexRecords struct {
	tasks   *typeutil.ConcurrentMap[int64, *model.SegmentIndex]
	segment *datapb.SegmentInfo
}

func (r segmentIndexRecords) hasAnyRecord() bool {
	if len(r.segment.GetIndexSummaries()) > 0 {
		return true
	}
	return r.tasks != nil && r.tasks.Len() > 0
}

func (r segmentIndexRecords) isIndexFinished(indexID int64) bool {
	task, completed := r.lookup(indexID)
	if completed != nil {
		return true
	}
	return task != nil && !task.IsDeleted && task.IndexState == commonpb.IndexState_Finished
}

func (r segmentIndexRecords) lookup(indexID int64) (*model.SegmentIndex, *datapb.SegmentIndexSummary) {
	var task *model.SegmentIndex
	if r.tasks != nil {
		task, _ = r.tasks.Get(indexID)
	}
	for _, summary := range r.segment.GetIndexSummaries() {
		if summary.GetIndexId() == indexID {
			if task == nil || summary.GetBuildId() > task.BuildID {
				return nil, summary
			}
			break
		}
	}
	return task, nil
}

func (r segmentIndexRecords) coversIndexes(indexIDs []int64, missing typeutil.UniqueSet) bool {
	completed := r.segment.GetIndexSummaries()
	for _, id := range indexIDs {
		if r.tasks != nil {
			if task, _ := r.tasks.Get(id); task != nil {
				// Any retained task satisfies the scheduling existence check.
				continue
			}
		}
		if len(completed) == 0 {
			return false
		}
		missing[id] = struct{}{}
	}
	for _, summary := range completed {
		if len(missing) == 0 {
			break
		}
		if summary != nil {
			delete(missing, summary.GetIndexId())
		}
	}
	covered := len(missing) == 0
	clear(missing)
	return covered
}

func (m *IndexMeta) readSegmentIndexRecords(segmentID int64, read func(segmentIndexRecords)) {
	usesSummaries := m.UsesSegmentSummaries()
	if usesSummaries {
		// Completion publishes the summary before retiring the task under this lock.
		locks := m.getSegmentIndexMapLocks()
		locks.RLock(segmentID)
		defer locks.RUnlock(segmentID)
	}
	var records segmentIndexRecords
	if m.SegmentIndexes != nil {
		records.tasks, _ = m.SegmentIndexes.Get(segmentID)
	}
	if usesSummaries {
		records.segment, _ = m.summarySource.GetSegment(segmentID)
	}
	read(records)
}

// summaryLinearScanThreshold is the maximum number of target or summary entries
// checked via zero-allocation linear scans before switching to a reusable
// IndexID -> summary map in isSegmentIndexed.
const summaryLinearScanThreshold = 16

type segmentSummaryScratch struct {
	byIndexID map[int64]*datapb.SegmentIndexSummary
}

func (s *segmentSummaryScratch) reset(completed []*datapb.SegmentIndexSummary) map[int64]*datapb.SegmentIndexSummary {
	var m map[int64]*datapb.SegmentIndexSummary
	if s != nil && s.byIndexID != nil {
		m = s.byIndexID
		clear(m)
	} else {
		m = make(map[int64]*datapb.SegmentIndexSummary, len(completed))
		if s != nil {
			s.byIndexID = m
		}
	}
	// Populate in reverse so the first occurrence of an IndexId wins with a single
	// map write per entry, preserving exact segmentIndexRecords.lookup semantics.
	for i := len(completed) - 1; i >= 0; i-- {
		if summary := completed[i]; summary != nil {
			m[summary.GetIndexId()] = summary
		}
	}
	return m
}

// isSegmentIndexed reports whether all distinct targetIndexIDs are finished on
// segmentID. A retained task takes precedence over a summary with the same or
// lower BuildID.
func (m *IndexMeta) isSegmentIndexed(segmentID int64, targetIndexIDs []UniqueID, scratch *segmentSummaryScratch) bool {
	usesSummaries := m.UsesSegmentSummaries()
	var records segmentIndexRecords
	if m.SegmentIndexes != nil {
		records.tasks, _ = m.SegmentIndexes.Get(segmentID)
	}
	if usesSummaries {
		if records.tasks == nil {
			// Completion publishes the summary to summarySource BEFORE retiring the
			// task from SegmentIndexes. Observing tasks == nil before reading
			// summarySource therefore guarantees any retired build is already visible
			// in summarySource, avoiding per-segment KeyLock heap allocations on the
			// steady-state path.
			records.segment, _ = m.summarySource.GetSegment(segmentID)
		} else {
			locks := m.getSegmentIndexMapLocks()
			locks.RLock(segmentID)
			defer locks.RUnlock(segmentID)
			records.tasks, _ = m.SegmentIndexes.Get(segmentID)
			records.segment, _ = m.summarySource.GetSegment(segmentID)
		}
	}
	if !records.hasAnyRecord() {
		return false
	}
	completed := records.segment.GetIndexSummaries()
	// Fast O(1) reject when no tasks exist and fewer summaries exist than distinct targets.
	if records.tasks == nil && len(completed) < len(targetIndexIDs) {
		return false
	}
	if len(targetIndexIDs) <= summaryLinearScanThreshold || len(completed) <= summaryLinearScanThreshold {
		for _, indexID := range targetIndexIDs {
			if !records.isIndexFinished(indexID) {
				return false
			}
		}
		return true
	}

	summaryMap := scratch.reset(completed)
	for _, indexID := range targetIndexIDs {
		var task *model.SegmentIndex
		if records.tasks != nil {
			task, _ = records.tasks.Get(indexID)
		}
		summary := summaryMap[indexID]
		// Strictly newer summary wins; for same or newer BuildID, task takes precedence.
		if summary != nil && (task == nil || summary.GetBuildId() > task.BuildID) {
			continue
		}
		if task == nil || task.IsDeleted || task.IndexState != commonpb.IndexState_Finished {
			return false
		}
	}
	return true
}

// segmentIndexSummaries returns the newest build per index ID. A retained task
// takes precedence for the same build until retirement.
func (m *IndexMeta) segmentIndexSummaries(segmentID int64) map[int64]*model.SegmentIndexSummary {
	var summaries map[int64]*model.SegmentIndexSummary
	m.readSegmentIndexRecords(segmentID, func(records segmentIndexRecords) {
		completed := records.segment.GetIndexSummaries()
		if records.tasks == nil && len(completed) == 0 {
			return
		}
		summaries = make(map[int64]*model.SegmentIndexSummary, len(completed))
		for _, summary := range completed {
			summaries[summary.GetIndexId()] = model.SegmentIndexSummaryFromProto(records.segment, summary)
		}
		if records.tasks != nil {
			records.tasks.Range(func(id int64, task *model.SegmentIndex) bool {
				if current := summaries[id]; current == nil || task.BuildID >= current.BuildID {
					summaries[id] = model.SummarizeSegmentIndex(task)
				}
				return true
			})
		}
	})
	return summaries
}

// GetSegmentIndexSummaries returns current builds for confirmed physical live
// definitions. Scheduling and ownership use the unfiltered inventory instead.
func (m *IndexMeta) GetSegmentIndexSummaries(collectionID, segmentID int64) map[int64]*model.SegmentIndexSummary {
	classify := m.indexClassifier(collectionID)
	m.fieldIndexLock.RLock()
	defer m.fieldIndexLock.RUnlock()
	indexes := m.Indexes[collectionID]
	if len(indexes) == 0 {
		return nil
	}
	summaries := m.segmentIndexSummaries(segmentID)
	for id, summary := range summaries {
		index := indexes[id]
		if index == nil || index.IsDeleted || summary.IsDeleted || classify(index) != indexPhysical {
			delete(summaries, id)
		}
	}
	return summaries
}

// GetSegmentIndexSummary returns detached inventory and task state without file metadata.
func (m *IndexMeta) GetSegmentIndexSummary(segmentID, buildID int64) (*model.SegmentIndexSummary, bool) {
	if record, ok := m.GetIndexJob(buildID); ok {
		return model.SummarizeSegmentIndex(record), record.SegmentID == segmentID
	}
	return m.completedIndexSummary(segmentID, buildID)
}

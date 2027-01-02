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
	"math/bits"
	"strconv"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

// HasPendingTruncate also applies to manual compactions, which may bypass
// the collection's automatic compaction setting.
func HasPendingTruncate(collectionID int64) bool {
	return broadcast.HasPendingBroadcast(collectionID, message.MessageTypeTruncateCollection)
}

// HasPendingSnapshot protects late-published imports until the snapshot's
// per-shard cuts and referenced objects have been committed.
func HasPendingSnapshot(collectionID int64) bool {
	return broadcast.HasPendingBroadcast(collectionID, message.MessageTypeCreateSnapshot)
}

func HasPendingTruncateOrSnapshot(collectionID int64) bool {
	return broadcast.HasPendingBroadcast(collectionID, message.MessageTypeTruncateCollection, message.MessageTypeCreateSnapshot)
}

// IsCollectionAutoCompactionExplicitlyDisabled reports whether coll itself
// permanently opts out of automatic compaction (external collection or an
// explicit collection.autoCompaction.enabled=false/invalid property),
// independent of the global DataCoordCfg.EnableAutoCompaction switch.
func IsCollectionAutoCompactionExplicitlyDisabled(coll *meta.CollectionInfo) bool {
	if coll == nil {
		return false
	}
	if coll.IsExternal() {
		return true
	}
	if v, ok := common.GetStringValue(coll.Properties, common.CollectionAutoCompactionKey); ok {
		enabled, err := strconv.ParseBool(v)
		return err != nil || !enabled
	}
	return false
}

// CheckCollectionAutoCompaction reports whether automatic compaction is enabled
// for coll and, when disabled, whether it is only temporarily blocked by an
// in-flight truncate/snapshot broadcast or a legacy collection.on.truncating
// property. Permanent disablement (external collection, explicit collection
// property false, or global auto compaction disabled) takes precedence over
// temporary blocks. Evaluating all conditions in a single pass avoids a TOCTOU
// window where a broadcast completes between separate checks.
func CheckCollectionAutoCompaction(coll *meta.CollectionInfo) (enabled bool, temporarilyBlocked bool) {
	if coll == nil {
		return false, false
	}
	if coll.IsExternal() {
		mlog.Debug(context.TODO(), "collection auto compaction disabled for external collection", mlog.FieldCollectionID(coll.ID))
		return false, false
	}
	configEnabled, err := isCollectionAutoCompactionConfigEnabled(coll.Properties)
	if err != nil {
		mlog.Warn(context.TODO(), "collection properties auto compaction not valid, returning false", mlog.Err(err))
		return false, false
	}
	if !configEnabled {
		return false, false
	}
	// Older coordinators leave this property until truncate AckAll succeeds.
	if _, ok := common.GetStringValue(coll.Properties, common.CollectionOnTruncatingKey); ok {
		return false, true
	}
	if HasPendingTruncateOrSnapshot(coll.ID) {
		return false, true
	}
	return true, false
}

func IsCollectionAutoCompactionEnabled(coll *meta.CollectionInfo) bool {
	enabled, _ := CheckCollectionAutoCompaction(coll)
	return enabled
}

func HasTooManyDeletions(segment *meta.SegmentInfo) bool {
	stats := segment.EnsureStats()
	deltaLogCount := int(stats.GetDeltaBinlogCount())
	totalDeletedRows := int(stats.GetDeleteNumRows())
	totalDeleteLogSize := stats.GetDeltaBinlogSize()

	// Too many deltalog files, accumulates IO count.
	if deltaLogCount > Params.DataCoordCfg.SingleCompactionDeltalogMaxNum.GetAsInt() {
		mlog.Info(context.TODO(), "delta logs file count exceeds threshold",
			mlog.FieldSegmentID(segment.ID),
			mlog.Int("delta log count", deltaLogCount),
			mlog.Int("file number threshold", Params.DataCoordCfg.SingleCompactionDeltalogMaxNum.GetAsInt()),
		)
		return true
	}

	// The proportion of deleted rows is too large, int64 PK tends to accumulates deleted row counts.
	if float64(totalDeletedRows)/float64(segment.GetNumOfRows()) >= Params.DataCoordCfg.SingleCompactionRatioThreshold.GetAsFloat() {
		mlog.Info(context.TODO(), "deleted entities rows proportion exceeds threshold",
			mlog.FieldSegmentID(segment.ID),
			mlog.Int64("number of rows", segment.GetNumOfRows()),
			mlog.Int("deleted rows", totalDeletedRows),
			mlog.Float64("proportion threshold", Params.DataCoordCfg.SingleCompactionRatioThreshold.GetAsFloat()),
		)
		return true
	}

	// Delete size is too large, varchar PK tends to accumulates deltalog size.
	if totalDeleteLogSize > Params.DataCoordCfg.SingleCompactionDeltaLogMaxSize.GetAsInt64() {
		mlog.Info(context.TODO(), "total delete entries size exceeds threshold",
			mlog.FieldSegmentID(segment.ID),
			mlog.Int64("numRows", segment.GetNumOfRows()),
			mlog.Int64("delete entries size", totalDeleteLogSize),
			mlog.Int64("size threshold", Params.DataCoordCfg.SingleCompactionDeltaLogMaxSize.GetAsInt64()),
		)
		return true
	}

	return false
}

func canTriggerSortCompaction(segment *meta.SegmentInfo) bool {
	return segment.GetState() == commonpb.SegmentState_Flushed &&
		segment.GetLevel() != datapb.SegmentLevel_L0 &&
		!segment.GetIsSorted() &&
		!segment.GetIsImporting() &&
		!segment.IsCompacting
}

func GetExpectedSegmentSize(indexMeta *index.IndexMeta, collectionID int64, schema *schemapb.CollectionSchema) int64 {
	allDiskIndex := indexMeta.AllDenseWithDiskIndex(collectionID, schema)
	if allDiskIndex {
		// Only if all dense vector fields index type are DiskANN, recalc segment max size here.
		return Params.DataCoordCfg.DiskSegmentMaxSize.GetAsInt64() * 1024 * 1024
	}
	// If some dense vector fields index type are not DiskANN, recalc segment max size using default policy.
	return Params.DataCoordCfg.SegmentMaxSize.GetAsInt64() * 1024 * 1024
}

// GetSegmentMaxRows returns the number of rows a segment is capped at,
// dataCoord.segment.maxRows, or 0 when no cap applies.
//
// Segments are sized in bytes. A segment of maxSize bytes of narrow rows holds
// tens of millions of rows, and the per-segment serial work (scalar index
// build, delete replay at load) grows with the row count. So a segment is full
// at maxSize bytes or at this many rows, whichever comes first, for every
// collection. The cap counts rows; it does not depend on the schema or on any
// estimate of the row size, so it does not change when a vector field or a
// function field is added or dropped: wide rows reach the byte limit first and
// are not affected by it.
//
// The cap is an absolute number of rows and does not follow the byte limit.
// With maxSize S a collection is affected when maxRows of its rows take less
// than S, so a deployment that raises maxSize should raise maxRows with it.
func GetSegmentMaxRows() int64 {
	return max(Params.DataCoordCfg.SegmentMaxRows.GetAsInt64(), 0)
}

// MinRowSize converts the row cap into the minimum number of bytes one row is
// charged when a segment is sized for compaction: expectedSize / maxRows, or 0
// when no cap applies. Charging max(bytes, rows x MinRowSize) makes a segment
// reach expectedSize exactly when it holds expectedSize bytes or maxRows rows,
// whichever comes first, so the byte based planners apply the row cap without
// a second dimension.
func MinRowSize(expectedSize, maxRows int64) float64 {
	if expectedSize <= 0 || maxRows <= 0 {
		return 0
	}
	return float64(expectedSize) / float64(maxRows)
}

// RowCappedSize is the size a group of segments holding size bytes and rows
// rows is charged under the row cap: max(size, rows x MinRowSize).
func RowCappedSize(size float64, rows int64, expectedSize, maxRows int64) float64 {
	return max(size, float64(rows)*MinRowSize(expectedSize, maxRows))
}

// PlanMaxSegmentRows is the row count a compaction writer cuts an output
// segment at for a plan whose byte target is planMaxSize: the row cap scaled
// by planMaxSize / expectedSize, so that the writer and the planner agree on
// which outputs are full. 0 means the writer cuts on bytes only.
func PlanMaxSegmentRows(planMaxSize, expectedSize, maxRows int64) int64 {
	if planMaxSize <= 0 || expectedSize <= 0 || maxRows <= 0 {
		return 0
	}
	if planMaxSize >= expectedSize {
		return maxRows
	}
	// The product can exceed 64 bits, but the quotient is less than maxRows.
	hi, lo := bits.Mul64(uint64(maxRows), uint64(planMaxSize))
	rows, _ := bits.Div64(hi, lo, uint64(expectedSize))
	return max(int64(rows), 1)
}

func IsNormalManualCompactionCandidate(mt *meta.Meta, segment *meta.SegmentInfo) bool {
	return IsNormalManualCompactionSegment(segment) &&
		IsSharedCompactionSelectable(mt, segment) &&
		IsMixCompactionSelectable(mt, segment)
}

func SummaryCompactionState(triggerID int64, tasks []*datapb.CompactionTask) *CompactionInfo {
	ret := &CompactionInfo{}
	var executingCnt, pipeliningCnt, completedCnt, failedCnt, timeoutCnt, analyzingCnt, indexingCnt, cleanedCnt, metaSavedCnt, stats, unclassifiedCnt int
	mergeInfos := make(map[int64]*milvuspb.CompactionMergeInfo)

	for _, task := range tasks {
		if task == nil {
			continue
		}
		switch task.GetState() {
		case datapb.CompactionTaskState_executing:
			executingCnt++
		case datapb.CompactionTaskState_pipelining:
			pipeliningCnt++
		case datapb.CompactionTaskState_completed:
			completedCnt++
		case datapb.CompactionTaskState_failed:
			failedCnt++
		case datapb.CompactionTaskState_timeout:
			timeoutCnt++
		case datapb.CompactionTaskState_analyzing:
			analyzingCnt++
		case datapb.CompactionTaskState_indexing:
			indexingCnt++
		case datapb.CompactionTaskState_cleaned:
			cleanedCnt++
			switch task.GetTerminalState() {
			case datapb.CompactionTaskState_unknown:
				// terminal_state is unknown for tasks cleaned before the field
				// was introduced. Preserve their historical successful outcome.
				completedCnt++
			case datapb.CompactionTaskState_completed:
				completedCnt++
			case datapb.CompactionTaskState_failed:
				failedCnt++
			case datapb.CompactionTaskState_timeout:
				timeoutCnt++
			default:
				unclassifiedCnt++
			}
		case datapb.CompactionTaskState_meta_saved:
			metaSavedCnt++
		case datapb.CompactionTaskState_statistic:
			stats++
		default:
			unclassifiedCnt++
		}
		mergeInfos[task.GetPlanID()] = GetCompactionMergeInfo(task)
	}

	ret.ExecutingCnt = executingCnt + pipeliningCnt + analyzingCnt + indexingCnt + metaSavedCnt + stats
	ret.CompletedCnt = completedCnt
	ret.TimeoutCnt = timeoutCnt
	ret.FailedCnt = failedCnt
	ret.UnclassifiedCnt = unclassifiedCnt
	ret.MergeInfos = mergeInfos

	if triggerID == -1 && len(tasks) == 0 {
		ret.State = commonpb.CompactionState_Completed
	} else if ret.UnclassifiedCnt != 0 {
		ret.State = commonpb.CompactionState_UndefiedState
	} else if ret.ExecutingCnt != 0 {
		ret.State = commonpb.CompactionState_Executing
	} else if ret.CompletedCnt+ret.FailedCnt+ret.TimeoutCnt != 0 {
		ret.State = commonpb.CompactionState_Completed
	} else {
		ret.State = commonpb.CompactionState_UndefiedState
	}

	mlog.Info(context.TODO(), "compaction states",
		mlog.Int64("triggerID", triggerID),
		mlog.String("state", ret.State.String()),
		mlog.Int("executingCnt", executingCnt),
		mlog.Int("pipeliningCnt", pipeliningCnt),
		mlog.Int("completedCnt", completedCnt),
		mlog.Int("failedCnt", failedCnt),
		mlog.Int("timeoutCnt", timeoutCnt),
		mlog.Int("analyzingCnt", analyzingCnt),
		mlog.Int("indexingCnt", indexingCnt),
		mlog.Int("cleanedCnt", cleanedCnt),
		mlog.Int("metaSavedCnt", metaSavedCnt),
		mlog.Int("unclassifiedCnt", unclassifiedCnt))
	return ret
}

type CompactionInfo struct {
	State           commonpb.CompactionState
	ExecutingCnt    int
	CompletedCnt    int
	FailedCnt       int
	TimeoutCnt      int
	UnclassifiedCnt int
	MergeInfos      map[int64]*milvuspb.CompactionMergeInfo
}

func isCollectionAutoCompactionConfigEnabled(properties []*commonpb.KeyValuePair) (bool, error) {
	v, ok := common.GetStringValue(properties, common.CollectionAutoCompactionKey)
	if ok {
		enabled, err := strconv.ParseBool(v)
		if err != nil {
			return false, err
		}
		return enabled, nil
	}
	return Params.DataCoordCfg.EnableAutoCompaction.GetAsBool(), nil
}

// getCollectionAutoCompactionEnabled returns whether auto compaction for collection is enabled.
// if not set, returns global auto compaction config.
func GetCollectionAutoCompactionEnabled(properties []*commonpb.KeyValuePair) (bool, error) {
	// Older coordinators leave this property until truncate AckAll succeeds.
	if _, ok := common.GetStringValue(properties, common.CollectionOnTruncatingKey); ok {
		return false, nil
	}
	return isCollectionAutoCompactionConfigEnabled(properties)
}

func GetCompactionMergeInfo(task *datapb.CompactionTask) *milvuspb.CompactionMergeInfo {
	/*
		segments := task.GetPlan().GetSegmentBinlogs()
		var sources []int64
		for _, s := range segments {
			sources = append(sources, s.GetSegmentID())
		}
	*/
	var target int64 = -1
	if len(task.GetResultSegments()) > 0 {
		target = task.GetResultSegments()[0]
	}
	typ := task.GetType()
	switch typ {
	case datapb.CompactionType_RestoreLevel0DeleteCompaction:
		typ = datapb.CompactionType_Level0DeleteCompaction
	case datapb.CompactionType_HashSplitCompaction:
		// The public protocol has no hash-split type. Keep the plan, state
		// and all input/output IDs available to existing clients.
		typ = datapb.CompactionType_UndefinedCompaction
	}
	return &milvuspb.CompactionMergeInfo{
		Sources:       task.GetInputSegments(),
		Target:        target,
		PlanId:        task.GetPlanID(),
		TriggerId:     task.GetTriggerID(),
		CollectionId:  task.GetCollectionID(),
		PartitionId:   task.GetPartitionID(),
		Channel:       task.GetChannel(),
		Type:          commonpb.CompactionType(typ),
		State:         commonpb.CompactionTaskState(task.GetState()),
		FailureReason: task.GetFailReason(),
		Targets:       task.GetResultSegments(),
	}
}

func IsNormalManualCompactionSegment(segment *meta.SegmentInfo) bool {
	return meta.IsSegmentHealthy(segment) &&
		meta.IsFlushed(segment) &&
		!segment.GetIsImporting() &&
		segment.GetLevel() != datapb.SegmentLevel_L0 &&
		segment.GetLevel() != datapb.SegmentLevel_L2
}

func IsSharedCompactionSelectable(mt *meta.Meta, segment *meta.SegmentInfo) bool {
	return !segment.IsCompacting && !mt.IsSegmentCompactionProtected(segment.GetID())
}

func IsMixCompactionSelectable(mt *meta.Meta, segment *meta.SegmentInfo) bool {
	if segment.GetIsInvisible() {
		return false
	}
	if segment.GetIsSorted() {
		return true
	}
	if mt == nil || mt.IndexCatalog == nil {
		return false
	}
	pk := meta.NewPKLookupPolicy(mt.GetCollection(segment.GetCollectionID()))
	return pk.Builds(segment) && mt.IndexCatalog.GetPKLookupIndexReady(segment.GetCollectionID(), segment.GetID(), pk.FieldID)
}

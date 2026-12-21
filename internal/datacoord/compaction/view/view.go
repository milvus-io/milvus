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

package view

import (
	"fmt"
	"time"

	"github.com/samber/lo"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type CompactionView interface {
	GetGroupLabel() *CompactionGroupLabel
	GetSegmentsView() []*SegmentView
	Append(segments ...*SegmentView)
	String() string
	Trigger() (CompactionView, string)
	ForceTrigger() (CompactionView, string)
	ForceTriggerAll() ([]CompactionView, string)
	GetTriggerID() int64
	GetTotalSize() float64
	GetCollectionTTL() time.Duration
}

func SumSegmentSize(views []*SegmentView) float64 {
	return lo.SumBy(views, func(v *SegmentView) float64 { return v.Size })
}

type FullViews struct {
	collections map[int64][]*SegmentView // collectionID
}

type SegmentViewSelector func(view *SegmentView) bool

func (v *FullViews) GetSegmentViewBy(collectionID UniqueID, selector SegmentViewSelector) []*SegmentView {
	views, ok := v.collections[collectionID]
	if !ok {
		return nil
	}

	var ret []*SegmentView

	for _, view := range views {
		if selector == nil || selector(view) {
			ret = append(ret, view.Clone())
		}
	}

	return ret
}

type CompactionGroupLabel struct {
	CollectionID UniqueID
	PartitionID  UniqueID
	Channel      string
}

func (label *CompactionGroupLabel) Key() string {
	return fmt.Sprintf("%d-%s", label.PartitionID, label.Channel)
}

func (label *CompactionGroupLabel) IsMinGroup() bool {
	return len(label.Channel) != 0 && label.PartitionID != 0 && label.CollectionID != 0
}

func (label *CompactionGroupLabel) Equal(other *CompactionGroupLabel) bool {
	return other != nil &&
		other.CollectionID == label.CollectionID &&
		other.PartitionID == label.PartitionID &&
		other.Channel == label.Channel
}

func (label *CompactionGroupLabel) String() string {
	return fmt.Sprintf("coll=%d, part=%d, channel=%s", label.CollectionID, label.PartitionID, label.Channel)
}

type SegmentView struct {
	ID UniqueID

	Label *CompactionGroupLabel

	State commonpb.SegmentState
	Level datapb.SegmentLevel

	// positions
	startPos *msgpb.MsgPosition
	DmlPos   *msgpb.MsgPosition

	// size
	Size       float64
	ExpireSize float64
	DeltaSize  float64

	NumOfRows int64
	MaxRowNum int64

	// file numbers
	BinlogCount   int
	StatslogCount int
	DeltalogCount int

	// row count
	DeltaRowCount int
}

func (s *SegmentView) Clone() *SegmentView {
	return &SegmentView{
		ID:            s.ID,
		Label:         s.Label,
		State:         s.State,
		Level:         s.Level,
		startPos:      s.startPos,
		DmlPos:        s.DmlPos,
		Size:          s.Size,
		ExpireSize:    s.ExpireSize,
		DeltaSize:     s.DeltaSize,
		BinlogCount:   s.BinlogCount,
		StatslogCount: s.StatslogCount,
		DeltalogCount: s.DeltalogCount,
		DeltaRowCount: s.DeltaRowCount,
		NumOfRows:     s.NumOfRows,
		MaxRowNum:     s.MaxRowNum,
	}
}

func GetViewsByInfo(segments ...*meta.SegmentInfo) []*SegmentView {
	return lo.Map(segments, func(segment *meta.SegmentInfo, _ int) *SegmentView {
		stats := segment.EnsureStats()
		numOfRows := segment.GetNumOfRows()
		deltaRows := stats.GetDeleteNumRows()
		if segment.GetLevel() == datapb.SegmentLevel_L0 {
			// L0 views count all pending DELETE and UPDATE PK operations.
			deltaRows += stats.GetUpdateNumRows()
			numOfRows = deltaRows
		}
		return &SegmentView{
			ID: segment.ID,
			Label: &CompactionGroupLabel{
				CollectionID: segment.CollectionID,
				PartitionID:  segment.PartitionID,
				Channel:      segment.GetInsertChannel(),
			},

			State: segment.GetState(),
			Level: segment.GetLevel(),

			// positions
			startPos: segment.GetStartPosition(),
			DmlPos:   segment.GetDmlPosition(),

			// File sizes/counts come from Statistics. StatslogCount stays on
			// the array path because Statistics has no per-segment stat-file
			// count; V3 segments' empty statslogs read as 0, which matches
			// the manifest-driven layout.
			DeltaSize:     float64(stats.GetDeltaBinlogSize()),
			DeltalogCount: int(stats.GetDeltaBinlogCount()),
			DeltaRowCount: int(deltaRows),

			Size:          float64(stats.GetInsertBinlogSize()),
			BinlogCount:   int(stats.GetInsertBinlogCount()),
			StatslogCount: GetBinlogCount(segment.GetStatslogs()),

			NumOfRows: numOfRows,
			MaxRowNum: segment.MaxRowNum,
			// TODO: set the following
			// ExpireSize float64
		}
	})
}

func (v *SegmentView) Equal(other *SegmentView) bool {
	return v.Size == other.Size &&
		v.ExpireSize == other.ExpireSize &&
		v.DeltaSize == other.DeltaSize &&
		v.BinlogCount == other.BinlogCount &&
		v.StatslogCount == other.StatslogCount &&
		v.DeltalogCount == other.DeltalogCount &&
		v.NumOfRows == other.NumOfRows &&
		v.DeltaRowCount == other.DeltaRowCount
}

func (v *SegmentView) String() string {
	return fmt.Sprintf("ID=%d, label=<%s>, state=%s, level=%s, binlogSize=%.2f, binlogCount=%d, deltaSize=%.2f, deltalogCount=%d, deltaRowCount=%d, expireSize=%.2f",
		v.ID, v.Label, v.State.String(), v.Level.String(), v.Size, v.BinlogCount, v.DeltaSize, v.DeltalogCount, v.DeltaRowCount, v.ExpireSize)
}

func (v *SegmentView) LevelZeroString() string {
	return fmt.Sprintf("<ID=%d, level=%s, deltaSize=%.2f, deltaLogCount=%d, deltaRowCount=%d>",
		v.ID, v.Level.String(), v.DeltaSize, v.DeltalogCount, v.DeltaRowCount)
}

// ValidateL0Deltalogs checks explicit inputs against independent persisted counts.
// Manifest-backed sources resolve their files on the worker.
func ValidateL0Deltalogs(s *meta.SegmentInfo) error {
	if s.GetManifestPath() != "" {
		// The worker can resolve only DELETE logs from an L0 manifest.
		if s.GetStats().GetUpdateNumRows() != 0 {
			return merr.WrapErrDataIntegrityMsg("manifest-backed L0 input %d reports UPDATE keys", s.GetID())
		}
		return nil
	}
	if expected := s.GetStats().GetDeltaBinlogCount(); expected > 0 {
		if count := GetBinlogCount(s.GetDeltalogs()); int64(count) != expected {
			return merr.WrapErrDataIntegrityMsg("L0 input %d has %d delta files, expected %d", s.GetID(), count, expected)
		}
	}
	ids, paths := typeutil.NewUniqueSet(), typeutil.NewSet[string]()
	expected := s.GetStats().GetUpdateNumRows()
	remaining := expected
	remainingDeletes := s.GetStats().GetDeleteNumRows()
	checkDeletes := remainingDeletes > 0
	for _, field := range s.GetDeltalogs() {
		for _, file := range field.GetBinlogs() {
			id, path := file.GetLogID(), file.GetLogPath()
			if (id != 0 && ids.Contain(id)) || (path != "" && paths.Contain(path)) {
				return merr.WrapErrDataIntegrityMsg("L0 input %d repeats delta file %d (%s)", s.GetID(), id, path)
			}
			ids.Insert(id)
			paths.Insert(path)
			// A legacy DELETE without a count makes the total unverifiable.
			if checkDeletes && file.GetUpdateKeys() == 0 {
				if count := storage.DeleteKeyCount(file); count <= 0 {
					checkDeletes = false
				} else if remainingDeletes >= 0 {
					remainingDeletes -= count
				}
			}
			// Legacy statistics can omit the UPDATE count.
			if expected > 0 {
				if keys := file.GetUpdateKeys(); keys < 0 || keys > remaining {
					return merr.WrapErrDataIntegrityMsg("L0 input %d has inconsistent UPDATE key counts", s.GetID())
				}
				remaining -= file.GetUpdateKeys()
			}
		}
	}
	if checkDeletes && remainingDeletes != 0 {
		return merr.WrapErrDataIntegrityMsg("L0 input %d has inconsistent DELETE key counts", s.GetID())
	}
	if remaining > 0 {
		return merr.WrapErrDataIntegrityMsg("L0 input %d is missing %d UPDATE keys", s.GetID(), remaining)
	}
	return nil
}

func GetBinlogCount(fieldBinlogs []*datapb.FieldBinlog) int {
	var num int
	for _, binlog := range fieldBinlogs {
		num += len(binlog.GetBinlogs())
	}
	return num
}

func GetBinlogEntriesNum(fieldBinlogs []*datapb.FieldBinlog) int {
	var num int
	for _, fbinlog := range fieldBinlogs {
		for _, binlog := range fbinlog.GetBinlogs() {
			num += int(binlog.GetEntriesNum())
		}
	}
	return num
}

func GetBinlogSizeAsBytes(fieldBinlogs []*datapb.FieldBinlog) float64 {
	var deltaSize float64
	for _, deltaLogs := range fieldBinlogs {
		for _, l := range deltaLogs.GetBinlogs() {
			deltaSize += float64(l.GetMemorySize())
		}
	}
	return deltaSize
}

type CompactTime struct {
	StartTime     Timestamp
	ExpireTime    Timestamp
	CollectionTTL time.Duration
}

// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package compaction

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/suite"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/policy"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/view"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestL0CompactionPolicySuite(t *testing.T) {
	suite.Run(t, new(L0CompactionPolicySuite))
}

type L0CompactionPolicySuite struct {
	suite.Suite

	mockAlloc          *allocator.MockAllocator
	mockTriggerManager *MockTriggerManager
	testLabel          *view.CompactionGroupLabel
	handler            meta.Handler
	inspector          *MockCompactionInspector
	collection         *meta.CollectionInfo

	l0Policy *policy.L0CompactionPolicy
}

func (s *L0CompactionPolicySuite) SetupTest() {
	s.testLabel = &view.CompactionGroupLabel{
		CollectionID: 1,
		PartitionID:  10,
		Channel:      "ch-1",
	}

	segments := policy.GenSegmentsForMeta(s.testLabel)
	mt := &meta.Meta{
		Segments:    meta.NewSegmentsInfo(),
		Collections: typeutil.NewConcurrentMap[UniqueID, *meta.CollectionInfo](),
	}
	for id, segment := range segments {
		mt.Segments.SetSegment(id, segment)
	}
	s.collection = &meta.CollectionInfo{
		ID:     s.testLabel.CollectionID,
		Schema: &schemapb.CollectionSchema{},
	}
	mt.Collections.Insert(s.testLabel.CollectionID, s.collection)
	s.mockAlloc = allocator.NewMockAllocator(s.T())
	s.l0Policy = policy.NewL0CompactionPolicy(mt, s.mockAlloc)
}

func (s *L0CompactionPolicySuite) TestActiveToIdle() {
	paramtable.Get().Save(paramtable.Get().DataCoordCfg.L0CompactionTriggerInterval.Key, "1")
	defer paramtable.Get().Reset(paramtable.Get().DataCoordCfg.L0CompactionTriggerInterval.Key)

	s.mockAlloc.EXPECT().AllocID(mock.Anything).Return(1, nil)
	s.l0Policy.OnCollectionUpdate(1)
	s.Require().EqualValues(1, s.l0Policy.ActiveCollections.GetActiveCollections()[0])

	<-time.After(3 * time.Second)

	for range 3 {
		gotViews, err := s.l0Policy.Trigger(context.Background())
		s.NoError(err)
		s.NotNil(gotViews)
		s.NotEmpty(gotViews)
		_, ok := gotViews[policy.TriggerTypeLevelZeroViewChange]
		s.True(ok)
	}

	s.Empty(s.l0Policy.ActiveCollections.GetActiveCollections())
	gotViews, err := s.l0Policy.Trigger(context.Background())
	s.NoError(err)
	s.NotNil(gotViews)
	s.NotEmpty(gotViews)
	_, ok := gotViews[policy.TriggerTypeLevelZeroViewIDLE]
	s.True(ok)
}

func (s *L0CompactionPolicySuite) TestTriggerIdle() {
	s.Require().Empty(s.l0Policy.ActiveCollections.GetActiveCollections())
	s.mockAlloc.EXPECT().AllocID(mock.Anything).Return(1, nil)
	events, err := s.l0Policy.Trigger(context.Background())
	s.NoError(err)
	s.NotEmpty(events)

	gotViews, ok := events[policy.TriggerTypeLevelZeroViewChange]
	s.False(ok)
	s.Empty(gotViews)

	gotViews, ok = events[policy.TriggerTypeLevelZeroViewIDLE]
	s.True(ok)
	s.NotNil(gotViews)
	s.Equal(1, len(gotViews))

	cView := gotViews[0]
	s.Equal(s.testLabel, cView.GetGroupLabel())
	s.Equal(3, len(cView.GetSegmentsView()))
	for _, cv := range cView.GetSegmentsView() {
		s.Equal(datapb.SegmentLevel_L0, cv.Level)
	}

	mlog.Info(context.TODO(), "cView", mlog.String("string", cView.String()))
}

func (s *L0CompactionPolicySuite) TestActiveCollectionWithoutL0() {
	m := &meta.Meta{
		Segments:    meta.NewSegmentsInfo(),
		Collections: typeutil.NewConcurrentMap[UniqueID, *meta.CollectionInfo](),
	}
	m.Collections.Insert(s.collection.ID, s.collection)
	m.Segments.SetSegment(1, policy.GenTestSegmentInfo(s.testLabel, 1, datapb.SegmentLevel_L1, commonpb.SegmentState_Flushed))
	s.l0Policy.Meta = m
	s.mockAlloc.EXPECT().AllocID(mock.Anything).Return(1, nil)
	s.l0Policy.OnCollectionUpdate(s.collection.ID)
	active := s.l0Policy.ActiveCollections.Collections[s.collection.ID]

	events, err := s.l0Policy.Trigger(context.Background())
	s.Require().NoError(err)
	s.Empty(events)
	s.ElementsMatch([]int64{s.collection.ID}, s.l0Policy.ActiveCollections.GetActiveCollections())
	s.EqualValues(1, active.ReadCount.Load())

	// A newly eligible L0 keeps the active classification from the preceding pass.
	segment := policy.GenTestSegmentInfo(s.testLabel, 2, datapb.SegmentLevel_L0, commonpb.SegmentState_Flushed)
	segment.DmlPosition = &msgpb.MsgPosition{Timestamp: 1}
	m.Segments.SetSegment(2, segment)
	events, err = s.l0Policy.Trigger(context.Background())
	s.Require().NoError(err)
	s.Len(events[policy.TriggerTypeLevelZeroViewChange], 1)
	s.Empty(events[policy.TriggerTypeLevelZeroViewIDLE])

	// An in-flight L0 leaves the L1-only collection participating in idle aging.
	m.Segments.SetIsCompacting(2, true)
	active.LastRefresh = time.Now().Add(-4 * paramtable.Get().DataCoordCfg.L0CompactionTriggerInterval.GetAsDuration(time.Second))
	events, err = s.l0Policy.Trigger(context.Background())
	s.Require().NoError(err)
	s.Empty(events)
	s.Empty(s.l0Policy.ActiveCollections.GetActiveCollections())

	// When no eligible segment remains, the stale active entry is removed immediately.
	s.l0Policy.OnCollectionUpdate(s.collection.ID)
	m.Segments.SetIsCompacting(1, true)
	_, err = s.l0Policy.Trigger(context.Background())
	s.Require().NoError(err)
	s.Empty(s.l0Policy.ActiveCollections.GetActiveCollections())
}

func (s *L0CompactionPolicySuite) TestTriggerViewChange() {
	segArgs := []struct {
		ID   UniqueID
		PosT Timestamp

		DelatLogSize  int64
		DeltaLogCount int
	}{
		{500, 10000, 4 * meta.MB, 1},
		{501, 10000, 4 * meta.MB, 1},
		{502, 10000, 4 * meta.MB, 1},
		{503, 50000, 4 * meta.MB, 1},
	}

	segments := make(map[int64]*meta.SegmentInfo)
	for _, arg := range segArgs {
		info := policy.GenTestSegmentInfo(s.testLabel, arg.ID, datapb.SegmentLevel_L0, commonpb.SegmentState_Flushed)
		info.Deltalogs = policy.GenTestBinlogs(arg.DeltaLogCount, arg.DelatLogSize)
		info.DmlPosition = &msgpb.MsgPosition{Timestamp: arg.PosT}
		segments[arg.ID] = info
	}
	mt := &meta.Meta{
		Segments:    meta.NewSegmentsInfo(),
		Collections: typeutil.NewConcurrentMap[UniqueID, *meta.CollectionInfo](),
	}
	mt.Collections.Insert(s.testLabel.CollectionID, &meta.CollectionInfo{
		ID:     s.testLabel.CollectionID,
		Schema: &schemapb.CollectionSchema{},
	})
	for id, segment := range segments {
		mt.Segments.SetSegment(id, segment)
	}
	s.l0Policy.Meta = mt
	s.mockAlloc.EXPECT().AllocID(mock.Anything).Return(1, nil)

	s.l0Policy.OnCollectionUpdate(s.testLabel.CollectionID)
	events, err := s.l0Policy.Trigger(context.Background())
	s.NoError(err)
	s.Equal(1, len(events))
	gotViews, ok := events[policy.TriggerTypeLevelZeroViewChange]
	s.True(ok)
	s.Equal(1, len(gotViews))

	gotViews, ok = events[policy.TriggerTypeLevelZeroViewIDLE]
	s.False(ok)
	s.Empty(gotViews)
}

func (s *L0CompactionPolicySuite) TestTriggerSkipExternalCollection() {
	defer func() {
		s.collection.Schema = &schemapb.CollectionSchema{}
	}()
	s.collection.Schema = &schemapb.CollectionSchema{
		ExternalSource: "s3://foo",
		Fields: []*schemapb.FieldSchema{
			{
				FieldID:       1,
				Name:          "external_pk",
				DataType:      schemapb.DataType_Int64,
				ExternalField: "pk_col",
			},
		},
	}

	s.mockAlloc.EXPECT().AllocID(mock.Anything).Return(1, nil).Maybe()
	events, err := s.l0Policy.Trigger(context.Background())
	s.NoError(err)
	s.Empty(events)
}

func (s *L0CompactionPolicySuite) TestManualTrigger() {
	s.mockAlloc.EXPECT().AllocID(mock.Anything).Return(1, nil)
	s.l0Policy.TriggerOneCollection(context.Background(), s.testLabel.CollectionID)
}

func (s *L0CompactionPolicySuite) TestPositionFiltering() {
	segArgs := []struct {
		ID    UniqueID
		Level datapb.SegmentLevel
		State commonpb.SegmentState
		PosT  Timestamp

		InsertLogSize  int64
		InsertLogCount int

		DelatLogSize  int64
		DeltaLogCount int
	}{
		{100, datapb.SegmentLevel_L0, commonpb.SegmentState_Flushed, 10000, 0, 0, 4 * meta.MB, 1},
		{101, datapb.SegmentLevel_L0, commonpb.SegmentState_Flushed, 20000, 0, 0, 4 * meta.MB, 1},
		{102, datapb.SegmentLevel_L0, commonpb.SegmentState_Flushed, 30000, 0, 0, 4 * meta.MB, 1},
		{103, datapb.SegmentLevel_L0, commonpb.SegmentState_Flushed, 40000, 0, 0, 4 * meta.MB, 1},
		{104, datapb.SegmentLevel_L0, commonpb.SegmentState_Flushed, 50000, 0, 0, 4 * meta.MB, 1},
		{200, datapb.SegmentLevel_L1, commonpb.SegmentState_Growing, 35000, 10 * meta.MB, 1, 0, 0},
		{201, datapb.SegmentLevel_L1, commonpb.SegmentState_Growing, 60000, 10 * meta.MB, 1, 0, 0},
	}

	segments := make(map[int64]*meta.SegmentInfo)
	for _, arg := range segArgs {
		info := policy.GenTestSegmentInfo(s.testLabel, arg.ID, arg.Level, arg.State)
		if info.Level == datapb.SegmentLevel_L0 || info.State == commonpb.SegmentState_Flushed {
			info.Deltalogs = policy.GenTestBinlogs(arg.DeltaLogCount, arg.DelatLogSize)
			info.DmlPosition = &msgpb.MsgPosition{Timestamp: arg.PosT}
		}
		info.Binlogs = policy.GenTestBinlogs(arg.InsertLogCount, arg.InsertLogSize)
		if info.State == commonpb.SegmentState_Growing {
			info.StartPosition = &msgpb.MsgPosition{Timestamp: arg.PosT}
		}
		segments[arg.ID] = info
	}

	mt := &meta.Meta{
		Segments:    meta.NewSegmentsInfo(),
		Collections: typeutil.NewConcurrentMap[UniqueID, *meta.CollectionInfo](),
	}
	for id, segment := range segments {
		mt.Segments.SetSegment(id, segment)
	}
	mt.Collections.Insert(s.testLabel.CollectionID, &meta.CollectionInfo{
		ID:     s.testLabel.CollectionID,
		Schema: &schemapb.CollectionSchema{},
	})
	s.l0Policy.Meta = mt
	s.mockAlloc.EXPECT().AllocID(mock.Anything).Return(1, nil)

	events, err := s.l0Policy.Trigger(context.Background())
	s.NoError(err)
	s.NotEmpty(events)

	gotViews, ok := events[policy.TriggerTypeLevelZeroViewIDLE]
	s.True(ok)
	s.Equal(1, len(gotViews))

	cView := gotViews[0]
	s.Equal(s.testLabel, cView.GetGroupLabel())
	segViews := cView.GetSegmentsView()
	s.Equal(3, len(segViews))

	for _, cv := range segViews {
		s.Equal(datapb.SegmentLevel_L0, cv.Level)
		s.LessOrEqual(cv.DmlPos.GetTimestamp(), uint64(35000))
	}

	includedIDs := []int64{100, 101, 102}
	for _, id := range includedIDs {
		found := false
		for _, cv := range segViews {
			if cv.ID == id {
				found = true
				break
			}
		}
		s.True(found, "segment %d should be included", id)
	}

	excludedIDs := []int64{103, 104}
	for _, id := range excludedIDs {
		for _, cv := range segViews {
			s.NotEqual(id, cv.ID, "segment %d should be excluded due to position > earliest growing position", id)
		}
	}
}

func (s *L0CompactionPolicySuite) TestPositionFilteringWithNoGrowingSegments() {
	segArgs := []struct {
		ID    UniqueID
		Level datapb.SegmentLevel
		State commonpb.SegmentState
		PosT  Timestamp

		InsertLogSize  int64
		InsertLogCount int

		DelatLogSize  int64
		DeltaLogCount int
	}{
		{100, datapb.SegmentLevel_L0, commonpb.SegmentState_Flushed, 10000, 0, 0, 4 * meta.MB, 1},
		{101, datapb.SegmentLevel_L0, commonpb.SegmentState_Flushed, 20000, 0, 0, 4 * meta.MB, 1},
		{102, datapb.SegmentLevel_L0, commonpb.SegmentState_Flushed, 30000, 0, 0, 4 * meta.MB, 1},
		{300, datapb.SegmentLevel_L1, commonpb.SegmentState_Flushed, 10000, 10 * meta.MB, 1, 0, 0},
	}

	segments := make(map[int64]*meta.SegmentInfo)
	for _, arg := range segArgs {
		info := policy.GenTestSegmentInfo(s.testLabel, arg.ID, arg.Level, arg.State)
		if info.Level == datapb.SegmentLevel_L0 || info.State == commonpb.SegmentState_Flushed {
			info.Deltalogs = policy.GenTestBinlogs(arg.DeltaLogCount, arg.DelatLogSize)
			info.DmlPosition = &msgpb.MsgPosition{Timestamp: arg.PosT}
		}
		info.Binlogs = policy.GenTestBinlogs(arg.InsertLogCount, arg.InsertLogSize)
		if info.State == commonpb.SegmentState_Growing {
			info.StartPosition = &msgpb.MsgPosition{Timestamp: arg.PosT}
		}
		segments[arg.ID] = info
	}

	mt := &meta.Meta{
		Segments:    meta.NewSegmentsInfo(),
		Collections: typeutil.NewConcurrentMap[UniqueID, *meta.CollectionInfo](),
	}
	for id, segment := range segments {
		mt.Segments.SetSegment(id, segment)
	}
	mt.Collections.Insert(s.testLabel.CollectionID, &meta.CollectionInfo{
		ID:     s.testLabel.CollectionID,
		Schema: &schemapb.CollectionSchema{},
	})
	s.l0Policy.Meta = mt
	s.mockAlloc.EXPECT().AllocID(mock.Anything).Return(1, nil)

	events, err := s.l0Policy.Trigger(context.Background())
	s.NoError(err)
	s.NotEmpty(events)

	gotViews, ok := events[policy.TriggerTypeLevelZeroViewIDLE]
	s.True(ok)
	s.Equal(1, len(gotViews))

	cView := gotViews[0]
	segViews := cView.GetSegmentsView()
	s.Equal(3, len(segViews))

	for _, cv := range segViews {
		s.Equal(datapb.SegmentLevel_L0, cv.Level)
	}
}

func (s *L0CompactionPolicySuite) TestPositionFilteringEdgeCase() {
	segArgs := []struct {
		ID    UniqueID
		Level datapb.SegmentLevel
		State commonpb.SegmentState
		PosT  Timestamp

		InsertLogSize  int64
		InsertLogCount int

		DelatLogSize  int64
		DeltaLogCount int
	}{
		{100, datapb.SegmentLevel_L0, commonpb.SegmentState_Flushed, 10000, 0, 0, 4 * meta.MB, 1},
		{101, datapb.SegmentLevel_L0, commonpb.SegmentState_Flushed, 30000, 0, 0, 4 * meta.MB, 1},
		{102, datapb.SegmentLevel_L0, commonpb.SegmentState_Flushed, 30001, 0, 0, 4 * meta.MB, 1},
		{200, datapb.SegmentLevel_L1, commonpb.SegmentState_Growing, 30000, 10 * meta.MB, 1, 0, 0},
	}

	segments := make(map[int64]*meta.SegmentInfo)
	for _, arg := range segArgs {
		info := policy.GenTestSegmentInfo(s.testLabel, arg.ID, arg.Level, arg.State)
		if info.Level == datapb.SegmentLevel_L0 || info.State == commonpb.SegmentState_Flushed {
			info.Deltalogs = policy.GenTestBinlogs(arg.DeltaLogCount, arg.DelatLogSize)
			info.DmlPosition = &msgpb.MsgPosition{Timestamp: arg.PosT}
		}
		info.Binlogs = policy.GenTestBinlogs(arg.InsertLogCount, arg.InsertLogSize)
		if info.State == commonpb.SegmentState_Growing {
			info.StartPosition = &msgpb.MsgPosition{Timestamp: arg.PosT}
		}
		segments[arg.ID] = info
	}

	mt := &meta.Meta{
		Segments:    meta.NewSegmentsInfo(),
		Collections: typeutil.NewConcurrentMap[UniqueID, *meta.CollectionInfo](),
	}
	for id, segment := range segments {
		mt.Segments.SetSegment(id, segment)
	}
	mt.Collections.Insert(s.testLabel.CollectionID, &meta.CollectionInfo{
		ID:     s.testLabel.CollectionID,
		Schema: &schemapb.CollectionSchema{},
	})
	s.l0Policy.Meta = mt
	s.mockAlloc.EXPECT().AllocID(mock.Anything).Return(1, nil)

	events, err := s.l0Policy.Trigger(context.Background())
	s.NoError(err)
	s.NotEmpty(events)

	gotViews, ok := events[policy.TriggerTypeLevelZeroViewIDLE]
	s.True(ok)
	s.Equal(1, len(gotViews))

	cView := gotViews[0]
	segViews := cView.GetSegmentsView()
	s.Equal(2, len(segViews))

	includedIDs := []int64{100, 101}
	for _, id := range includedIDs {
		found := false
		for _, cv := range segViews {
			if cv.ID == id {
				found = true
				break
			}
		}
		s.True(found, "segment %d with position <= 30000 should be included", id)
	}

	for _, cv := range segViews {
		s.NotEqual(int64(102), cv.ID, "segment 102 with position 30001 should be excluded")
	}
}

func (s *L0CompactionPolicySuite) TestMultiChannelPositionFiltering() {
	label1 := &view.CompactionGroupLabel{
		CollectionID: 1,
		PartitionID:  10,
		Channel:      "ch-1",
	}

	label2 := &view.CompactionGroupLabel{
		CollectionID: 1,
		PartitionID:  10,
		Channel:      "ch-2",
	}

	segArgs := []struct {
		ID    UniqueID
		Label *view.CompactionGroupLabel
		Level datapb.SegmentLevel
		State commonpb.SegmentState
		PosT  Timestamp

		InsertLogSize  int64
		InsertLogCount int

		DelatLogSize  int64
		DeltaLogCount int
	}{
		{100, label1, datapb.SegmentLevel_L0, commonpb.SegmentState_Flushed, 10000, 0, 0, 4 * meta.MB, 1},
		{101, label1, datapb.SegmentLevel_L0, commonpb.SegmentState_Flushed, 20000, 0, 0, 4 * meta.MB, 1},
		{102, label1, datapb.SegmentLevel_L0, commonpb.SegmentState_Flushed, 50000, 0, 0, 4 * meta.MB, 1},
		{200, label1, datapb.SegmentLevel_L1, commonpb.SegmentState_Growing, 30000, 10 * meta.MB, 1, 0, 0},
		{300, label2, datapb.SegmentLevel_L0, commonpb.SegmentState_Flushed, 15000, 0, 0, 4 * meta.MB, 1},
		{301, label2, datapb.SegmentLevel_L0, commonpb.SegmentState_Flushed, 25000, 0, 0, 4 * meta.MB, 1},
		{302, label2, datapb.SegmentLevel_L0, commonpb.SegmentState_Flushed, 60000, 0, 0, 4 * meta.MB, 1},
		{400, label2, datapb.SegmentLevel_L1, commonpb.SegmentState_Growing, 40000, 10 * meta.MB, 1, 0, 0},
	}

	segments := make(map[int64]*meta.SegmentInfo)
	for _, arg := range segArgs {
		info := policy.GenTestSegmentInfo(arg.Label, arg.ID, arg.Level, arg.State)
		if info.Level == datapb.SegmentLevel_L0 || info.State == commonpb.SegmentState_Flushed {
			info.Deltalogs = policy.GenTestBinlogs(arg.DeltaLogCount, arg.DelatLogSize)
			info.DmlPosition = &msgpb.MsgPosition{Timestamp: arg.PosT}
		}
		info.Binlogs = policy.GenTestBinlogs(arg.InsertLogCount, arg.InsertLogSize)
		if info.State == commonpb.SegmentState_Growing {
			info.StartPosition = &msgpb.MsgPosition{Timestamp: arg.PosT}
		}
		segments[arg.ID] = info
	}

	mt := &meta.Meta{
		Segments:    meta.NewSegmentsInfo(),
		Collections: typeutil.NewConcurrentMap[UniqueID, *meta.CollectionInfo](),
	}
	for id, segment := range segments {
		mt.Segments.SetSegment(id, segment)
	}
	mt.Collections.Insert(label1.CollectionID, &meta.CollectionInfo{
		ID:     label1.CollectionID,
		Schema: &schemapb.CollectionSchema{},
	})
	s.l0Policy.Meta = mt
	s.mockAlloc.EXPECT().AllocID(mock.Anything).Return(1, nil)

	events, err := s.l0Policy.Trigger(context.Background())
	s.NoError(err)
	s.NotEmpty(events)

	gotViews, ok := events[policy.TriggerTypeLevelZeroViewIDLE]
	s.True(ok)
	s.Equal(2, len(gotViews))

	for _, cView := range gotViews {
		if cView.GetGroupLabel().Channel == "ch-1" {
			segViews := cView.GetSegmentsView()
			s.Equal(2, len(segViews))
			for _, cv := range segViews {
				s.LessOrEqual(cv.DmlPos.GetTimestamp(), uint64(30000))
			}
		} else if cView.GetGroupLabel().Channel == "ch-2" {
			segViews := cView.GetSegmentsView()
			s.Equal(2, len(segViews))
			for _, cv := range segViews {
				s.LessOrEqual(cv.DmlPos.GetTimestamp(), uint64(40000))
			}
		}
	}
}

func (s *L0CompactionPolicySuite) TestGroupL0ViewsByPartChan() {
	label1 := &view.CompactionGroupLabel{
		CollectionID: 1,
		PartitionID:  10,
		Channel:      "ch-1",
	}

	label2 := &view.CompactionGroupLabel{
		CollectionID: 1,
		PartitionID:  20,
		Channel:      "ch-1",
	}

	segments := []*view.SegmentView{
		{
			ID:     100,
			Label:  label1,
			Level:  datapb.SegmentLevel_L0,
			DmlPos: &msgpb.MsgPosition{Timestamp: 10000},
		},
		{
			ID:     101,
			Label:  label1,
			Level:  datapb.SegmentLevel_L0,
			DmlPos: &msgpb.MsgPosition{Timestamp: 20000},
		},
		{
			ID:     200,
			Label:  label2,
			Level:  datapb.SegmentLevel_L0,
			DmlPos: &msgpb.MsgPosition{Timestamp: 15000},
		},
	}

	mt := &meta.Meta{
		Segments:    meta.NewSegmentsInfo(),
		Collections: typeutil.NewConcurrentMap[UniqueID, *meta.CollectionInfo](),
	}
	for _, segView := range segments {
		info := policy.GenTestSegmentInfo(segView.Label, segView.ID, segView.Level, commonpb.SegmentState_Flushed)
		info.DmlPosition = segView.DmlPos
		info.Deltalogs = policy.GenTestBinlogs(1, 4*meta.MB)
		mt.Segments.SetSegment(segView.ID, info)
	}
	mt.Collections.Insert(label1.CollectionID, &meta.CollectionInfo{
		ID:     label1.CollectionID,
		Schema: &schemapb.CollectionSchema{},
	})

	s.l0Policy.Meta = mt
	views := s.l0Policy.GroupL0ViewsByPartChan(1, segments, 999)

	s.Equal(2, len(views))

	for _, cv := range views {
		if cv.GetGroupLabel().PartitionID == 10 {
			s.Equal(2, len(cv.GetSegmentsView()))
		} else if cv.GetGroupLabel().PartitionID == 20 {
			s.Equal(1, len(cv.GetSegmentsView()))
		}
	}
}

func (s *L0CompactionPolicySuite) TestLevelZeroCompactionViewString() {
	label := &view.CompactionGroupLabel{
		CollectionID: 1,
		PartitionID:  10,
		Channel:      "ch-1",
	}

	cv := &view.LevelZeroCompactionView{
		TriggerID: 123,
		Label:     label,
		L0Segments: []*view.SegmentView{
			{ID: 100, Level: datapb.SegmentLevel_L0, DeltaSize: 4 * meta.MB, DeltalogCount: 1},
			{ID: 101, Level: datapb.SegmentLevel_L0, DeltaSize: 8 * meta.MB, DeltalogCount: 2},
		},
		LatestDeletePos: &msgpb.MsgPosition{Timestamp: 30000},
	}

	s.Contains(cv.String(), "L0SegCount=2")
	s.Contains(cv.String(), "posT=<30000>")
	s.Contains(cv.String(), "label=<coll=1, part=10, channel=ch-1>")
}

func (s *L0CompactionPolicySuite) TestLevelZeroCompactionViewAppend() {
	cv := &view.LevelZeroCompactionView{
		TriggerID:       123,
		Label:           s.testLabel,
		L0Segments:      nil,
		LatestDeletePos: &msgpb.MsgPosition{Timestamp: 30000},
	}

	s.Nil(cv.L0Segments)

	seg1 := &view.SegmentView{ID: 100, Level: datapb.SegmentLevel_L0}
	cv.Append(seg1)
	s.Equal(1, len(cv.L0Segments))
	s.Equal(int64(100), cv.L0Segments[0].ID)

	seg2 := &view.SegmentView{ID: 101, Level: datapb.SegmentLevel_L0}
	seg3 := &view.SegmentView{ID: 102, Level: datapb.SegmentLevel_L0}
	cv.Append(seg2, seg3)
	s.Equal(3, len(cv.L0Segments))
}

func (s *L0CompactionPolicySuite) TestActiveRestoreDefersPublishedL0() {
	ctx := s.T().Context()
	collID := s.testLabel.CollectionID
	mt := s.l0Policy.Meta
	s.Require().NotEmpty(mt.GetCompactableSegmentGroupByCollection()[collID])
	mt.HasActiveCopySegmentJob = func(id int64) bool {
		// The restore lookup must run after releasing the segment lock.
		s.Require().True(mt.SegMu.TryLock())
		mt.SegMu.Unlock()
		return id == collID
	}
	alloc := allocator.NewRootCoordAllocator(nil)
	defer mockey.Mock(mockey.GetMethod(alloc, "AllocID")).Return(int64(1), nil).Build().UnPatch()
	l0Policy := policy.NewL0CompactionPolicy(mt, alloc)
	s.Empty(mt.GetCompactableSegmentGroupByCollection()[collID])
	events, err := l0Policy.Trigger(ctx)
	s.Require().NoError(err)
	s.Empty(events)
	l0Policy.OnCollectionUpdate(collID)
	events, err = l0Policy.Trigger(ctx)
	s.Require().NoError(err)
	s.Empty(events)
	views, id, err := l0Policy.TriggerOneCollection(ctx, collID)
	s.Require().NoError(err)
	s.Empty(views)
	s.Zero(id)

	mt.HasActiveCopySegmentJob = nil
	views, _, err = l0Policy.TriggerOneCollection(ctx, collID)
	s.Require().NoError(err)
	s.NotEmpty(views)
}

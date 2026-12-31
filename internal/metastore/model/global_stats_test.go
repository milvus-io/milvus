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

package model

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestGlobalStatsInvalidProducerResults(t *testing.T) {
	valid := func() *GlobalStatsUpdate {
		return &GlobalStatsUpdate{
			CollectionID: 1, VChannel: "channel", Kind: GlobalStatsCompaction,
			OperationID: 9, InputSegmentIDs: []int64{1, 2}, OutputSegmentIDs: []int64{3},
			Deltas: []GlobalStatsDelta{{FieldID: 100, Format: GlobalStatsFormatMap, PartitionID: 1, FileIDs: []int64{1165086283}}},
		}
	}
	for name, mutate := range map[string]func(*GlobalStatsUpdate){
		"missing_operation": func(u *GlobalStatsUpdate) { u.OperationID = 0 },
		"unknown_kind":      func(u *GlobalStatsUpdate) { u.Kind = 100 },
		"missing_inputs":    func(u *GlobalStatsUpdate) { u.InputSegmentIDs = nil },
		"overlap":           func(u *GlobalStatsUpdate) { u.OutputSegmentIDs = []int64{2} },
		"duplicate_input":   func(u *GlobalStatsUpdate) { u.InputSegmentIDs = []int64{1, 1} },
		"missing_field":     func(u *GlobalStatsUpdate) { u.Deltas[0].FieldID = 0 },
		"missing_format":    func(u *GlobalStatsUpdate) { u.Deltas[0].Format = "" },
		"duplicate_file_id": func(u *GlobalStatsUpdate) { u.Deltas[0].FileIDs = []int64{12, 12} },
		"duplicate_field":   func(u *GlobalStatsUpdate) { u.Deltas = append(u.Deltas, u.Deltas[0]) },
		"empty_file_id":     func(u *GlobalStatsUpdate) { u.Deltas[0].FileIDs[0] = int64(0) },
		"negative_file_id":  func(u *GlobalStatsUpdate) { u.Deltas[0].FileIDs[0] = int64(-1) },
	} {
		t.Run(name, func(t *testing.T) {
			u := valid()
			mutate(u)
			_, err := u.Canonical()
			require.ErrorIs(t, err, merr.ErrServiceInternal)
		})
	}
	flush := valid()
	flush.Kind, flush.InputSegmentIDs, flush.OutputSegmentIDs = GlobalStatsSegment, nil, []int64{flush.OperationID}
	for _, delta := range []GlobalStatsDelta{
		{TargetGlobalIDs: []int64{1}}, {RetiredSegments: []int64{1}}, {MergedSegments: []int64{1}},
	} {
		delta.FieldID, delta.Format, delta.PartitionID = 100, GlobalStatsFormatMap, 1
		flush.Deltas[0] = delta
		_, err := flush.Canonical()
		require.ErrorIs(t, err, merr.ErrServiceInternal)
	}
	u := valid()
	u.InputSegmentIDs = []int64{2, 1}
	copy, err := u.Canonical()
	require.NoError(t, err)
	require.Equal(t, []int64{1, 2}, copy.InputSegmentIDs)
	require.Equal(t, []int64{2, 1}, u.InputSegmentIDs)
	copy.Deltas[0].FileIDs[0] = int64(2750727322)
	require.Equal(t, int64(1165086283), u.Deltas[0].FileIDs[0])
}

func TestGlobalStatsRejectsInvalidSnapshot(t *testing.T) {
	partition := GlobalStatsPartition{PartitionID: 1, Main: int64(3207222276), Diffs: GlobalStatsDiffs{GlobalStatsSegment: {int64(3207222276): {FileIDs: []int64{int64(3207222276)}}}}}
	info := &GlobalStatsInfo{Key: GlobalStatsKey{
		CollectionID: 1, VChannel: "channel",
		FieldID: 100, GlobalID: 1,
	}, Format: GlobalStatsFormatMap, Version: 1, Partitions: []GlobalStatsPartition{partition}}
	require.ErrorIs(t, info.Validate(), merr.ErrDataIntegrity)
	info.Partitions[0].Diffs = GlobalStatsDiffs{GlobalStatsSegment: {1: {FileIDs: []int64{1165086283}}}}
	require.NoError(t, info.Validate())
	clone := info.Clone()
	clone.Partitions[0].Diffs[GlobalStatsSegment][1].FileIDs[0] = int64(2726873359)
	require.Equal(t, int64(1165086283), info.Partitions[0].Diffs[GlobalStatsSegment][1].FileIDs[0])
	info.Partitions = append(info.Partitions, info.Partitions[0])
	require.ErrorIs(t, info.Validate(), merr.ErrDataIntegrity)
}

func TestGlobalStatsDropDescriptor(t *testing.T) {
	info := &GlobalStatsInfo{Key: GlobalStatsKey{CollectionID: 1, VChannel: "ch", FieldID: 100, GlobalID: 1}, Format: "map", Version: 3, Main: int64(2734363879), DroppedPartitions: []int64{20}, Partitions: []GlobalStatsPartition{{PartitionID: 20, Main: int64(2663028612), Diffs: GlobalStatsDiffs{GlobalStatsSegment: {int64(3604334574): {FileIDs: []int64{int64(3604334574)}}}}}}}
	require.NoError(t, info.Validate())
	copy := info.Clone()
	copy.DroppedPartitions[0] = 21
	require.Equal(t, []int64{20}, info.DroppedPartitions)
	require.ErrorIs(t, copy.Validate(), merr.ErrDataIntegrity)
	copy.DroppedPartitions = []int64{20, 20}
	require.ErrorIs(t, copy.Validate(), merr.ErrDataIntegrity)
	require.NoError(t, ValidateGlobalStatsLoadInfo(info.IntoProto()))
	info.Partitions = nil
	info.DroppedPartitions = nil
	info.Main = int64(0)
	require.NoError(t, info.Validate(), "empty channel requires no placeholder object")
}

func TestGlobalStatsCompactionValidatesAndOwnsInputs(t *testing.T) {
	valid := &GlobalStatsCompactionUpdate{
		OperationID: 1, Key: GlobalStatsKey{CollectionID: 1, VChannel: "ch", FieldID: 100, GlobalID: 1},
		InputMain: 10, InputDroppedPartitions: []int64{10}, Partitions: []GlobalStatsCompactionPartition{
			{PartitionID: 10, InputMain: 20, InputDiffs: []GlobalStatsDiff{{FileIDs: []int64{900}}}},
			{PartitionID: 20, InputMain: 30, InputDiffs: []GlobalStatsDiff{{FileIDs: []int64{910}}}},
		},
	}
	copy, err := valid.canonicalInput()
	require.NoError(t, err)
	copy.InputDroppedPartitions[0] = 20
	copy.Partitions[0].InputDiffs[0].FileIDs[0] = 901
	require.Equal(t, []int64{900}, valid.Partitions[0].InputDiffs[0].FileIDs)
	copy.Partitions[1].InputDiffs[0].FileIDs[0] = 911
	require.Equal(t, []int64{10}, valid.InputDroppedPartitions)
	require.Equal(t, []int64{910}, valid.Partitions[1].InputDiffs[0].FileIDs)
	for _, mutate := range []func(*GlobalStatsCompactionUpdate){
		func(u *GlobalStatsCompactionUpdate) { u.InputDroppedPartitions = []int64{11} },
		func(u *GlobalStatsCompactionUpdate) {
			u.Partitions[1].InputDiffs = append(u.Partitions[1].InputDiffs, u.Partitions[1].InputDiffs[0])
		},
		func(u *GlobalStatsCompactionUpdate) {
			u.Partitions[0].InputDiffs = []GlobalStatsDiff{{FileIDs: []int64{-1}}}
		},
	} {
		copy, err := valid.canonicalInput()
		require.NoError(t, err)
		mutate(copy)
		_, err = copy.canonicalInput()
		require.Error(t, err)
	}
}

func TestGlobalStatsFileIDsRejectNegativeIDs(t *testing.T) {
	for _, id := range []int64{-1, -2} {
		info := &GlobalStatsInfo{Key: GlobalStatsKey{CollectionID: 1, VChannel: "ch", FieldID: 100, GlobalID: 1}, Version: 1, Format: "map"}
		info.Main = id
		require.ErrorIs(t, info.Validate(), merr.ErrDataIntegrity)
		info.Main = int64(2734363879)
		info.Partitions = []GlobalStatsPartition{{PartitionID: 10, Main: id}}
		require.ErrorIs(t, info.Validate(), merr.ErrDataIntegrity)
		info.Partitions[0] = GlobalStatsPartition{PartitionID: 10, Diffs: GlobalStatsDiffs{GlobalStatsSegment: {id: {FileIDs: []int64{id}}}}}
		require.ErrorIs(t, info.Validate(), merr.ErrDataIntegrity)
		update := &GlobalStatsCompactionUpdate{OperationID: 1, Key: info.Key, Partitions: []GlobalStatsCompactionPartition{{PartitionID: 10, InputDiffs: []GlobalStatsDiff{{FileIDs: []int64{id}}}}}}
		_, err := update.canonicalInput()
		require.Error(t, err)
	}
}

func TestGlobalStatsReadOnlyConversion(t *testing.T) {
	info := &GlobalStatsInfo{
		Key:    GlobalStatsKey{CollectionID: 1, VChannel: "ch", FieldID: 100, GlobalID: 1},
		Format: "map", Version: 1, DroppedPartitions: []int64{20},
		Partitions: []GlobalStatsPartition{{PartitionID: 20, Diffs: GlobalStatsDiffs{GlobalStatsSegment: {100: {FileIDs: []int64{100}}}}}},
	}
	wire := info.IntoProto()
	require.NoError(t, ValidateGlobalStatsLoadInfo(wire))
	require.Same(t, &info.DroppedPartitions[0], &wire.DroppedPartitions[0])
	require.Equal(t, info.Partitions[0].DiffFiles(), wire.Partitions[0].Diffs[0].FileIds)
	require.Same(t, &wire.Partitions[0].Diffs[0].FileIds[0], &info.Partitions[0].Diffs[GlobalStatsSegment][100].FileIDs[0])

	next := info.Clone()
	next.Version++
	next.DroppedPartitions[0] = 21
	next.Partitions[0].PartitionID = 21
	next.Partitions[0].Diffs[GlobalStatsSegment][100].FileIDs[0] = 101
	require.NoError(t, ValidateGlobalStatsLoadInfo(next.IntoProto()))
	require.EqualValues(t, 1, wire.Ref.Field.Version)
	require.Equal(t, []int64{20}, wire.DroppedPartitions)
	require.EqualValues(t, 20, wire.Partitions[0].PartitionId)
	require.Equal(t, []int64{100}, wire.Partitions[0].Diffs[0].FileIds)
	require.Equal(t, info.IntoProto(), wire)
}

func TestGlobalStatsCompactionUsesWorkerResult(t *testing.T) {
	plan := &datapb.GlobalStatsCompactionPlan{
		CollectionId: 1, FieldId: 100, GlobalId: 1,
		InputMain: 100, TruncateTt: 10, MainDmlTs: 11, InputDroppedPartitions: []int64{40},
		PreAllocatedFileIds: &datapb.IDRange{Begin: 200, End: 300},
		Partitions: []*datapb.GlobalStatsCompactionPartition{
			{PartitionId: 20, InputMain: 101, InputDiffs: []*viewpb.GlobalStatsDiff{{FileIds: []int64{11}, DmlTs: 11}}},
			{PartitionId: 30, InputMain: 102},
			{PartitionId: 40, InputMain: 103},
		},
	}
	result := &datapb.CompactionPlanResult{
		PlanID: 9, State: datapb.CompactionTaskState_completed,
		GlobalStatsCompaction: &datapb.GlobalStatsCompactionResult{Main: 220, PartitionMains: map[int64]int64{20: 250, 30: 102}, TruncateTt: 10},
	}
	// Cross the real protobuf boundary before combining task inputs and outputs.
	data, err := proto.Marshal(result)
	require.NoError(t, err)
	decoded := &datapb.CompactionPlanResult{}
	require.NoError(t, proto.Unmarshal(data, decoded))
	update, err := GlobalStatsCompactionResultFromProto(9, "ch", plan, decoded)
	require.NoError(t, err)
	require.EqualValues(t, 220, update.OutputMain)
	require.EqualValues(t, 250, update.Partitions[0].OutputMain)
	require.EqualValues(t, 102, update.Partitions[1].OutputMain)
	require.Zero(t, update.Partitions[2].OutputMain)
	require.EqualValues(t, 10, update.TruncateTT)
	require.Equal(t, []int64{11}, update.Partitions[0].InputDiffs[0].FileIDs)
	update.Partitions[0].InputDiffs[0].FileIDs[0] = 12
	require.Equal(t, []int64{11}, plan.Partitions[0].InputDiffs[0].FileIds)

	for name, mutate := range map[string]func(*datapb.CompactionPlanResult){
		"missing output":        func(r *datapb.CompactionPlanResult) { r.GlobalStatsCompaction = nil },
		"wrong task":            func(r *datapb.CompactionPlanResult) { r.PlanID++ },
		"wrong generation":      func(r *datapb.CompactionPlanResult) { r.GlobalStatsCompaction.TruncateTt++ },
		"unallocated main":      func(r *datapb.CompactionPlanResult) { r.GlobalStatsCompaction.Main = 300 },
		"unallocated partition": func(r *datapb.CompactionPlanResult) { r.GlobalStatsCompaction.PartitionMains[20] = 300 },
		"unknown partition":     func(r *datapb.CompactionPlanResult) { r.GlobalStatsCompaction.PartitionMains[50] = 260 },
		"dropped partition":     func(r *datapb.CompactionPlanResult) { r.GlobalStatsCompaction.PartitionMains[40] = 260 },
		"duplicate output": func(r *datapb.CompactionPlanResult) {
			r.GlobalStatsCompaction.PartitionMains[20] = r.GlobalStatsCompaction.Main
		},
		"foreign input main": func(r *datapb.CompactionPlanResult) { r.GlobalStatsCompaction.PartitionMains[20] = 102 },
	} {
		t.Run(name, func(t *testing.T) {
			bad := proto.Clone(result).(*datapb.CompactionPlanResult)
			mutate(bad)
			_, err := GlobalStatsCompactionResultFromProto(9, "ch", plan, bad)
			require.Error(t, err)
		})
	}
	stale := proto.CloneOf(plan)
	stale.MainDmlTs--
	_, err = GlobalStatsCompactionResultFromProto(9, "ch", stale, decoded)
	require.Error(t, err, "a partition main from before truncate cannot be reused")
	for _, ids := range []*datapb.IDRange{nil, {Begin: 0, End: 300}, {Begin: 300, End: 300}, {Begin: 100, End: 300}, {Begin: 11, End: 12}} {
		bad := proto.Clone(plan).(*datapb.GlobalStatsCompactionPlan)
		bad.PreAllocatedFileIds = ids
		_, err := GlobalStatsCompactionFromProto(9, "ch", bad)
		require.Error(t, err)
	}
}

func TestGlobalStatsLoadVersionZeroIsAnEmptyMap(t *testing.T) {
	info := &GlobalStatsInfo{Key: GlobalStatsKey{CollectionID: 1, VChannel: "ch", FieldID: 102, GlobalID: 1}, Format: GlobalStatsFormatMap}
	require.NoError(t, info.Validate())
	withMain := info.Clone()
	withMain.Main = 1
	require.Error(t, withMain.Validate())
	require.NoError(t, ValidateGlobalStatsLoadInfo(info.IntoProto()))
	info.TruncateTT = 15
	require.NoError(t, info.Validate())
	require.NoError(t, ValidateGlobalStatsLoadInfo(info.IntoProto()))
	for _, change := range []func(*viewpb.GlobalStatsInfo){
		func(v *viewpb.GlobalStatsInfo) { v.Ref.Field.Version = -1 },
		func(v *viewpb.GlobalStatsInfo) { v.Ref.Field.GlobalId = 0 },
		func(v *viewpb.GlobalStatsInfo) { v.Format = "other" },
		func(v *viewpb.GlobalStatsInfo) { v.Main = 1 },
		func(v *viewpb.GlobalStatsInfo) {
			v.Partitions = []*viewpb.GlobalStatsPartition{{PartitionId: 11, Main: 5}}
		},
		func(v *viewpb.GlobalStatsInfo) {
			v.LegacyPartitions = []*viewpb.GlobalStatsLegacyPartition{{PartitionId: 20}}
		},
		func(v *viewpb.GlobalStatsInfo) { v.HasUnresolvedSegments = true },
	} {
		v := info.IntoProto()
		change(v)
		require.Error(t, ValidateGlobalStatsLoadInfo(v))
	}
}

func TestGlobalStatsLegacyPartitionValidation(t *testing.T) {
	head := &GlobalStatsInfo{
		Key:    GlobalStatsKey{CollectionID: 1, VChannel: "ch", FieldID: 102, GlobalID: 1},
		Format: GlobalStatsFormatMap,
	}
	info := head.IntoProto()
	info.LegacyPartitions = []*viewpb.GlobalStatsLegacyPartition{
		{PartitionId: 10, SegmentIds: []int64{12}},
		{PartitionId: 20, SegmentIds: []int64{21, 32}},
	}
	require.NoError(t, ValidateGlobalStatsLoadInfo(info))
	info.LegacyPartitions[1].SegmentIds = []int64{12}
	require.Error(t, ValidateGlobalStatsLoadInfo(info), "a segment cannot be counted twice")
	info.LegacyPartitions[1] = nil
	require.Error(t, ValidateGlobalStatsLoadInfo(info))
}

func TestGlobalStatsFlatKeyValidation(t *testing.T) {
	key := GlobalStatsKey{CollectionID: 1, VChannel: "channel", FieldID: 100, GlobalID: 2}
	require.NoError(t, key.Validate())
	for _, mutate := range []func(*GlobalStatsKey){
		func(k *GlobalStatsKey) { k.CollectionID = 0 },
		func(k *GlobalStatsKey) { k.VChannel = "" },
		func(k *GlobalStatsKey) { k.FieldID = 0 },
		func(k *GlobalStatsKey) { k.GlobalID = 0 },
	} {
		invalid := key
		mutate(&invalid)
		require.Error(t, invalid.Validate())
	}
}

func TestGlobalStatsDiffFilesOrderByKindAndOwner(t *testing.T) {
	var p GlobalStatsPartition
	p.Diffs.Add(GlobalStatsCompaction, 7, GlobalStatsDiff{FileIDs: []int64{20}})
	p.Diffs.Add(GlobalStatsSegment, 9, GlobalStatsDiff{FileIDs: []int64{12}})
	p.Diffs.Add(GlobalStatsSegment, 7, GlobalStatsDiff{FileIDs: []int64{10, 11}})
	require.Equal(t, []int64{10, 11, 12, 20}, p.DiffFiles())
}

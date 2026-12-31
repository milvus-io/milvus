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

package compactor

import (
	"context"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/mocks/mock_storage"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel/globalstats"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func setTestGlobalTargets(plan *datapb.CompactionPlan) {
	for _, fn := range plan.Schema.GetFunctions() {
		if fn.GetType() == schemapb.FunctionType_BM25 {
			plan.GlobalStatsTargets = append(plan.GlobalStatsTargets, &datapb.GlobalStatsDiffTarget{FieldId: fn.GetOutputFieldIds()[0], Format: "map", GlobalIds: []int64{1}})
		}
	}
}

func newTestCompactionGlobalStats(t *testing.T, fieldIDs []int64, upload func(map[string][]byte) error) *compactionGlobalStats {
	t.Helper()
	schema := &schemapb.CollectionSchema{}
	for _, id := range fieldIDs {
		schema.Fields = append(schema.Fields, &schemapb.FieldSchema{FieldID: id, DataType: schemapb.DataType_SparseFloatVector})
		schema.Functions = append(schema.Functions, &schemapb.FunctionSchema{Type: schemapb.FunctionType_BM25, OutputFieldIds: []int64{id}})
	}
	plan := &datapb.CompactionPlan{
		Schema: schema, Channel: "ch",
		PreAllocatedLogIDs: &datapb.IDRange{Begin: 1, End: 5000 + int64(len(fieldIDs))},
		SegmentBinlogs: []*datapb.CompactionSegmentBinlogs{
			{CollectionID: 1, SegmentID: 1},
			{CollectionID: 1, SegmentID: 2},
		},
	}
	setTestGlobalTargets(plan)
	plan.GlobalStatsTargets[0].LackSegmentIds = []int64{2}
	stats, err := newCompactionGlobalStats(plan, &indexpb.StorageConfig{RootPath: "root"}, upload)
	require.NoError(t, err)
	return stats
}

func TestCompactionGlobalStatsCountsCoveredAndLegacyRows(t *testing.T) {
	builder := array.NewBinaryBuilder(memory.DefaultAllocator, arrow.BinaryTypes.Binary)
	defer builder.Release()
	builder.Append(typeutil.CreateSparseFloatRow([]uint32{7}, []float32{2}))
	column := builder.NewBinaryArray()
	defer column.Release()
	record := array.NewRecord(arrow.NewSchema([]arrow.Field{{Name: "sparse", Type: arrow.BinaryTypes.Binary}}, nil), []arrow.Array{column}, 1)
	defer record.Release()
	stats := newTestCompactionGlobalStats(t, []int64{100}, func(map[string][]byte) error {
		t.Fatal("equal positive and negative contributions must not upload a file")
		return nil
	})
	row := storage.NewSimpleArrowRecord(record, map[int64]int{100: 0})
	stats.inputs[1].Add(nil, 0)
	stats.inputs[1].Delete(row, 0)
	diff, err := stats.fields[0].writer.(*bm25MapStatsWriter).diff.SignedStats()
	require.NoError(t, err)
	require.EqualValues(t, -1, diff.NumRow())
	require.EqualValues(t, -2, diff.NumToken())
	stats.inputs[2].Add(row, 0)
	stats.inputs[2].Delete(nil, 0)
	result, err := stats.finish(&datapb.CompactionPlanResult{})
	require.NoError(t, err)
	require.Len(t, result.GetGlobalStats(), 1)
	require.EqualValues(t, 100, result.GlobalStats[0].GetFieldId())
	require.Empty(t, result.GlobalStats[0].GetFileIds())
	require.Equal(t, []int64{2}, result.GlobalStats[0].GetMergedInputSegmentIds())
}

type rowWriterProbe func(string, storage.Record, int)

func (probe rowWriterProbe) Add(r storage.Record, row int) error {
	probe("add", r, row)
	return nil
}

func (probe rowWriterProbe) Delete(r storage.Record, row int) error {
	probe("delete", r, row)
	return nil
}

func (rowWriterProbe) Close() (*datapb.GlobalStatsDelta, error) { return nil, nil }

func TestGlobalStatsWriterReceivesSourceRow(t *testing.T) {
	const textField = 102
	text := newStringArray(t, []string{"removed", "retained"})
	defer text.Release()
	record := &materializerTestRecord{len: 2, columns: map[storage.FieldID]arrow.Array{textField: text}}
	var visited []string
	probe := func(want string) rowWriterProbe {
		return func(op string, r storage.Record, row int) {
			require.Same(t, record, r)
			require.Equal(t, want, op)
			visited = append(visited, r.Column(textField).(*array.String).Value(row))
		}
	}
	// Field 101 is newly materialized on an otherwise covered source segment.
	fields := []globalStatsField{
		{id: 100, writer: probe("delete")}, {id: 101, writer: probe("add")},
	}
	stats := &compactionGlobalStats{inputs: map[int64]*globalStatsInput{7: {covered: fields}}}
	input := stats.bindInput(7, map[int64]struct{}{textField: {}, 100: {}})
	input.Delete(record, 0)
	input.Add(record, 1)
	require.NoError(t, input.err)
	require.Equal(t, []string{"removed", "retained"}, visited)
}

func TestMixCompactionGlobalStatsMaterializedField(t *testing.T) {
	s := newMixCompactionStorageV1SuiteForDirectTest(t)
	s.prepareMissingBM25OutputSegments(false)
	checkMixCompactionGlobalStats(t, s, 3)
}

func TestMixCompactionOmitsOnlyRedundantSegmentStats(t *testing.T) {
	s := newMixCompactionStorageV1SuiteForDirectTest(t)
	s.prepareMissingBM25OutputSegments(false)
	keep := &paramtable.Get().DataCoordCfg.KeepSegmentStats
	previous := keep.SwapTempValue("false")
	t.Cleanup(func() { keep.SwapTempValue(previous) })
	checkMixCompactionGlobalStats(t, s, 3)
}

func TestUpdateGlobalStatsCompaction(t *testing.T) {
	for _, name := range []string{"stored inserts", "short read", "missing column"} {
		t.Run(name, func(t *testing.T) {
			s := newMixCompactionStorageV1SuiteForDirectTest(t)
			s.SetupBM25()
			s.initSegBufferWithBM25(100)
			objects, logs, err := s.segWriter.Serialize(allocator.NewLocalAllocator(7777777, math.MaxInt64))
			require.NoError(t, err)
			plan := s.task.plan
			plan.Type = datapb.CompactionType_UpdateGlobalStatsCompaction
			plan.TotalRows = 1
			plan.PreAllocatedSegmentIDs = nil
			plan.CollectionTtl = 1
			if name == "missing column" {
				removeFieldBinlogForTest(objects, logs, 102)
			}
			for _, log := range logs {
				plan.SegmentBinlogs[0].FieldBinlogs = append(plan.SegmentBinlogs[0].FieldBinlogs, log)
			}
			if name != "missing column" {
				var readCtx context.Context
				s.mockBinlogIO.EXPECT().Download(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, keys []string) ([][]byte, error) {
					readCtx = ctx
					require.Len(t, keys, 1)
					return downloadValuesForPathsForTest(objects, keys)
				}).Once()
				if name == "short read" {
					plan.TotalRows = 2
					setTestGlobalTargets(plan)
					plan.GlobalStatsTargets[0].LackSegmentIds = []int64{100}
					_, err := s.task.Compact()
					require.ErrorIs(t, err, merr.ErrDataIntegrity)
					require.Nil(t, s.task.globalStats)
					require.ErrorIs(t, readCtx.Err(), context.Canceled)
					return
				}
				s.mockBinlogIO.EXPECT().Upload(mock.Anything, mock.Anything).Return(nil).Once()
				checkMixCompactionGlobalStats(t, s, 1, 100)
				return
			}
			setTestGlobalTargets(plan)
			plan.GlobalStatsTargets[0].LackSegmentIds = []int64{100}
			result, err := s.task.Compact()
			require.NoError(t, err)
			require.Empty(t, result.GetSegments())
			require.Len(t, result.GetGlobalStats(), 1)
			require.Empty(t, result.GetGlobalStats()[0].GetFileIds())
		})
	}
}

func TestMergeSortGlobalStatsCountsOnlyLegacyInput(t *testing.T) {
	s := newMixCompactionStorageV1SuiteForDirectTest(t)
	s.prepareCompactTwoToOneWithBM25Segments()
	// The first three segments each hold one row with a stored sparse field.
	segments := s.task.plan.GetSegmentBinlogs()[:3]
	s.task.plan.SegmentBinlogs = segments
	for _, segment := range segments {
		segment.IsSorted = true
	}
	s.task.compactionParams.UseMergeSort = true
	s.task.compactionParams.MaxSegmentMergeSort = len(segments)
	require.True(t, compaction.CanMergeSort(s.task.plan, s.task.compactionParams))
	checkMixCompactionGlobalStats(t, s, 1, segments[1].GetSegmentID())
}

func (s *SortCompactionTaskSuite) TestGlobalStatsWhenAllRowsExpire() {
	s.setupBM25Test()
	s.prepareSortCompactionWithBM25Task()
	setTestGlobalTargets(s.task.plan)
	s.task.plan.Channel = "ch"
	s.task.plan.CollectionTtl = int64(time.Second)
	s.task.currentTime = getMilvusBirthday().Add(2 * time.Second)

	result, err := s.task.Compact()
	s.Require().NoError(err)
	s.Require().Nil(s.task.globalStats)
	s.Require().Equal(datapb.CompactionTaskState_completed, result.GetState())
	s.Require().Len(result.GetSegments(), 1)
	s.Zero(result.Segments[0].GetNumOfRows())
	s.Require().Len(result.GetGlobalStats(), 1)
	delta := result.GlobalStats[0]
	s.Require().Len(delta.GetFileIds(), 1)
	path := storage.GlobalBM25DiffPath(s.task.compactionParams.StorageConfig.GetRootPath(), s.task.collectionID, s.task.plan.GetChannel(), delta.GetFieldId(), delta.FileIds[0])
	for _, call := range s.mockBinlogIO.Calls {
		if call.Method == "Upload" {
			if data, ok := call.Arguments.Get(1).(map[string][]byte)[path]; ok {
				diff, err := storage.DecodeBM25StatsMap(data)
				s.Require().NoError(err)
				s.EqualValues(-1, diff.NumRow())
				return
			}
		}
	}
	s.Fail("missing Global Stats diff", "path %s", path)
}

func checkMixCompactionGlobalStats(t *testing.T, s *MixCompactionTaskStorageV1Suite, expectedRows int64, lacks ...int64) {
	t.Helper()
	setTestGlobalTargets(s.task.plan)
	s.task.plan.GlobalStatsTargets[0].LackSegmentIds = lacks
	end := s.task.plan.GetPreAllocatedLogIDs().GetEnd()
	result, err := s.task.Compact()
	require.NoError(t, err)
	require.Nil(t, s.task.globalStats)
	require.Len(t, result.GetGlobalStats(), 1)
	require.ElementsMatch(t, lacks, result.GetGlobalStats()[0].GetMergedInputSegmentIds())
	require.Len(t, result.GetGlobalStats()[0].GetFileIds(), 1)
	require.Equal(t, end-1, result.GetGlobalStats()[0].GetFileIds()[0])
	require.Equal(t, end-1, s.task.plan.GetPreAllocatedLogIDs().GetEnd(), "segment writers must not consume the reserved diff file ID")
	var data []byte
	for _, call := range s.mockBinlogIO.Calls {
		if call.Method == "Upload" {
			for key := range call.Arguments.Get(1).(map[string][]byte) {
				require.False(t, strings.Contains(key, "/_compaction_results/"), "compaction must not upload a separate result snapshot")
			}
			if value, ok := call.Arguments.Get(1).(map[string][]byte)[storage.GlobalBM25DiffPath(s.task.compactionParams.StorageConfig.GetRootPath(), s.task.collectionID, s.task.plan.GetChannel(), result.GetGlobalStats()[0].GetFieldId(), result.GetGlobalStats()[0].GetFileIds()[0])]; ok {
				data = value
			}
		}
	}
	require.NotEmpty(t, data)
	stats, err := storage.DecodeBM25StatsMap(data)
	require.NoError(t, err)
	require.Equal(t, expectedRows, stats.NumRow())
	if s.task.plan.GetType() == datapb.CompactionType_UpdateGlobalStatsCompaction {
		require.Empty(t, result.GetSegments())
		return
	}
	require.NotEmpty(t, result.GetSegments())
	for _, segment := range result.GetSegments() {
		if !paramtable.Get().DataCoordCfg.KeepSegmentStats.GetAsBool() {
			require.Empty(t, segment.GetBm25Logs())
			continue
		}
		require.NotEmpty(t, segment.GetBm25Logs())
		for _, field := range segment.GetBm25Logs() {
			for _, log := range field.GetBinlogs() {
				require.Regexp(t, "/[0-9]+$", log.GetLogPath())
			}
		}
	}
}

func mainBytes(t *testing.T, stats storage.BM25StatsReader) []byte {
	t.Helper()
	var sum storage.BM25StatsSum
	sum.Accumulate(stats, false)
	data, err := sum.SerializeMain()
	require.NoError(t, err)
	return data
}

func TestGlobalStatsConsolidationWorker(t *testing.T) {
	root := t.TempDir()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	ctx := context.Background()
	added := storage.NewBM25Stats()
	added.Append(map[uint32]float32{7: 2})
	added.Append(map[uint32]float32{8: 1})
	one := storage.NewBM25Stats()
	one.Append(map[uint32]float32{7: 2})
	removed := storage.NewBM25Stats()
	removed.Minus(one)
	mainPath := func(id int64) string { return storage.GlobalBM25MainPath(root, 1, "ch", 100, 1, id) }
	diffPath := func(id int64) string { return storage.GlobalBM25DiffPath(root, 1, "ch", 100, id) }
	d1, d2 := int64(101), int64(102)
	require.NoError(t, cm.Write(ctx, diffPath(d1), added.SerializeGlobalMap()))
	require.NoError(t, cm.Write(ctx, diffPath(d2), removed.SerializeGlobalMap()))
	output := int64(201)
	plan := &datapb.CompactionPlan{PlanID: 9, Channel: "ch", SlotUsage: 1, GlobalStatsCompaction: &datapb.GlobalStatsCompactionPlan{CollectionId: 1, FieldId: 100, GlobalId: 1, Partitions: []*datapb.GlobalStatsCompactionPartition{{PartitionId: 2, InputDiffs: []*viewpb.GlobalStatsDiff{{FileIds: []int64{d1, d2}}}}}, PreAllocatedFileIds: &datapb.IDRange{Begin: output, End: output + 3}}}
	worker := NewGlobalStatsCompactor(ctx, cm, plan, compaction.Params{StorageConfig: &indexpb.StorageConfig{RootPath: root}})
	result, err := worker.Compact()
	require.NoError(t, err)
	require.Equal(t, output, result.GetGlobalStatsCompaction().GetMain())
	data, err := cm.Read(ctx, mainPath(output))
	require.NoError(t, err)
	stats, err := storage.DecodeBM25Main(data)
	require.NoError(t, err)
	require.EqualValues(t, 1, stats.NumRow())
	require.EqualValues(t, 1, stats.NumToken())
	require.Len(t, data, 32) // only term 8 survives in Main

	nodeCtx, cancel := context.WithCancel(t.Context())
	defer cancel()
	failed := mock_storage.NewMockChunkManager(t)
	failed.EXPECT().RootPath().Return(root)
	var readCtx context.Context
	failed.EXPECT().Read(mock.Anything, mock.Anything).Run(func(ctx context.Context, _ string) {
		readCtx = ctx
	}).Return(nil, merr.ErrIoKeyNotFound)
	_, err = NewGlobalStatsCompactor(nodeCtx, failed, plan, compaction.Params{}).Compact()
	require.ErrorIs(t, err, merr.ErrIoKeyNotFound)
	require.ErrorIs(t, readCtx.Err(), context.Canceled)
	require.NoError(t, nodeCtx.Err())
}

func TestGlobalStatsCompactionWidensPartitionAndChannelDF(t *testing.T) {
	ctx, root := t.Context(), t.TempDir()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	one := storage.NewBM25Stats()
	one.Append(map[uint32]float32{7: 1})
	diff := one.SerializeGlobalMap()
	common.Endian.PutUint64(diff[4:], math.MaxInt32)
	common.Endian.PutUint64(diff[12:], math.MaxInt32)
	common.Endian.PutUint32(diff[24:], math.MaxInt32)
	for _, id := range []int64{101, 102} {
		require.NoError(t, cm.Write(ctx, storage.GlobalBM25DiffPath(root, 1, "ch", 100, id), diff))
	}
	input := &datapb.GlobalStatsCompactionPlan{
		CollectionId: 1, GlobalId: 1, FieldId: 100,
		PreAllocatedFileIds: &datapb.IDRange{Begin: 11, End: 13},
		Partitions: []*datapb.GlobalStatsCompactionPartition{{
			PartitionId: 10, InputDiffs: []*viewpb.GlobalStatsDiff{{FileIds: []int64{101}}, {FileIds: []int64{102}}},
		}},
	}
	plan := &datapb.CompactionPlan{PlanID: 9, Channel: "ch", GlobalStatsCompaction: input}
	result, err := NewGlobalStatsCompactor(ctx, cm, plan, compaction.Params{}).Compact()
	require.NoError(t, err)
	output := result.GetGlobalStatsCompaction()
	for _, id := range []int64{output.GetMain(), output.GetPartitionMains()[10]} {
		data, err := cm.Read(ctx, storage.GlobalBM25MainPath(root, 1, "ch", 100, 1, id))
		require.NoError(t, err)
		main, err := storage.DecodeBM25Main(data)
		require.NoError(t, err)
		require.EqualValues(t, 2*int64(math.MaxInt32), main.DocumentFrequency(7))
	}
}

func TestGlobalStatsCompactionChecksOnlyFinishedMains(t *testing.T) {
	ctx, root := t.Context(), t.TempDir()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	mainPath := func(id int64) string { return storage.GlobalBM25MainPath(root, 1, "ch", 100, 1, id) }
	diffPath := func(id int64) string { return storage.GlobalBM25DiffPath(root, 1, "ch", 100, id) }
	one := storage.NewBM25Stats()
	one.Append(map[uint32]float32{7: 1})
	negative := storage.NewBM25Stats()
	negative.Minus(one)
	main := mainBytes(t, one)
	common.Endian.PutUint64(main[24:], math.MaxInt64)
	common.Endian.PutUint64(main[4:], math.MaxInt64)
	common.Endian.PutUint64(main[12:], math.MaxInt64)
	require.NoError(t, cm.Write(ctx, mainPath(101), main))
	require.NoError(t, cm.Write(ctx, mainPath(102), main))
	require.NoError(t, cm.Write(ctx, diffPath(103), one.SerializeGlobalMap()))
	require.NoError(t, cm.Write(ctx, diffPath(104), negative.SerializeGlobalMap()))
	for i, files := range [][]int64{{103, 104}, {104, 103}, {103}} {
		begin := int64(201 + 2*i)
		input := &datapb.GlobalStatsCompactionPlan{
			CollectionId: 1, FieldId: 100, GlobalId: 1, InputMain: 101,
			Partitions: []*datapb.GlobalStatsCompactionPartition{{
				PartitionId: 10, InputMain: 102, InputDiffs: []*viewpb.GlobalStatsDiff{{FileIds: files}},
			}},
			PreAllocatedFileIds: &datapb.IDRange{Begin: begin, End: begin + 2},
		}
		plan := &datapb.CompactionPlan{PlanID: 9, Channel: "ch", GlobalStatsCompaction: input}
		result, err := NewGlobalStatsCompactor(ctx, cm, plan, compaction.Params{}).Compact()
		if len(files) == 1 {
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
			require.Nil(t, result)
			continue
		}
		require.NoError(t, err)
		output := result.GetGlobalStatsCompaction()
		for _, id := range []int64{output.GetMain(), output.GetPartitionMains()[10]} {
			data, err := cm.Read(ctx, mainPath(id))
			require.NoError(t, err)
			require.Equal(t, main, data)
		}
	}
}

func TestCompactionGlobalStatsSharesDiffAcrossInputs(t *testing.T) {
	const addedInputs, deletedInputs, rows, terms = 96, 32, 4, 1024
	const netRows = (addedInputs - deletedInputs) * rows
	indexes, values := make([]uint32, terms), make([]float32, terms)
	for i := range indexes {
		indexes[i], values[i] = uint32(i), 1
	}
	builder := array.NewBinaryBuilder(memory.DefaultAllocator, arrow.BinaryTypes.Binary)
	defer builder.Release()
	builder.Append(typeutil.CreateSparseFloatRow(indexes, values))
	column := builder.NewBinaryArray()
	defer column.Release()
	record := array.NewRecord(arrow.NewSchema([]arrow.Field{
		{Name: "a", Type: arrow.BinaryTypes.Binary}, {Name: "b", Type: arrow.BinaryTypes.Binary},
	}, nil), []arrow.Array{column, column}, 1)
	defer record.Release()
	row := storage.NewSimpleArrowRecord(record, map[int64]int{100: 0, 101: 1})
	var uploads int
	stats := newTestCompactionGlobalStats(t, []int64{100, 101}, func(objects map[string][]byte) error {
		for _, data := range objects {
			uploads++
			decoded, err := storage.DecodeBM25StatsMap(data)
			require.NoError(t, err)
			require.EqualValues(t, netRows, decoded.NumRow())
			require.EqualValues(t, netRows*terms, decoded.NumToken())
			require.Len(t, data, 20+8*terms)
		}
		return nil
	})
	// Merge sort opens readers concurrently, then selects rows serially into one writer.
	for i := range addedInputs + deletedInputs {
		input := &globalStatsInput{}
		var apply func(storage.Record, int)
		if i < deletedInputs {
			input.covered = stats.fields
			apply = input.Delete
		} else {
			input.uncovered = stats.fields
			apply = input.Add
		}
		stats.inputs[int64(i)] = input
		for range rows {
			apply(row, 0)
		}
	}
	_, err := stats.finish(&datapb.CompactionPlanResult{})
	require.NoError(t, err)
	require.Equal(t, len(stats.fields), uploads)
}

func TestCompactionGlobalStatsSkipsNonBM25(t *testing.T) {
	for _, schema := range []*schemapb.CollectionSchema{nil, {Fields: []*schemapb.FieldSchema{{FieldID: 100, DataType: schemapb.DataType_SparseFloatVector}}}} {
		stats, err := newCompactionGlobalStats(&datapb.CompactionPlan{Schema: schema}, nil, nil)
		require.NoError(t, err)
		require.Nil(t, stats)
	}
}

func TestGlobalStatsConsolidationExcludesDroppedPartitions(t *testing.T) {
	root := t.TempDir()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	ctx := context.Background()
	a, b, delta := storage.NewBM25Stats(), storage.NewBM25Stats(), storage.NewBM25Stats()
	a.Append(map[uint32]float32{7: 2})
	b.Append(map[uint32]float32{8: 3})
	delta.Append(map[uint32]float32{9: 4})
	channel := a.Clone()
	channel.Merge(b)
	mainPath := func(id int64) string { return storage.GlobalBM25MainPath(root, 1, "ch", 100, 1, id) }
	diffPath := func(id int64) string { return storage.GlobalBM25DiffPath(root, 1, "ch", 100, id) }
	put := func(name int64, stats *storage.BM25Stats) int64 {
		p := mainPath(name)
		require.NoError(t, cm.Write(ctx, p, mainBytes(t, stats)))
		return name
	}
	require.NoError(t, cm.Write(ctx, diffPath(2521138553), delta.SerializeGlobalMap()))
	input := &datapb.GlobalStatsCompactionPlan{CollectionId: 1, FieldId: 100, GlobalId: 1, InputMain: put(301, channel), InputDroppedPartitions: []int64{10}, PreAllocatedFileIds: &datapb.IDRange{Begin: 4151476790, End: 4151476794}, Partitions: []*datapb.GlobalStatsCompactionPartition{
		{PartitionId: 10, InputMain: put(302, a)},
		{PartitionId: 20, InputMain: put(303, b), InputDiffs: []*viewpb.GlobalStatsDiff{{FileIds: []int64{2521138553}}}},
	}}
	plan := &datapb.CompactionPlan{PlanID: 9, Channel: "ch", GlobalStatsCompaction: input}
	worker := NewGlobalStatsCompactor(ctx, cm, plan, compaction.Params{})
	result, err := worker.Compact()
	require.NoError(t, err)
	expected := b.Clone()
	expected.Merge(delta)
	for _, path := range []int64{result.GetGlobalStatsCompaction().GetMain(), result.GetGlobalStatsCompaction().GetPartitionMains()[20]} {
		data, err := cm.Read(ctx, mainPath(path))
		require.NoError(t, err)
		require.Equal(t, mainBytes(t, expected), data)
	}
	// Partial object output is not a successful result.
	input.Partitions[1].InputDiffs = []*viewpb.GlobalStatsDiff{{FileIds: []int64{int64(4037149305)}}}
	_, err = worker.Compact()
	require.Error(t, err)
}

func TestGlobalStatsCompactionRequiresAllocatedFileIDs(t *testing.T) {
	s := newMixCompactionStorageV1SuiteForDirectTest(t)
	s.SetupBM25()
	setTestGlobalTargets(s.task.plan)
	for _, ids := range []*datapb.IDRange{nil, {Begin: 10, End: 10}, {Begin: 20, End: 10}} {
		s.task.plan.PreAllocatedLogIDs = ids
		_, err := newCompactionGlobalStats(s.task.plan, s.task.compactionParams.StorageConfig, nil)
		require.ErrorIs(t, err, merr.ErrServiceInternal)
	}
}

// Exercise actual worker files through SN loading, including a partition drop
// before the pending positive owner is consolidated.
func TestGlobalStatsSignedMainThroughQueryAndDrop(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	mainPath := func(id int64) string { return storage.GlobalBM25MainPath(root, 1, "ch", 100, 1, id) }
	diffPath := func(id int64) string { return storage.GlobalBM25DiffPath(root, 1, "ch", 100, id) }
	one := storage.NewBM25Stats()
	one.Append(map[uint32]float32{7: 2})
	positive := one.Clone()
	positive.Merge(one)
	negative := storage.NewBM25Stats()
	negative.Minus(one)
	require.NoError(t, cm.Write(ctx, diffPath(101), positive.SerializeGlobalMap()))
	require.NoError(t, cm.Write(ctx, diffPath(102), negative.SerializeGlobalMap()))
	input := &datapb.GlobalStatsCompactionPlan{
		CollectionId: 1, FieldId: 100, GlobalId: 1, PreAllocatedFileIds: &datapb.IDRange{Begin: 201, End: 204},
		Partitions: []*datapb.GlobalStatsCompactionPartition{{PartitionId: 10, InputDiffs: []*viewpb.GlobalStatsDiff{{FileIds: []int64{102}}}}},
	}
	plan := &datapb.CompactionPlan{PlanID: 9, Channel: "ch", GlobalStatsCompaction: input}
	_, err := NewGlobalStatsCompactor(ctx, cm, plan, compaction.Params{}).Compact()
	require.NoError(t, err)
	for _, id := range []int64{201, 202} {
		data, err := cm.Read(ctx, mainPath(id))
		require.NoError(t, err)
		require.Equal(t, mainBytes(t, negative), data)
	}
	manager := globalstats.NewManager(root, func(ctx context.Context, path string) (storage.BM25StatsReader, error) {
		data, err := cm.Read(ctx, path)
		if err != nil {
			return nil, err
		}
		return storage.DecodeGlobalBM25Stats(data)
	}, nil)
	info := &model.GlobalStatsInfo{
		Key:     model.GlobalStatsKey{CollectionID: 1, VChannel: "ch", FieldID: 100, GlobalID: 1},
		Version: 1, Format: model.GlobalStatsFormatMap, Main: 201,
		Partitions: []model.GlobalStatsPartition{{
			PartitionID: 10, Main: 202,
			Diffs: model.GlobalStatsDiffs{model.GlobalStatsSegment: {1: {FileIDs: []int64{101}}}},
		}},
	}
	old, err := manager.Acquire(ctx, info.IntoProto(), nil)
	require.NoError(t, err)
	require.NoError(t, old.PreparePartitions(ctx, nil))
	defer old.Release(t.Context())
	got, err := old.SelectTerms([]uint32{7})
	require.NoError(t, err)
	require.Equal(t, mainBytes(t, one), mainBytes(t, got))
	partial := info.Clone()
	partial.Version = 2
	partial.Partitions[0].Diffs = nil
	pending, err := manager.Acquire(ctx, partial.IntoProto(), nil)
	require.NoError(t, err)
	require.NoError(t, pending.PreparePartitions(ctx, nil))
	got, err = pending.SelectTerms([]uint32{7})
	require.NoError(t, err)
	require.Zero(t, got.NumRow())
	require.Zero(t, got.NumToken())
	require.Zero(t, got.DocumentFrequency(7))
	require.NoError(t, pending.Release(t.Context()))
	dropped := info.Clone()
	dropped.Version = 3
	dropped.DroppedPartitions = []int64{10}
	h, err := manager.Acquire(ctx, dropped.IntoProto(), nil)
	require.NoError(t, err)
	require.NoError(t, h.PreparePartitions(ctx, nil))
	got, err = h.SelectTerms([]uint32{7})
	require.NoError(t, err)
	require.Equal(t, mainBytes(t, storage.NewBM25Stats()), mainBytes(t, got))
	h.Release(t.Context())
	// Draining the drop subtracts the signed partition main from the channel.
	input.InputMain, input.InputDroppedPartitions = 201, []int64{10}
	input.PreAllocatedFileIds = &datapb.IDRange{Begin: 301, End: 304}
	input.Partitions = []*datapb.GlobalStatsCompactionPartition{{PartitionId: 10, InputMain: 202}}
	_, err = NewGlobalStatsCompactor(ctx, cm, plan, compaction.Params{}).Compact()
	require.NoError(t, err)
	data, err := cm.Read(ctx, mainPath(301))
	require.NoError(t, err)
	require.Equal(t, mainBytes(t, storage.NewBM25Stats()), data)
	// Alternatively the positive owner completes: merge it into the negative main.
	input.InputDroppedPartitions = nil
	input.PreAllocatedFileIds = &datapb.IDRange{Begin: 401, End: 404}
	input.Partitions = []*datapb.GlobalStatsCompactionPartition{{PartitionId: 10, InputMain: 202, InputDiffs: []*viewpb.GlobalStatsDiff{{FileIds: []int64{101}}}}}
	_, err = NewGlobalStatsCompactor(ctx, cm, plan, compaction.Params{}).Compact()
	require.NoError(t, err)
	for _, id := range []int64{401, 402} {
		data, err := cm.Read(ctx, mainPath(id))
		require.NoError(t, err)
		require.Equal(t, mainBytes(t, one), data)
	}
	compacted := info.Clone()
	compacted.Version, compacted.Main, compacted.Partitions[0].Main = 4, 401, 402
	compacted.Partitions[0].Diffs = nil
	h, err = manager.Acquire(ctx, compacted.IntoProto(), nil)
	require.NoError(t, err)
	require.NoError(t, h.PreparePartitions(ctx, nil))
	got, err = h.SelectTerms([]uint32{7})
	require.NoError(t, err)
	require.Equal(t, mainBytes(t, one), mainBytes(t, got))
	h.Release(t.Context())
	got, err = old.SelectTerms([]uint32{7})
	require.NoError(t, err)
	require.Equal(t, mainBytes(t, one), mainBytes(t, got), "new versions must not mutate pinned signed objects")
}

func TestClusteringRejectsGlobalStatsBeforeIO(t *testing.T) {
	for _, targets := range [][]*datapb.GlobalStatsDiffTarget{nil, {{FieldId: 102, Format: "map", GlobalIds: []int64{1}}}} {
		task := &clusteringCompactionTask{plan: &datapb.CompactionPlan{
			GlobalStatsTargets: targets,
			Schema:             &schemapb.CollectionSchema{Functions: []*schemapb.FunctionSchema{{Type: schemapb.FunctionType_BM25}}},
		}}
		result, err := task.Compact()
		require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
		require.Nil(t, result)
	}
}

func TestGlobalStatsCompactionIgnoresExpiredMains(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	mainPath := func(id int64) string { return storage.GlobalBM25MainPath(root, 1, "ch", 100, 1, id) }
	diffPath := func(id int64) string { return storage.GlobalBM25DiffPath(root, 1, "ch", 100, id) }
	stats := storage.NewBM25Stats()
	stats.Append(map[uint32]float32{7: 2})
	require.NoError(t, cm.Write(ctx, diffPath(103), stats.SerializeGlobalMap()))
	plan := &datapb.CompactionPlan{PlanID: 9, Channel: "ch", GlobalStatsCompaction: &datapb.GlobalStatsCompactionPlan{
		CollectionId: 1, FieldId: 100, GlobalId: 1, InputMain: 99, PreAllocatedFileIds: &datapb.IDRange{Begin: 200, End: 205}, TruncateTt: 100,
		InputDroppedPartitions: []int64{3}, Partitions: []*datapb.GlobalStatsCompactionPartition{
			{PartitionId: 2, InputMain: 98, InputDiffs: []*viewpb.GlobalStatsDiff{{FileIds: []int64{103}, DmlTs: 101}, {FileIds: []int64{90}}}},
			{PartitionId: 3, InputMain: 97, InputDiffs: []*viewpb.GlobalStatsDiff{{FileIds: []int64{91}}}},
			{PartitionId: 4, InputMain: 96, InputDiffs: []*viewpb.GlobalStatsDiff{{FileIds: []int64{92}}}},
		},
	}}
	// Expired mains and invalid candidate diffs deliberately do not exist; none should be read.
	result, err := NewGlobalStatsCompactor(ctx, cm, plan, compaction.Params{}).Compact()
	require.NoError(t, err)
	require.EqualValues(t, 200, result.GetGlobalStatsCompaction().GetMain())
	require.Equal(t, map[int64]int64{2: 201}, result.GetGlobalStatsCompaction().GetPartitionMains(), "worker omits dropped and expired partition baselines")
	data, err := cm.Read(ctx, mainPath(200))
	require.NoError(t, err)
	require.Equal(t, mainBytes(t, stats), data)
	require.EqualValues(t, 99, plan.GlobalStatsCompaction.InputMain, "worker must retain the captured publication identity")
}

func TestCompactionGlobalStatsWritesOnlyChangedFields(t *testing.T) {
	sparse := array.NewBinaryBuilder(memory.DefaultAllocator, arrow.BinaryTypes.Binary)
	defer sparse.Release()
	sparse.Append(typeutil.CreateSparseFloatRow([]uint32{7}, []float32{2}))
	sparse.Append(typeutil.CreateSparseFloatRow([]uint32{8}, []float32{2}))
	sparse.Append([]byte{})
	sparse.Append([]byte{1})
	column := sparse.NewBinaryArray()
	defer column.Release()
	record := &materializerTestRecord{len: column.Len(), columns: map[storage.FieldID]arrow.Array{100: column}}
	for _, scenario := range []string{"unchanged", "legacy_insert", "delete", "term_change", "empty_document", "malformed_row", "upload_failure"} {
		t.Run(scenario, func(t *testing.T) {
			var objects map[string][]byte
			uploads := 0
			stats := newTestCompactionGlobalStats(t, []int64{100, 101}, func(kvs map[string][]byte) error {
				uploads++
				if scenario == "upload_failure" {
					return merr.WrapErrServiceUnavailableMsg("injected upload failure")
				}
				objects = kvs
				return nil
			})
			legacy := &globalStatsInput{uncovered: stats.fields[:1]}
			covered := &globalStatsInput{covered: stats.fields[:1]}
			stats.inputs[1], stats.inputs[2] = covered, legacy
			add, remove := storage.NewBM25Stats(), storage.NewBM25Stats()
			switch scenario {
			case "legacy_insert", "upload_failure":
				legacy.Add(record, 0)
				add.Append(map[uint32]float32{7: 2})
			case "delete":
				covered.Delete(record, 0)
				remove.Append(map[uint32]float32{7: 2})
			case "term_change":
				legacy.Add(record, 0)
				covered.Delete(record, 1)
				add.Append(map[uint32]float32{7: 2})
				remove.Append(map[uint32]float32{8: 2})
			case "empty_document":
				legacy.Add(record, 2)
				add.Append(map[uint32]float32{})
			case "malformed_row":
				legacy.Add(record, 0)
				covered.Delete(record, 3)
			}
			result, err := stats.finish(&datapb.CompactionPlanResult{State: datapb.CompactionTaskState_completed})
			if scenario == "malformed_row" {
				require.ErrorIs(t, err, merr.ErrDataIntegrity)
				require.Nil(t, result)
				require.Zero(t, uploads)
				return
			}
			if scenario == "upload_failure" {
				require.ErrorIs(t, err, merr.ErrServiceUnavailable)
				require.Nil(t, result)
				require.Equal(t, 1, uploads)
				return
			}
			require.NoError(t, err)
			require.Len(t, result.GetGlobalStats(), 2)
			require.Equal(t, model.GlobalStatsFormatMap, result.GlobalStats[1].GetFormat())
			require.Empty(t, result.GetGlobalStats()[1].GetFileIds())
			if scenario == "unchanged" {
				require.Zero(t, uploads)
				require.Empty(t, result.GetGlobalStats()[0].GetFileIds())
			} else {
				require.Equal(t, 1, uploads)
				require.Len(t, objects, 1)
				expected := add.Clone()
				expected.Minus(remove)
				path := storage.GlobalBM25DiffPath("root", 1, "ch", 100, 5000)
				require.Equal(t, expected.SerializeGlobalMap(), objects[path])
				require.Equal(t, []int64{5000}, result.GetGlobalStats()[0].GetFileIds())
				require.EqualValues(t, 100, result.GetGlobalStats()[0].GetFieldId())
			}
		})
	}
}

func TestGlobalStatsWriterSecondUploadFails(t *testing.T) {
	column := newBinaryArray(t, [][]byte{typeutil.CreateSparseFloatRow([]uint32{7}, []float32{2})})
	defer column.Release()
	record := &materializerTestRecord{len: 1, columns: map[storage.FieldID]arrow.Array{100: column, 101: column}}
	var uploads int
	stats := newTestCompactionGlobalStats(t, []int64{100, 101}, func(map[string][]byte) error {
		uploads++
		if uploads == 2 {
			return merr.WrapErrServiceUnavailableMsg("second field upload failed")
		}
		return nil
	})
	// Segment 1 is covered in both fields, so deleting a row produces two uploads.
	stats.inputs[1].Delete(record, 0)
	planResult := &datapb.CompactionPlanResult{State: datapb.CompactionTaskState_completed}
	result, err := stats.finish(planResult)
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	require.Equal(t, 2, uploads)
	require.Nil(t, result)
	require.Empty(t, planResult.GetGlobalStats())
}

func TestGlobalStatsCompactionCandidatesSkipExpiredDiffs(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	mainPath := func(id int64) string { return storage.GlobalBM25MainPath(root, 1, "ch", 100, 1, id) }
	diffPath := func(id int64) string { return storage.GlobalBM25DiffPath(root, 1, "ch", 100, id) }
	one := storage.NewBM25Stats()
	one.Append(map[uint32]float32{7: 2})
	require.NoError(t, cm.Write(ctx, diffPath(103), one.SerializeGlobalMap()))
	for _, id := range []int64{100, 101} {
		require.NoError(t, cm.Write(ctx, mainPath(id), mainBytes(t, one)))
	}
	plan := &datapb.CompactionPlan{PlanID: 9, Channel: "ch", GlobalStatsCompaction: &datapb.GlobalStatsCompactionPlan{
		CollectionId: 1, FieldId: 100, GlobalId: 1, InputMain: 100, PreAllocatedFileIds: &datapb.IDRange{Begin: 200, End: 205}, TruncateTt: 100, MainDmlTs: 101,
		InputDroppedPartitions: []int64{30}, Partitions: []*datapb.GlobalStatsCompactionPartition{
			{PartitionId: 10, InputMain: 101, InputDiffs: []*viewpb.GlobalStatsDiff{{FileIds: []int64{90}, DmlTs: 100}}},
			{PartitionId: 20, InputDiffs: []*viewpb.GlobalStatsDiff{{FileIds: []int64{91}, DmlTs: 100}, {FileIds: []int64{103}, DmlTs: 101}}},
			{PartitionId: 30, InputDiffs: []*viewpb.GlobalStatsDiff{{FileIds: []int64{92}, DmlTs: 101}}},
		},
	}}
	result, err := NewGlobalStatsCompactor(ctx, cm, plan, compaction.Params{}).Compact()
	require.NoError(t, err, "expired and dropped candidates must not be read")
	require.Equal(t, map[int64]int64{10: 101, 20: 201}, result.GetGlobalStatsCompaction().GetPartitionMains())
	update, err := model.GlobalStatsCompactionResultFromProto(plan.PlanID, plan.Channel, plan.GlobalStatsCompaction, result)
	require.NoError(t, err)
	require.EqualValues(t, 101, update.Partitions[0].OutputMain)
	require.EqualValues(t, 201, update.Partitions[1].OutputMain)
	require.Zero(t, update.Partitions[2].OutputMain)
	data, err := cm.Read(ctx, mainPath(200))
	require.NoError(t, err)
	two := one.Clone()
	two.Merge(one)
	require.Equal(t, mainBytes(t, two), data)
	for _, id := range []int64{101, 201} {
		data, err := cm.Read(ctx, mainPath(id))
		require.NoError(t, err)
		require.Equal(t, mainBytes(t, one), data)
	}
	require.Len(t, plan.GlobalStatsCompaction.Partitions[1].InputDiffs, 2, "execution retains the complete candidate set for publication")
	plan.GlobalStatsCompaction.PreAllocatedFileIds = &datapb.IDRange{Begin: 300, End: 301}
	failed, err := NewGlobalStatsCompactor(ctx, cm, plan, compaction.Params{}).Compact()
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	require.Nil(t, failed, "allocation failure must not publish a partial output description")
	_, err = cm.Read(ctx, mainPath(300))
	require.Error(t, err, "channel main is written only after every partition completes")
}

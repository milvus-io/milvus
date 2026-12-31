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
	"fmt"
	"testing"

	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/datanode/util"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/internal/util/indexcgowrapper"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// textMatchSchema returns a schema whose single VarChar field has enable_match.
func textMatchSchema(fieldID int64) *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{
		Name: "test",
		Fields: []*schemapb.FieldSchema{
			{
				FieldID:  fieldID,
				Name:     "text_field",
				DataType: schemapb.DataType_VarChar,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: "max_length", Value: "256"},
					{Key: "enable_match", Value: "true"},
				},
			},
		},
	}
}

func TestCompactionTextIndexBuildsStoredAndMissingChildren(t *testing.T) {
	paramtable.Init()
	for _, present := range []bool{false, true} {
		t.Run(fmt.Sprintf("present=%t", present), func(t *testing.T) {
			schema := textMatchSchema(201)
			child := schema.Fields[0]
			child.Name = "s[text_field]"
			child.DataType = schemapb.DataType_Array
			child.ElementType = schemapb.DataType_VarChar
			child.ElementNullable = true
			child.TypeParams = append(child.GetTypeParams(),
				&commonpb.KeyValuePair{Key: common.EnableAnalyzerKey, Value: "true"},
				&commonpb.KeyValuePair{Key: common.ArrayTextMatchKey, Value: "true"},
				&commonpb.KeyValuePair{Key: common.StructSubFieldAddedKey, Value: "true"})
			schema.Fields = nil
			schema.StructArrayFields = []*schemapb.StructArrayFieldSchema{{FieldID: 200, Name: "s", Fields: []*schemapb.FieldSchema{
				child, {FieldID: 202, Name: "s[id]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64},
			}}}
			fields := map[int64]struct{}{202: {}}
			if present {
				fields[201] = struct{}{}
			}
			read := mockey.Mock(packed.GetManifestFieldIDs).Return(fields, nil).Build()
			defer read.UnPatch()
			build := mockey.Mock(indexcgowrapper.CreateIndex).To(func(_ context.Context, params *indexcgopb.BuildIndexInfo) (indexcgowrapper.CodecIndex, error) {
				require.NotNil(t, params.GetStructTextSource())
				require.Nil(t, params.GetStructTextSource().GetSiblingFieldSchema())
				require.Len(t, params.GetStructTextSource().GetCandidateSiblingSchemas(), 1)
				require.Equal(t, int64(202), params.GetStructTextSource().GetCandidateSiblingSchemas()[0].GetFieldID())
				return fakeTextIndex{}, nil
			}).Build()
			defer build.UnPatch()
			segment := &datapb.CompactionSegment{SegmentID: 3, StorageVersion: storage.StorageV3, NumOfRows: 2, Manifest: packed.MarshalManifestPath("files/insert_log/1/2/3", 1)}
			indexes := newCompactionTextIndexes(nil, &datapb.CompactionPlan{PlanID: 10, Schema: schema}, compaction.GenParams(), 1, 2, allocator.NewLocalAllocator(100, 200))
			stats, err := indexes.build(context.Background(), segment, indexes.fields, nil)
			require.NoError(t, err)
			require.Zero(t, read.Times())
			require.NotNil(t, stats[201])
			require.EqualValues(t, 1, build.Times())
			require.NotEmpty(t, stats[201].GetFiles())
		})
	}
}

func TestMergeSortReusesTextPerOutput(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprintf("buildFailure=%t", fail), func(t *testing.T) {
			s := newMixCompactionStorageV1SuiteForDirectTest(t)
			s.prepareMissingBM25OutputSegments(true)
			task := s.task
			task.compactionParams.UseMergeSort = true
			task.compactionParams.MaxSegmentMergeSort = 3
			task.compactionParams.StorageVersion = storage.StorageV1
			task.plan.MaxSegmentRows = 2
			task.plan.ReadBasisBytes = 1 << 20 // one input batch crosses the output boundary
			field := task.plan.Schema.Fields[3]
			require.EqualValues(t, 101, field.GetFieldID())
			field.TypeParams = append(field.TypeParams, &commonpb.KeyValuePair{Key: common.EnableMatchKey, Value: "true"})

			var ids, rows []int64
			var paths [][]string
			build := mockey.Mock(indexcgowrapper.CreateTextIndexFromArrow).To(
				func(_ context.Context, info *indexcgopb.BuildIndexInfo, reader array.RecordReader) (indexcgowrapper.CodecIndex, error) {
					defer reader.Release()
					ids = append(ids, info.GetSegmentID())
					paths = append(paths, info.GetInsertFiles())
					var n int64
					for reader.Next() {
						n += reader.Record().NumRows()
					}
					rows = append(rows, n)
					if fail {
						return nil, assert.AnError
					}
					return fakeTextIndex{}, reader.Err()
				}).Build()
			defer build.UnPatch()
			stored := mockey.Mock(indexcgowrapper.CreateIndex).Return(nil, assert.AnError).Build()
			defer stored.UnPatch()

			result, err := task.Compact()
			require.Zero(t, stored.Times())
			if fail {
				require.ErrorIs(t, err, assert.AnError)
				require.Nil(t, result)
				require.Equal(t, []int64{19531}, ids)
				return
			}
			require.NoError(t, err)
			require.Equal(t, []int64{19531, 19532}, ids)
			require.Equal(t, []int64{2, 1}, rows)
			require.Len(t, result.GetSegments(), 2)
			// Text builds and log files must draw from one allocator, or IDs repeat.
			logIDs, used := task.plan.GetPreAllocatedLogIDs(), make(map[int64]struct{})
			claim := func(id int64) {
				require.True(t, id >= logIDs.GetBegin() && id < logIDs.GetEnd(), "ID %d is outside the plan's log IDs", id)
				require.NotContains(t, used, id)
				used[id] = struct{}{}
			}
			for i, seg := range result.GetSegments() {
				require.Equal(t, ids[i], seg.GetSegmentID())
				require.Equal(t, rows[i], seg.GetNumOfRows())
				require.Contains(t, seg.GetTextStatsLogs(), int64(101))
				claim(seg.GetTextStatsLogs()[101].GetBuildID())
				require.NotEmpty(t, seg.GetInsertLogs())
				for _, logs := range [][]*datapb.FieldBinlog{seg.GetInsertLogs(), seg.GetField2StatslogPaths()} {
					for _, field := range logs {
						for _, log := range field.GetBinlogs() {
							id, err := binlog.GetLogIDFromBingLogPath(log.GetLogPath())
							require.NoError(t, err)
							claim(id)
						}
					}
				}
				require.NotEmpty(t, paths[i])
				require.Contains(t, paths[i][0], fmt.Sprintf("/%d/101/", seg.GetSegmentID()))
			}
		})
	}
}

func TestMergeTextFallbackKeepsPreviouslyBuiltFields(t *testing.T) {
	paramtable.Init()
	schema := textMatchSchema(101)
	lob := textMatchSchema(102).Fields[0]
	lob.DataType = schemapb.DataType_Text
	schema.Fields = append(schema.Fields, lob)
	params := compaction.GenParams()
	params.StorageConfig = &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}
	segment := &datapb.CompactionSegment{
		SegmentID: 3, StorageVersion: storage.StorageV3, NumOfRows: 2,
		Manifest: packed.MarshalManifestPath(t.TempDir(), 7),
	}
	var captured *indexcgopb.BuildIndexInfo
	build := mockey.Mock(indexcgowrapper.CreateIndex).To(func(_ context.Context, info *indexcgopb.BuildIndexInfo) (indexcgowrapper.CodecIndex, error) {
		captured = info
		return fakeTextIndex{}, nil
	}).Build()
	defer build.UnPatch()
	indexes := newCompactionTextIndexes(nil, &datapb.CompactionPlan{PlanID: 10, Schema: schema}, params, 1, 2, allocator.NewLocalAllocator(100, 200))
	resident := mockey.Mock(indexcgowrapper.CreateTextIndexFromArrow).To(
		func(_ context.Context, _ *indexcgopb.BuildIndexInfo, reader array.RecordReader) (indexcgowrapper.CodecIndex, error) {
			defer reader.Release()
			return fakeTextIndex{}, nil
		}).Build()
	defer resident.UnPatch()
	builder := array.NewStringBuilder(memory.DefaultAllocator)
	builder.AppendValues([]string{"first", "second"}, nil)
	column := builder.NewArray()
	builder.Release()
	indexes.columns = make(util.SortedTextColumns)
	indexes.columns.Append(101, column)
	column.Release()
	require.NoError(t, indexes.buildResident(context.Background(), segment))
	require.EqualValues(t, 1, resident.Times())
	require.Empty(t, segment.GetTextStatsLogs())
	commit := mockey.Mock(packed.AddStatsToManifest).Return(segment.Manifest, nil).Build()
	defer commit.UnPatch()
	err := indexes.finish(context.Background(), segment, nil)
	stats := segment.TextStatsLogs
	require.NoError(t, err)
	require.EqualValues(t, 1, build.Times())
	require.EqualValues(t, 102, captured.GetFieldSchema().GetFieldID())
	require.Equal(t, segment.GetManifest(), captured.GetManifest())
	require.EqualValues(t, 42, stats[101].GetLogSize())
	require.Empty(t, indexes.pending)
	require.EqualValues(t, 42, stats[102].GetLogSize())
}

func TestTextIndexSmallGrantStopsAfterFirstFailure(t *testing.T) {
	paramtable.Init()
	schema := textMatchSchema(101)
	schema.Fields = append(schema.Fields, textMatchSchema(102).Fields...)
	params := compaction.GenParams()
	params.TaskMemoryBytes = 512 << 20
	params.StorageConfig = &indexpb.StorageConfig{RootPath: t.TempDir(), StorageType: "local"}
	build := mockey.Mock(indexcgowrapper.CreateIndex).Return(nil, assert.AnError).Build()
	defer build.UnPatch()

	indexes := newCompactionTextIndexes(nil, &datapb.CompactionPlan{PlanID: 10, Schema: schema, ReadBasisBytes: 8 << 30}, params, 1, 2, allocator.NewLocalAllocator(100, 200))
	_, err := indexes.build(context.Background(), &datapb.CompactionSegment{SegmentID: 3, StorageVersion: storage.StorageV2}, indexes.fields, nil)
	require.ErrorIs(t, err, assert.AnError)
	require.EqualValues(t, 1, build.Times())
}

func TestCreateTextIndexPropagatesPluginContext(t *testing.T) {
	paramtable.Get().Init(paramtable.NewBaseTable())

	const (
		collectionID = int64(7001)
		partitionID  = int64(7002)
		segmentID    = int64(7003)
		fieldID      = int64(101)
	)
	requestContext := []*commonpb.KeyValuePair{{Key: "cipher-context", Value: "opaque"}}
	pluginContext := &indexcgopb.StoragePluginContext{
		EncryptionZoneId: 17,
		CollectionId:     collectionID,
		EncryptionKey:    "unsafe-key",
	}

	parseMock := mockey.Mock(hookutil.GetCPluginContext).To(
		func(got []*commonpb.KeyValuePair, gotCollectionID int64) (*indexcgopb.StoragePluginContext, error) {
			require.Equal(t, requestContext, got)
			require.Equal(t, collectionID, gotCollectionID)
			return pluginContext, nil
		}).Build()
	defer parseMock.UnPatch()

	var captured *indexcgopb.BuildIndexInfo
	buildMock := mockey.Mock(indexcgowrapper.CreateIndex).To(
		func(_ context.Context, info *indexcgopb.BuildIndexInfo) (indexcgowrapper.CodecIndex, error) {
			captured = info
			return fakeTextIndex{}, nil
		}).Build()
	defer buildMock.UnPatch()

	manifest := packed.MarshalManifestPath(t.TempDir(), packed.ManifestEarliest)
	segment := &datapb.CompactionSegment{
		SegmentID:      segmentID,
		StorageVersion: storage.StorageV3,
		Manifest:       manifest,
	}
	params := compaction.GenParams()
	params.StorageConfig = &indexpb.StorageConfig{RootPath: t.TempDir(), StorageType: "local"}
	indexes := newCompactionTextIndexes(nil, &datapb.CompactionPlan{
		PlanID:        1,
		Schema:        textMatchSchema(fieldID),
		PluginContext: requestContext,
	}, params, collectionID, partitionID, allocator.NewLocalAllocator(100, 200))
	got, err := indexes.build(context.Background(), segment, indexes.fields, nil)
	require.NoError(t, err)
	require.NotEmpty(t, got)
	require.NotNil(t, captured)
	require.Equal(t, pluginContext, captured.GetStoragePluginContext())
	require.Equal(t, manifest, captured.GetManifest())
	require.EqualValues(t, storage.StorageV3, captured.GetStorageVersion())
}

func TestCreateTextIndexPropagatesPluginContextError(t *testing.T) {
	paramtable.Get().Init(paramtable.NewBaseTable())
	parseMock := mockey.Mock(hookutil.GetCPluginContext).Return(nil, assert.AnError).Build()
	defer parseMock.UnPatch()

	buildCalled := false
	buildMock := mockey.Mock(indexcgowrapper.CreateIndex).To(
		func(context.Context, *indexcgopb.BuildIndexInfo) (indexcgowrapper.CodecIndex, error) {
			buildCalled = true
			return fakeTextIndex{}, nil
		}).Build()
	defer buildMock.UnPatch()

	params := compaction.GenParams()
	params.StorageConfig = &indexpb.StorageConfig{RootPath: t.TempDir(), StorageType: "local"}
	indexes := newCompactionTextIndexes(nil, &datapb.CompactionPlan{
		PlanID:        1,
		Schema:        textMatchSchema(101),
		PluginContext: []*commonpb.KeyValuePair{{Key: "cipher-context", Value: "opaque"}},
	}, params, 1, 2, allocator.NewLocalAllocator(100, 200))
	_, err := indexes.build(context.Background(), &datapb.CompactionSegment{SegmentID: 3, StorageVersion: storage.StorageV2}, indexes.fields, nil)
	require.ErrorIs(t, err, assert.AnError)
	require.False(t, buildCalled)
}

func TestCreateTextIndexWithoutPluginContext(t *testing.T) {
	paramtable.Get().Init(paramtable.NewBaseTable())

	parseMock := mockey.Mock(hookutil.GetCPluginContext).Return(nil, nil).Build()
	defer parseMock.UnPatch()

	var captured *indexcgopb.BuildIndexInfo
	buildMock := mockey.Mock(indexcgowrapper.CreateIndex).To(
		func(_ context.Context, info *indexcgopb.BuildIndexInfo) (indexcgowrapper.CodecIndex, error) {
			captured = info
			return fakeTextIndex{}, nil
		}).Build()
	defer buildMock.UnPatch()

	params := compaction.GenParams()
	params.StorageConfig = &indexpb.StorageConfig{RootPath: t.TempDir(), StorageType: "local"}
	indexes := newCompactionTextIndexes(nil, &datapb.CompactionPlan{PlanID: 1, Schema: textMatchSchema(101)}, params, 1, 2, allocator.NewLocalAllocator(100, 200))
	_, err := indexes.build(context.Background(), &datapb.CompactionSegment{SegmentID: 3, StorageVersion: storage.StorageV2}, indexes.fields, nil)
	require.NoError(t, err)
	require.NotNil(t, captured)
	require.Nil(t, captured.GetStoragePluginContext())
}

// TestMixCompaction_Compact_InlineTextIndex drives the real mixCompactionTask.Compact()
// and asserts the inline text-index loop's behavior end to end: sorted outputs get
// TextStatsLogs, the V3-manifest segment gets its manifest rewritten, while empty and
// unsorted outputs are skipped. mergeSplit/decompress, the shared
// index build, and the packed manifest helpers are mocked so the focus
// stays on the loop in Compact().
func TestMixCompaction_Compact_InlineTextIndex(t *testing.T) {
	paramtable.Get().Init(paramtable.NewBaseTable())

	const fieldID = int64(101)

	mergeOut := []*datapb.CompactionSegment{
		{SegmentID: 1, NumOfRows: 100, IsSorted: true},                            // build
		{SegmentID: 2, NumOfRows: 0, IsSorted: true},                              // skip: empty
		{SegmentID: 4, NumOfRows: 50},                                             // skip: unsorted interim output
		{SegmentID: 5, NumOfRows: 300, IsSorted: true, Manifest: "orig-manifest"}, // build + V3 manifest
	}

	statsFor := func(segID int64) map[int64]*datapb.TextIndexStats {
		return map[int64]*datapb.TextIndexStats{
			fieldID: {FieldID: fieldID, BuildID: segID, Files: []string{"f"}, LogSize: 1, MemorySize: 1},
		}
	}

	wrapperMock := mockey.Mock((*compactionTextIndexes).build).
		To(func(_ *compactionTextIndexes, _ context.Context, segment *datapb.CompactionSegment, _ []*schemapb.FieldSchema, _ util.SortedTextColumns) (map[int64]*datapb.TextIndexStats, error) {
			return statsFor(segment.GetSegmentID()), nil
		}).Build()
	defer wrapperMock.UnPatch()

	mergeMock := mockey.Mock((*mixCompactionTask).mergeSplit).Return(mergeOut, nil).Build()
	defer mergeMock.UnPatch()
	decompressMock := mockey.Mock(binlog.DecompressCompactionBinlogsWithRootPath).Return(nil).Build()
	defer decompressMock.UnPatch()

	entriesMock := mockey.Mock(packed.TextIndexStatEntries).
		Return([]packed.StatEntry{{Key: "text_index.101"}}).Build()
	defer entriesMock.UnPatch()
	addManifestCalls := 0
	addMock := mockey.Mock(packed.AddStatsToManifest).
		To(func(manifestPath string, _ *indexpb.StorageConfig, _ []packed.StatEntry) (string, error) {
			addManifestCalls++
			assert.Equal(t, "orig-manifest", manifestPath)
			return "new-manifest", nil
		}).Build()
	defer addMock.UnPatch()

	params := compaction.GenParams()
	params.UseMergeSort = false // force the mergeSplit path (which we mock)

	plan := &datapb.CompactionPlan{
		PlanID:  999,
		Type:    datapb.CompactionType_MixCompaction,
		Channel: "ch-1",
		MaxSize: 64 * 1024 * 1024,
		Schema:  textMatchSchema(fieldID),
		SegmentBinlogs: []*datapb.CompactionSegmentBinlogs{
			{
				CollectionID: 1,
				PartitionID:  2,
				SegmentID:    100,
				FieldBinlogs: []*datapb.FieldBinlog{
					{FieldID: fieldID, Binlogs: []*datapb.Binlog{{LogID: 1, EntriesNum: 100, MemorySize: 1024}}},
				},
			},
		},
		PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 20000, End: 30000},
		PreAllocatedLogIDs:     &datapb.IDRange{Begin: 30000, End: 40000},
	}

	task := NewMixCompactionTask(context.Background(), nil, nil, plan, params, []int64{fieldID})

	result, err := task.Compact()
	require.NoError(t, err)
	require.NotNil(t, result)
	assert.Equal(t, datapb.CompactionTaskState_completed, result.GetState())

	byID := make(map[int64]*datapb.CompactionSegment)
	for _, s := range result.GetSegments() {
		byID[s.GetSegmentID()] = s
	}
	require.Len(t, byID, 4)
	assert.Len(t, byID[1].GetTextStatsLogs(), 1, "sorted output gets inline text index")
	assert.Nil(t, byID[2].GetTextStatsLogs(), "empty output skipped")
	assert.Nil(t, byID[4].GetTextStatsLogs(), "unsorted interim output skipped")
	assert.Len(t, byID[5].GetTextStatsLogs(), 1, "V3 sorted output gets inline text index")
	assert.Equal(t, "new-manifest", byID[5].GetManifest(), "V3 manifest rewritten")
	assert.Equal(t, 1, addManifestCalls, "AddStatsToManifest only for the manifest-bearing sorted output")
}

// TestMixCompaction_Compact_InlineTextIndex_BuildError ensures a failure from the
// inline build aborts Compact().
func TestMixCompaction_Compact_InlineTextIndex_BuildError(t *testing.T) {
	paramtable.Get().Init(paramtable.NewBaseTable())

	mergeOut := []*datapb.CompactionSegment{{SegmentID: 1, NumOfRows: 100, IsSorted: true}}
	wrapperMock := mockey.Mock((*compactionTextIndexes).build).Return(nil, assert.AnError).Build()
	defer wrapperMock.UnPatch()
	mergeMock := mockey.Mock((*mixCompactionTask).mergeSplit).Return(mergeOut, nil).Build()
	defer mergeMock.UnPatch()
	decompressMock := mockey.Mock(binlog.DecompressCompactionBinlogsWithRootPath).Return(nil).Build()
	defer decompressMock.UnPatch()

	params := compaction.GenParams()
	params.UseMergeSort = false

	plan := &datapb.CompactionPlan{
		PlanID:  999,
		Type:    datapb.CompactionType_MixCompaction,
		Channel: "ch-1",
		MaxSize: 64 * 1024 * 1024,
		Schema:  textMatchSchema(101),
		SegmentBinlogs: []*datapb.CompactionSegmentBinlogs{
			{
				CollectionID: 1, PartitionID: 2, SegmentID: 100,
				FieldBinlogs: []*datapb.FieldBinlog{
					{FieldID: 101, Binlogs: []*datapb.Binlog{{LogID: 1, EntriesNum: 100, MemorySize: 1024}}},
				},
			},
		},
		PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 20000, End: 30000},
		PreAllocatedLogIDs:     &datapb.IDRange{Begin: 30000, End: 40000},
	}

	task := NewMixCompactionTask(context.Background(), nil, nil, plan, params, []int64{101})
	_, err := task.Compact()
	assert.ErrorIs(t, err, assert.AnError)
}

// TestMixCompaction_Compact_InlineTextIndex_ManifestError ensures a failure from
// packed.AddStatsToManifest (the V3 manifest-update branch) aborts Compact().
func TestMixCompaction_Compact_InlineTextIndex_ManifestError(t *testing.T) {
	paramtable.Get().Init(paramtable.NewBaseTable())

	const fieldID = int64(101)
	mergeOut := []*datapb.CompactionSegment{
		{SegmentID: 1, NumOfRows: 100, IsSorted: true, Manifest: "orig-manifest"},
	}

	wrapperMock := mockey.Mock((*compactionTextIndexes).build).
		To(func(_ *compactionTextIndexes, _ context.Context, segment *datapb.CompactionSegment, _ []*schemapb.FieldSchema, _ util.SortedTextColumns) (map[int64]*datapb.TextIndexStats, error) {
			return map[int64]*datapb.TextIndexStats{
				fieldID: {FieldID: fieldID, BuildID: segment.GetSegmentID(), Files: []string{"f"}, LogSize: 1, MemorySize: 1},
			}, nil
		}).Build()
	defer wrapperMock.UnPatch()
	mergeMock := mockey.Mock((*mixCompactionTask).mergeSplit).Return(mergeOut, nil).Build()
	defer mergeMock.UnPatch()
	decompressMock := mockey.Mock(binlog.DecompressCompactionBinlogsWithRootPath).Return(nil).Build()
	defer decompressMock.UnPatch()
	entriesMock := mockey.Mock(packed.TextIndexStatEntries).
		Return([]packed.StatEntry{{Key: "text_index.101"}}).Build()
	defer entriesMock.UnPatch()
	addMock := mockey.Mock(packed.AddStatsToManifest).Return("", assert.AnError).Build()
	defer addMock.UnPatch()

	params := compaction.GenParams()
	params.UseMergeSort = false

	plan := &datapb.CompactionPlan{
		PlanID:  999,
		Type:    datapb.CompactionType_MixCompaction,
		Channel: "ch-1",
		MaxSize: 64 * 1024 * 1024,
		Schema:  textMatchSchema(fieldID),
		SegmentBinlogs: []*datapb.CompactionSegmentBinlogs{
			{
				CollectionID: 1, PartitionID: 2, SegmentID: 100,
				FieldBinlogs: []*datapb.FieldBinlog{
					{FieldID: fieldID, Binlogs: []*datapb.Binlog{{LogID: 1, EntriesNum: 100, MemorySize: 1024}}},
				},
			},
		},
		PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 20000, End: 30000},
		PreAllocatedLogIDs:     &datapb.IDRange{Begin: 30000, End: 40000},
	}

	task := NewMixCompactionTask(context.Background(), nil, nil, plan, params, []int64{fieldID})
	_, err := task.Compact()
	assert.ErrorIs(t, err, assert.AnError)
}

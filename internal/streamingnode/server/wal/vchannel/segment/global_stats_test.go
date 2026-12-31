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

package segment

import (
	"context"
	"math"
	"path"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestGlobalBM25FinalCommitAfterLostAck(t *testing.T) {
	ctx := t.Context()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	writer := &growingBulkPackWriter{chunkManager: cm, allocator: allocator.NewLocalAllocator(100, math.MaxInt64)}
	meta := newCommitL1SegmentTestMeta()
	meta.StorageVersion = storage.StorageV2
	meta.Stat.ModifiedRows = 1
	fragment := path.Join(cm.RootPath(), "10")
	meta.PersistedStorage = &streamingpb.L1SegmentPersistedStorage{Binlogs: []*streamingpb.L1SegmentBinLogs{{
		Bm25Binlog: []*datapb.FieldBinlog{{FieldID: 102, Binlogs: []*datapb.Binlog{{LogPath: fragment}}}},
	}}}
	schema := globalBM25Schema()
	schema.Functions = schema.Functions[:1]
	stats := storage.NewBM25Stats()
	stats.Append(map[uint32]float32{1: 1})
	data, err := stats.Serialize()
	require.NoError(t, err)
	require.NoError(t, cm.Write(ctx, fragment, data))

	version := &viewpb.DataVersion{StreamingVersion: 7}
	var files []int64
	coord := &coordStub{saveBinlogPaths: func(_ context.Context, req *datapb.SaveBinlogPathsRequest) (*commonpb.Status, error) {
		require.Len(t, req.GetGlobalStats(), 1)
		files = append(files, req.GetGlobalStats()[0].GetFileIds()[0])
		if len(files) == 1 {
			return nil, context.DeadlineExceeded
		}
		return dataview.FlushResultStatus(version), nil
	}}
	config := runtimeConfig{lifecycle: NewSegmentLifecycleWriter(coord, 1), packWriter: writer}
	task := &commitL1SegmentTask{segmentTaskBase: segmentTaskBase{segment: newSegmentViewFromMeta(meta, schema, config)}}
	task.segment.globalBM25Fields = []int64{102}
	_, err = task.publish(ctx)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	got, err := task.publish(ctx)
	require.NoError(t, err)
	require.Equal(t, version, got)
	require.Len(t, files, 2)
	require.Equal(t, files[0], files[1], "one commit task reuses its uploaded files")

	require.NoError(t, cm.Remove(ctx, fragment))

	// A recovered assignment without write targets publishes segment stats without reading the fragments.
	unassigned := newSegmentViewFromMeta(meta, schema, config)
	fallback, err := unassigned.prepareGlobalStats(ctx, meta)
	require.NoError(t, err)
	require.Empty(t, fallback)

	for _, tc := range []struct {
		name        string
		response    *datapb.GetSegmentInfoResponse
		rpcErr      error
		wantErr     error
		wantVersion *viewpb.DataVersion
	}{
		{"flushed", &datapb.GetSegmentInfoResponse{Status: merr.Success(), Infos: []*datapb.SegmentInfo{{ID: meta.SegmentId, State: commonpb.SegmentState_Flushed, SealedAtDataVersion: version}}}, nil, nil, version},
		{"dropped", &datapb.GetSegmentInfoResponse{Status: merr.Success(), Infos: []*datapb.SegmentInfo{{ID: meta.SegmentId, State: commonpb.SegmentState_Dropped}}}, nil, nil, nil},
		{"collected", &datapb.GetSegmentInfoResponse{Status: merr.Status(merr.WrapErrSegmentNotFound(meta.SegmentId))}, nil, nil, nil},
		{"growing", &datapb.GetSegmentInfoResponse{Status: merr.Success(), Infos: []*datapb.SegmentInfo{{ID: meta.SegmentId, State: commonpb.SegmentState_Growing}}}, nil, merr.ErrIoKeyNotFound, nil},
		{"lookup failed", nil, context.DeadlineExceeded, context.DeadlineExceeded, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lookups := 0
			coord.getSegmentInfo = func(_ context.Context, req *datapb.GetSegmentInfoRequest) (*datapb.GetSegmentInfoResponse, error) {
				lookups++
				require.Equal(t, []int64{meta.SegmentId}, req.GetSegmentIDs())
				return tc.response, tc.rpcErr
			}
			task.globals = nil // Exercise a fresh upload from the same registered fields.
			got, err := task.publish(ctx)
			require.ErrorIs(t, err, tc.wantErr)
			require.Equal(t, tc.wantVersion, got)
			require.Equal(t, 1, lookups)
			require.Len(t, files, 2)
		})
	}
	coord.getSegmentInfo = nil // Any lookup for a corrupt input would panic.
	require.NoError(t, cm.Write(ctx, fragment, []byte("corrupt")))
	_, err = task.publish(ctx)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
}

func globalBM25Schema() *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar},
			{FieldID: 102, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector, IsFunctionOutput: true},
			{FieldID: 103, Name: "other", DataType: schemapb.DataType_SparseFloatVector, IsFunctionOutput: true},
		},
		Functions: []*schemapb.FunctionSchema{
			{Name: "bm25", Type: schemapb.FunctionType_BM25, InputFieldIds: []int64{101}, OutputFieldIds: []int64{102}},
			{Name: "other_bm25", Type: schemapb.FunctionType_BM25, InputFieldIds: []int64{101}, OutputFieldIds: []int64{103}},
		},
	}
}

func TestGlobalBM25UsesSegmentCreationTimeAcrossRestart(t *testing.T) {
	schema := globalBM25Schema()
	config := ViewConfig{GlobalStatsStarts: []*streamingpb.GlobalStatsStart{
		{FieldId: 102, Format: "map", StartTimeTick: 100},
		{FieldId: 103, Format: "map", StartTimeTick: 200},
	}}
	for _, tc := range []struct {
		created uint64
		fields  []int64
	}{
		{90, nil},
		{101, []int64{102}},
		{201, []int64{102, 103}},
	} {
		meta := newCommitL1SegmentTestMeta()
		meta.Stat.CreateSegmentTimeTick = tc.created
		meta.CheckpointTimeTick = tc.created
		view := NewSegmentViewFromMetaWithConfig(meta, schema, config)
		require.True(t, view.Registered())
		require.Equal(t, tc.fields, view.globalBM25Fields)
	}
}

func TestGlobalBM25EmptyFlushAndRecovery(t *testing.T) {
	ctx := context.Background()
	schema := globalBM25Schema()
	// Global statistics use the persisted sparse output even when its dictionary is unavailable.
	schema.FileResourceIds = []int64{7}
	schema.Fields[0].TypeParams = []*commonpb.KeyValuePair{{Key: "analyzer_params", Value: `{"tokenizer":"standard","filter":[{"type":"stop","stop_words_file":{"type":"remote","resource_name":"dictionary","file_name":"stop.txt"}}]}`}}
	fields := globalBM25Fields(schema, []*streamingpb.GlobalStatsStart{{FieldId: 102, Format: "map", StartTimeTick: 10}}, 11)
	require.Equal(t, []int64{102}, fields)
	t.Run("recover from IDs and full paths", func(t *testing.T) {
		cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
		writer := &growingBulkPackWriter{
			chunkManager: cm, allocator: allocator.NewLocalAllocator(100, math.MaxInt64),
			storageConfig: &indexpb.StorageConfig{RootPath: cm.RootPath()},
		}
		meta := &streamingpb.SegmentAssignmentMeta{
			CollectionId: 1, PartitionId: 2, SegmentId: 3, Vchannel: "ch",
			StorageVersion: storage.StorageV2, Stat: &streamingpb.SegmentAssignmentStat{ModifiedRows: 2, Level: datapb.SegmentLevel_L1},
			PersistedStorage: &streamingpb.L1SegmentPersistedStorage{},
		}
		expected := storage.NewBM25Stats()
		for batch := int64(10); batch < 12; batch++ {
			stats := storage.NewBM25Stats()
			stats.Append(map[uint32]float32{uint32(batch): 2})
			expected.Merge(stats)
			logs := &streamingpb.L1SegmentBinLogs{}
			for _, field := range []int64{102, 103} {
				p := metautil.BuildBm25LogPath(cm.RootPath(), 1, 2, 3, field, batch)
				data, err := stats.Serialize()
				require.NoError(t, err)
				require.NoError(t, cm.Write(ctx, p, data))
				log := &datapb.Binlog{LogID: batch}
				if batch == 11 {
					log.LogPath = p
				}
				logs.Bm25Binlog = append(logs.Bm25Binlog, &datapb.FieldBinlog{FieldID: field, Binlogs: []*datapb.Binlog{log}})
			}
			meta.PersistedStorage.Binlogs = append(meta.PersistedStorage.Binlogs, logs)
		}
		deltas, err := writer.FlushGlobalStats(ctx, meta, fields, nil)
		require.NoError(t, err)
		require.Len(t, deltas, 1)
		delta := deltas[0]
		require.EqualValues(t, 102, delta.GetFieldId())
		require.Equal(t, "map", delta.GetFormat())
		require.Len(t, delta.GetFileIds(), 1)
		require.Positive(t, delta.FileIds[0])
		data, err := cm.Read(ctx, storage.GlobalBM25DiffPath(cm.RootPath(), meta.GetCollectionId(), meta.GetVchannel(), delta.FieldId, delta.FileIds[0]))
		require.NoError(t, err)
		require.Equal(t, expected.SerializeGlobalMap(), data)

		cached := map[int64]*storage.BM25Stats{102: expected, 103: expected}
		fromCache, err := writer.FlushGlobalStats(ctx, meta, fields, cached)
		require.NoError(t, err)
		require.Len(t, fromCache, 1)
		require.Equal(t, delta.FieldId, fromCache[0].FieldId)
		require.Contains(t, cached, int64(103))
		// An uncommitted flush can rebuild the same contribution with fresh file IDs.
		require.NoError(t, cm.Remove(ctx, metautil.BuildBm25LogPath(cm.RootPath(), 1, 2, 3, 103, 10)))
		rebuilt, err := writer.FlushGlobalStats(ctx, proto.CloneOf(meta), fields, nil)
		require.NoError(t, err)
		require.Len(t, rebuilt, 1)
		require.NotEqual(t, deltas[0].FileIds[0], rebuilt[0].FileIds[0])
		data, err = cm.Read(ctx, storage.GlobalBM25DiffPath(cm.RootPath(), meta.GetCollectionId(), meta.GetVchannel(), rebuilt[0].FieldId, rebuilt[0].FileIds[0]))
		require.NoError(t, err)
		require.Equal(t, expected.SerializeGlobalMap(), data)
	})
	writer := &growingBulkPackWriter{}
	empty, err := writer.FlushGlobalStats(ctx, &streamingpb.SegmentAssignmentMeta{}, fields, nil)
	require.NoError(t, err)
	require.Empty(t, empty)
}

func TestGlobalBM25RecoveryRejectsMissingOrCorruptContribution(t *testing.T) {
	ctx := context.Background()
	fields := []int64{102}
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	writer := &growingBulkPackWriter{chunkManager: cm, allocator: allocator.NewLocalAllocator(100, math.MaxInt64)}
	p := path.Join(cm.RootPath(), "10")
	meta := &streamingpb.SegmentAssignmentMeta{
		CollectionId: 1, PartitionId: 2, SegmentId: 3, Vchannel: "ch",
		StorageVersion: storage.StorageV2, Stat: &streamingpb.SegmentAssignmentStat{ModifiedRows: 1},
		PersistedStorage: &streamingpb.L1SegmentPersistedStorage{Binlogs: []*streamingpb.L1SegmentBinLogs{{
			Bm25Binlog: []*datapb.FieldBinlog{{FieldID: 102, Binlogs: []*datapb.Binlog{{LogPath: p}}}},
		}}},
	}
	_, err := writer.FlushGlobalStats(ctx, meta, fields, nil)
	require.ErrorIs(t, err, merr.ErrIoKeyNotFound)
	// The commit task uses CockroachDB errors.Is to recognize the mark on the storage error.
	require.True(t, errors.Is(err, errBM25SourceMissing))
	require.NoError(t, cm.Write(ctx, p, []byte("truncated")))
	_, err = writer.FlushGlobalStats(ctx, meta, fields, nil)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	require.False(t, retry.IsRecoverable(err))
	stats := storage.NewBM25Stats()
	stats.Append(map[uint32]float32{1: 2})
	require.NoError(t, cm.Write(ctx, p, stats.SerializeGlobalMap()))
	cached := map[int64]*storage.BM25Stats{102: stats}
	// Only the registered field needs a contribution.
	for _, source := range []map[int64]*storage.BM25Stats{nil, cached} {
		deltas, err := writer.FlushGlobalStats(ctx, meta, fields, source)
		require.NoError(t, err)
		require.Len(t, deltas, 1)
		require.EqualValues(t, 102, deltas[0].GetFieldId())
	}
	meta.Stat.ModifiedRows = 2
	_, err = writer.FlushGlobalStats(ctx, meta, fields, cached)
	require.ErrorIs(t, err, merr.ErrDataIntegrity, "the last batch alone is not a complete contribution")
}

func TestGlobalBM25OnlyFunctionOutputs(t *testing.T) {
	ctx := context.Background()
	schema := globalBM25Schema()
	schema.Functions = schema.Functions[:1]
	schema.Fields[2].IsFunctionOutput = false
	fieldIDs, err := typeutil.BM25OutputFieldIDs(schema)
	require.NoError(t, err)
	require.Len(t, fieldIDs, 1)
	require.Contains(t, fieldIDs, int64(102))
	require.NotContains(t, fieldIDs, int64(103))
	schema.Fields[1].DataType = schemapb.DataType_FloatVector
	_, err = typeutil.BM25OutputFieldIDs(schema)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	schema.Functions = nil
	fieldIDs, err = typeutil.BM25OutputFieldIDs(schema)
	require.NoError(t, err)
	require.Empty(t, fieldIDs)
	// No allocator/storage configured: non-BM25 flush must return before any I/O.
	writer := &growingBulkPackWriter{}
	deltas, err := writer.FlushGlobalStats(ctx, &streamingpb.SegmentAssignmentMeta{}, fieldIDs, nil)
	require.NoError(t, err)
	require.Empty(t, deltas)
}

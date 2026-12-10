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

package compaction

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/task"
	"github.com/milvus-io/milvus/internal/datacoord/index"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/datanode/compactor"
	binlogio "github.com/milvus-io/milvus/internal/flushcommon/io"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/initcore"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestMixOutputEstimateFromV3SegmentStats(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	root := t.TempDir()
	for key, value := range map[string]string{
		pt.CommonCfg.StorageType.Key: "local", pt.CommonCfg.UseLoonFFI.Key: "true", pt.LocalStorageCfg.Path.Key: root,
	} {
		require.NoError(t, pt.Save(key, value))
		t.Cleanup(func() { pt.Reset(key) })
	}
	require.NoError(t, initcore.InitStorageV2FileSystem(pt))
	t.Cleanup(initcore.CleanArrowFileSystem)
	ctx := t.Context()
	metadata, err := meta.NewMemoryMeta(t)
	require.NoError(t, err)
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	io := binlogio.NewBinlogIO(cm)
	schema := &schemapb.CollectionSchema{Name: "estimate", Fields: []*schemapb.FieldSchema{
		{FieldID: common.RowIDField, Name: common.RowIDFieldName, DataType: schemapb.DataType_Int64},
		{FieldID: common.TimeStampField, Name: common.TimeStampFieldName, DataType: schemapb.DataType_Int64},
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
	}}
	params := compaction.GenParams()
	ids := []int64{101, 102}
	var targetSize int64
	for _, id := range ids {
		writer, err := storage.NewBinlogRecordWriter(ctx, 1, 2, id, schema, allocator.NewLocalAllocator(1000, 2000),
			params.BinLogMaxSize, 1, storage.WithVersion(storage.StorageV3), storage.WithUseLoonFFI(true),
			storage.WithStorageConfig(params.StorageConfig), storage.WithUploader(io.Upload))
		require.NoError(t, err)
		record, err := storage.ValueSerializer([]*storage.Value{{
			PK: storage.NewInt64PrimaryKey(id), Timestamp: 1,
			Value: map[int64]interface{}{common.RowIDField: id, common.TimeStampField: int64(1), 100: id},
		}}, schema)
		require.NoError(t, err)
		err = writer.Write(record)
		record.Release()
		require.NoError(t, err)
		require.NoError(t, writer.Close())
		fields, _, _, manifest, _ := writer.GetLogs()
		stats := storage.BuildStatsFromFieldBinlogs(storage.SortFieldBinlogs(fields), nil, nil, nil)
		require.Positive(t, stats.GetInsertBinlogSize())
		targetSize = stats.GetInsertBinlogSize()
		require.NoError(t, metadata.AddSegment(ctx, meta.NewSegmentInfo(&datapb.SegmentInfo{
			ID: id, CollectionID: 1, PartitionID: 2, State: commonpb.SegmentState_Flushed, NumOfRows: 1,
			StorageVersion: storage.StorageV3, ManifestPath: manifest, Stats: stats,
		})))
	}
	builder := task.NewMixCompactionTask(&datapb.CompactionTask{
		PlanID: 7, CollectionID: 1, PartitionID: 2, Schema: schema, Type: datapb.CompactionType_MixCompaction,
		InputSegments: ids, TotalRows: 2, MaxSize: targetSize, PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 201, End: 204},
	}, meta.NewMockAllocator(t), metadata, nil, index.NewTestVersionManager())
	plan, err := builder.BuildCompactionRequest()
	require.NoError(t, err)
	wire, err := proto.Marshal(plan)
	require.NoError(t, err)
	var received datapb.CompactionPlan
	require.NoError(t, proto.Unmarshal(wire, &received))
	for _, input := range received.GetSegmentBinlogs() {
		require.Empty(t, input.GetFieldBinlogs())
		require.Equal(t, targetSize, input.GetDataSize())
	}
	params, err = compaction.ParseParamsFromJSON(received.GetJsonParams())
	require.NoError(t, err)
	// The estimate is diagnostic and may differ from actual writer rotation.
	logs := mlog.CaptureGlobalLogs(t, &mlog.Config{Level: "info"})
	result, err := compactor.NewMixCompactionTask(ctx, io, cm, &received, params, []int64{100}).Compact()
	require.NoError(t, err)
	require.Equal(t, datapb.CompactionTaskState_completed, result.GetState())
	require.Contains(t, logs.String(), "[estimatedOutputSegmentCount=2]")
}

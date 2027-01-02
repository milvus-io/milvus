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
	"io"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/samber/lo"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/compaction"
	binlogio "github.com/milvus-io/milvus/internal/flushcommon/io"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

// A Spark backfill adds column groups to a V2 segment with its own writer. Their
// files need not match the files that the segment already has. The backfill can
// also replace a column, whose old copy then stays in the older files.
func TestCompactionKeepsBackfilledColumnGroups(t *testing.T) {
	setupBumpUTEnv(t)
	const (
		collectionID, partitionID, segmentID = int64(1), int64(10), int64(1000)
		pkID, replacedID, otherID            = int64(100), int64(101), int64(102)
		vectorID, addedID, metaID            = int64(103), int64(104), int64(105)
	)
	ctx := context.Background()
	params := compaction.GenParams()
	root := params.StorageConfig.GetRootPath()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	schema := &schemapb.CollectionSchema{Name: "backfill", Fields: []*schemapb.FieldSchema{
		{FieldID: common.RowIDField, Name: common.RowIDFieldName, DataType: schemapb.DataType_Int64},
		{FieldID: common.TimeStampField, Name: common.TimeStampFieldName, DataType: schemapb.DataType_Int64},
		{FieldID: pkID, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: replacedID, Name: "replaced", DataType: schemapb.DataType_Int64},
		{FieldID: otherID, Name: "other", DataType: schemapb.DataType_Int64},
		{
			FieldID: vectorID, Name: "vector", DataType: schemapb.DataType_FloatVector,
			TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "2"}},
		},
		{FieldID: addedID, Name: "added", DataType: schemapb.DataType_Int64, Nullable: true},
		{FieldID: metaID, Name: "meta", DataType: schemapb.DataType_JSON, Nullable: true},
	}}

	// Three flushes before the last two fields were added.
	flushed := &schemapb.CollectionSchema{Name: schema.Name, Fields: schema.Fields[:6]}
	alloc := allocator.NewLocalAllocator(1, 100)
	groups := make(map[int64]*datapb.FieldBinlog)
	for _, pks := range [][]int64{{6, 5}, {4, 3}, {2, 1}} {
		writer, err := storage.NewBinlogRecordWriter(ctx, collectionID, partitionID, segmentID, flushed, alloc,
			params.BinLogMaxSize, 6, storage.WithVersion(storage.StorageV2),
			storage.WithStorageConfig(params.StorageConfig), storage.WithUploader(cm.MultiWrite))
		require.NoError(t, err)
		var values []*storage.Value
		for _, pk := range pks {
			values = append(values, &storage.Value{
				PK: storage.NewInt64PrimaryKey(pk), Timestamp: pk,
				Value: map[int64]any{
					common.RowIDField: pk, common.TimeStampField: pk, pkID: pk,
					replacedID: -pk, otherID: pk * 3, vectorID: []float32{float32(pk), 0},
				},
			})
		}
		record, err := storage.ValueSerializer(values, flushed)
		require.NoError(t, err)
		require.NoError(t, writer.Write(record))
		record.Release()
		require.NoError(t, writer.Close())
		logs, _, _, _, _ := writer.GetLogs()
		for id, group := range logs {
			if groups[id] != nil {
				group.Binlogs = append(groups[id].Binlogs, group.Binlogs...)
			}
			groups[id] = group
		}
	}
	// DataCoord removes a replaced field from the group that used to hold it.
	for _, group := range groups {
		group.ChildFields = lo.Without(group.ChildFields, replacedID)
		require.NotEmpty(t, group.ChildFields)
	}

	// The backfill cuts the same six rows into two files for one field, and writes
	// one file for each of the others. The Spark connector stores JSON as text.
	addFile := func(fieldID, logID int64, dataType arrow.DataType, pks ...int64) {
		arrowSchema := arrow.NewSchema([]arrow.Field{{
			Name: "backfilled", Type: dataType, Nullable: true,
			Metadata: arrow.NewMetadata([]string{packed.ArrowFieldIdMetadataKey}, []string{strconv.FormatInt(fieldID, 10)}),
		}}, nil)
		builder := array.NewRecordBuilder(memory.DefaultAllocator, arrowSchema)
		defer builder.Release()
		for _, pk := range pks {
			if fieldID == metaID && pk == 3 {
				builder.Field(0).AppendNull()
				continue
			}
			require.NoError(t, builder.Field(0).AppendValueFromString(strconv.FormatInt(pk*10, 10)))
		}
		path := metautil.BuildInsertLogPath(root, collectionID, partitionID, segmentID, fieldID, logID)
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o755))
		writer, err := packed.NewPackedWriter([]string{path}, arrowSchema, packed.DefaultWriteBufferSize, 0,
			[]storagecommon.ColumnGroup{{GroupID: fieldID, Columns: []int{0}, Fields: []int64{fieldID}}}, params.StorageConfig, nil)
		require.NoError(t, err)
		record := builder.NewRecord()
		defer record.Release()
		require.NoError(t, writer.WriteRecordBatch(record))
		require.NoError(t, writer.Close())
		if groups[fieldID] == nil {
			groups[fieldID] = &datapb.FieldBinlog{FieldID: fieldID, ChildFields: []int64{fieldID}}
		}
		// DataCoord splits the row count evenly and keeps only the log ID.
		groups[fieldID].Binlogs = append(groups[fieldID].Binlogs, &datapb.Binlog{LogID: logID, EntriesNum: 3})
	}
	addFile(addedID, 200, arrow.PrimitiveTypes.Int64, 6, 5, 4, 3)
	addFile(addedID, 201, arrow.PrimitiveTypes.Int64, 2, 1)
	addFile(metaID, 202, arrow.BinaryTypes.String, 6, 5, 4, 3, 2, 1)
	addFile(replacedID, 203, arrow.PrimitiveTypes.Int64, 6, 5, 4, 3, 2, 1)

	plan := &datapb.CompactionPlan{
		PlanID: 1, Schema: schema, TotalRows: 6, MaxSize: 64 << 20,
		SegmentBinlogs: []*datapb.CompactionSegmentBinlogs{{
			CollectionID: collectionID, PartitionID: partitionID, SegmentID: segmentID,
			StorageVersion: storage.StorageV2, FieldBinlogs: storage.SortFieldBinlogs(groups),
		}},
		PreAllocatedSegmentIDs: &datapb.IDRange{Begin: 2000, End: 3000},
		PreAllocatedLogIDs:     &datapb.IDRange{Begin: 3000, End: math.MaxInt64},
	}
	for _, kind := range []datapb.CompactionType{datapb.CompactionType_MixCompaction, datapb.CompactionType_SortCompaction} {
		t.Run(kind.String(), func(t *testing.T) {
			plan := proto.CloneOf(plan)
			plan.Type = kind
			want := []int64{6, 5, 4, 3, 2, 1}
			var task Compactor = NewMixCompactionTask(ctx, binlogio.NewBinlogIO(cm), cm, plan, params, []int64{pkID})
			if kind == datapb.CompactionType_SortCompaction {
				want = []int64{1, 2, 3, 4, 5, 6}
				task = NewSortCompactionTask(ctx, cm, plan, params, []int64{pkID})
			}
			result, err := task.Compact()
			require.NoError(t, err)
			require.Len(t, result.GetSegments(), 1)
			output := result.GetSegments()[0]
			require.EqualValues(t, 6, output.GetNumOfRows())

			reader, _, err := newCompactionSegmentRecordReader(ctx, &datapb.CompactionSegmentBinlogs{
				CollectionID: collectionID, PartitionID: partitionID, SegmentID: output.GetSegmentID(),
				StorageVersion: output.GetStorageVersion(), FieldBinlogs: output.GetInsertLogs(),
			}, schema, params.StorageConfig, storage.WithVersion(output.GetStorageVersion()), storage.WithStorageConfig(params.StorageConfig))
			require.NoError(t, err)
			defer reader.Close()
			var pks []int64
			for {
				record, err := reader.Next()
				if err == io.EOF {
					break
				}
				require.NoError(t, err)
				for i := range record.Len() {
					pk := record.Column(pkID).(*array.Int64).Value(i)
					pks = append(pks, pk)
					for fieldID, want := range map[int64]int64{replacedID: pk * 10, otherID: pk * 3, addedID: pk * 10} {
						column := record.Column(fieldID).(*array.Int64)
						require.True(t, column.IsValid(i), "field %d of pk %d is lost", fieldID, pk)
						require.Equal(t, want, column.Value(i), "field %d of pk %d", fieldID, pk)
					}
					meta := record.Column(metaID).(*array.Binary)
					require.Equal(t, pk == 3, meta.IsNull(i), "meta of pk %d", pk)
					if pk != 3 {
						require.Equal(t, strconv.FormatInt(pk*10, 10), string(meta.Value(i)))
					}
					require.Equal(t, arrow.Float32Traits.CastToBytes([]float32{float32(pk), 0}),
						record.Column(vectorID).(*array.FixedSizeBinary).Value(i), "vector of pk %d", pk)
				}
			}
			require.Equal(t, want, pks)
		})
	}
}

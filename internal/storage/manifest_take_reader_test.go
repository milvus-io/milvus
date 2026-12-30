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

package storage

import (
	"context"
	"testing"

	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestManifestTakeReader_DefaultsVersionCMEKAndAbsentDefaultField(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	cm := NewLocalChunkManager(objectstorage.RootPath(root))
	cfg := &indexpb.StorageConfig{
		RootPath:    root,
		StorageType: "local",
	}

	baseSchema := &schemapb.CollectionSchema{
		Name: "manifest_take_test",
		Fields: []*schemapb.FieldSchema{
			{FieldID: common.RowIDField, Name: common.RowIDFieldName, DataType: schemapb.DataType_Int64},
			{FieldID: common.TimeStampField, Name: common.TimeStampFieldName, DataType: schemapb.DataType_Int64},
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{
				FieldID:    101,
				Name:       "vec",
				DataType:   schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "2"}},
			},
		},
	}

	alloc := allocator.NewLocalAllocator(1000, 2000)
	writer, err := NewBinlogRecordWriter(
		ctx, 1, 2, 301, baseSchema, alloc, 1<<20, 10,
		WithVersion(StorageV3),
		WithStorageConfig(cfg),
		WithUploader(cm.MultiWrite),
	)
	require.NoError(t, err)

	vals := make([]*Value, 0, 4)
	for i := int64(0); i < 4; i++ {
		vals = append(vals, &Value{
			PK:        NewInt64PrimaryKey(10 + i),
			Timestamp: 1000 + i,
			Value: map[int64]any{
				common.RowIDField:     i,
				common.TimeStampField: 1000 + i,
				100:                   10 + i,
				101:                   []float32{float32(i), float32(i + 1)},
			},
		})
	}
	rec, err := ValueSerializer(vals, baseSchema)
	require.NoError(t, err)
	require.NoError(t, writer.Write(rec))
	rec.Release()
	require.NoError(t, writer.Close())
	_, _, _, manifest, _ := writer.GetLogs()
	require.NotEmpty(t, manifest)

	// 1. CMEK pluginContext or collection ez_id property must return single-wrapped ErrServiceUnimplemented,
	//    while cluster-wide cipher plugin availability alone must not block unencrypted collections.
	_, err = NewManifestTakeReader(
		ctx, manifest, baseSchema,
		WithStorageConfig(cfg),
		WithPluginContext(&indexcgopb.StoragePluginContext{CollectionId: 1}),
	)
	require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
	require.NotErrorIs(t, err, merr.ErrParameterInvalid)

	ezSchema := &schemapb.CollectionSchema{
		Name:       baseSchema.GetName(),
		Fields:     baseSchema.GetFields(),
		Properties: []*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: "17"}},
	}
	_, err = NewManifestTakeReader(ctx, manifest, ezSchema, WithStorageConfig(cfg))
	require.ErrorIs(t, err, merr.ErrServiceUnimplemented)

	hookutil.InitTestCipher()

	// 2. Evolved schema adds a nullable TTL/default Int64 column (102) and nullable no-default Int64 column (103),
	//    and omits WithVersion(StorageV3) to verify StorageV3 default.
	evolvedSchema := &schemapb.CollectionSchema{
		Name: "manifest_take_test",
		Fields: append(append([]*schemapb.FieldSchema{}, baseSchema.Fields...),
			&schemapb.FieldSchema{
				FieldID:  102,
				Name:     "ttl_ts",
				DataType: schemapb.DataType_Int64,
				Nullable: true,
				DefaultValue: &schemapb.ValueField{
					Data: &schemapb.ValueField_LongData{LongData: 987654321},
				},
			},
			&schemapb.FieldSchema{
				FieldID:  103,
				Name:     "extra_null",
				DataType: schemapb.DataType_Int64,
				Nullable: true,
			},
		),
	}

	tr, err := NewManifestTakeReader(ctx, manifest, evolvedSchema, WithStorageConfig(cfg))
	require.NoError(t, err)
	defer tr.Close()

	recs, err := tr.Take([]int64{1, 3}, 1)
	require.NoError(t, err)
	require.NotEmpty(t, recs)

	var gotPKs, gotTTL []int64
	var nullCount int
	for _, r := range recs {
		pkCol := r.Column(100).(*array.Int64)
		ttlCol, ok := TryRecordColumn(r, 102)
		require.True(t, ok)
		require.NotNil(t, ttlCol)
		ttlInt := ttlCol.(*array.Int64)

		nullCol, ok := TryRecordColumn(r, 103)
		require.True(t, ok)
		require.NotNil(t, nullCol)

		for i := 0; i < r.Len(); i++ {
			gotPKs = append(gotPKs, pkCol.Value(i))
			require.False(t, ttlInt.IsNull(i))
			gotTTL = append(gotTTL, ttlInt.Value(i))
			require.True(t, nullCol.IsNull(i))
			nullCount++
		}
		r.Release()
	}
	require.Equal(t, []int64{11, 13}, gotPKs)
	require.Equal(t, []int64{987654321, 987654321}, gotTTL)
	require.Equal(t, 2, nullCount)

	// 3. Empty rowIndices short-circuits cleanly; negative, duplicate, or unsorted indices fail with ErrDataIntegrity.
	emptyRecs, err := tr.Take(nil, 1)
	require.NoError(t, err)
	require.Empty(t, emptyRecs)

	for _, bad := range [][]int64{{-1}, {0, -2}, {1, 1}, {3, 1}, {0, 2, 2}} {
		_, err = tr.Take(bad, 1)
		require.ErrorIs(t, err, merr.ErrDataIntegrity, "expected ErrDataIntegrity for rowIndices=%v", bad)
	}
}

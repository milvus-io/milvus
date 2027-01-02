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

package binlog

import (
	"context"
	"fmt"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestListInsertLogs_Success(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	cm := mocks.NewChunkManager(t)

	// Files under two different field IDs; field 100 gets two files (out of order) to verify sorting.
	cm.EXPECT().WalkWithPrefix(mock.Anything, "prefix/", true, mock.Anything).
		RunAndReturn(func(ctx context.Context, prefix string, recursive bool, walkFunc storage.ChunkObjectWalkFunc) error {
			walkFunc(&storage.ChunkObjectInfo{FilePath: "prefix/100/file2", Size: 2})
			walkFunc(&storage.ChunkObjectInfo{FilePath: "prefix/101/file1", Size: 3})
			walkFunc(&storage.ChunkObjectInfo{FilePath: "prefix/100/file1", Size: 1})
			return nil
		}).Once()

	result, sizes, err := listInsertLogs(ctx, cm, "prefix/", 3)

	assert.NoError(t, err)
	assert.Equal(t, map[string]int64{"prefix/100/file1": 1, "prefix/100/file2": 2, "prefix/101/file1": 3}, sizes)
	assert.Equal(t, []string{"prefix/100/file1", "prefix/100/file2"}, result[100])
	assert.Equal(t, []string{"prefix/101/file1"}, result[101])
}

func TestListInsertLogs_RetryWithReset(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	cm := mocks.NewChunkManager(t)

	callCount := 0
	cm.EXPECT().WalkWithPrefix(mock.Anything, "prefix/", true, mock.Anything).
		RunAndReturn(func(ctx context.Context, prefix string, recursive bool, walkFunc storage.ChunkObjectWalkFunc) error {
			callCount++
			if callCount == 1 {
				// Partial walk: emit two files then fail with a transient error.
				walkFunc(&storage.ChunkObjectInfo{FilePath: "prefix/100/file1"})
				walkFunc(&storage.ChunkObjectInfo{FilePath: "prefix/101/file1"})
				return errors.New("net/http: timeout awaiting response headers")
			}
			// Second call succeeds with the full three-file set.
			walkFunc(&storage.ChunkObjectInfo{FilePath: "prefix/100/file1"})
			walkFunc(&storage.ChunkObjectInfo{FilePath: "prefix/100/file2"})
			walkFunc(&storage.ChunkObjectInfo{FilePath: "prefix/101/file1"})
			return nil
		}).Times(2)

	result, _, err := listInsertLogs(ctx, cm, "prefix/", 3)

	assert.NoError(t, err)
	assert.Equal(t, 2, callCount, "should have retried exactly once")
	// The map must contain exactly 3 files — no duplicates from the first partial walk.
	assert.Equal(t, []string{"prefix/100/file1", "prefix/100/file2"}, result[100])
	assert.Equal(t, []string{"prefix/101/file1"}, result[101])
	totalFiles := 0
	for _, paths := range result {
		totalFiles += len(paths)
	}
	assert.Equal(t, 3, totalFiles, "accumulated map must be reset between retries; no duplicates expected")
}

func TestListInsertLogs_NonRetryableError(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	cm := mocks.NewChunkManager(t)

	callCount := 0
	cm.EXPECT().WalkWithPrefix(mock.Anything, "prefix/", true, mock.Anything).
		RunAndReturn(func(ctx context.Context, prefix string, recursive bool, walkFunc storage.ChunkObjectWalkFunc) error {
			callCount++
			return merr.WrapErrIoPermissionDenied("prefix/", errors.New("access denied"))
		}).Once()

	_, _, err := listInsertLogs(ctx, cm, "prefix/", 5)

	assert.Error(t, err)
	assert.True(t, errors.Is(err, merr.ErrIoPermissionDenied))
	assert.Equal(t, 1, callCount, "non-retryable error must fail fast without retrying")
}

func TestListInsertLogs_ParseFieldIDError(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	cm := mocks.NewChunkManager(t)

	// File path where the parent directory is a non-numeric string ("badID").
	cm.EXPECT().WalkWithPrefix(mock.Anything, "prefix/", true, mock.Anything).
		RunAndReturn(func(ctx context.Context, prefix string, recursive bool, walkFunc storage.ChunkObjectWalkFunc) error {
			walkFunc(&storage.ChunkObjectInfo{FilePath: "prefix/badID/file1"})
			return nil
		}).Once()

	_, _, err := listInsertLogs(ctx, cm, "prefix/", 3)

	assert.Error(t, err)
	assert.True(t, errors.Is(err, merr.ErrImportSysFailed), "parse-field-id IO error must be wrapped as a server-side import failure")
}

// TestVerify_StorageV2V3_NullableVectorOptional pins that a nullable vector field
// without a column group (added via AddCollectionField after the segment was
// flushed) is accepted by the StorageV2/V3 branch, while a non-nullable vector
// field without binlogs is still rejected.
func TestVerify_StorageV2V3_NullableVectorOptional(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
			{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector},
			{FieldID: 102, Name: "added_sparse", DataType: schemapb.DataType_SparseFloatVector, Nullable: true},
			{FieldID: 103, Name: "added_scalar", DataType: schemapb.DataType_Int64, Nullable: true},
		},
	}
	genLogs := func(fieldIDs ...int64) map[int64][]string {
		logs := make(map[int64][]string, len(fieldIDs))
		for _, id := range fieldIDs {
			logs[id] = []string{fmt.Sprintf("insert_log/1/2/3/%d/1", id)}
		}
		return logs
	}

	for _, version := range []int64{storage.StorageV2, storage.StorageV3} {
		// nullable vector column group absent: accepted, schema and logs passed through unchanged
		logs := genLogs(storagecommon.DefaultShortColumnGroupID, 101)
		gotLogs, gotSchema, err := verify(schema, version, logs)
		assert.NoError(t, err, "version %d", version)
		assert.Equal(t, logs, gotLogs)
		assert.Equal(t, schema, gotSchema)

		// non-nullable vector column group absent: still rejected
		_, _, err = verify(schema, version, genLogs(storagecommon.DefaultShortColumnGroupID, 102))
		assert.ErrorContains(t, err, "no binlog for field:vec", "version %d", version)
	}
}

// TestVerify_StorageV2V3_ElementNullableVectorSubFieldOptional pins that a
// vector sub-field added to a struct after the segment was flushed has no
// column group and is accepted because it is element-nullable, even when the
// struct, and so the sub-field, is not nullable. A missing vector sub-field
// that is not element-nullable is still rejected. The column group of a
// dropped vector sub-field is passed on, and the reader leaves out its column.
func TestVerify_StorageV2V3_ElementNullableVectorSubFieldOptional(t *testing.T) {
	vector := func(id int64, name string, elementNullable bool) *schemapb.FieldSchema {
		return &schemapb.FieldSchema{
			FieldID: id, Name: name, DataType: schemapb.DataType_ArrayOfVector, ElementType: schemapb.DataType_FloatVector,
			ElementNullable: elementNullable,
			TypeParams:      []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}},
		}
	}
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
		},
		StructArrayFields: []*schemapb.StructArrayFieldSchema{{
			FieldID: 200, Name: "s",
			Fields: []*schemapb.FieldSchema{
				vector(201, "s[old]", false),
				vector(202, "s[added]", true),
			},
		}},
	}
	logs := func(ids ...int64) map[int64][]string {
		out := make(map[int64][]string, len(ids))
		for _, id := range ids {
			out[id] = []string{fmt.Sprintf("insert_log/1/2/3/%d/1", id)}
		}
		return out
	}
	for _, version := range []int64{storage.StorageV2, storage.StorageV3} {
		withDropped := logs(storagecommon.DefaultShortColumnGroupID, 201, 299)
		gotLogs, gotSchema, err := verify(schema, version, withDropped)
		assert.NoError(t, err, "version %d", version)
		assert.Equal(t, withDropped, gotLogs)
		assert.Same(t, schema, gotSchema)

		_, _, err = verify(schema, version, logs(storagecommon.DefaultShortColumnGroupID, 202))
		assert.ErrorContains(t, err, "no binlog for field:s[old]", "version %d", version)
	}
}

func TestVerify_MissingSystemFields(t *testing.T) {
	for _, tc := range []struct {
		name    string
		version int64
		logs    map[int64][]string
		message string
	}{
		{"v1_row_id", storage.StorageV1, map[int64][]string{1: {"timestamp"}}, "RowID"},
		{"v2_system_group", storage.StorageV2, nil, "system fields"},
		{"v3_system_group", storage.StorageV3, nil, "system fields"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logs, schema, err := verify(&schemapb.CollectionSchema{}, tc.version, tc.logs)
			assert.ErrorIs(t, err, merr.ErrImportFailed)
			assert.ErrorContains(t, err, tc.message)
			assert.Nil(t, logs)
			assert.Nil(t, schema)
		})
	}
}

func TestVerifyPackedUsesShortColumnGroupAsCountReference(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: common.RowIDField, Name: common.RowIDFieldName, DataType: schemapb.DataType_Int64},
		{FieldID: common.TimeStampField, Name: common.TimeStampFieldName, DataType: schemapb.DataType_Int64},
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}}},
	}}
	insertLogs := map[int64][]string{
		storagecommon.DefaultShortColumnGroupID: {"objects/short/1"},
		101:                                     {"objects/101/1"},
	}

	valid, cloned, err := verify(schema, storage.StorageV3, insertLogs)
	assert.NoError(t, err)
	assert.Equal(t, insertLogs, valid)
	assert.Same(t, schema, cloned)
}

func TestVerifyFileCounts(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector},
	}}
	insertLogs := map[int64][]string{
		storagecommon.DefaultShortColumnGroupID: {"0/1", "0/2"},
		101:                                     {"101/3"},
		102:                                     {"102/4", "102/5", "102/6"},
	}
	valid, _, err := verify(schema, storage.StorageV2, insertLogs)
	assert.NoError(t, err)
	assert.Equal(t, insertLogs, valid)

	insertLogs[101] = nil
	_, _, err = verify(schema, storage.StorageV2, insertLogs)
	assert.ErrorContains(t, err, "misaligned binlog count")

	_, _, err = verify(schema, storage.StorageV1, map[int64][]string{0: {"0/1", "0/2"}, 1: {"1/3"}})
	assert.ErrorContains(t, err, "misaligned binlog count")
}

func TestCreateFieldBinlogListIsSorted(t *testing.T) {
	binlogs := createFieldBinlogList(map[int64][]string{101: {"101"}, 0: {"0"}, 100: {"100"}}, map[string]int64{"101": 7})
	assert.Equal(t, []int64{0, 100, 101}, []int64{binlogs[0].GetFieldID(), binlogs[1].GetFieldID(), binlogs[2].GetFieldID()})
	assert.EqualValues(t, 7, binlogs[2].GetBinlogs()[0].GetMemorySize())
}

func TestExpandObjectsSortsDeltaPaths(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	cm := mocks.NewChunkManager(t)
	cm.EXPECT().WalkWithPrefix(mock.Anything, "insert/", true, mock.Anything).
		RunAndReturn(func(_ context.Context, _ string, _ bool, walk storage.ChunkObjectWalkFunc) error {
			walk(&storage.ChunkObjectInfo{FilePath: "insert/0/2"})
			walk(&storage.ChunkObjectInfo{FilePath: "insert/0/1"})
			return nil
		}).Once()
	cm.EXPECT().WalkWithPrefix(mock.Anything, "delta/", true, mock.Anything).
		RunAndReturn(func(_ context.Context, _ string, _ bool, walk storage.ChunkObjectWalkFunc) error {
			walk(&storage.ChunkObjectInfo{FilePath: "delta/2"})
			walk(&storage.ChunkObjectInfo{FilePath: "delta/1"})
			return nil
		}).Once()

	insert, delta, err := ExpandObjects(ctx, cm, []string{"insert/", "delta/"})
	assert.NoError(t, err)
	assert.Equal(t, []string{"insert/0/1", "insert/0/2"}, insert[0])
	assert.Equal(t, []string{"delta/1", "delta/2"}, delta)
}

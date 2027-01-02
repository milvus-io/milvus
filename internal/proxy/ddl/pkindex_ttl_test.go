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

package ddl

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/util/indexparamcheck"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestCreateIndexTask_PKIndexTTLMutualExclusion(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	params.Save(params.StreamingCfg.PKIndexEnabled.Key, "true")
	defer params.Reset(params.StreamingCfg.PKIndexEnabled.Key)

	pk := &schemapb.FieldSchema{FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_Int64}
	schema := &schemapb.CollectionSchema{Name: "pk_ttl_col", Fields: []*schemapb.FieldSchema{pk}}

	newTaskWithProps := func(props []*commonpb.KeyValuePair) *CreateIndexTask {
		mockCache := NewMockCache(t)
		mockCache.EXPECT().GetCollectionID(mock.Anything, mock.Anything, mock.Anything).Return(UniqueID(1), nil).Maybe()
		mockCache.EXPECT().GetCollectionSchema(mock.Anything, mock.Anything, mock.Anything).Return(mustNewSchemaInfo(schema), nil).Maybe()
		mockCache.EXPECT().GetCollectionInfo(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(&collectionInfo{
			Properties: props,
		}, nil).Maybe()
		return &CreateIndexTask{
			baseTask: baseTask{MetaCache: mockCache},
			ctx:      context.Background(),
			req: &milvuspb.CreateIndexRequest{
				Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateIndex},
				CollectionName: "pk_ttl_col",
				FieldName:      pk.GetName(),
				ExtraParams: []*commonpb.KeyValuePair{
					{Key: common.IndexTypeKey, Value: indexparamcheck.IndexKV},
					{Key: common.IndexUniqueKey, Value: "true"},
				},
			},
		}
	}

	t.Run("ttl > 0, ttl_field, ttl 0, -1, and unset all allowed", func(t *testing.T) {
		for _, props := range [][]*commonpb.KeyValuePair{
			nil,
			{{Key: common.CollectionTTLConfigKey, Value: "60"}},
			{{Key: common.CollectionTTLFieldKey, Value: "expire_at"}},
			{{Key: common.CollectionTTLConfigKey, Value: "0"}},
			{{Key: common.CollectionTTLConfigKey, Value: "-1"}},
		} {
			cit := newTaskWithProps(props)
			assert.NoError(t, cit.PreExecute(context.Background()))
		}
	})
}

func TestAlterCollectionTask_PKIndexTTLImmutability(t *testing.T) {
	ctx := context.Background()

	newAlterTask := func(t *testing.T, mixCoord *mocks.MockMixCoordClient, existingProps, props []*commonpb.KeyValuePair, deleteKeys []string) *AlterCollectionTask {
		t.Helper()
		schema := &schemapb.CollectionSchema{
			Name:       "pk_alter_ttl_col",
			Properties: existingProps,
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
				{FieldID: 101, Name: "ttl", DataType: schemapb.DataType_Timestamptz, Nullable: true},
				{FieldID: 102, Name: "ttl2", DataType: schemapb.DataType_Timestamptz, Nullable: true},
			},
		}
		mockCache := NewMockCache(t)
		mockCache.EXPECT().GetCollectionID(mock.Anything, mock.Anything, mock.Anything).Return(UniqueID(1), nil).Maybe()
		mockCache.EXPECT().GetCollectionInfo(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(&collectionInfo{
			Schema:     mustNewSchemaInfo(schema),
			Properties: existingProps,
		}, nil).Maybe()
		return &AlterCollectionTask{
			baseTask: baseTask{MetaCache: mockCache},
			AlterCollectionRequest: &milvuspb.AlterCollectionRequest{
				Base:           &commonpb.MsgBase{},
				CollectionName: "pk_alter_ttl_col",
				Properties:     props,
				DeleteKeys:     deleteKeys,
			},
			ctx:      ctx,
			mixCoord: mixCoord,
		}
	}

	kvUniqueCoord := func(t *testing.T) *mocks.MockMixCoordClient {
		mc := mocks.NewMockMixCoordClient(t)
		mc.EXPECT().DescribeIndex(mock.Anything, mock.Anything).Return(&indexpb.DescribeIndexResponse{
			Status: merr.Success(),
			IndexInfos: []*indexpb.IndexInfo{{
				IndexName: "pk_idx",
				IndexParams: []*commonpb.KeyValuePair{
					{Key: common.IndexTypeKey, Value: common.KVIndexType},
					{Key: common.IndexUniqueKey, Value: "true"},
				},
			}},
		}, nil).Once()
		return mc
	}

	t.Run("non-TTL collection with KV(unique=true): enable rejected; no-op 0/-1/delete allowed", func(t *testing.T) {
		taskTTL := newAlterTask(t, kvUniqueCoord(t), nil, []*commonpb.KeyValuePair{{Key: common.CollectionTTLConfigKey, Value: "60"}}, nil)
		require.ErrorIs(t, taskTTL.PreExecute(ctx), merr.ErrParameterInvalid)

		taskTTLField := newAlterTask(t, kvUniqueCoord(t), nil, []*commonpb.KeyValuePair{{Key: common.CollectionTTLFieldKey, Value: "ttl"}}, nil)
		require.ErrorIs(t, taskTTLField.PreExecute(ctx), merr.ErrParameterInvalid)

		// No effective TTL change -> allowed without calling DescribeIndex.
		mcNoCall := mocks.NewMockMixCoordClient(t)
		for _, disabled := range []string{"0", "-1"} {
			taskDisabled := newAlterTask(t, mcNoCall, nil, []*commonpb.KeyValuePair{{Key: common.CollectionTTLConfigKey, Value: disabled}}, nil)
			require.NoError(t, taskDisabled.PreExecute(ctx))
		}
		taskDelete := newAlterTask(t, mcNoCall, nil, nil, []string{common.CollectionTTLConfigKey})
		require.NoError(t, taskDelete.PreExecute(ctx))
	})

	t.Run("active collection.ttl.seconds with KV(unique=true): modify/disable/delete rejected; idempotent allowed", func(t *testing.T) {
		existing := []*commonpb.KeyValuePair{{Key: common.CollectionTTLConfigKey, Value: "60"}}

		// Modify duration 60 -> 120 rejected
		require.ErrorIs(t, newAlterTask(t, kvUniqueCoord(t), existing, []*commonpb.KeyValuePair{{Key: common.CollectionTTLConfigKey, Value: "120"}}, nil).PreExecute(ctx), merr.ErrParameterInvalid)
		// Disable via 0 or -1 rejected
		require.ErrorIs(t, newAlterTask(t, kvUniqueCoord(t), existing, []*commonpb.KeyValuePair{{Key: common.CollectionTTLConfigKey, Value: "0"}}, nil).PreExecute(ctx), merr.ErrParameterInvalid)
		require.ErrorIs(t, newAlterTask(t, kvUniqueCoord(t), existing, []*commonpb.KeyValuePair{{Key: common.CollectionTTLConfigKey, Value: "-1"}}, nil).PreExecute(ctx), merr.ErrParameterInvalid)
		// Delete key rejected
		require.ErrorIs(t, newAlterTask(t, kvUniqueCoord(t), existing, nil, []string{common.CollectionTTLConfigKey}).PreExecute(ctx), merr.ErrParameterInvalid)

		// Idempotent same value and unrelated prop allowed without DescribeIndex
		mcNoCall := mocks.NewMockMixCoordClient(t)
		require.NoError(t, newAlterTask(t, mcNoCall, existing, []*commonpb.KeyValuePair{{Key: common.CollectionTTLConfigKey, Value: "60"}}, nil).PreExecute(ctx))
		require.NoError(t, newAlterTask(t, mcNoCall, existing, []*commonpb.KeyValuePair{{Key: common.CollectionDescription, Value: "ok"}}, nil).PreExecute(ctx))
	})

	t.Run("active ttl_field with KV(unique=true): switch/delete rejected; idempotent allowed", func(t *testing.T) {
		existing := []*commonpb.KeyValuePair{{Key: common.CollectionTTLFieldKey, Value: "ttl"}}

		// Switch ttl -> ttl2 rejected
		require.ErrorIs(t, newAlterTask(t, kvUniqueCoord(t), existing, []*commonpb.KeyValuePair{{Key: common.CollectionTTLFieldKey, Value: "ttl2"}}, nil).PreExecute(ctx), merr.ErrParameterInvalid)
		// Delete ttl_field rejected
		require.ErrorIs(t, newAlterTask(t, kvUniqueCoord(t), existing, nil, []string{common.CollectionTTLFieldKey}).PreExecute(ctx), merr.ErrParameterInvalid)

		// Idempotent same value allowed
		mcNoCall := mocks.NewMockMixCoordClient(t)
		require.NoError(t, newAlterTask(t, mcNoCall, existing, []*commonpb.KeyValuePair{{Key: common.CollectionTTLFieldKey, Value: "ttl"}}, nil).PreExecute(ctx))
	})

	t.Run("non-unique KV or ErrIndexNotFound allows TTL mutation", func(t *testing.T) {
		mcNotFound := mocks.NewMockMixCoordClient(t)
		mcNotFound.EXPECT().DescribeIndex(mock.Anything, mock.Anything).Return(&indexpb.DescribeIndexResponse{
			Status: merr.Status(merr.WrapErrIndexNotFound("")),
		}, nil).Once()
		task := newAlterTask(t, mcNotFound, nil, []*commonpb.KeyValuePair{{Key: common.CollectionTTLConfigKey, Value: "60"}}, nil)
		require.NoError(t, task.PreExecute(ctx))

		mcNonUnique := mocks.NewMockMixCoordClient(t)
		mcNonUnique.EXPECT().DescribeIndex(mock.Anything, mock.Anything).Return(&indexpb.DescribeIndexResponse{
			Status: merr.Success(),
			IndexInfos: []*indexpb.IndexInfo{{
				IndexName: "kv_plain",
				IndexParams: []*commonpb.KeyValuePair{
					{Key: common.IndexTypeKey, Value: common.KVIndexType},
					{Key: common.IndexUniqueKey, Value: "false"},
				},
			}},
		}, nil).Once()
		task2 := newAlterTask(t, mcNonUnique, nil, []*commonpb.KeyValuePair{{Key: common.CollectionTTLConfigKey, Value: "60"}}, nil)
		require.NoError(t, task2.PreExecute(ctx))
	})

	t.Run("unrelated alters skip TTL check and never call DescribeIndex", func(t *testing.T) {
		// Even if a legacy collection has duplicate TTL entries in metadata, unrelated
		// alters (description, consistency_level, timezone, delete non-TTL) must not
		// enter the TTL guard or call DescribeIndex.
		legacyProps := []*commonpb.KeyValuePair{
			{Key: common.CollectionTTLConfigKey, Value: "60"},
			{Key: common.CollectionTTLConfigKey, Value: "120"},
		}
		mcNoCall := mocks.NewMockMixCoordClient(t)
		require.NoError(t, newAlterTask(t, mcNoCall, legacyProps, []*commonpb.KeyValuePair{
			{Key: common.CollectionDescription, Value: "updated"},
		}, nil).PreExecute(ctx))
		require.NoError(t, newAlterTask(t, mcNoCall, legacyProps, []*commonpb.KeyValuePair{
			{Key: common.ConsistencyLevel, Value: "Eventually"},
		}, nil).PreExecute(ctx))
		require.NoError(t, newAlterTask(t, mcNoCall, legacyProps, []*commonpb.KeyValuePair{
			{Key: common.TimezoneKey, Value: "Asia/Shanghai"},
		}, nil).PreExecute(ctx))
		require.NoError(t, newAlterTask(t, mcNoCall, legacyProps, nil, []string{common.CollectionDescription}).PreExecute(ctx))
	})
}

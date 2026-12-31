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

	t.Run("ttl > 0 rejected", func(t *testing.T) {
		cit := newTaskWithProps([]*commonpb.KeyValuePair{{Key: common.CollectionTTLConfigKey, Value: "60"}})
		assert.ErrorIs(t, cit.PreExecute(context.Background()), merr.ErrParameterInvalid)
	})

	t.Run("non-empty ttl_field rejected", func(t *testing.T) {
		cit := newTaskWithProps([]*commonpb.KeyValuePair{{Key: common.CollectionTTLFieldKey, Value: "expire_at"}})
		assert.ErrorIs(t, cit.PreExecute(context.Background()), merr.ErrParameterInvalid)
	})

	t.Run("ttl 0, -1, and unset allowed", func(t *testing.T) {
		for _, props := range [][]*commonpb.KeyValuePair{
			nil,
			{{Key: common.CollectionTTLConfigKey, Value: "0"}},
			{{Key: common.CollectionTTLConfigKey, Value: "-1"}},
		} {
			cit := newTaskWithProps(props)
			assert.NoError(t, cit.PreExecute(context.Background()))
		}
	})
}

func TestAlterCollectionTask_PKIndexTTLMutualExclusion(t *testing.T) {
	ctx := context.Background()
	schema := &schemapb.CollectionSchema{
		Name: "pk_alter_ttl_col",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
			{FieldID: 101, Name: "ttl", DataType: schemapb.DataType_Timestamptz, Nullable: true},
		},
	}

	newAlterTask := func(t *testing.T, mixCoord *mocks.MockMixCoordClient, props []*commonpb.KeyValuePair, deleteKeys []string) *AlterCollectionTask {
		t.Helper()
		mockCache := NewMockCache(t)
		mockCache.EXPECT().GetCollectionID(mock.Anything, mock.Anything, mock.Anything).Return(UniqueID(1), nil).Maybe()
		mockCache.EXPECT().GetCollectionInfo(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(&collectionInfo{
			Schema: mustNewSchemaInfo(schema),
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

	t.Run("KV(unique=true) rejects ttl > 0 and ttl_field but allows ttl=0/-1 without DescribeIndex", func(t *testing.T) {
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
		}, nil).Twice()

		taskTTL := newAlterTask(t, mc, []*commonpb.KeyValuePair{{Key: common.CollectionTTLConfigKey, Value: "60"}}, nil)
		require.ErrorIs(t, taskTTL.PreExecute(ctx), merr.ErrParameterInvalid)

		taskTTLField := newAlterTask(t, mc, []*commonpb.KeyValuePair{{Key: common.CollectionTTLFieldKey, Value: "ttl"}}, nil)
		require.ErrorIs(t, taskTTLField.PreExecute(ctx), merr.ErrParameterInvalid)

		// ttl=0 and ttl=-1 must NOT be rejected (and must not even call DescribeIndex).
		mcNoCall := mocks.NewMockMixCoordClient(t)
		for _, disabled := range []string{"0", "-1"} {
			taskDisabled := newAlterTask(t, mcNoCall, []*commonpb.KeyValuePair{{Key: common.CollectionTTLConfigKey, Value: disabled}}, nil)
			require.NoError(t, taskDisabled.PreExecute(ctx))
		}
		taskDelete := newAlterTask(t, mcNoCall, nil, []string{common.CollectionTTLConfigKey})
		require.NoError(t, taskDelete.PreExecute(ctx))
	})

	t.Run("non-unique KV or ErrIndexNotFound allows enabling TTL", func(t *testing.T) {
		mcNotFound := mocks.NewMockMixCoordClient(t)
		mcNotFound.EXPECT().DescribeIndex(mock.Anything, mock.Anything).Return(&indexpb.DescribeIndexResponse{
			Status: merr.Status(merr.WrapErrIndexNotFound("")),
		}, nil).Once()
		task := newAlterTask(t, mcNotFound, []*commonpb.KeyValuePair{{Key: common.CollectionTTLConfigKey, Value: "60"}}, nil)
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
		task2 := newAlterTask(t, mcNonUnique, []*commonpb.KeyValuePair{{Key: common.CollectionTTLConfigKey, Value: "60"}}, nil)
		require.NoError(t, task2.PreExecute(ctx))
	})
}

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

package rootcoord

import (
	"context"
	"fmt"
	"math"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/mocks"
	mockrootcoord "github.com/milvus-io/milvus/internal/rootcoord/mocks"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/schemautil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	snapshotio "github.com/milvus-io/milvus/pkg/v3/snapshotio/format"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestCreateCollectionTaskReleaseFileResources(t *testing.T) {
	meta := mockrootcoord.NewIMetaTable(t)
	heldIDs := []int64{10, 20}
	meta.EXPECT().DecFileResourceRefCnt(heldIDs).Once()

	task := &createCollectionTask{
		Core:                &Core{meta: meta},
		heldFileResourceIds: heldIDs,
	}

	task.releaseFileResources()
	require.Nil(t, task.heldFileResourceIds)
	task.releaseFileResources()
}

func Test_createCollectionTask_validate(t *testing.T) {
	paramtable.Init()
	t.Run("empty request", func(t *testing.T) {
		task := createCollectionTask{
			Req: nil,
		}
		err := task.validate(context.TODO())
		assert.Error(t, err)
	})

	t.Run("shard num exceeds max configuration", func(t *testing.T) {
		// TODO: better to have a `Set` method for ParamItem.
		var cfgMaxShardNum int32
		if Params.CommonCfg.PreCreatedTopicEnabled.GetAsBool() {
			cfgMaxShardNum = int32(len(Params.CommonCfg.TopicNames.GetAsStrings()))
		} else {
			cfgMaxShardNum = Params.RootCoordCfg.DmlChannelNum.GetAsInt32()
		}
		task := createCollectionTask{
			Req: &milvuspb.CreateCollectionRequest{
				Base:      &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
				ShardsNum: cfgMaxShardNum + 1,
			},
		}
		err := task.validate(context.TODO())
		assert.Error(t, err)
	})

	t.Run("shard num exceeds limit", func(t *testing.T) {
		// TODO: better to have a `Set` method for ParamItem.
		cfgShardLimit := paramtable.Get().ProxyCfg.MaxShardNum.GetAsInt32()
		task := createCollectionTask{
			Req: &milvuspb.CreateCollectionRequest{
				Base:      &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
				ShardsNum: cfgShardLimit + 1,
			},
		}
		err := task.validate(context.TODO())
		assert.Error(t, err)
	})

	t.Run("total collection num exceeds limit", func(t *testing.T) {
		paramtable.Get().Save(Params.QuotaConfig.MaxCollectionNum.Key, strconv.Itoa(2))
		defer paramtable.Get().Reset(Params.QuotaConfig.MaxCollectionNum.Key)

		meta := mockrootcoord.NewIMetaTable(t)
		meta.EXPECT().GetAvailableCollectionCount(
			mock.Anything,
			util.DefaultDBID,
		).Return(2, 2, true)

		meta.EXPECT().GetDatabaseByName(mock.Anything, mock.Anything, mock.Anything).
			Return(&model.Database{Name: "db1"}, nil)

		core := newTestCore(withMeta(meta))
		task := createCollectionTask{
			Core: core,
			Req: &milvuspb.CreateCollectionRequest{
				Base: &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
			},
			header: &message.CreateCollectionMessageHeader{
				DbId: util.DefaultDBID,
			},
		}
		err := task.validate(context.TODO())
		assert.Error(t, err)

		task = createCollectionTask{
			Core: core,
			Req: &milvuspb.CreateCollectionRequest{
				Base: &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
			},
			header: &message.CreateCollectionMessageHeader{
				DbId: util.DefaultDBID,
			},
		}
		err = task.validate(context.TODO())
		assert.Error(t, err)
	})

	t.Run("collection num per db exceeds limit with db properties", func(t *testing.T) {
		paramtable.Get().Save(Params.QuotaConfig.MaxCollectionNumPerDB.Key, strconv.Itoa(2))
		defer paramtable.Get().Reset(Params.QuotaConfig.MaxCollectionNumPerDB.Key)

		meta := mockrootcoord.NewIMetaTable(t)
		meta.EXPECT().GetAvailableCollectionCount(mock.Anything, util.DefaultDBID).Return(2, 2, true)

		// test reach limit
		meta.EXPECT().GetDatabaseByName(mock.Anything, mock.Anything, mock.Anything).
			Return(&model.Database{
				Name: "db1",
				Properties: []*commonpb.KeyValuePair{
					{
						Key:   common.DatabaseMaxCollectionsKey,
						Value: "2",
					},
				},
			}, nil).Once()

		core := newTestCore(withMeta(meta))
		task := createCollectionTask{
			Core: core,
			Req: &milvuspb.CreateCollectionRequest{
				Base: &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
			},
			header: &message.CreateCollectionMessageHeader{
				DbId: util.DefaultDBID,
			},
		}
		err := task.validate(context.TODO())
		assert.Error(t, err)

		// invalid properties
		meta.EXPECT().GetDatabaseByName(mock.Anything, mock.Anything, mock.Anything).
			Return(&model.Database{
				Name: "db1",
				Properties: []*commonpb.KeyValuePair{
					{
						Key:   common.DatabaseMaxCollectionsKey,
						Value: "invalid-value",
					},
				},
			}, nil).Once()
		core = newTestCore(withMeta(meta))
		task = createCollectionTask{
			Core: core,
			Req: &milvuspb.CreateCollectionRequest{
				Base: &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
			},
			header: &message.CreateCollectionMessageHeader{
				DbId: util.DefaultDBID,
			},
		}

		err = task.validate(context.TODO())
		assert.Error(t, err)
	})

	t.Run("collection num per db exceeds limit with global configuration", func(t *testing.T) {
		paramtable.Get().Save(Params.QuotaConfig.MaxCollectionNumPerDB.Key, strconv.Itoa(2))
		defer paramtable.Get().Reset(Params.QuotaConfig.MaxCollectionNumPerDB.Key)

		meta := mockrootcoord.NewIMetaTable(t)
		meta.EXPECT().GetAvailableCollectionCount(mock.Anything, util.DefaultDBID).Return(2, 2, true)
		meta.EXPECT().GetDatabaseByName(mock.Anything, mock.Anything, mock.Anything).
			Return(&model.Database{Name: "db1"}, nil)

		core := newTestCore(withMeta(meta))
		task := createCollectionTask{
			Core: core,
			Req: &milvuspb.CreateCollectionRequest{
				Base: &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
			},
			header: &message.CreateCollectionMessageHeader{
				DbId: util.DefaultDBID,
			},
		}
		err := task.validate(context.TODO())
		assert.Error(t, err)

		task = createCollectionTask{
			Core: core,
			Req: &milvuspb.CreateCollectionRequest{
				Base: &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
			},
			header: &message.CreateCollectionMessageHeader{
				DbId: util.DefaultDBID,
			},
		}
		err = task.validate(context.TODO())
		assert.Error(t, err)
	})

	t.Run("collection general number exceeds limit", func(t *testing.T) {
		paramtable.Get().Save(Params.RootCoordCfg.MaxGeneralCapacity.Key, strconv.Itoa(1))
		defer paramtable.Get().Reset(Params.RootCoordCfg.MaxGeneralCapacity.Key)

		meta := mockrootcoord.NewIMetaTable(t)
		meta.EXPECT().GetAvailableCollectionCount(mock.Anything, util.DefaultDBID).Return(2, 2, true)
		meta.EXPECT().GetDatabaseByName(mock.Anything, mock.Anything, mock.Anything).
			Return(&model.Database{Name: "db1"}, nil).Once()
		meta.EXPECT().GetGeneralCount(mock.Anything).Return(1)

		core := newTestCore(withMeta(meta))

		task := createCollectionTask{
			Core: core,
			Req: &milvuspb.CreateCollectionRequest{
				Base:          &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
				NumPartitions: 256,
				ShardsNum:     2,
			},
			header: &message.CreateCollectionMessageHeader{
				DbId: util.DefaultDBID,
			},
		}
		err := task.validate(context.TODO())
		assert.ErrorIs(t, err, merr.ErrGeneralCapacityExceeded)
	})

	t.Run("ok", func(t *testing.T) {
		paramtable.Get().Save(Params.QuotaConfig.MaxCollectionNumPerDB.Key, "1")
		defer paramtable.Get().Reset(Params.QuotaConfig.MaxCollectionNumPerDB.Key)

		meta := mockrootcoord.NewIMetaTable(t)
		meta.EXPECT().GetAvailableCollectionCount(mock.Anything, util.DefaultDBID).Return(2, 2, true)
		meta.EXPECT().GetDatabaseByName(mock.Anything, mock.Anything, mock.Anything).
			Return(&model.Database{
				Name: "db1",
				Properties: []*commonpb.KeyValuePair{
					{
						Key:   common.DatabaseMaxCollectionsKey,
						Value: "3",
					},
				},
			}, nil).Once()
		meta.EXPECT().GetGeneralCount(mock.Anything).Return(0)

		core := newTestCore(withMeta(meta))
		task := createCollectionTask{
			Core: core,
			Req: &milvuspb.CreateCollectionRequest{
				Base:          &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
				NumPartitions: 2,
				ShardsNum:     2,
			},
			header: &message.CreateCollectionMessageHeader{
				DbId: util.DefaultDBID,
			},
		}

		paramtable.Get().Save(Params.QuotaConfig.MaxCollectionNum.Key, strconv.Itoa(math.MaxInt64))
		defer paramtable.Get().Reset(Params.QuotaConfig.MaxCollectionNum.Key)

		err := task.validate(context.TODO())
		assert.NoError(t, err)
	})
}

func Test_createCollectionTask_validateSchema(t *testing.T) {
	t.Run("no vector field, gate closed", func(t *testing.T) {
		paramtable.Get().Save(Params.CommonCfg.EnableCollectionWithoutVector.Key, "false")
		defer paramtable.Get().Reset(Params.CommonCfg.EnableCollectionWithoutVector.Key)
		collectionName := funcutil.GenRandomStr()
		task := createCollectionTask{
			Req: &milvuspb.CreateCollectionRequest{
				Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
				CollectionName: collectionName,
			},
		}
		schema := &schemapb.CollectionSchema{
			Name: collectionName,
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "age", DataType: schemapb.DataType_Int32},
			},
		}
		err := task.validateSchema(context.TODO(), schema)
		assert.Error(t, err)
		assert.ErrorContains(t, err, "schema does not contain vector field")

		paramtable.Get().Save(Params.CommonCfg.EnableCollectionWithoutVector.Key, "true")
		err = task.validateSchema(context.TODO(), schema)
		assert.NoError(t, err)
	})

	t.Run("name mismatch", func(t *testing.T) {
		collectionName := funcutil.GenRandomStr()
		otherName := collectionName + "_other"
		task := createCollectionTask{
			Req: &milvuspb.CreateCollectionRequest{
				Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
				CollectionName: collectionName,
			},
		}
		schema := &schemapb.CollectionSchema{
			Name: otherName,
		}
		err := task.validateSchema(context.TODO(), schema)
		assert.Error(t, err)
	})

	t.Run("primary field set nullable", func(t *testing.T) {
		collectionName := funcutil.GenRandomStr()
		task := createCollectionTask{
			Req: &milvuspb.CreateCollectionRequest{
				Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
				CollectionName: collectionName,
			},
		}
		schema := &schemapb.CollectionSchema{
			Name: collectionName,
			Fields: []*schemapb.FieldSchema{
				{
					Name:         "pk",
					IsPrimaryKey: true,
					Nullable:     true,
				},
			},
		}
		err := task.validateSchema(context.TODO(), schema)
		assert.Error(t, err)
	})

	t.Run("primary field set default_value", func(t *testing.T) {
		collectionName := funcutil.GenRandomStr()
		task := createCollectionTask{
			Req: &milvuspb.CreateCollectionRequest{
				Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
				CollectionName: collectionName,
			},
		}
		schema := &schemapb.CollectionSchema{
			Name: collectionName,
			Fields: []*schemapb.FieldSchema{
				{
					Name:         "pk",
					IsPrimaryKey: true,
					DefaultValue: &schemapb.ValueField{
						Data: &schemapb.ValueField_LongData{
							LongData: 1,
						},
					},
				},
			},
		}
		err := task.validateSchema(context.TODO(), schema)
		assert.Error(t, err)
	})

	t.Run("primary field rejects vortex local format", func(t *testing.T) {
		collectionName := funcutil.GenRandomStr()
		task := createCollectionTask{
			Req: &milvuspb.CreateCollectionRequest{
				Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
				CollectionName: collectionName,
			},
		}
		schema := &schemapb.CollectionSchema{
			Name: collectionName,
			Fields: []*schemapb.FieldSchema{
				{
					Name:         "pk",
					DataType:     schemapb.DataType_Int64,
					IsPrimaryKey: true,
					TypeParams: []*commonpb.KeyValuePair{
						{Key: common.LocalFormatKey, Value: common.LocalFormatVortex},
					},
				},
			},
		}
		err := task.validateSchema(context.TODO(), schema)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "local_format vortex is not supported for primary key field")
	})

	t.Run("has system fields", func(t *testing.T) {
		collectionName := funcutil.GenRandomStr()
		task := createCollectionTask{
			Req: &milvuspb.CreateCollectionRequest{
				Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
				CollectionName: collectionName,
			},
		}
		schema := &schemapb.CollectionSchema{
			Name: collectionName,
			Fields: []*schemapb.FieldSchema{
				{Name: RowIDFieldName},
			},
		}
		err := task.validateSchema(context.TODO(), schema)
		assert.Error(t, err)
	})

	t.Run("default value type mismatch", func(t *testing.T) {
		collectionName := funcutil.GenRandomStr()
		task := createCollectionTask{
			Req: &milvuspb.CreateCollectionRequest{
				Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
				CollectionName: collectionName,
			},
		}
		schema := &schemapb.CollectionSchema{
			Name: collectionName,
			Fields: []*schemapb.FieldSchema{
				{
					DataType: schemapb.DataType_BinaryVector,
					DefaultValue: &schemapb.ValueField{
						Data: &schemapb.ValueField_BoolData{
							BoolData: false,
						},
					},
				},
			},
		}
		err := task.validateSchema(context.TODO(), schema)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)

		schema1 := &schemapb.CollectionSchema{
			Name: collectionName,
			Fields: []*schemapb.FieldSchema{
				{
					DataType: schemapb.DataType_Int16,
					DefaultValue: &schemapb.ValueField{
						Data: &schemapb.ValueField_BoolData{
							BoolData: false,
						},
					},
				},
			},
		}
		err1 := task.validateSchema(context.TODO(), schema1)
		assert.ErrorIs(t, err1, merr.ErrParameterInvalid)

		schema2 := &schemapb.CollectionSchema{
			Name: collectionName,
			Fields: []*schemapb.FieldSchema{
				{
					DataType: schemapb.DataType_Bool,
					DefaultValue: &schemapb.ValueField{
						Data: &schemapb.ValueField_IntData{
							IntData: 1,
						},
					},
				},
			},
		}
		err2 := task.validateSchema(context.TODO(), schema2)
		assert.ErrorIs(t, err2, merr.ErrParameterInvalid)

		schema3 := &schemapb.CollectionSchema{
			Name: collectionName,
			Fields: []*schemapb.FieldSchema{
				{
					DataType: schemapb.DataType_Bool,
					DefaultValue: &schemapb.ValueField{
						Data: &schemapb.ValueField_LongData{
							LongData: 1,
						},
					},
				},
			},
		}
		err3 := task.validateSchema(context.TODO(), schema3)
		assert.ErrorIs(t, err3, merr.ErrParameterInvalid)

		schema4 := &schemapb.CollectionSchema{
			Name: collectionName,
			Fields: []*schemapb.FieldSchema{
				{
					DataType: schemapb.DataType_Bool,
					DefaultValue: &schemapb.ValueField{
						Data: &schemapb.ValueField_FloatData{
							FloatData: 1,
						},
					},
				},
			},
		}
		err4 := task.validateSchema(context.TODO(), schema4)
		assert.ErrorIs(t, err4, merr.ErrParameterInvalid)

		schema5 := &schemapb.CollectionSchema{
			Name: collectionName,
			Fields: []*schemapb.FieldSchema{
				{
					DataType: schemapb.DataType_Bool,
					DefaultValue: &schemapb.ValueField{
						Data: &schemapb.ValueField_DoubleData{
							DoubleData: 1,
						},
					},
				},
			},
		}
		err5 := task.validateSchema(context.TODO(), schema5)
		assert.ErrorIs(t, err5, merr.ErrParameterInvalid)

		schema6 := &schemapb.CollectionSchema{
			Name: collectionName,
			Fields: []*schemapb.FieldSchema{
				{
					DataType: schemapb.DataType_Bool,
					DefaultValue: &schemapb.ValueField{
						Data: &schemapb.ValueField_StringData{
							StringData: "a",
						},
					},
				},
			},
		}
		err6 := task.validateSchema(context.TODO(), schema6)
		assert.ErrorIs(t, err6, merr.ErrParameterInvalid)

		schema7 := &schemapb.CollectionSchema{
			Name: collectionName,
			Fields: []*schemapb.FieldSchema{
				{
					DataType: schemapb.DataType_Int16,
					DefaultValue: &schemapb.ValueField{
						Data: &schemapb.ValueField_IntData{
							IntData: math.MaxInt32,
						},
					},
				},
			},
		}
		err7 := task.validateSchema(context.TODO(), schema7)
		assert.ErrorIs(t, err7, merr.ErrParameterInvalid)

		schema8 := &schemapb.CollectionSchema{
			Name: collectionName,
			Fields: []*schemapb.FieldSchema{
				{
					DataType: schemapb.DataType_Int8,
					DefaultValue: &schemapb.ValueField{
						Data: &schemapb.ValueField_IntData{
							IntData: math.MaxInt32,
						},
					},
				},
			},
		}
		err8 := task.validateSchema(context.TODO(), schema8)
		assert.ErrorIs(t, err8, merr.ErrParameterInvalid)
	})

	t.Run("default value length exceeds", func(t *testing.T) {
		collectionName := funcutil.GenRandomStr()
		task := createCollectionTask{
			Req: &milvuspb.CreateCollectionRequest{
				Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
				CollectionName: collectionName,
			},
		}
		schema := &schemapb.CollectionSchema{
			Name: collectionName,
			Fields: []*schemapb.FieldSchema{
				{
					DataType: schemapb.DataType_VarChar,
					TypeParams: []*commonpb.KeyValuePair{
						{
							Key:   common.MaxLengthKey,
							Value: "2",
						},
					},
					DefaultValue: &schemapb.ValueField{
						Data: &schemapb.ValueField_StringData{
							StringData: "abc",
						},
					},
				},
			},
		}
		err := task.validateSchema(context.TODO(), schema)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	})

	t.Run("duplicate_type_params", func(t *testing.T) {
		collectionName := funcutil.GenRandomStr()
		task := createCollectionTask{
			Req: &milvuspb.CreateCollectionRequest{
				Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
				CollectionName: collectionName,
			},
		}
		schema := &schemapb.CollectionSchema{
			Name: collectionName,
			Fields: []*schemapb.FieldSchema{
				{
					DataType: schemapb.DataType_VarChar,
					TypeParams: []*commonpb.KeyValuePair{
						{
							Key:   common.MaxLengthKey,
							Value: "256",
						},
						{
							Key:   common.MmapEnabledKey,
							Value: "true",
						},
						{
							Key:   common.MmapEnabledKey,
							Value: "True",
						},
					},
				},
			},
		}
		err := task.validateSchema(context.TODO(), schema)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	})

	t.Run("duplicate_index_params", func(t *testing.T) {
		collectionName := funcutil.GenRandomStr()
		task := createCollectionTask{
			Req: &milvuspb.CreateCollectionRequest{
				Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
				CollectionName: collectionName,
			},
		}
		schema := &schemapb.CollectionSchema{
			Name: collectionName,
			Fields: []*schemapb.FieldSchema{
				{
					DataType: schemapb.DataType_FloatVector,
					TypeParams: []*commonpb.KeyValuePair{
						{
							Key:   common.DimKey,
							Value: "256",
						},
					},
					IndexParams: []*commonpb.KeyValuePair{
						{Key: common.MetricTypeKey, Value: "L2"},
						{Key: common.MetricTypeKey, Value: "IP"},
					},
				},
			},
		}
		err := task.validateSchema(context.TODO(), schema)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	})

	t.Run("normal case", func(t *testing.T) {
		collectionName := funcutil.GenRandomStr()
		task := createCollectionTask{
			Req: &milvuspb.CreateCollectionRequest{
				Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
				CollectionName: collectionName,
			},
		}
		schema := &schemapb.CollectionSchema{
			Name:   collectionName,
			Fields: []*schemapb.FieldSchema{},
		}
		err := task.validateSchema(context.TODO(), schema)
		assert.NoError(t, err)
	})

	t.Run("struct array field - empty fields", func(t *testing.T) {
		collectionName := funcutil.GenRandomStr()
		task := createCollectionTask{
			Req: &milvuspb.CreateCollectionRequest{
				Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
				CollectionName: collectionName,
			},
		}
		schema := &schemapb.CollectionSchema{
			Name: collectionName,
			StructArrayFields: []*schemapb.StructArrayFieldSchema{
				{
					Name:   "struct_field",
					Fields: []*schemapb.FieldSchema{},
				},
			},
		}
		err := task.validateSchema(context.TODO(), schema)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "empty fields in StructArrayField")
	})

	t.Run("struct array field - vector type with nullable", func(t *testing.T) {
		collectionName := funcutil.GenRandomStr()
		task := createCollectionTask{
			Req: &milvuspb.CreateCollectionRequest{
				Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
				CollectionName: collectionName,
			},
		}
		schema := &schemapb.CollectionSchema{
			Name: collectionName,
			StructArrayFields: []*schemapb.StructArrayFieldSchema{
				{
					Name:     "struct_field",
					Nullable: true,
					Fields: []*schemapb.FieldSchema{
						{
							Name:        "vector_array_field",
							DataType:    schemapb.DataType_ArrayOfVector,
							ElementType: schemapb.DataType_FloatVector,
							Nullable:    true,
							TypeParams: []*commonpb.KeyValuePair{
								{Key: common.DimKey, Value: "128"},
								{Key: common.MaxCapacityKey, Value: "100"},
							},
						},
					},
				},
			},
		}
		err := task.validateSchema(context.TODO(), schema)
		assert.NoError(t, err)
	})

	t.Run("struct array field - field with default value", func(t *testing.T) {
		collectionName := funcutil.GenRandomStr()
		task := createCollectionTask{
			Req: &milvuspb.CreateCollectionRequest{
				Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
				CollectionName: collectionName,
			},
		}
		schema := &schemapb.CollectionSchema{
			Name: collectionName,
			StructArrayFields: []*schemapb.StructArrayFieldSchema{
				{
					Name: "struct_field",
					Fields: []*schemapb.FieldSchema{
						{
							Name:        "array_field",
							DataType:    schemapb.DataType_Array,
							ElementType: schemapb.DataType_Int32,
							DefaultValue: &schemapb.ValueField{
								Data: &schemapb.ValueField_IntData{
									IntData: 1,
								},
							},
						},
					},
				},
			},
		}
		err := task.validateSchema(context.TODO(), schema)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "fields in struct array field not support default_value")
	})

	t.Run("struct array field - duplicate type params", func(t *testing.T) {
		collectionName := funcutil.GenRandomStr()
		task := createCollectionTask{
			Req: &milvuspb.CreateCollectionRequest{
				Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
				CollectionName: collectionName,
			},
		}
		schema := &schemapb.CollectionSchema{
			Name: collectionName,
			StructArrayFields: []*schemapb.StructArrayFieldSchema{
				{
					Name: "struct_field",
					Fields: []*schemapb.FieldSchema{
						{
							Name:        "array_field",
							DataType:    schemapb.DataType_Array,
							ElementType: schemapb.DataType_VarChar,
							TypeParams: []*commonpb.KeyValuePair{
								{Key: common.MaxLengthKey, Value: "100"},
								{Key: common.MaxLengthKey, Value: "200"},
							},
						},
					},
				},
			},
		}
		err := task.validateSchema(context.TODO(), schema)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "duplicated type param key")
	})

	t.Run("struct array field - duplicate index params", func(t *testing.T) {
		collectionName := funcutil.GenRandomStr()
		task := createCollectionTask{
			Req: &milvuspb.CreateCollectionRequest{
				Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
				CollectionName: collectionName,
			},
		}
		schema := &schemapb.CollectionSchema{
			Name: collectionName,
			StructArrayFields: []*schemapb.StructArrayFieldSchema{
				{
					Name: "struct_field",
					Fields: []*schemapb.FieldSchema{
						{
							Name:        "vector_array_field",
							DataType:    schemapb.DataType_ArrayOfVector,
							ElementType: schemapb.DataType_FloatVector,
							IndexParams: []*commonpb.KeyValuePair{
								{Key: common.MetricTypeKey, Value: "L2"},
								{Key: common.MetricTypeKey, Value: "IP"},
							},
						},
					},
				},
			},
		}
		err := task.validateSchema(context.TODO(), schema)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "duplicated index param key")
	})

	t.Run("struct array field - invalid data type", func(t *testing.T) {
		collectionName := funcutil.GenRandomStr()
		task := createCollectionTask{
			Req: &milvuspb.CreateCollectionRequest{
				Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
				CollectionName: collectionName,
			},
		}
		schema := &schemapb.CollectionSchema{
			Name: collectionName,
			StructArrayFields: []*schemapb.StructArrayFieldSchema{
				{
					Name: "struct_field",
					Fields: []*schemapb.FieldSchema{
						{
							Name:        "invalid_field",
							DataType:    schemapb.DataType_Int64,
							ElementType: schemapb.DataType_Int64,
						},
					},
				},
			},
		}
		err := task.validateSchema(context.TODO(), schema)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "fields in StructArrayField can only be array or array of vector")
	})

	t.Run("struct array field - old-style nested element_type", func(t *testing.T) {
		collectionName := funcutil.GenRandomStr()
		task := createCollectionTask{
			Req: &milvuspb.CreateCollectionRequest{
				Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
				CollectionName: collectionName,
			},
		}
		schema := &schemapb.CollectionSchema{
			Name: collectionName,
			StructArrayFields: []*schemapb.StructArrayFieldSchema{
				{
					Name: "struct_field",
					Fields: []*schemapb.FieldSchema{
						{
							Name:        "nested_array",
							DataType:    schemapb.DataType_Array,
							ElementType: schemapb.DataType_Array,
							TypeParams:  []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "100"}},
						},
					},
				},
			},
		}
		err := task.validateSchema(context.TODO(), schema)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "nested array field nested_array must specify type_schema")
	})

	t.Run("struct array field - non-nested type schema rejected", func(t *testing.T) {
		collectionName := funcutil.GenRandomStr()
		task := createCollectionTask{
			Req: &milvuspb.CreateCollectionRequest{
				Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
				CollectionName: collectionName,
			},
		}
		schema := &schemapb.CollectionSchema{
			Name: collectionName,
			StructArrayFields: []*schemapb.StructArrayFieldSchema{
				{
					Name: "struct_field",
					Fields: []*schemapb.FieldSchema{
						{
							Name:       "array_of_vector",
							TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "100"}},
							TypeSchema: &schemapb.TypeSchema{
								TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "100"}},
								Kind: &schemapb.TypeSchema_ArrayElement{
									ArrayElement: &schemapb.TypeSchema{
										Kind: &schemapb.TypeSchema_LeafType{LeafType: schemapb.DataType_Int32},
									},
								},
							},
						},
					},
				},
			},
		}
		err := task.validateSchema(context.TODO(), schema)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "type_schema is only supported for nested array")
	})

	t.Run("struct array field - invalid element type", func(t *testing.T) {
		collectionName := funcutil.GenRandomStr()
		task := createCollectionTask{
			Req: &milvuspb.CreateCollectionRequest{
				Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
				CollectionName: collectionName,
			},
		}
		schema := &schemapb.CollectionSchema{
			Name: collectionName,
			StructArrayFields: []*schemapb.StructArrayFieldSchema{
				{
					Name: "struct_field",
					Fields: []*schemapb.FieldSchema{
						{
							Name:        "array_field",
							DataType:    schemapb.DataType_Array,
							ElementType: schemapb.DataType_None,
							TypeParams:  []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "100"}},
						},
					},
				},
			},
		}
		err := task.validateSchema(context.TODO(), schema)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "field data type: None is not supported")
	})

	t.Run("struct array field - valid case", func(t *testing.T) {
		collectionName := funcutil.GenRandomStr()
		task := createCollectionTask{
			Req: &milvuspb.CreateCollectionRequest{
				Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
				CollectionName: collectionName,
			},
		}
		schema := &schemapb.CollectionSchema{
			Name: collectionName,
			StructArrayFields: []*schemapb.StructArrayFieldSchema{
				{
					Name: "struct_field",
					Fields: []*schemapb.FieldSchema{
						{
							Name:        "text_array",
							DataType:    schemapb.DataType_Array,
							ElementType: schemapb.DataType_VarChar,
							TypeParams: []*commonpb.KeyValuePair{
								{Key: common.MaxLengthKey, Value: "100"},
								{Key: common.MaxCapacityKey, Value: "100"},
							},
						},
						{
							Name:        "int_array",
							DataType:    schemapb.DataType_Array,
							ElementType: schemapb.DataType_Int32,
							TypeParams:  []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "100"}},
						},
						{
							Name:        "vector_array",
							DataType:    schemapb.DataType_ArrayOfVector,
							ElementType: schemapb.DataType_FloatVector,
							TypeParams: []*commonpb.KeyValuePair{
								{Key: common.DimKey, Value: "128"},
								{Key: common.MaxCapacityKey, Value: "100"},
							},
						},
					},
				},
			},
		}
		err := task.validateSchema(context.TODO(), schema)
		assert.NoError(t, err)
	})

	t.Run("external schema valid case", func(t *testing.T) {
		collectionName := funcutil.GenRandomStr()
		task := createCollectionTask{
			Req: &milvuspb.CreateCollectionRequest{
				Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
				CollectionName: collectionName,
			},
		}
		schema := &schemapb.CollectionSchema{
			Name:           collectionName,
			ExternalSource: "s3://bucket/object",
			ExternalSpec:   `{"format":"parquet","extfs":{"region":"us-west-2","anonymous":"true","cloud_provider":"aws"}}`,
			Fields: []*schemapb.FieldSchema{
				{
					Name:          "text_field",
					DataType:      schemapb.DataType_VarChar,
					ExternalField: "text_col",
					TypeParams: []*commonpb.KeyValuePair{
						{Key: common.MaxLengthKey, Value: "64"},
					},
				},
				{
					Name:          "vec_field",
					DataType:      schemapb.DataType_FloatVector,
					ExternalField: "vec_col",
					TypeParams: []*commonpb.KeyValuePair{
						{Key: common.DimKey, Value: "16"},
					},
				},
			},
		}
		err := task.validateSchema(context.TODO(), schema)
		assert.NoError(t, err)
	})

	t.Run("external schema reject primary key", func(t *testing.T) {
		collectionName := funcutil.GenRandomStr()
		task := createCollectionTask{
			Req: &milvuspb.CreateCollectionRequest{
				Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
				CollectionName: collectionName,
			},
		}
		schema := &schemapb.CollectionSchema{
			Name:           collectionName,
			ExternalSource: "s3://bucket/object",
			ExternalSpec:   `{"format":"parquet"}`,
			Fields: []*schemapb.FieldSchema{
				{
					Name:          "pk",
					DataType:      schemapb.DataType_Int64,
					IsPrimaryKey:  true,
					ExternalField: "pk_col",
				},
				{
					Name:          "vec_field",
					DataType:      schemapb.DataType_FloatVector,
					ExternalField: "vec_col",
					TypeParams: []*commonpb.KeyValuePair{
						{Key: common.DimKey, Value: "16"},
					},
				},
			},
		}
		err := task.validateSchema(context.TODO(), schema)
		assert.Error(t, err)
	})
}

func Test_createCollectionTask_prepareSchema(t *testing.T) {
	t.Run("contain system fields", func(t *testing.T) {
		collectionName := funcutil.GenRandomStr()
		schema := &schemapb.CollectionSchema{
			Name:        collectionName,
			Description: "",
			AutoID:      false,
			Fields: []*schemapb.FieldSchema{
				{Name: TimeStampFieldName},
			},
		}
		task := createCollectionTask{
			Req: &milvuspb.CreateCollectionRequest{
				Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
				CollectionName: collectionName,
			},
			body: &message.CreateCollectionRequest{
				CollectionSchema: schema,
			},
		}
		err := task.prepareSchema(context.TODO())
		assert.Error(t, err)
	})

	t.Run("normal case", func(t *testing.T) {
		collectionName := funcutil.GenRandomStr()
		field1 := funcutil.GenRandomStr()
		schema := &schemapb.CollectionSchema{
			Name:        collectionName,
			Description: "",
			AutoID:      false,
			Fields: []*schemapb.FieldSchema{
				{
					Name:     field1,
					DataType: schemapb.DataType_Int64,
				},
			},
		}
		task := createCollectionTask{
			Req: &milvuspb.CreateCollectionRequest{
				Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
				CollectionName: collectionName,
			},
			body: &message.CreateCollectionRequest{
				CollectionSchema: schema,
			},
		}
		err := task.prepareSchema(context.TODO())
		assert.NoError(t, err)
		properties := common.CloneKeyValuePairs(task.body.CollectionSchema.Properties).ToMap()
		assert.Equal(t, "false", properties[common.NamespaceShardingEnabledKey])
		enabled, err := common.IsNamespaceShardingEnabled(task.Req.Properties...)
		assert.NoError(t, err)
		assert.False(t, enabled)
	})

	t.Run("keeps explicit namespace sharding setting", func(t *testing.T) {
		collectionName := funcutil.GenRandomStr()
		field1 := funcutil.GenRandomStr()
		schema := &schemapb.CollectionSchema{
			Name:        collectionName,
			Description: "",
			AutoID:      false,
			Fields: []*schemapb.FieldSchema{
				{
					Name:     field1,
					DataType: schemapb.DataType_Int64,
				},
			},
		}
		task := createCollectionTask{
			Req: &milvuspb.CreateCollectionRequest{
				Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
				CollectionName: collectionName,
				Properties: []*commonpb.KeyValuePair{
					{Key: common.NamespaceShardingEnabledKey, Value: "true"},
				},
			},
			body: &message.CreateCollectionRequest{
				CollectionSchema: schema,
			},
		}
		err := task.prepareSchema(context.TODO())
		assert.NoError(t, err)
		properties := common.CloneKeyValuePairs(task.body.CollectionSchema.Properties).ToMap()
		assert.Equal(t, "true", properties[common.NamespaceShardingEnabledKey])
		enabled, err := common.IsNamespaceShardingEnabled(task.Req.Properties...)
		assert.NoError(t, err)
		assert.True(t, enabled)
	})

	t.Run("rejects invalid namespace sharding setting", func(t *testing.T) {
		collectionName := funcutil.GenRandomStr()
		field1 := funcutil.GenRandomStr()
		schema := &schemapb.CollectionSchema{
			Name:        collectionName,
			Description: "",
			AutoID:      false,
			Fields: []*schemapb.FieldSchema{
				{
					Name:     field1,
					DataType: schemapb.DataType_Int64,
				},
			},
		}
		task := createCollectionTask{
			Req: &milvuspb.CreateCollectionRequest{
				Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
				CollectionName: collectionName,
				Properties: []*commonpb.KeyValuePair{
					{Key: common.NamespaceShardingEnabledKey, Value: "invalid"},
				},
			},
			body: &message.CreateCollectionRequest{
				CollectionSchema: schema,
			},
		}
		err := task.prepareSchema(context.TODO())
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "invalid namespace.sharding.enabled")
	})

	t.Run("invalid data type", func(t *testing.T) {
		collectionName := funcutil.GenRandomStr()
		field1 := funcutil.GenRandomStr()
		schema := &schemapb.CollectionSchema{
			Name:        collectionName,
			Description: "",
			AutoID:      false,
			Fields: []*schemapb.FieldSchema{
				{
					Name:     field1,
					DataType: 300,
				},
			},
		}
		task := createCollectionTask{
			Req: &milvuspb.CreateCollectionRequest{
				Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
				CollectionName: collectionName,
			},
			body: &message.CreateCollectionRequest{
				CollectionSchema: schema,
			},
		}
		err := task.prepareSchema(context.TODO())
		assert.Error(t, err)
	})

	t.Run("vector type with nullable", func(t *testing.T) {
		collectionName := funcutil.GenRandomStr()
		field1 := funcutil.GenRandomStr()
		schema := &schemapb.CollectionSchema{
			Name:        collectionName,
			Description: "",
			AutoID:      false,
			Fields: []*schemapb.FieldSchema{
				{
					FieldID:      100,
					Name:         "pk",
					DataType:     schemapb.DataType_Int64,
					IsPrimaryKey: true,
				},
				{
					FieldID:    101,
					Name:       field1,
					DataType:   schemapb.DataType_FloatVector,
					Nullable:   true,
					TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "128"}},
				},
			},
		}
		task := createCollectionTask{
			Req: &milvuspb.CreateCollectionRequest{
				Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
				CollectionName: collectionName,
			},
			body: &message.CreateCollectionRequest{
				CollectionSchema: schema,
			},
		}
		err := task.prepareSchema(context.TODO())
		assert.NoError(t, err)
	})

	t.Run("preserve field IDs with system fields", func(t *testing.T) {
		collectionName := funcutil.GenRandomStr()
		field1 := funcutil.GenRandomStr()
		preservedDynamicFieldID := int64(101)
		preservedNamespaceFieldID := int64(102)

		schema := &schemapb.CollectionSchema{
			Name:               collectionName,
			Description:        "",
			AutoID:             false,
			EnableDynamicField: true,
			EnableNamespace:    true,
			Fields: []*schemapb.FieldSchema{
				{
					Name:         field1,
					FieldID:      100,
					DataType:     schemapb.DataType_Int64,
					IsPrimaryKey: true,
				},
				{
					Name:     MetaFieldName,
					FieldID:  preservedDynamicFieldID,
					DataType: schemapb.DataType_JSON,
				},
				{
					Name:     NamespaceFieldName,
					FieldID:  preservedNamespaceFieldID,
					DataType: schemapb.DataType_VarChar,
				},
				{
					Name:     TimeStampFieldName,
					FieldID:  TimeStampField,
					DataType: schemapb.DataType_Int64,
				},
				{
					Name:     RowIDFieldName,
					FieldID:  RowIDField,
					DataType: schemapb.DataType_Int64,
				},
			},
		}
		marshaledSchema, err := proto.Marshal(schema)
		assert.NoError(t, err)

		task := createCollectionTask{
			Req: &milvuspb.CreateCollectionRequest{
				Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
				CollectionName: collectionName,
				Schema:         marshaledSchema,
			},
			body: &message.CreateCollectionRequest{
				CollectionName:   collectionName,
				CollectionSchema: schema,
			},
			preserveFieldID: true,
		}

		err = task.prepareSchema(context.TODO())
		assert.NoError(t, err)

		resultSchema := task.body.CollectionSchema
		require.NotNil(t, resultSchema)

		// Verify that system fields TimeStampFieldName and RowIDFieldName are re-added by appendSysFields
		hasTimestamp := false
		hasRowID := false
		hasMeta := false
		hasNamespace := false
		hasUserField := false
		var metaFieldID int64
		var namespaceFieldID int64

		for _, field := range resultSchema.Fields {
			if field.Name == TimeStampFieldName {
				hasTimestamp = true
			}
			if field.Name == RowIDFieldName {
				hasRowID = true
			}
			if field.Name == MetaFieldName {
				hasMeta = true
				metaFieldID = field.FieldID
			}
			if field.Name == NamespaceFieldName {
				hasNamespace = true
				namespaceFieldID = field.FieldID
			}
			if field.Name == field1 {
				hasUserField = true
			}
		}

		assert.True(t, hasTimestamp, "TimeStampFieldName should be re-added by appendSysFields")
		assert.True(t, hasRowID, "RowIDFieldName should be re-added by appendSysFields")
		assert.True(t, hasMeta, "MetaFieldName should be preserved")
		assert.True(t, hasNamespace, "NamespaceFieldName should be preserved")
		assert.True(t, hasUserField, "User field should be present")
		assert.Equal(t, preservedDynamicFieldID, metaFieldID, "Dynamic field ID should be preserved")
		assert.Equal(t, preservedNamespaceFieldID, namespaceFieldID, "Namespace field ID should be preserved")
	})

	t.Run("preserve field IDs without system fields", func(t *testing.T) {
		collectionName := funcutil.GenRandomStr()
		field1 := funcutil.GenRandomStr()
		field2 := funcutil.GenRandomStr()

		schema := &schemapb.CollectionSchema{
			Name:        collectionName,
			Description: "",
			AutoID:      false,
			Fields: []*schemapb.FieldSchema{
				{
					Name:         field1,
					FieldID:      110,
					DataType:     schemapb.DataType_Int64,
					IsPrimaryKey: true,
				},
				{
					Name:     field2,
					FieldID:  120,
					DataType: schemapb.DataType_VarChar,
				},
			},
		}
		marshaledSchema, err := proto.Marshal(schema)
		assert.NoError(t, err)

		task := createCollectionTask{
			Req: &milvuspb.CreateCollectionRequest{
				Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
				CollectionName: collectionName,
				Schema:         marshaledSchema,
			},
			body: &message.CreateCollectionRequest{
				CollectionName:   collectionName,
				CollectionSchema: schema,
			},
			preserveFieldID: true,
		}

		err = task.prepareSchema(context.TODO())
		assert.NoError(t, err)

		resultSchema := task.body.CollectionSchema
		require.NotNil(t, resultSchema)

		// Verify that user fields keep their IDs
		for _, field := range resultSchema.Fields {
			if field.Name == field1 {
				assert.Equal(t, int64(110), field.FieldID, "User field ID should be preserved")
			}
			if field.Name == field2 {
				assert.Equal(t, int64(120), field.FieldID, "User field ID should be preserved")
			}
		}
	})

	t.Run("preserve field IDs - user fields integrity", func(t *testing.T) {
		collectionName := funcutil.GenRandomStr()

		// Prepare input schema with multiple user fields
		userFields := []*schemapb.FieldSchema{
			{
				Name:         "pk_field",
				FieldID:      100,
				DataType:     schemapb.DataType_Int64,
				IsPrimaryKey: true,
			},
			{
				Name:     "varchar_field",
				FieldID:  105,
				DataType: schemapb.DataType_VarChar,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.MaxLengthKey, Value: "256"},
				},
			},
			{
				Name:     "vector_field",
				FieldID:  200,
				DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.DimKey, Value: "128"},
				},
			},
			{
				Name:     "json_field",
				FieldID:  300,
				DataType: schemapb.DataType_JSON,
			},
		}

		// Add system fields to simulate snapshot restore scenario
		allFields := append([]*schemapb.FieldSchema{}, userFields...)
		allFields = append(allFields,
			&schemapb.FieldSchema{
				Name:     MetaFieldName,
				FieldID:  400,
				DataType: schemapb.DataType_JSON,
			},
			&schemapb.FieldSchema{
				Name:     RowIDFieldName,
				FieldID:  RowIDField,
				DataType: schemapb.DataType_Int64,
			},
			&schemapb.FieldSchema{
				Name:     TimeStampFieldName,
				FieldID:  TimeStampField,
				DataType: schemapb.DataType_Int64,
			},
		)

		schema := &schemapb.CollectionSchema{
			Name:               collectionName,
			EnableDynamicField: true,
			Fields:             allFields,
		}

		// Save expected user field information
		expectedUserFields := make(map[string]int64) // fieldName -> fieldID
		for _, field := range userFields {
			expectedUserFields[field.Name] = field.FieldID
		}
		expectedUserFieldsInOrder := []string{"pk_field", "varchar_field", "vector_field", "json_field"}

		// Create task and execute prepareSchema
		task := createCollectionTask{
			Req: &milvuspb.CreateCollectionRequest{
				Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
				CollectionName: collectionName,
			},
			body: &message.CreateCollectionRequest{
				CollectionName:   collectionName,
				CollectionSchema: schema,
			},
			preserveFieldID: true,
		}

		err := task.prepareSchema(context.TODO())
		assert.NoError(t, err)

		// Extract user fields after prepareSchema (excluding system fields)
		systemFieldNames := map[string]bool{
			RowIDFieldName:     true,
			TimeStampFieldName: true,
			MetaFieldName:      true,
			NamespaceFieldName: true,
		}

		actualUserFields := make(map[string]int64)
		actualUserFieldsInOrder := make([]string, 0)
		for _, field := range task.body.CollectionSchema.Fields {
			if !systemFieldNames[field.Name] {
				actualUserFields[field.Name] = field.FieldID
				actualUserFieldsInOrder = append(actualUserFieldsInOrder, field.Name)
			}
		}

		// Verify user field count remains the same
		assert.Equal(t, len(expectedUserFields), len(actualUserFields),
			"User field count mismatch after prepareSchema")

		// Verify each user field's FieldID is preserved
		for fieldName, expectedID := range expectedUserFields {
			actualID, exists := actualUserFields[fieldName]
			assert.True(t, exists, "User field '%s' is missing after prepareSchema", fieldName)
			assert.Equal(t, expectedID, actualID,
				"FieldID mismatch for field '%s': expected %d, got %d",
				fieldName, expectedID, actualID)
		}

		// Verify user field order remains the same
		assert.Equal(t, expectedUserFieldsInOrder, actualUserFieldsInOrder,
			"User field order changed after prepareSchema")
	})

	t.Run("preserve field IDs - non-contiguous field IDs", func(t *testing.T) {
		collectionName := funcutil.GenRandomStr()

		// Use non-contiguous field IDs to ensure they are truly preserved
		userFields := []*schemapb.FieldSchema{
			{
				Name:         "field_100",
				FieldID:      100,
				DataType:     schemapb.DataType_Int64,
				IsPrimaryKey: true,
			},
			{
				Name:     "field_150",
				FieldID:  150,
				DataType: schemapb.DataType_VarChar,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.MaxLengthKey, Value: "100"},
				},
			},
			{
				Name:     "field_500",
				FieldID:  500,
				DataType: schemapb.DataType_Float,
			},
			{
				Name:     "field_1000",
				FieldID:  1000,
				DataType: schemapb.DataType_Int32,
			},
		}

		schema := &schemapb.CollectionSchema{
			Name:   collectionName,
			Fields: userFields,
		}

		task := createCollectionTask{
			Req: &milvuspb.CreateCollectionRequest{
				Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
				CollectionName: collectionName,
			},
			body: &message.CreateCollectionRequest{
				CollectionName:   collectionName,
				CollectionSchema: schema,
			},
			preserveFieldID: true,
		}

		err := task.prepareSchema(context.TODO())
		assert.NoError(t, err)

		// Verify non-contiguous IDs are preserved exactly
		fieldIDMap := make(map[string]int64)
		for _, field := range task.body.CollectionSchema.Fields {
			if field.Name != RowIDFieldName && field.Name != TimeStampFieldName {
				fieldIDMap[field.Name] = field.FieldID
			}
		}

		assert.Equal(t, int64(100), fieldIDMap["field_100"], "Non-contiguous ID 100 should be preserved")
		assert.Equal(t, int64(150), fieldIDMap["field_150"], "Non-contiguous ID 150 should be preserved")
		assert.Equal(t, int64(500), fieldIDMap["field_500"], "Non-contiguous ID 500 should be preserved")
		assert.Equal(t, int64(1000), fieldIDMap["field_1000"], "Non-contiguous ID 1000 should be preserved")
	})

	t.Run("normal with analyzer", func(t *testing.T) {
		mixcoord := mocks.NewMixCoord(t)
		setValidateAnalyzer := mockAnalyzerValidation(t)
		setValidateAnalyzer(func(_ context.Context, infos []*querypb.AnalyzerInfo) ([]int64, error) {
			return []int64{1, 2, 3}, nil
		})

		meta := mockrootcoord.NewIMetaTable(t)
		meta.EXPECT().IncFileResourceRefCnt(mock.Anything).Return(nil)

		collectionName := funcutil.GenRandomStr()
		field1 := funcutil.GenRandomStr()
		field2 := funcutil.GenRandomStr()

		schema := &schemapb.CollectionSchema{
			Name:        collectionName,
			Description: "",
			AutoID:      false,
			Fields: []*schemapb.FieldSchema{
				{
					Name:         field1,
					DataType:     schemapb.DataType_Int64,
					IsPrimaryKey: true,
				},
				{
					Name:     field2,
					DataType: schemapb.DataType_VarChar,
					TypeParams: []*commonpb.KeyValuePair{
						{Key: common.MaxLengthKey, Value: "100"},
						{Key: "enable_analyzer", Value: "true"},
						{Key: "analyzer_params", Value: `{"type": "standard"}`},
					},
				},
			},
		}
		marshaledSchema, err := proto.Marshal(schema)
		assert.NoError(t, err)

		task := createCollectionTask{
			Core: newTestCore(withMixCoord(mixcoord), withMeta(meta)),
			Req: &milvuspb.CreateCollectionRequest{
				Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
				CollectionName: collectionName,
				Schema:         marshaledSchema,
			},
			body: &message.CreateCollectionRequest{
				CollectionName:   collectionName,
				CollectionSchema: schema,
			},
			preserveFieldID: false,
		}

		err = task.prepareSchema(context.TODO())
		require.NoError(t, err)
		assert.NoError(t, task.admitCollectionAnalyzers(context.TODO(), schema))
	})

	t.Run("normal with file resource observer", func(t *testing.T) {
		mixcoord := mocks.NewMixCoord(t)
		setValidateAnalyzer := mockAnalyzerValidation(t)
		setValidateAnalyzer(func(_ context.Context, infos []*querypb.AnalyzerInfo) ([]int64, error) {
			return []int64{1, 2, 3}, nil
		})

		meta := mockrootcoord.NewIMetaTable(t)
		meta.EXPECT().IncFileResourceRefCnt(mock.Anything).Return(nil)

		collectionName := funcutil.GenRandomStr()
		field1 := funcutil.GenRandomStr()
		field2 := funcutil.GenRandomStr()

		schema := &schemapb.CollectionSchema{
			Name:        collectionName,
			Description: "",
			AutoID:      false,
			Fields: []*schemapb.FieldSchema{
				{
					Name:         field1,
					DataType:     schemapb.DataType_Int64,
					IsPrimaryKey: true,
				},
				{
					Name:     field2,
					DataType: schemapb.DataType_VarChar,
					TypeParams: []*commonpb.KeyValuePair{
						{Key: common.MaxLengthKey, Value: "100"},
						{Key: "enable_analyzer", Value: "true"},
						{Key: "analyzer_params", Value: `{"type": "standard"}`},
					},
				},
			},
		}
		marshaledSchema, err := proto.Marshal(schema)
		assert.NoError(t, err)

		task := createCollectionTask{
			Core: newTestCore(withMixCoord(mixcoord), withMeta(meta)),
			Req: &milvuspb.CreateCollectionRequest{
				Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
				CollectionName: collectionName,
				Schema:         marshaledSchema,
			},
			body: &message.CreateCollectionRequest{
				CollectionName:   collectionName,
				CollectionSchema: schema,
			},
			preserveFieldID: false,
		}

		// with file resource observer
		fileResourceObserver := NewMockFileResourceObserver(t)

		task.fileResourceObserver = fileResourceObserver
		err = task.prepareSchema(context.TODO())
		require.NoError(t, err)
		assert.NoError(t, task.admitCollectionAnalyzers(context.TODO(), schema))

		assert.Equal(t, []int64{1, 2, 3}, task.body.CollectionSchema.FileResourceIds)
	})

	t.Run("normal case without preserve field IDs", func(t *testing.T) {
		collectionName := funcutil.GenRandomStr()
		field1 := funcutil.GenRandomStr()

		schema := &schemapb.CollectionSchema{
			Name:        collectionName,
			Description: "",
			AutoID:      false,
			Fields: []*schemapb.FieldSchema{
				{
					Name:         field1,
					DataType:     schemapb.DataType_Int64,
					IsPrimaryKey: true,
				},
			},
		}
		marshaledSchema, err := proto.Marshal(schema)
		assert.NoError(t, err)

		task := createCollectionTask{
			Req: &milvuspb.CreateCollectionRequest{
				Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
				CollectionName: collectionName,
				Schema:         marshaledSchema,
			},
			body: &message.CreateCollectionRequest{
				CollectionName:   collectionName,
				CollectionSchema: schema,
			},
			preserveFieldID: false,
		}

		err = task.prepareSchema(context.TODO())
		assert.NoError(t, err)

		// Use task.schema which is the internal schema after prepareSchema
		assert.NotNil(t, task.body.CollectionSchema, "Schema should be set")

		// Verify that user fields have been assigned IDs >= StartOfUserFieldID (100)
		for _, field := range task.body.CollectionSchema.Fields {
			if field.Name == field1 {
				assert.GreaterOrEqual(t, field.FieldID, int64(100), "User field ID should be >= StartOfUserFieldID (100)")
			}
		}
	})
}

func TestPrepareSchemaMilvusTableMissingDynamicMetadata(t *testing.T) {
	source := &schemapb.CollectionSchema{Name: "source", EnableDynamicField: true}
	read := mockey.Mock(packed.ReadMilvusTableSnapshotMetadata).
		Return(&datapb.SnapshotMetadata{Collection: &datapb.CollectionDescription{Schema: source}}, nil).Build()
	defer read.UnPatch()
	schema := &schemapb.CollectionSchema{
		Name: "target", EnableDynamicField: true,
		ExternalSource: "minio://localhost:9000/bucket/snapshot.json",
		ExternalSpec:   `{"format":"milvus-table","extfs":{"cloud_provider":"minio","access_key_id":"test-ak","access_key_value":"test-sk"}}`,
	}
	task := &createCollectionTask{body: &message.CreateCollectionRequest{CollectionSchema: schema}}
	err := task.prepareMilvusTableSnapshotSchema(context.Background())
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	require.Equal(t, merr.SystemError, merr.GetErrorType(err))
	require.ErrorContains(t, err, schema.GetName())
	require.ErrorContains(t, err, "source")
}

func TestPrepareSchemaMilvusTableGeometryDefaults(t *testing.T) {
	source := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, Nullable: true, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}}},
		{FieldID: 102, Name: "first", DataType: schemapb.DataType_Geometry, Nullable: true, DefaultValue: &schemapb.ValueField{Data: &schemapb.ValueField_StringData{StringData: "POINT (1 1)"}}},
		{FieldID: 103, Name: "second", DataType: schemapb.DataType_Geometry, Nullable: true, DefaultValue: &schemapb.ValueField{Data: &schemapb.ValueField_StringData{StringData: "invalid WKT"}}},
	}}
	read := mockey.Mock(packed.ReadMilvusTableSnapshotMetadata).Return(
		&datapb.SnapshotMetadata{Collection: &datapb.CollectionDescription{Schema: source}}, nil).Build()
	defer read.UnPatch()

	target := proto.CloneOf(source)
	target.Name = "target"
	target.ExternalSource = "s3://bucket/snapshot.json"
	target.ExternalSpec = `{"format":"milvus-table","extfs":{"cloud_provider":"aws","region":"us-east-1","anonymous":"true"}}`
	for _, field := range target.Fields {
		field.ExternalField = field.Name
	}
	prepare := func(preserve bool) error {
		task := &createCollectionTask{
			Req:             &milvuspb.CreateCollectionRequest{CollectionName: target.Name},
			body:            &message.CreateCollectionRequest{CollectionSchema: proto.CloneOf(target)},
			preserveFieldID: preserve,
		}
		if err := task.prepareSchema(t.Context()); err != nil {
			return err
		}
		require.True(t, proto.Equal(source.Fields[3].DefaultValue, task.body.CollectionSchema.Fields[3].DefaultValue))
		return nil
	}
	require.NoError(t, prepare(false))
	require.ErrorContains(t, prepare(true), "invalid default value for geometry field")

	dupPairs := func(v1, v2 string) []*commonpb.KeyValuePair {
		return []*commonpb.KeyValuePair{
			{Key: common.MmapEnabledKey, Value: v1},
			{Key: common.MmapEnabledKey, Value: v2},
		}
	}
	source.Fields[2].TypeParams = dupPairs("true", "true")
	target.Fields[2].TypeParams = dupPairs("true", "true")
	source.Fields[3].IndexParams = dupPairs("true", "true")
	target.Fields[3].IndexParams = dupPairs("true", "true")
	require.NoError(t, prepare(false))
	require.ErrorContains(t, prepare(true), "duplicated type param")

	source.Fields[2].TypeParams = dupPairs("true", "false")
	target.Fields[2].TypeParams = dupPairs("true", "false")
	require.ErrorContains(t, prepare(false), "duplicated type param")
	source.Fields[2].TypeParams = nil
	target.Fields[2].TypeParams = nil

	source.Fields[3].IndexParams = dupPairs("true", "false")
	target.Fields[3].IndexParams = dupPairs("true", "false")
	require.ErrorContains(t, prepare(false), "duplicated index param")
	source.Fields[3].IndexParams = nil
	target.Fields[3].IndexParams = nil

	target.Fields[3].DefaultValue = nil
	require.ErrorContains(t, prepare(false), "definition mismatch")
}

func TestPrepareSchemaPreservesMilvusTableDynamicDefinition(t *testing.T) {
	for _, warmup := range []string{common.WarmupDisable, "sync"} {
		t.Run(warmup, func(t *testing.T) {
			source := &schemapb.CollectionSchema{
				Name:               "source",
				EnableDynamicField: true,
				Fields: []*schemapb.FieldSchema{
					{FieldID: 101, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
					{
						FieldID: 105, Name: common.MetaFieldName, DataType: schemapb.DataType_JSON,
						Description: "source dynamic field", IsDynamic: true, Nullable: true,
						DefaultValue: &schemapb.ValueField{Data: &schemapb.ValueField_BytesData{BytesData: []byte("{}")}},
						TypeParams: []*commonpb.KeyValuePair{
							{Key: common.WarmupKey, Value: warmup},
							{Key: common.MmapEnabledKey, Value: "true"},
						},
					},
				},
			}
			originalSource := proto.Clone(source).(*schemapb.CollectionSchema)
			metadataReads := 0
			mockRead := mockey.Mock(packed.ReadMilvusTableSnapshotMetadata).To(func(string, string, *indexpb.StorageConfig, packed.ExternalSpecContext) (*datapb.SnapshotMetadata, error) {
				metadataReads++
				return &datapb.SnapshotMetadata{Collection: &datapb.CollectionDescription{Schema: source}}, nil
			}).Build()
			defer mockRead.UnPatch()

			schema := &schemapb.CollectionSchema{
				Name: "target", EnableDynamicField: true,
				ExternalSource: "minio://localhost:9000/bucket/snapshot.json",
				ExternalSpec:   `{"format":"milvus-table","extfs":{"cloud_provider":"minio","access_key_id":"test-ak","access_key_value":"test-sk"}}`,
				Fields:         []*schemapb.FieldSchema{{Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true, ExternalField: "pk"}},
			}
			expectedMeta := proto.Clone(source.Fields[1]).(*schemapb.FieldSchema)
			expectedMeta.ExternalField = common.MetaFieldName
			expectedMeta.FieldID = 101

			for _, replay := range []bool{false, true} {
				task := &createCollectionTask{
					Req:             &milvuspb.CreateCollectionRequest{CollectionName: schema.GetName()},
					body:            &message.CreateCollectionRequest{CollectionSchema: schema},
					preserveFieldID: replay,
				}
				require.NoError(t, task.prepareSchema(context.Background()))
				dynamicFields := 0
				for _, field := range schema.GetFields() {
					if field.GetIsDynamic() {
						dynamicFields++
					}
				}
				require.Equal(t, 1, dynamicFields)
				require.True(t, proto.Equal(expectedMeta, typeutil.GetDynamicField(schema)), "source dynamic definition must survive schema preparation (replay=%t)", replay)
				// Exercise the same strict identity boundary used by refresh.
				require.NoError(t, typeutil.ValidateMilvusTableSchemaIdentity(schema, source))
				schema = proto.Clone(schema).(*schemapb.CollectionSchema)
			}
			require.Equal(t, 1, metadataReads, "replay must not reopen the source snapshot")
			require.True(t, proto.Equal(originalSource, source), "preparation must not mutate the source snapshot schema")
		})
	}
}

func TestPrepareSchemaMilvusTableStruct(t *testing.T) {
	for _, dataType := range []schemapb.DataType{schemapb.DataType_Array, schemapb.DataType_ArrayOfVector} {
		for _, elementNullable := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/element_nullable=%t", dataType, elementNullable), func(t *testing.T) {
				elementType := schemapb.DataType_Int64
				params := []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "16"}}
				if dataType == schemapb.DataType_ArrayOfVector {
					elementType = schemapb.DataType_FloatVector
					params = append(params, &commonpb.KeyValuePair{Key: common.DimKey, Value: "8"})
				}
				source := &schemapb.CollectionSchema{
					Name:   "source",
					Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}},
					StructArrayFields: []*schemapb.StructArrayFieldSchema{{
						FieldID: 105, Name: "items", Nullable: true,
						Fields: []*schemapb.FieldSchema{{
							FieldID: 106, Name: "items[value]", DataType: dataType, ElementType: elementType,
							Nullable: true, ElementNullable: elementNullable, TypeParams: params,
						}},
					}},
				}
				// Keep the requested child, but insert a source-only child before it.
				// ID alignment must use names rather than child positions.
				target := proto.Clone(source).(*schemapb.CollectionSchema)
				source.StructArrayFields[0].Fields = append([]*schemapb.FieldSchema{{
					FieldID: 108, Name: "items[ignored]", DataType: schemapb.DataType_Array,
					ElementType: schemapb.DataType_Int64, Nullable: true,
					TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "16"}},
				}}, source.StructArrayFields[0].Fields...)
				if elementNullable {
					added := source.StructArrayFields[0].Fields[1]
					added.TypeParams = append(added.TypeParams, &commonpb.KeyValuePair{Key: common.StructSubFieldAddedKey, Value: "true"})
				}
				original := proto.Clone(source)
				read := mockey.Mock(packed.ReadMilvusTableSnapshotMetadata).Return(
					&datapb.SnapshotMetadata{Collection: &datapb.CollectionDescription{Schema: source}}, nil).Build()
				defer read.UnPatch()
				target.Name = "target"
				target.ExternalSource = "s3://bucket/snapshot.json"
				target.ExternalSpec = `{"format":"milvus-table","extfs":{"cloud_provider":"aws","region":"us-east-1","anonymous":"true"}}`
				target.Fields[0].FieldID = 0
				target.Fields[0].ExternalField = "pk"
				target.StructArrayFields[0].FieldID = 0
				target.StructArrayFields[0].ExternalField = "items"
				child := target.StructArrayFields[0].Fields[0]
				child.FieldID, child.ExternalField = 0, ""
				for _, replay := range []bool{false, true} {
					task := &createCollectionTask{
						Req:  &milvuspb.CreateCollectionRequest{CollectionName: target.Name},
						body: &message.CreateCollectionRequest{CollectionSchema: target}, preserveFieldID: replay,
					}
					require.NoError(t, task.prepareSchema(context.Background()))
					require.Len(t, target.StructArrayFields[0].Fields, 1)
					require.EqualValues(t, 101, target.StructArrayFields[0].FieldID)
					require.EqualValues(t, 102, child.FieldID)
					require.Equal(t, "items[value]", child.ExternalField)
					require.Equal(t, elementNullable, child.ElementNullable)
					require.NoError(t, typeutil.ValidateMilvusTableSchemaIdentity(target, source))
				}
				require.True(t, proto.Equal(original, source))
			})
		}
	}
}

func TestPrepareMilvusTableSnapshotSchemaKeepsTargetAllocation(t *testing.T) {
	mockReadMetadata := mockey.Mock(packed.ReadMilvusTableSnapshotMetadata).
		Return(&datapb.SnapshotMetadata{
			Collection: &datapb.CollectionDescription{
				Schema: &schemapb.CollectionSchema{
					Fields: []*schemapb.FieldSchema{
						{FieldID: common.RowIDField, Name: common.RowIDFieldName, DataType: schemapb.DataType_Int64},
						{FieldID: 101, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
						{FieldID: 105, Name: "vec", DataType: schemapb.DataType_FloatVector},
					},
				},
			},
		}, nil).Build()
	defer mockReadMetadata.UnPatch()

	schema := &schemapb.CollectionSchema{
		Name:           "target",
		ExternalSource: "minio://localhost:9000/bucket/snapshots/100/metadata/200.json",
		ExternalSpec:   `{"format":"milvus-table","extfs":{"access_key_id":"AK","access_key_value":"SK"}}`,
		Fields: []*schemapb.FieldSchema{
			{FieldID: common.RowIDField, Name: common.RowIDFieldName, DataType: schemapb.DataType_Int64},
			{FieldID: 101, Name: common.VirtualPKFieldName, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 0, Name: "id", DataType: schemapb.DataType_Int64, ExternalField: "pk"},
			{FieldID: 0, Name: "embedding", DataType: schemapb.DataType_FloatVector, ExternalField: "vec"},
		},
	}
	task := &createCollectionTask{
		Req: &milvuspb.CreateCollectionRequest{
			CollectionName: "target",
			Properties: []*commonpb.KeyValuePair{
				{Key: util.PreserveFieldIdsKey, Value: "false"},
			},
		},
		body: &message.CreateCollectionRequest{
			CollectionSchema: schema,
		},
	}

	err := task.prepareMilvusTableSnapshotSchema(context.Background())
	require.NoError(t, err)

	assert.False(t, task.preserveFieldID)
	assert.Equal(t, "false", task.Req.GetProperties()[0].GetValue())
	assert.Equal(t, int64(101), schema.GetFields()[1].GetFieldID())
	assert.Zero(t, schema.GetFields()[2].GetFieldID())
	assert.Zero(t, schema.GetFields()[3].GetFieldID())
	require.NoError(t, task.assignFieldAndFunctionID(schema))
	assert.NotEqual(t, int64(105), schema.GetFields()[3].GetFieldID())
}

func TestPrepareMilvusTableSnapshotSchemaRejectsTargetFunctionOutput(t *testing.T) {
	mockReadMetadata := mockey.Mock(packed.ReadMilvusTableSnapshotMetadata).
		Return(&datapb.SnapshotMetadata{
			Collection: &datapb.CollectionDescription{
				Schema: &schemapb.CollectionSchema{
					Fields: []*schemapb.FieldSchema{
						{FieldID: 101, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
						{FieldID: 103, Name: "text", DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{
							{Key: common.MaxLengthKey, Value: "128"},
							{Key: common.EnableAnalyzerKey, Value: "true"},
						}},
						{
							FieldID:  105,
							Name:     "vec",
							DataType: schemapb.DataType_FloatVector,
							TypeParams: []*commonpb.KeyValuePair{
								{Key: common.DimKey, Value: "16"},
							},
						},
					},
				},
			},
		}, nil).Build()
	defer mockReadMetadata.UnPatch()

	schema := &schemapb.CollectionSchema{
		Name:           "target",
		ExternalSource: "minio://localhost:9000/bucket/snapshots/100/metadata/200.json",
		ExternalSpec:   `{"format":"milvus-table","extfs":{"access_key_id":"AK","access_key_value":"SK"}}`,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 0, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true, ExternalField: "pk"},
			{FieldID: 0, Name: "doc", DataType: schemapb.DataType_VarChar, ExternalField: "text", TypeParams: []*commonpb.KeyValuePair{
				{Key: common.MaxLengthKey, Value: "128"},
				{Key: common.EnableAnalyzerKey, Value: "true"},
			}},
			{
				FieldID:       0,
				Name:          "embedding",
				DataType:      schemapb.DataType_FloatVector,
				ExternalField: "vec",
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.DimKey, Value: "16"},
				},
			},
			{FieldID: 0, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector, IsFunctionOutput: true},
		},
		Functions: []*schemapb.FunctionSchema{
			{
				Name:             "bm25",
				Type:             schemapb.FunctionType_BM25,
				InputFieldNames:  []string{"doc"},
				OutputFieldNames: []string{"sparse"},
			},
		},
	}
	task := &createCollectionTask{
		Req: &milvuspb.CreateCollectionRequest{
			CollectionName: "target",
			Properties: []*commonpb.KeyValuePair{
				{Key: util.PreserveFieldIdsKey, Value: "false"},
			},
		},
		body: &message.CreateCollectionRequest{
			CollectionSchema: schema,
		},
	}

	err := task.prepareMilvusTableSnapshotSchema(context.Background())
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.ErrorContains(t, err, "does not support function output fields")
}

func TestCreateMilvusTableRetryMatchesPreUpgradeSourceAlignedCollection(t *testing.T) {
	ctx := context.Background()
	properties := []*commonpb.KeyValuePair{{Key: common.ConsistencyLevel, Value: "Strong"}}
	header := &message.CreateCollectionMessageHeader{DbId: 1, CollectionId: 2}
	// Pre-upgrade milvus-table collections persisted source-aligned field IDs
	// alongside preserve_field_ids=true and max_field_id derived from those IDs.
	existingProps := append([]*commonpb.KeyValuePair(nil), properties...)
	existingProps = append(existingProps, &commonpb.KeyValuePair{Key: util.PreserveFieldIdsKey, Value: "true"})
	existingBody := &message.CreateCollectionRequest{CollectionSchema: &schemapb.CollectionSchema{
		Name:           "target",
		ExternalSource: "s3://bucket/snapshot.json",
		ExternalSpec:   `{"format":"milvus-table"}`,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 105, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true, ExternalField: "pk"},
			{FieldID: 108, Name: "doc", DataType: schemapb.DataType_VarChar, ExternalField: "text"},
		},
		Properties: updateMaxFieldIDProperty(existingProps, 108),
	}}
	existing := newCollectionModel(header, existingBody, 0)
	read := mockey.Mock((*MetaTable).GetCollectionByName).Return(existing, nil).Build()
	defer read.UnPatch()
	alias := mockey.Mock((*MetaTable).DescribeAlias).Return("", merr.ErrCollectionNotFound).Build()
	defer alias.UnPatch()

	body := &message.CreateCollectionRequest{CollectionSchema: &schemapb.CollectionSchema{
		Name:           "target",
		ExternalSource: "s3://bucket/snapshot.json",
		ExternalSpec:   `{"format":"milvus-table"}`,
		Fields: []*schemapb.FieldSchema{
			{Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true, ExternalField: "pk"},
			{Name: "doc", DataType: schemapb.DataType_VarChar, ExternalField: "text"},
		},
	}}
	task := &createCollectionTask{
		Core:   &Core{meta: &MetaTable{}},
		Req:    &milvuspb.CreateCollectionRequest{CollectionName: "target", Properties: properties},
		header: header,
		body:   body,
	}
	require.NoError(t, task.assignFieldAndFunctionID(body.CollectionSchema))
	body.CollectionSchema.Properties = updateMaxFieldIDProperty(properties, maxAssignedFieldIDFromSchema(body.CollectionSchema))
	require.ErrorIs(t, task.validateIfCollectionExists(ctx), errIgnoredCreateCollection)
	require.Equal(t, int64(100), body.CollectionSchema.Fields[0].GetFieldID())
	require.Equal(t, int64(101), body.CollectionSchema.Fields[1].GetFieldID())
	require.Equal(t, int64(105), existing.Fields[0].FieldID)
	require.Equal(t, int64(108), existing.Fields[1].FieldID)

	body.CollectionSchema.Fields[1].ExternalField = "different_text"
	require.ErrorIs(t, task.validateIfCollectionExists(ctx), merr.ErrParameterInvalid)
}

func TestPrepareMilvusTableSnapshotSchemaMapsSourceFunctionOutputAsDataField(t *testing.T) {
	mockReadMetadata := mockey.Mock(packed.ReadMilvusTableSnapshotMetadata).
		Return(&datapb.SnapshotMetadata{
			Collection: &datapb.CollectionDescription{
				Schema: &schemapb.CollectionSchema{
					Fields: []*schemapb.FieldSchema{
						{FieldID: 101, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
						{FieldID: 105, Name: "vec", DataType: schemapb.DataType_FloatVector},
						{
							FieldID:          106,
							Name:             "sparse",
							DataType:         schemapb.DataType_SparseFloatVector,
							IsFunctionOutput: true,
						},
					},
					Functions: []*schemapb.FunctionSchema{
						{
							Name:             "bm25",
							InputFieldNames:  []string{"pk"},
							OutputFieldNames: []string{"sparse"},
							OutputFieldIds:   []int64{106},
						},
					},
				},
			},
		}, nil).Build()
	defer mockReadMetadata.UnPatch()

	schema := &schemapb.CollectionSchema{
		Name:           "target",
		ExternalSource: "minio://localhost:9000/bucket/snapshots/100/metadata/200.json",
		ExternalSpec:   `{"format":"milvus-table","extfs":{"access_key_id":"AK","access_key_value":"SK"}}`,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 0, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true, ExternalField: "pk"},
			{FieldID: 0, Name: "embedding", DataType: schemapb.DataType_FloatVector, ExternalField: "vec"},
			{FieldID: 0, Name: "sparse_copy", DataType: schemapb.DataType_SparseFloatVector, ExternalField: "sparse"},
		},
	}
	task := &createCollectionTask{
		Req: &milvuspb.CreateCollectionRequest{
			CollectionName: "target",
			Properties: []*commonpb.KeyValuePair{
				{Key: util.PreserveFieldIdsKey, Value: "false"},
			},
		},
		body: &message.CreateCollectionRequest{
			CollectionSchema: schema,
		},
	}

	err := task.prepareMilvusTableSnapshotSchema(context.Background())
	require.NoError(t, err)

	assert.False(t, task.preserveFieldID)
	require.NoError(t, task.assignFieldAndFunctionID(schema))
	assert.Equal(t, int64(100), schema.GetFields()[0].GetFieldID())
	assert.Equal(t, int64(101), schema.GetFields()[1].GetFieldID())
	assert.Equal(t, int64(102), schema.GetFields()[2].GetFieldID())
}

func TestPrepareMilvusTableSnapshotSchemaSkipsReadWhenFieldIDsPreserved(t *testing.T) {
	mockReadMetadata := mockey.Mock(packed.ReadMilvusTableSnapshotMetadata).
		Return(nil, errors.New("snapshot metadata should not be read")).Build()
	defer mockReadMetadata.UnPatch()

	schema := &schemapb.CollectionSchema{
		Name:           "target",
		ExternalSource: "minio://localhost:9000/bucket/snapshots/100/metadata/200.json",
		ExternalSpec:   `{"format":"milvus-table","extfs":{"access_key_id":"AK","access_key_value":"SK"}}`,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 106, Name: common.VirtualPKFieldName, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "id", DataType: schemapb.DataType_Int64, ExternalField: "pk"},
			{FieldID: 105, Name: "embedding", DataType: schemapb.DataType_FloatVector, ExternalField: "vec"},
		},
	}
	task := &createCollectionTask{
		Req: &milvuspb.CreateCollectionRequest{
			CollectionName: "target",
			Properties: []*commonpb.KeyValuePair{
				{Key: util.PreserveFieldIdsKey, Value: "true"},
			},
		},
		body: &message.CreateCollectionRequest{
			CollectionSchema: schema,
		},
		preserveFieldID: true,
	}

	err := task.prepareMilvusTableSnapshotSchema(context.Background())
	require.NoError(t, err)
	assert.True(t, task.preserveFieldID)
}

func TestPrepareMilvusTableSnapshotSchemaErrors(t *testing.T) {
	baseSchema := func() *schemapb.CollectionSchema {
		return &schemapb.CollectionSchema{
			Name:           "target",
			ExternalSource: "minio://localhost:9000/bucket/snapshots/100/metadata/200.json",
			ExternalSpec:   `{"format":"milvus-table","extfs":{"access_key_id":"AK","access_key_value":"SK"}}`,
			Fields: []*schemapb.FieldSchema{
				{FieldID: 0, Name: "id", DataType: schemapb.DataType_Int64, ExternalField: "pk"},
			},
		}
	}
	baseTask := func(schema *schemapb.CollectionSchema) *createCollectionTask {
		return &createCollectionTask{
			Req: &milvuspb.CreateCollectionRequest{CollectionName: "target"},
			body: &message.CreateCollectionRequest{
				CollectionSchema: schema,
			},
		}
	}

	t.Run("invalid source spec", func(t *testing.T) {
		schema := baseSchema()
		schema.ExternalSource = "file:///tmp/snapshot.json"
		err := baseTask(schema).prepareMilvusTableSnapshotSchema(context.Background())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "external_source is invalid")
	})

	t.Run("empty source is noop", func(t *testing.T) {
		schema := baseSchema()
		schema.ExternalSource = ""
		err := baseTask(schema).prepareMilvusTableSnapshotSchema(context.Background())
		require.NoError(t, err)
	})

	t.Run("non milvus table skips snapshot read", func(t *testing.T) {
		schema := baseSchema()
		schema.ExternalSpec = `{"format":"parquet","extfs":{"anonymous":"true","cloud_provider":"minio"}}`
		err := baseTask(schema).prepareMilvusTableSnapshotSchema(context.Background())
		require.NoError(t, err)
	})

	t.Run("read metadata error", func(t *testing.T) {
		mockReadMetadata := mockey.Mock(packed.ReadMilvusTableSnapshotMetadata).
			Return(nil, errors.New("read failed")).Build()
		defer mockReadMetadata.UnPatch()

		err := baseTask(baseSchema()).prepareMilvusTableSnapshotSchema(context.Background())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "read milvus-table snapshot metadata")
	})

	for _, tc := range []struct {
		name    string
		data    string
		readErr error
		wantErr error
	}{
		{"corrupt metadata", `{`, nil, merr.ErrDataIntegrity},
		{"metadata read timeout", "", context.DeadlineExceeded, context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, parseErr := snapshotio.ParseSnapshotMetadata([]byte(tc.data))
			if tc.readErr != nil {
				parseErr = tc.readErr
			}
			read := mockey.Mock(packed.ReadMilvusTableSnapshotMetadata).Return(nil, parseErr).Build()
			defer read.UnPatch()

			err := baseTask(baseSchema()).prepareMilvusTableSnapshotSchema(context.Background())
			require.ErrorIs(t, err, tc.wantErr)
			assert.Equal(t, merr.Code(tc.wantErr), merr.Status(err).GetCode())
			assert.Equal(t, merr.SystemError, merr.GetErrorType(err))
		})
	}

	t.Run("missing source schema", func(t *testing.T) {
		mockReadMetadata := mockey.Mock(packed.ReadMilvusTableSnapshotMetadata).
			Return(&datapb.SnapshotMetadata{
				Collection: &datapb.CollectionDescription{},
			}, nil).Build()
		defer mockReadMetadata.UnPatch()

		err := baseTask(baseSchema()).prepareMilvusTableSnapshotSchema(context.Background())
		require.Error(t, err)
		assert.Equal(t, merr.Code(merr.ErrParameterInvalid), merr.Code(err))
		assert.Contains(t, err.Error(), "missing collection schema")
	})

	t.Run("external collection snapshot is rejected", func(t *testing.T) {
		mockReadMetadata := mockey.Mock(packed.ReadMilvusTableSnapshotMetadata).
			Return(&datapb.SnapshotMetadata{
				Collection: &datapb.CollectionDescription{
					Schema: &schemapb.CollectionSchema{
						ExternalSource: "s3://bucket/external-source",
						ExternalSpec:   `{"format":"parquet"}`,
						Fields: []*schemapb.FieldSchema{
							{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, ExternalField: "pk_col"},
						},
					},
				},
			}, nil).Build()
		defer mockReadMetadata.UnPatch()

		err := baseTask(baseSchema()).prepareMilvusTableSnapshotSchema(context.Background())
		require.Error(t, err)
		assert.Equal(t, merr.Code(merr.ErrParameterInvalid), merr.Code(err))
		assert.Contains(t, err.Error(), "cannot use an external collection snapshot")
	})

	t.Run("schema mismatch", func(t *testing.T) {
		mockReadMetadata := mockey.Mock(packed.ReadMilvusTableSnapshotMetadata).
			Return(&datapb.SnapshotMetadata{
				Collection: &datapb.CollectionDescription{
					Schema: &schemapb.CollectionSchema{
						Fields: []*schemapb.FieldSchema{
							{FieldID: 100, Name: "pk", DataType: schemapb.DataType_VarChar},
						},
					},
				},
			}, nil).Build()
		defer mockReadMetadata.UnPatch()

		err := baseTask(baseSchema()).prepareMilvusTableSnapshotSchema(context.Background())
		require.Error(t, err)
		assert.Equal(t, merr.Code(merr.ErrParameterInvalid), merr.Code(err))
		assert.Contains(t, err.Error(), "target schema must match source snapshot schema")
	})
}

func Test_createCollectionTask_Prepare(t *testing.T) {
	useStreamingBootstrap(t)
	initStreamingSystemAndCore(t)

	paramtable.Init()
	meta := mockrootcoord.NewIMetaTable(t)
	meta.On("GetDatabaseByName",
		mock.Anything,
		mock.Anything,
		mock.Anything,
	).Return(model.NewDefaultDatabase(nil), nil)
	meta.On("GetAvailableCollectionCount",
		mock.Anything,
		util.DefaultDBID,
	).Return(2, 2, true)
	meta.EXPECT().GetGeneralCount(mock.Anything).Return(0)
	meta.EXPECT().DescribeAlias(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return("", errors.New("not found"))
	lookup := meta.EXPECT().GetCollectionByName(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil, errors.New("not found"))

	paramtable.Get().Save(Params.QuotaConfig.MaxCollectionNum.Key, strconv.Itoa(math.MaxInt64))
	defer paramtable.Get().Reset(Params.QuotaConfig.MaxCollectionNum.Key)

	paramtable.Get().Save(Params.QuotaConfig.MaxCollectionNumPerDB.Key, strconv.Itoa(math.MaxInt64))
	defer paramtable.Get().Reset(Params.QuotaConfig.MaxCollectionNumPerDB.Key)

	t.Run("snapshot restores historical geometry defaults", func(t *testing.T) {
		geometry := func(id int64, name, wkt string) *schemapb.FieldSchema {
			return &schemapb.FieldSchema{
				FieldID: id, Name: name, DataType: schemapb.DataType_Geometry,
				DefaultValue: &schemapb.ValueField{Data: &schemapb.ValueField_StringData{StringData: wkt}},
			}
		}
		schema := &schemapb.CollectionSchema{
			Name: "restored", Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}}},
				geometry(102, "first", "POINT (1 1)"),
				geometry(103, "second", "invalid WKT"),
			},
		}
		for _, preserve := range []bool{false, true} {
			task := &createCollectionTask{
				Req:             &milvuspb.CreateCollectionRequest{CollectionName: schema.Name},
				preserveFieldID: preserve,
				body:            &message.CreateCollectionRequest{CollectionSchema: proto.CloneOf(schema)},
			}
			require.ErrorContains(t, task.prepareSchema(t.Context()), "invalid default value for geometry field")
		}

		core := newTestCore(withValidIDAllocator(), withMeta(meta))
		restore := func(external bool) (*schemapb.CollectionSchema, error) {
			t.Helper()
			encoded, err := proto.Marshal(schema)
			require.NoError(t, err)
			body, cleanup, err := core.PrepareRestoreCollection(t.Context(), &milvuspb.CreateCollectionRequest{
				DbName: "default", CollectionName: schema.Name, Schema: encoded,
			}, nil, external)
			if err != nil {
				return nil, err
			}
			defer cleanup()
			return body.GetCollection().GetCollectionSchema(), nil
		}
		for _, external := range []bool{false, true} {
			restored, err := restore(external)
			require.NoError(t, err)
			require.True(t, proto.Equal(schema.Fields[3], restored.GetFields()[3]))
		}
		schema.Fields[2].TypeParams = []*commonpb.KeyValuePair{{Key: common.MmapEnabledKey, Value: "true"}, {Key: common.MmapEnabledKey, Value: "true"}}
		schema.Fields[3].IndexParams = common.CloneKeyValuePairs(schema.Fields[2].TypeParams)
		require.ErrorContains(t, checkFieldSchema(schema.Fields), "duplicated type param")
		_, err := restore(true)
		require.NoError(t, err)
		schema.Fields[2].TypeParams[1].Value = "false"
		_, err = restore(true)
		require.ErrorContains(t, err, "duplicated type param")
		schema.Fields[2].TypeParams = nil
		require.ErrorContains(t, checkFieldSchema(schema.Fields), "duplicated index param")
		schema.Fields[3].IndexParams[1].Value = "false"
		_, err = restore(true)
		require.ErrorContains(t, err, "duplicated index param")
		schema.Fields[3].IndexParams = nil
		schema.Fields[3].TypeParams = []*commonpb.KeyValuePair{{Key: common.LocalFormatKey, Value: "unknown"}}
		_, err = restore(true)
		require.ErrorContains(t, err, "invalid local_format")
		schema.Fields[3].TypeParams = nil
		schema.Fields[3].DefaultValue = &schemapb.ValueField{Data: &schemapb.ValueField_IntData{IntData: 5}}
		_, err = restore(true)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)

		schema.Fields[3] = &schemapb.FieldSchema{
			FieldID: 103, Name: "trailing_scalar", DataType: schemapb.DataType_Int32, Nullable: true,
			DefaultValue: &schemapb.ValueField{},
		}
		task := &createCollectionTask{
			Req:  &milvuspb.CreateCollectionRequest{CollectionName: schema.Name},
			body: &message.CreateCollectionRequest{CollectionSchema: proto.CloneOf(schema)},
		}
		err = task.prepareSchema(t.Context())
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, "unsupported or empty default value for field trailing_scalar")
		_, err = restore(true)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, "unsupported or empty default value for field trailing_scalar")
	})

	t.Run("failed to assign id", func(t *testing.T) {
		collectionName := funcutil.GenRandomStr()
		field1 := funcutil.GenRandomStr()
		schema := &schemapb.CollectionSchema{
			Name:        collectionName,
			Description: "",
			AutoID:      false,
			Fields: []*schemapb.FieldSchema{
				{Name: field1},
			},
		}
		core := newTestCore(withInvalidIDAllocator(), withMeta(meta))

		task := createCollectionTask{
			Core: core,
			Req: &milvuspb.CreateCollectionRequest{
				Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
				CollectionName: collectionName,
			},
			header: &message.CreateCollectionMessageHeader{},
			body: &message.CreateCollectionRequest{
				CollectionSchema: schema,
			},
		}
		err := task.Prepare(context.Background())
		assert.Error(t, err)
	})

	t.Run("normal case", func(t *testing.T) {
		defer cleanTestEnv()

		collectionName := funcutil.GenRandomStr()
		field1 := funcutil.GenRandomStr()

		ticker := newRocksMqTtSynchronizer()

		core := newTestCore(withValidIDAllocator(), withTtSynchronizer(ticker), withMeta(meta))

		schema := &schemapb.CollectionSchema{
			Name:        collectionName,
			Description: "",
			AutoID:      false,
			Fields: []*schemapb.FieldSchema{
				{
					Name:     field1,
					DataType: schemapb.DataType_Int64,
				},
			},
		}

		task := createCollectionTask{
			Core: core,
			Req: &milvuspb.CreateCollectionRequest{
				Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
				CollectionName: collectionName,
			},
			header: &message.CreateCollectionMessageHeader{},
			body: &message.CreateCollectionRequest{
				CollectionSchema: schema,
			},
		}
		task.Req.ShardsNum = int32(Params.RootCoordCfg.DmlChannelNum.GetAsInt() + 1) // no enough channels.
		err := task.Prepare(context.Background())
		assert.Error(t, err)
		task.Req.ShardsNum = common.DefaultShardsNum
		err = task.Prepare(context.Background())
		require.NoError(t, err)

		// An identical retry of a pre-upgrade collection keeps its relative TLS path.
		const analyzers = `{"default":{"tokenizer":{"type":"grpc","endpoint":"https://localhost:443","tls":{"ca_cert":"legacy-ca.pem"}}}}`
		multi := &commonpb.KeyValuePair{Key: "multi_analyzer_params", Value: `{"analyzers":` + analyzers + `,"by_field":"` + field1 + `"}`}
		field := &schemapb.FieldSchema{Name: field1, DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{
			{Key: "max_length", Value: "100"},
			{Key: "enable_analyzer", Value: "true"},
			multi,
		}}
		task.body.CollectionSchema.Fields[0].DataType = field.DataType
		task.body.CollectionSchema.Fields[0].TypeParams = common.CloneKeyValuePairs(field.TypeParams)
		stored := newCollectionModel(task.header, task.body, 0)
		lookup.Return(stored, nil)
		multi.Value = `{ "by_field": "` + field1 + `", "analyzers": ` + analyzers + ` }`
		task.body = &message.CreateCollectionRequest{CollectionSchema: &schemapb.CollectionSchema{
			Name: collectionName, Fields: []*schemapb.FieldSchema{field},
		}}
		require.ErrorIs(t, task.Prepare(context.Background()), errIgnoredCreateCollection)
		// Enable the named analyzer before checking its previously pinned absolute path.
		task.body.CollectionSchema.Functions = []*schemapb.FunctionSchema{{
			Name: "bm25", Type: schemapb.FunctionType_BM25, InputFieldNames: []string{field1},
		}}
		stored.Functions = model.UnmarshalFunctionModels(task.body.CollectionSchema.Functions)
		stored.Fields[0].TypeParams[2].Value = strings.Replace(multi.Value, "legacy-ca.pem", filepath.Join(Params.TLSAllowedPath.GetValue(), "legacy-ca.pem"), 1)
		require.ErrorIs(t, task.validateIfCollectionExists(context.Background()), errIgnoredCreateCollection)
		// Collection.Equal omits functions; a newly selected input changes admission.
		task.body.CollectionSchema.Functions = []*schemapb.FunctionSchema{{
			Name: "signature", Type: schemapb.FunctionType_MinHash, InputFieldNames: []string{field1},
		}}
		require.ErrorIs(t, task.validateIfCollectionExists(context.Background()), merr.ErrParameterInvalid)
		fn := task.body.CollectionSchema.Functions[0]
		fn.InputFieldIds = []int64{stored.Fields[0].FieldID}
		stored.Functions = model.UnmarshalFunctionModels(task.body.CollectionSchema.Functions)
		require.ErrorIs(t, task.validateIfCollectionExists(context.Background()), errIgnoredCreateCollection)
		fn.InputFieldIds = []int64{stored.Fields[0].FieldID, stored.Fields[0].FieldID}
		require.ErrorIs(t, task.validateIfCollectionExists(context.Background()), merr.ErrParameterInvalid)
		fn.InputFieldIds = []int64{RowIDField}
		require.ErrorIs(t, task.validateIfCollectionExists(context.Background()), merr.ErrParameterInvalid)
	})
}

func TestCreateCollectionTask_Prepare_WithProperty(t *testing.T) {
	useStreamingBootstrap(t)
	initStreamingSystemAndCore(t)

	paramtable.Init()
	meta := mockrootcoord.NewIMetaTable(t)
	t.Run("with db properties", func(t *testing.T) {
		meta.EXPECT().GetDatabaseByName(mock.Anything, mock.Anything, mock.Anything).Return(&model.Database{
			Name: "foo",
			ID:   1,
		}, nil).Twice()
		meta.EXPECT().GetAvailableCollectionCount(mock.Anything, util.DefaultDBID).Return(2, 2, true).Once()
		meta.EXPECT().GetGeneralCount(mock.Anything).Return(0).Once()
		meta.EXPECT().DescribeAlias(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return("", errors.New("not found"))
		meta.EXPECT().GetCollectionByName(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil, errors.New("not found"))
		defer cleanTestEnv()

		collectionName := funcutil.GenRandomStr()
		field1 := funcutil.GenRandomStr()

		ticker := newRocksMqTtSynchronizer()
		core := newTestCore(withValidIDAllocator(), withTtSynchronizer(ticker), withMeta(meta))

		schema := &schemapb.CollectionSchema{
			Name:        collectionName,
			Description: "",
			AutoID:      false,
			Fields: []*schemapb.FieldSchema{
				{
					Name:     field1,
					DataType: schemapb.DataType_Int64,
				},
			},
		}

		task := createCollectionTask{
			Core: core,
			Req: &milvuspb.CreateCollectionRequest{
				Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
				CollectionName: collectionName,
			},
			header: &message.CreateCollectionMessageHeader{},
			body: &message.CreateCollectionRequest{
				CollectionSchema: schema,
			},
		}
		task.Req.ShardsNum = common.DefaultShardsNum
		err := task.Prepare(context.Background())
		require.NoError(t, err)
		assert.Len(t, task.body.CollectionSchema.Properties, 4)
		assert.Equal(t, "100", common.CloneKeyValuePairs(task.body.CollectionSchema.Properties).ToMap()[common.MaxFieldIDKey])
		assert.Equal(t, "false", common.CloneKeyValuePairs(task.body.CollectionSchema.Properties).ToMap()[common.NamespaceShardingEnabledKey])
		assert.Len(t, task.Req.Properties, 3)
	})

	t.Run("reject invalid namespace mode", func(t *testing.T) {
		meta := mockrootcoord.NewIMetaTable(t)
		meta.EXPECT().GetDatabaseByName(mock.Anything, mock.Anything, mock.Anything).Return(&model.Database{
			Name: "foo",
			ID:   1,
		}, nil).Twice()
		meta.EXPECT().GetAvailableCollectionCount(mock.Anything, util.DefaultDBID).Return(2, 2, true).Once()
		meta.EXPECT().GetGeneralCount(mock.Anything).Return(0).Once()
		defer cleanTestEnv()

		collectionName := funcutil.GenRandomStr()
		field1 := funcutil.GenRandomStr()

		ticker := newRocksMqTtSynchronizer()
		core := newTestCore(withValidIDAllocator(), withTtSynchronizer(ticker), withMeta(meta))

		schema := &schemapb.CollectionSchema{
			Name: collectionName,
			Fields: []*schemapb.FieldSchema{
				{Name: field1, DataType: schemapb.DataType_Int64},
			},
		}

		task := createCollectionTask{
			Core: core,
			Req: &milvuspb.CreateCollectionRequest{
				Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
				CollectionName: collectionName,
				ShardsNum:      common.DefaultShardsNum,
				Properties: []*commonpb.KeyValuePair{
					{Key: common.NamespaceModeKey, Value: "invalid"},
				},
			},
			header: &message.CreateCollectionMessageHeader{},
			body: &message.CreateCollectionRequest{
				CollectionSchema: schema,
			},
		}

		err := task.Prepare(context.Background())
		require.Error(t, err)
		assert.Contains(t, err.Error(), "invalid namespace.mode")
	})

	t.Run("persist valid namespace mode", func(t *testing.T) {
		meta := mockrootcoord.NewIMetaTable(t)
		meta.EXPECT().GetDatabaseByName(mock.Anything, mock.Anything, mock.Anything).Return(&model.Database{
			Name: "foo",
			ID:   1,
		}, nil).Twice()
		meta.EXPECT().GetAvailableCollectionCount(mock.Anything, util.DefaultDBID).Return(2, 2, true).Once()
		meta.EXPECT().GetGeneralCount(mock.Anything).Return(0).Once()
		meta.EXPECT().DescribeAlias(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return("", errors.New("not found"))
		meta.EXPECT().GetCollectionByName(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil, errors.New("not found"))
		defer cleanTestEnv()

		collectionName := funcutil.GenRandomStr()
		field1 := funcutil.GenRandomStr()

		ticker := newRocksMqTtSynchronizer()
		core := newTestCore(withValidIDAllocator(), withTtSynchronizer(ticker), withMeta(meta))

		schema := &schemapb.CollectionSchema{
			Name:            collectionName,
			EnableNamespace: true,
			Fields: []*schemapb.FieldSchema{
				{Name: field1, DataType: schemapb.DataType_Int64},
			},
		}

		task := createCollectionTask{
			Core: core,
			Req: &milvuspb.CreateCollectionRequest{
				Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
				CollectionName: collectionName,
				ShardsNum:      common.DefaultShardsNum,
				Properties: []*commonpb.KeyValuePair{
					{Key: common.NamespaceModeKey, Value: common.NamespaceModePartition},
				},
			},
			header: &message.CreateCollectionMessageHeader{},
			body: &message.CreateCollectionRequest{
				CollectionSchema: schema,
			},
		}

		err := task.Prepare(context.Background())
		require.NoError(t, err)
		props := common.CloneKeyValuePairs(task.body.CollectionSchema.Properties).ToMap()
		assert.Equal(t, common.NamespaceModePartition, props[common.NamespaceModeKey])
		assert.NotContains(t, props, common.PartitionKeyIsolationKey)
		for _, field := range task.body.CollectionSchema.GetFields() {
			assert.NotEqual(t, common.NamespaceFieldName, field.GetName())
		}
	})
}

func Test_createCollectionTask_PartitionKey(t *testing.T) {
	useStreamingBootstrap(t)
	initStreamingSystemAndCore(t)

	paramtable.Init()
	defer cleanTestEnv()

	collectionName := funcutil.GenRandomStr()
	field1 := funcutil.GenRandomStr()
	ticker := newRocksMqTtSynchronizer()

	meta := mockrootcoord.NewIMetaTable(t)
	meta.On("GetDatabaseByName",
		mock.Anything,
		mock.Anything,
		mock.Anything,
	).Return(model.NewDefaultDatabase(nil), nil)
	meta.On("GetAvailableCollectionCount",
		mock.Anything,
		util.DefaultDBID,
	).Return(2, 2, true)
	meta.EXPECT().GetGeneralCount(mock.Anything).Return(0)
	meta.EXPECT().DescribeAlias(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return("", errors.New("not found"))
	meta.EXPECT().GetCollectionByName(mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil, errors.New("not found"))

	paramtable.Get().Save(Params.QuotaConfig.MaxCollectionNum.Key, strconv.Itoa(math.MaxInt64))
	defer paramtable.Get().Reset(Params.QuotaConfig.MaxCollectionNum.Key)

	paramtable.Get().Save(Params.QuotaConfig.MaxCollectionNumPerDB.Key, strconv.Itoa(math.MaxInt64))
	defer paramtable.Get().Reset(Params.QuotaConfig.MaxCollectionNumPerDB.Key)

	core := newTestCore(withValidIDAllocator(), withTtSynchronizer(ticker), withMeta(meta))

	partitionKeyField := &schemapb.FieldSchema{
		Name:           field1,
		DataType:       schemapb.DataType_Int64,
		IsPartitionKey: true,
	}

	schema := &schemapb.CollectionSchema{
		Name:        collectionName,
		Description: "",
		AutoID:      false,
		Fields:      []*schemapb.FieldSchema{partitionKeyField},
	}
	task := createCollectionTask{
		Core: core,
		Req: &milvuspb.CreateCollectionRequest{
			Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
			CollectionName: collectionName,
			ShardsNum:      common.DefaultShardsNum,
		},
		header: &message.CreateCollectionMessageHeader{},
		body: &message.CreateCollectionRequest{
			CollectionSchema: schema,
		},
	}

	t.Run("without num partition", func(t *testing.T) {
		task.Req.NumPartitions = 0
		err := task.Prepare(context.Background())
		assert.Error(t, err)
	})

	t.Run("num partition too large", func(t *testing.T) {
		task.Req.NumPartitions = Params.RootCoordCfg.MaxPartitionNum.GetAsInt64() + 1
		err := task.Prepare(context.Background())
		assert.Error(t, err)
	})

	task.Req.NumPartitions = common.DefaultPartitionsWithPartitionKey
	task.body.CollectionSchema = &schemapb.CollectionSchema{
		Name:        collectionName,
		Description: "",
		AutoID:      false,
		Fields:      []*schemapb.FieldSchema{partitionKeyField},
	}

	t.Run("normal case", func(t *testing.T) {
		err := task.Prepare(context.Background())
		assert.NoError(t, err)
	})
}

func TestNamespaceProperty(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	prefix := "TestNamespaceProperty"
	collectionName := prefix + funcutil.GenRandomStr()

	initSchema := func() *schemapb.CollectionSchema {
		return &schemapb.CollectionSchema{
			Name: collectionName,
			Fields: []*schemapb.FieldSchema{
				{
					FieldID:      100,
					Name:         "field1",
					DataType:     schemapb.DataType_Int64,
					IsPrimaryKey: true,
				},
				{
					FieldID:  101,
					Name:     "vector",
					DataType: schemapb.DataType_FloatVector,
					TypeParams: []*commonpb.KeyValuePair{
						{
							Key:   common.DimKey,
							Value: strconv.Itoa(1024),
						},
					},
				},
			},
			EnableNamespace: true,
		}
	}
	hasNamespaceField := func(schema *schemapb.CollectionSchema) bool {
		for _, f := range schema.Fields {
			if f.Name == common.NamespaceFieldName {
				return true
			}
		}
		return false
	}

	t.Run("test namespace enabled", func(t *testing.T) {
		schema := initSchema()
		task := &createCollectionTask{
			Req: &milvuspb.CreateCollectionRequest{
				CollectionName: collectionName,
			},
			header: &message.CreateCollectionMessageHeader{},
			body: &message.CreateCollectionRequest{
				CollectionSchema: schema,
			},
		}

		err := task.handleNamespaceField(ctx, schema)
		assert.NoError(t, err)
		assert.True(t, hasNamespaceField(schema))
	})

	t.Run("test namespace partition mode", func(t *testing.T) {
		schema := initSchema()
		task := &createCollectionTask{
			Req: &milvuspb.CreateCollectionRequest{
				CollectionName: collectionName,
				Properties: []*commonpb.KeyValuePair{
					{Key: common.NamespaceModeKey, Value: common.NamespaceModePartition},
				},
			},
			header: &message.CreateCollectionMessageHeader{},
			body: &message.CreateCollectionRequest{
				CollectionSchema: schema,
			},
		}

		err := task.handleNamespaceField(ctx, schema)
		assert.NoError(t, err)
		assert.False(t, hasNamespaceField(schema))
		assert.False(t, hasIsolationProperty(task.Req.Properties...))
	})

	t.Run("test namespace disabled with isolation and partition key", func(t *testing.T) {
		schema := initSchema()
		schema.EnableNamespace = false
		schema.Fields = append(schema.Fields, &schemapb.FieldSchema{
			FieldID:        102,
			Name:           "field2",
			DataType:       schemapb.DataType_Int64,
			IsPartitionKey: true,
		})

		task := &createCollectionTask{
			Req: &milvuspb.CreateCollectionRequest{
				CollectionName: collectionName,
				Properties: []*commonpb.KeyValuePair{
					{
						Key:   common.PartitionKeyIsolationKey,
						Value: "true",
					},
				},
			},
			header: &message.CreateCollectionMessageHeader{},
			body: &message.CreateCollectionRequest{
				CollectionSchema: schema,
			},
		}

		err := task.handleNamespaceField(ctx, schema)
		assert.NoError(t, err)
		assert.False(t, hasNamespaceField(schema))
	})

	t.Run("test namespace enabled with isolation", func(t *testing.T) {
		schema := initSchema()

		task := &createCollectionTask{
			Req: &milvuspb.CreateCollectionRequest{
				CollectionName: collectionName,
				Properties: []*commonpb.KeyValuePair{
					{
						Key:   common.PartitionKeyIsolationKey,
						Value: "true",
					},
				},
			},
			header: &message.CreateCollectionMessageHeader{},
			body: &message.CreateCollectionRequest{
				CollectionSchema: schema,
			},
		}

		err := task.handleNamespaceField(ctx, schema)
		assert.NoError(t, err)
		assert.True(t, hasNamespaceField(schema))
	})

	t.Run("test namespace enabled with partition key", func(t *testing.T) {
		schema := initSchema()
		schema.Fields = append(schema.Fields, &schemapb.FieldSchema{
			FieldID:        102,
			Name:           "field2",
			DataType:       schemapb.DataType_Int64,
			IsPartitionKey: true,
		})

		task := &createCollectionTask{
			Req: &milvuspb.CreateCollectionRequest{
				CollectionName: collectionName,
			},
			header: &message.CreateCollectionMessageHeader{},
			body: &message.CreateCollectionRequest{
				CollectionSchema: schema,
			},
		}

		err := task.handleNamespaceField(ctx, schema)
		assert.Error(t, err)
	})

	t.Run("test namespace partition mode", func(t *testing.T) {
		schema := initSchema()
		task := &createCollectionTask{
			Req: &milvuspb.CreateCollectionRequest{
				CollectionName: collectionName,
				Properties: []*commonpb.KeyValuePair{
					{Key: common.NamespaceModeKey, Value: common.NamespaceModePartition},
				},
			},
			header: &message.CreateCollectionMessageHeader{},
			body: &message.CreateCollectionRequest{
				CollectionSchema: schema,
			},
		}

		err := task.handleNamespaceField(ctx, schema)
		assert.NoError(t, err)
		assert.False(t, hasNamespaceField(schema))
		assert.False(t, hasIsolationProperty(task.Req.Properties...))
	})

	t.Run("test namespace enabled with external collection", func(t *testing.T) {
		// ExternalField mapping is enough to mark this fixture as external.
		schema := &schemapb.CollectionSchema{
			Name:            collectionName,
			ExternalSource:  "s3://bucket/path",
			ExternalSpec:    `{"format":"parquet"}`,
			EnableNamespace: true,
			Fields: []*schemapb.FieldSchema{
				{
					FieldID:       100,
					Name:          "text",
					DataType:      schemapb.DataType_VarChar,
					ExternalField: "text_col",
					TypeParams: []*commonpb.KeyValuePair{
						{Key: common.MaxLengthKey, Value: "256"},
					},
				},
				{
					FieldID:       101,
					Name:          "vector",
					DataType:      schemapb.DataType_FloatVector,
					ExternalField: "vector_col",
					TypeParams: []*commonpb.KeyValuePair{
						{Key: common.DimKey, Value: "1024"},
					},
				},
			},
		}

		task := &createCollectionTask{
			Req: &milvuspb.CreateCollectionRequest{
				CollectionName: collectionName,
			},
			header: &message.CreateCollectionMessageHeader{},
			body: &message.CreateCollectionRequest{
				CollectionSchema: schema,
			},
		}

		err := task.handleNamespaceField(ctx, schema)
		assert.Error(t, err)
	})
}

func Test_validateMultiAnalyzerParams(t *testing.T) {
	createTestCollectionSchema := func(fields []*schemapb.FieldSchema) *schemapb.CollectionSchema {
		return &schemapb.CollectionSchema{
			Name:   "test_collection",
			Fields: fields,
		}
	}

	createTestFieldSchema := func(name string, dataType schemapb.DataType) *schemapb.FieldSchema {
		return &schemapb.FieldSchema{
			Name:     name,
			DataType: dataType,
		}
	}

	t.Run("invalid json params", func(t *testing.T) {
		coll := createTestCollectionSchema([]*schemapb.FieldSchema{})
		fieldSchema := createTestFieldSchema("test_field", schemapb.DataType_VarChar)
		infos := make([]*querypb.AnalyzerInfo, 0)

		err := validateMultiAnalyzerParams("invalid json", coll, fieldSchema, &infos)
		assert.Error(t, err)
	})

	t.Run("missing by_field", func(t *testing.T) {
		coll := createTestCollectionSchema([]*schemapb.FieldSchema{})
		fieldSchema := createTestFieldSchema("test_field", schemapb.DataType_VarChar)
		infos := make([]*querypb.AnalyzerInfo, 0)

		params := `{"analyzers": {"default": {}}}`
		err := validateMultiAnalyzerParams(params, coll, fieldSchema, &infos)
		assert.Error(t, err)
	})

	t.Run("by_field not string", func(t *testing.T) {
		coll := createTestCollectionSchema([]*schemapb.FieldSchema{})
		fieldSchema := createTestFieldSchema("test_field", schemapb.DataType_VarChar)
		infos := make([]*querypb.AnalyzerInfo, 0)

		params := `{"by_field": 123, "analyzers": {"default": {}}}`
		err := validateMultiAnalyzerParams(params, coll, fieldSchema, &infos)
		assert.Error(t, err)
	})

	t.Run("by_field references non-existent field", func(t *testing.T) {
		coll := createTestCollectionSchema([]*schemapb.FieldSchema{
			createTestFieldSchema("existing_field", schemapb.DataType_VarChar),
		})
		fieldSchema := createTestFieldSchema("test_field", schemapb.DataType_VarChar)
		infos := make([]*querypb.AnalyzerInfo, 0)

		params := `{"by_field": "non_existent_field", "analyzers": {"default": {}}}`
		err := validateMultiAnalyzerParams(params, coll, fieldSchema, &infos)
		assert.Error(t, err)
	})

	t.Run("by_field references non-string field", func(t *testing.T) {
		coll := createTestCollectionSchema([]*schemapb.FieldSchema{
			createTestFieldSchema("int_field", schemapb.DataType_Int64),
		})
		fieldSchema := createTestFieldSchema("test_field", schemapb.DataType_VarChar)
		infos := make([]*querypb.AnalyzerInfo, 0)

		params := `{"by_field": "int_field", "analyzers": {"default": {}}}`
		err := validateMultiAnalyzerParams(params, coll, fieldSchema, &infos)
		assert.Error(t, err)
	})

	t.Run("invalid alias format", func(t *testing.T) {
		coll := createTestCollectionSchema([]*schemapb.FieldSchema{
			createTestFieldSchema("string_field", schemapb.DataType_VarChar),
		})
		fieldSchema := createTestFieldSchema("test_field", schemapb.DataType_VarChar)
		infos := make([]*querypb.AnalyzerInfo, 0)

		params := `{"by_field": "string_field", "alias": "invalid_alias", "analyzers": {"default": {}}}`
		err := validateMultiAnalyzerParams(params, coll, fieldSchema, &infos)
		assert.Error(t, err)
	})

	t.Run("missing analyzers", func(t *testing.T) {
		coll := createTestCollectionSchema([]*schemapb.FieldSchema{
			createTestFieldSchema("string_field", schemapb.DataType_VarChar),
		})
		fieldSchema := createTestFieldSchema("test_field", schemapb.DataType_VarChar)
		infos := make([]*querypb.AnalyzerInfo, 0)

		params := `{"by_field": "string_field"}`
		err := validateMultiAnalyzerParams(params, coll, fieldSchema, &infos)
		assert.Error(t, err)
	})

	t.Run("invalid analyzers format", func(t *testing.T) {
		coll := createTestCollectionSchema([]*schemapb.FieldSchema{
			createTestFieldSchema("string_field", schemapb.DataType_VarChar),
		})
		fieldSchema := createTestFieldSchema("test_field", schemapb.DataType_VarChar)
		infos := make([]*querypb.AnalyzerInfo, 0)

		params := `{"by_field": "string_field", "analyzers": "invalid_analyzers"}`
		err := validateMultiAnalyzerParams(params, coll, fieldSchema, &infos)
		assert.Error(t, err)
	})

	t.Run("missing default analyzer", func(t *testing.T) {
		coll := createTestCollectionSchema([]*schemapb.FieldSchema{
			createTestFieldSchema("string_field", schemapb.DataType_VarChar),
		})
		fieldSchema := createTestFieldSchema("test_field", schemapb.DataType_VarChar)
		infos := make([]*querypb.AnalyzerInfo, 0)

		params := `{"by_field": "string_field", "analyzers": {"custom": {}}}`
		err := validateMultiAnalyzerParams(params, coll, fieldSchema, &infos)
		assert.Error(t, err)
	})

	t.Run("valid params", func(t *testing.T) {
		coll := createTestCollectionSchema([]*schemapb.FieldSchema{
			createTestFieldSchema("string_field", schemapb.DataType_VarChar),
		})
		fieldSchema := createTestFieldSchema("test_field", schemapb.DataType_VarChar)
		infos := make([]*querypb.AnalyzerInfo, 0)

		params := `{
			"by_field": "string_field",
			"alias": {"en": "english", "zh": "chinese"},
			"analyzers": {
				"default": {"type": "standard"},
				"english": {"type": "english"},
				"chinese": {"type": "chinese"}
			}
		}`
		err := validateMultiAnalyzerParams(params, coll, fieldSchema, &infos)
		assert.NoError(t, err)
		assert.Len(t, infos, 3)

		analyzerNames := make(map[string]bool)
		for _, info := range infos {
			assert.Equal(t, "test_field", info.Field)
			analyzerNames[info.Name] = true
		}
		assert.True(t, analyzerNames["default"])
		assert.True(t, analyzerNames["english"])
		assert.True(t, analyzerNames["chinese"])
	})

	t.Run("valid params with minimal config", func(t *testing.T) {
		coll := createTestCollectionSchema([]*schemapb.FieldSchema{
			createTestFieldSchema("string_field", schemapb.DataType_VarChar),
		})
		fieldSchema := createTestFieldSchema("test_field", schemapb.DataType_VarChar)
		infos := make([]*querypb.AnalyzerInfo, 0)

		params := `{
			"by_field": "string_field",
			"analyzers": {"default": {"type": "standard"}}
		}`
		err := validateMultiAnalyzerParams(params, coll, fieldSchema, &infos)
		assert.NoError(t, err)
		assert.Len(t, infos, 1)
		assert.Equal(t, "default", infos[0].Name)
		assert.Equal(t, "test_field", infos[0].Field)
		assert.Equal(t, `{"type": "standard"}`, infos[0].Params)
	})
}

func Test_validateAnalyzer(t *testing.T) {
	createTestCollectionSchemaWithBM25 := func(fields []*schemapb.FieldSchema, inputFieldName string) *schemapb.CollectionSchema {
		return &schemapb.CollectionSchema{
			Name:   "test_collection",
			Fields: fields,
			Functions: []*schemapb.FunctionSchema{
				{
					Name:             "bm25_func",
					Type:             schemapb.FunctionType_BM25,
					InputFieldNames:  []string{inputFieldName},
					OutputFieldNames: []string{"bm25_output"},
				},
			},
		}
	}

	createTestFieldSchema := func(name string, dataType schemapb.DataType, typeParams []*commonpb.KeyValuePair) *schemapb.FieldSchema {
		return &schemapb.FieldSchema{
			Name:       name,
			DataType:   dataType,
			TypeParams: typeParams,
		}
	}

	t.Run("field without enable_match and not BM25 input", func(t *testing.T) {
		fieldSchema := createTestFieldSchema("text_field", schemapb.DataType_VarChar, []*commonpb.KeyValuePair{
			{Key: common.MaxLengthKey, Value: "100"},
		})
		collSchema := createTestCollectionSchemaWithBM25([]*schemapb.FieldSchema{fieldSchema}, "invalid_field")
		infos := make([]*querypb.AnalyzerInfo, 0)

		err := validateAnalyzer(collSchema, fieldSchema, &infos)
		assert.NoError(t, err)
		assert.Len(t, infos, 0)
	})

	t.Run("field with analyzer params but analyzer disabled", func(t *testing.T) {
		fieldSchema := createTestFieldSchema("text_field", schemapb.DataType_VarChar, []*commonpb.KeyValuePair{
			{Key: common.MaxLengthKey, Value: "100"},
			{Key: common.AnalyzerParamKey, Value: `{"type": "standard"}`},
		})
		collSchema := createTestCollectionSchemaWithBM25([]*schemapb.FieldSchema{fieldSchema}, "invalid_field")
		infos := make([]*querypb.AnalyzerInfo, 0)

		err := validateAnalyzer(collSchema, fieldSchema, &infos)
		assert.NoError(t, err)
		assert.Empty(t, infos)
	})

	t.Run("field with enable_match but no enable_analyzer", func(t *testing.T) {
		fieldSchema := createTestFieldSchema("text_field", schemapb.DataType_VarChar, []*commonpb.KeyValuePair{
			{Key: common.MaxLengthKey, Value: "100"},
			{Key: "enable_match", Value: "true"},
		})
		collSchema := createTestCollectionSchemaWithBM25([]*schemapb.FieldSchema{fieldSchema}, "text_field")
		infos := make([]*querypb.AnalyzerInfo, 0)

		err := validateAnalyzer(collSchema, fieldSchema, &infos)
		assert.Error(t, err)
	})

	t.Run("field with enable_match and enable_analyzer", func(t *testing.T) {
		fieldSchema := createTestFieldSchema("text_field", schemapb.DataType_VarChar, []*commonpb.KeyValuePair{
			{Key: common.MaxLengthKey, Value: "100"},
			{Key: "enable_match", Value: "true"},
			{Key: "enable_analyzer", Value: "true"},
			{Key: "analyzer_params", Value: "{\"type\": \"standard\"}"},
		})
		collSchema := createTestCollectionSchemaWithBM25([]*schemapb.FieldSchema{fieldSchema}, "text_field")
		infos := make([]*querypb.AnalyzerInfo, 0)

		err := validateAnalyzer(collSchema, fieldSchema, &infos)
		assert.NoError(t, err)
		assert.Len(t, infos, 1)
		assert.Equal(t, "text_field", infos[0].Field)
		assert.Equal(t, "{\"type\": \"standard\"}", infos[0].Params)
	})

	t.Run("field with multi analyzer and enable_match", func(t *testing.T) {
		fieldSchema := createTestFieldSchema("text_field", schemapb.DataType_VarChar, []*commonpb.KeyValuePair{
			{Key: common.MaxLengthKey, Value: "100"},
			{Key: "enable_match", Value: "true"},
			{Key: "enable_analyzer", Value: "true"},
			{Key: "multi_analyzer_params", Value: `{"by_field": "lang", "analyzers": {"default": "{}"}}`},
		})
		collSchema := createTestCollectionSchemaWithBM25([]*schemapb.FieldSchema{
			fieldSchema,
			createTestFieldSchema("lang", schemapb.DataType_VarChar, []*commonpb.KeyValuePair{
				{Key: common.MaxLengthKey, Value: "10"},
			}),
		}, "text_field")
		infos := make([]*querypb.AnalyzerInfo, 0)

		err := validateAnalyzer(collSchema, fieldSchema, &infos)
		assert.Error(t, err)
	})

	t.Run("field with multi analyzer and analyzer_params", func(t *testing.T) {
		fieldSchema := createTestFieldSchema("text_field", schemapb.DataType_VarChar, []*commonpb.KeyValuePair{
			{Key: common.MaxLengthKey, Value: "100"},
			{Key: "enable_analyzer", Value: "true"},
			{Key: "multi_analyzer_params", Value: `{"by_field": "lang", "analyzers": {"default": "{}"}}`},
			{Key: "analyzer_params", Value: `{"type": "standard"}`},
		})
		collSchema := createTestCollectionSchemaWithBM25([]*schemapb.FieldSchema{
			fieldSchema,
			createTestFieldSchema("lang", schemapb.DataType_VarChar, []*commonpb.KeyValuePair{
				{Key: common.MaxLengthKey, Value: "10"},
			}),
		}, "text_field")
		infos := make([]*querypb.AnalyzerInfo, 0)

		err := validateAnalyzer(collSchema, fieldSchema, &infos)
		assert.Error(t, err)
	})

	t.Run("field with valid multi analyzer", func(t *testing.T) {
		// Create a field with valid multi analyzer
		fieldSchema := createTestFieldSchema("text_field", schemapb.DataType_VarChar, []*commonpb.KeyValuePair{
			{Key: common.MaxLengthKey, Value: "100"},
			{Key: "enable_analyzer", Value: "true"},
			{Key: "multi_analyzer_params", Value: `{
				"by_field": "lang",
				"analyzers": {
					"default": {"type": "standard"},
					"english": {"type": "english"}
				}
			}`},
		})
		collSchema := createTestCollectionSchemaWithBM25([]*schemapb.FieldSchema{
			fieldSchema,
			createTestFieldSchema("lang", schemapb.DataType_VarChar, []*commonpb.KeyValuePair{
				{Key: common.MaxLengthKey, Value: "10"},
			}),
		}, "text_field")
		infos := make([]*querypb.AnalyzerInfo, 0)

		err := validateAnalyzer(collSchema, fieldSchema, &infos)
		assert.NoError(t, err)
		assert.Len(t, infos, 2)

		// Verify analyzer info content
		analyzerNames := make(map[string]bool)
		for _, info := range infos {
			assert.Equal(t, "text_field", info.Field)
			analyzerNames[info.Name] = true
		}
		assert.True(t, analyzerNames["default"])
		assert.True(t, analyzerNames["english"])
	})

	t.Run("field with invalid multi analyzer params", func(t *testing.T) {
		// Create a field with invalid multi analyzer params
		fieldSchema := createTestFieldSchema("text_field", schemapb.DataType_VarChar, []*commonpb.KeyValuePair{
			{Key: common.MaxLengthKey, Value: "100"},
			{Key: "enable_analyzer", Value: "true"},
			{Key: "multi_analyzer_params", Value: `{"by_field": "non_existent_field", "analyzers": {"default": "{}"}}`},
		})
		collSchema := createTestCollectionSchemaWithBM25([]*schemapb.FieldSchema{fieldSchema}, "text_field")
		infos := make([]*querypb.AnalyzerInfo, 0)

		err := validateAnalyzer(collSchema, fieldSchema, &infos)
		assert.Error(t, err)
	})

	t.Run("field with enable_analyzer and analyzer_params", func(t *testing.T) {
		fieldSchema := createTestFieldSchema("text_field", schemapb.DataType_VarChar, []*commonpb.KeyValuePair{
			{Key: common.MaxLengthKey, Value: "100"},
			{Key: "enable_analyzer", Value: "true"},
			{Key: "analyzer_params", Value: `{"type": "standard"}`},
		})
		collSchema := createTestCollectionSchemaWithBM25([]*schemapb.FieldSchema{fieldSchema}, "text_field")
		infos := make([]*querypb.AnalyzerInfo, 0)

		err := validateAnalyzer(collSchema, fieldSchema, &infos)
		require.NoError(t, err)
		require.Len(t, infos, 1)
		assert.Equal(t, "text_field", infos[0].Field)
		assert.Equal(t, "", infos[0].Name) // Regular analyzer has no name
		assert.Equal(t, `{"type": "standard"}`, infos[0].Params)
	})

	t.Run("field with enable_analyzer but no analyzer_params", func(t *testing.T) {
		// Create a field with enable_analyzer but no analyzer_params (uses default analyzer)
		fieldSchema := createTestFieldSchema("text_field", schemapb.DataType_VarChar, []*commonpb.KeyValuePair{
			{Key: common.MaxLengthKey, Value: "100"},
			{Key: "enable_match", Value: "true"},
			{Key: "enable_analyzer", Value: "true"},
		})
		collSchema := createTestCollectionSchemaWithBM25([]*schemapb.FieldSchema{fieldSchema}, "text_field")
		infos := make([]*querypb.AnalyzerInfo, 0)

		err := validateAnalyzer(collSchema, fieldSchema, &infos)
		assert.NoError(t, err)
		assert.Len(t, infos, 0) // No analyzer_params, uses default analyzer
	})
}

func TestCheckFieldSchemaAllowsAnalyzerParamsWithoutEnableAnalyzer(t *testing.T) {
	err := checkFieldSchema([]*schemapb.FieldSchema{
		{
			Name:     "text_field",
			DataType: schemapb.DataType_VarChar,
			TypeParams: []*commonpb.KeyValuePair{
				{Key: common.MaxLengthKey, Value: "100"},
				{Key: common.AnalyzerParamKey, Value: `{"tokenizer":"standard"}`},
			},
		},
	})
	require.NoError(t, err)
}

func TestValidateIfCollectionExistsIgnoresInternalStructMarkers(t *testing.T) {
	ctx := context.Background()
	makeSchema := func(extraParams ...*commonpb.KeyValuePair) *schemapb.CollectionSchema {
		typeParams := []*commonpb.KeyValuePair{
			{Key: common.MaxCapacityKey, Value: "4"},
			{Key: common.MaxLengthKey, Value: "16"},
		}
		typeParams = append(typeParams, extraParams...)
		return &schemapb.CollectionSchema{
			Name:       "struct_idempotent",
			Properties: []*commonpb.KeyValuePair{{Key: common.ConsistencyLevel, Value: "Strong"}},
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}}},
			},
			StructArrayFields: []*schemapb.StructArrayFieldSchema{{
				FieldID: 102,
				Name:    "s",
				Fields: []*schemapb.FieldSchema{{
					FieldID:     103,
					Name:        "s[tag]",
					DataType:    schemapb.DataType_Array,
					ElementType: schemapb.DataType_VarChar,
					TypeParams:  typeParams,
				}},
			}},
		}
	}

	alias := mockey.Mock((*MetaTable).DescribeAlias).Return("", merr.ErrCollectionNotFound).Build()
	defer alias.UnPatch()

	for _, tc := range []struct {
		name           string
		existingParams []*commonpb.KeyValuePair
		retryParams    []*commonpb.KeyValuePair
		wantErr        error
	}{
		{
			name:    "pre-upgrade plain unmarked matches post-upgrade unmarked",
			wantErr: errIgnoredCreateCollection,
		},
		{
			name: "pre-upgrade analyzer-enabled unmarked matches post-upgrade marked",
			existingParams: []*commonpb.KeyValuePair{
				{Key: common.EnableAnalyzerKey, Value: "true"},
			},
			retryParams: []*commonpb.KeyValuePair{
				{Key: common.EnableAnalyzerKey, Value: "true"},
				{Key: common.ArrayTextMatchKey, Value: "true"},
			},
			wantErr: errIgnoredCreateCollection,
		},
		{
			name: "pre-upgrade marked matches unmarked comparison",
			existingParams: []*commonpb.KeyValuePair{
				{Key: common.EnableAnalyzerKey, Value: "true"},
				{Key: common.ArrayTextMatchKey, Value: "true"},
			},
			retryParams: []*commonpb.KeyValuePair{
				{Key: common.EnableAnalyzerKey, Value: "true"},
			},
			wantErr: errIgnoredCreateCollection,
		},
		{
			name: "different user text option still fails",
			retryParams: []*commonpb.KeyValuePair{
				{Key: common.EnableAnalyzerKey, Value: "true"},
				{Key: common.ArrayTextMatchKey, Value: "true"},
			},
			wantErr: merr.ErrParameterInvalid,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			header := &message.CreateCollectionMessageHeader{DbId: 1, CollectionId: 2}
			existing := newCollectionModel(header, &message.CreateCollectionRequest{
				CollectionSchema: makeSchema(tc.existingParams...),
			}, 0)
			read := mockey.Mock((*MetaTable).GetCollectionByName).Return(existing, nil).Build()
			defer read.UnPatch()

			candidateBody := &message.CreateCollectionRequest{
				CollectionSchema: makeSchema(tc.retryParams...),
			}
			task := &createCollectionTask{
				Core:   &Core{meta: &MetaTable{}},
				Req:    &milvuspb.CreateCollectionRequest{CollectionName: "struct_idempotent"},
				header: header,
				body:   candidateBody,
			}
			require.ErrorIs(t, task.validateIfCollectionExists(ctx), tc.wantErr)
			if len(tc.existingParams) == 0 {
				require.Len(t, existing.StructArrayFields[0].Fields[0].TypeParams, 2, "existing metadata model must not be mutated")
			}
		})
	}
}

func Test_appendConsistecyLevel(t *testing.T) {
	task := &createCollectionTask{
		Req: &milvuspb.CreateCollectionRequest{
			CollectionName: "test_collection",
			Properties: []*commonpb.KeyValuePair{
				{Key: common.ConsistencyLevel, Value: "Strong"},
			},
		},
	}
	task.appendConsistecyLevel()
	require.Len(t, task.Req.Properties, 1)
	assert.Equal(t, common.ConsistencyLevel, task.Req.Properties[0].Key)
	ok, consistencyLevel := getConsistencyLevel(task.Req.Properties...)
	assert.True(t, ok)
	assert.Equal(t, commonpb.ConsistencyLevel_Strong, consistencyLevel)

	task.Req.ConsistencyLevel = commonpb.ConsistencyLevel_Session
	task.appendConsistecyLevel()
	require.Len(t, task.Req.Properties, 1)
	assert.Equal(t, common.ConsistencyLevel, task.Req.Properties[0].Key)
	ok, consistencyLevel = getConsistencyLevel(task.Req.Properties...)
	assert.True(t, ok)
	assert.Equal(t, commonpb.ConsistencyLevel_Strong, consistencyLevel)

	task.Req.Properties = nil
	task.appendConsistecyLevel()
	require.Len(t, task.Req.Properties, 1)
	assert.Equal(t, common.ConsistencyLevel, task.Req.Properties[0].Key)
	ok, consistencyLevel = getConsistencyLevel(task.Req.Properties...)
	assert.True(t, ok)
	assert.Equal(t, commonpb.ConsistencyLevel_Session, consistencyLevel)

	task.Req.Properties = []*commonpb.KeyValuePair{
		{Key: common.ConsistencyLevel, Value: "1020203"},
	}
	task.appendConsistecyLevel()
	require.Len(t, task.Req.Properties, 1)
	assert.Equal(t, common.ConsistencyLevel, task.Req.Properties[0].Key)
	ok, consistencyLevel = getConsistencyLevel(task.Req.Properties...)
	assert.True(t, ok)
	assert.Equal(t, commonpb.ConsistencyLevel_Session, consistencyLevel)

	consistencyLevel, properties := mustConsumeConsistencyLevel(task.Req.Properties)
	assert.Equal(t, commonpb.ConsistencyLevel_Session, consistencyLevel)
	assert.Len(t, properties, 0)
}

// The direct RootCoord path never went through validator.ValidateFunction:
// prepareSchema only validated fields and assigned IDs, so a client hitting
// RootCoord directly could persist a MinHash schema the proxy path rejects.
// prepareSchema is the real create path — these cases must fail there, not
// only in the validator helper.
func Test_createCollectionTask_prepareSchema_validatesFunctions(t *testing.T) {
	buildTask := func(numHashes string) createCollectionTask {
		collectionName := funcutil.GenRandomStr()
		schema := &schemapb.CollectionSchema{
			Name: collectionName,
			Fields: []*schemapb.FieldSchema{
				{Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{Name: "text", DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{
					{Key: common.MaxLengthKey, Value: "128"},
				}},
				{Name: "hash", DataType: schemapb.DataType_BinaryVector, IsFunctionOutput: true, TypeParams: []*commonpb.KeyValuePair{
					{Key: common.DimKey, Value: "32"},
				}},
			},
			Functions: []*schemapb.FunctionSchema{{
				Name: "minhash", Type: schemapb.FunctionType_MinHash,
				InputFieldNames: []string{"text"}, OutputFieldNames: []string{"hash"},
				Params: []*commonpb.KeyValuePair{{Key: "num_hashes", Value: numHashes}},
			}},
		}
		return createCollectionTask{
			Req: &milvuspb.CreateCollectionRequest{
				Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
				CollectionName: collectionName,
			},
			body: &message.CreateCollectionRequest{
				CollectionSchema: schema,
			},
		}
	}

	t.Run("overflowing num_hashes rejected", func(t *testing.T) {
		// (2^59+1)*32 wraps around int64 to 32; a multiply-based check passes
		// and the runner then attempts an impossibly large permutation alloc.
		task := buildTask("576460752303423489")
		err := task.prepareSchema(context.TODO())
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.ErrorContains(t, err, "does not match expected dim")
	})

	t.Run("valid minhash accepted", func(t *testing.T) {
		task := buildTask("1")
		err := task.prepareSchema(context.TODO())
		assert.NoError(t, err)
	})
}

// External collections go through the direct-path function validation like any
// other schema; only the one resolution-sensitive rule (nullable input) exempts
// externally-mapped fields at the rule level, because their nullability is
// inferred from the external source (a nullable TextEmbedding input resolved
// from parquet, as the go-sdk e2e creates) rather than declared by the user.
// Structural checks — e.g. the MinHash dim/num_hashes relation — stay
// authoritative for external schemas too.
func Test_createCollectionTask_prepareSchema_validatesExternalFunctions(t *testing.T) {
	buildTask := func(schema *schemapb.CollectionSchema) createCollectionTask {
		return createCollectionTask{
			Req: &milvuspb.CreateCollectionRequest{
				Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
				CollectionName: schema.GetName(),
			},
			body: &message.CreateCollectionRequest{
				CollectionSchema: schema,
			},
		}
	}

	t.Run("nullable externally-mapped input accepted", func(t *testing.T) {
		task := buildTask(&schemapb.CollectionSchema{
			Name: funcutil.GenRandomStr(),
			Fields: []*schemapb.FieldSchema{
				{Name: "pk", DataType: schemapb.DataType_Int64, ExternalField: "pk"},
				{Name: "doc", DataType: schemapb.DataType_VarChar, Nullable: true, ExternalField: "doc", TypeParams: []*commonpb.KeyValuePair{
					{Key: common.MaxLengthKey, Value: "1024"},
				}},
				{Name: "dense", DataType: schemapb.DataType_FloatVector, IsFunctionOutput: true, TypeParams: []*commonpb.KeyValuePair{
					{Key: common.DimKey, Value: "8"},
				}},
			},
			Functions: []*schemapb.FunctionSchema{{
				Name: "tei_fn", Type: schemapb.FunctionType_TextEmbedding,
				InputFieldNames: []string{"doc"}, OutputFieldNames: []string{"dense"},
				Params: []*commonpb.KeyValuePair{{Key: "provider", Value: "TEI"}},
			}},
		})
		err := task.prepareSchema(context.TODO())
		assert.NoError(t, err)
	})

	t.Run("overflowing minhash num_hashes rejected on external too", func(t *testing.T) {
		// (2^59+1)*32 wraps around int64 to 32; before the rule-level exemption
		// the whole ValidateFunction call was skipped for external schemas, so
		// this impossible MinHash persisted through the direct RootCoord path.
		task := buildTask(&schemapb.CollectionSchema{
			Name: funcutil.GenRandomStr(),
			Fields: []*schemapb.FieldSchema{
				{Name: "pk", DataType: schemapb.DataType_Int64, ExternalField: "pk"},
				{Name: "text", DataType: schemapb.DataType_VarChar, ExternalField: "text", TypeParams: []*commonpb.KeyValuePair{
					{Key: common.MaxLengthKey, Value: "128"},
				}},
				{Name: "hash", DataType: schemapb.DataType_BinaryVector, IsFunctionOutput: true, TypeParams: []*commonpb.KeyValuePair{
					{Key: common.DimKey, Value: "32"},
				}},
			},
			Functions: []*schemapb.FunctionSchema{{
				Name: "minhash", Type: schemapb.FunctionType_MinHash,
				InputFieldNames: []string{"text"}, OutputFieldNames: []string{"hash"},
				Params: []*commonpb.KeyValuePair{{Key: "num_hashes", Value: "576460752303423489"}},
			}},
		})
		err := task.prepareSchema(context.TODO())
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.ErrorContains(t, err, "does not match expected dim")
	})
}

// A stored struct sub-field may carry enable_match or enable_analyzer: earlier
// versions accepted them. Restoring such a collection from a snapshot
// (preserveFieldID) must succeed. A new match-enabled field requires an analyzer.
func Test_createCollectionTask_prepareSchema_structSubFieldTextMatch(t *testing.T) {
	buildTask := func(key string, preserveFieldID bool) createCollectionTask {
		collectionName := funcutil.GenRandomStr()
		schema := &schemapb.CollectionSchema{
			Name: collectionName,
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{
					{Key: common.DimKey, Value: "4"},
				}},
			},
			StructArrayFields: []*schemapb.StructArrayFieldSchema{{
				FieldID: 102, Name: "s",
				Fields: []*schemapb.FieldSchema{{
					FieldID: 103, Name: "s[tag]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_VarChar,
					TypeParams: []*commonpb.KeyValuePair{
						{Key: common.MaxCapacityKey, Value: "4"},
						{Key: common.MaxLengthKey, Value: "16"},
						{Key: key, Value: "true"},
					},
				}},
			}},
		}
		return createCollectionTask{
			Req: &milvuspb.CreateCollectionRequest{
				Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
				CollectionName: collectionName,
			},
			body: &message.CreateCollectionRequest{
				CollectionName:   collectionName,
				CollectionSchema: schema,
			},
			preserveFieldID: preserveFieldID,
		}
	}

	for _, key := range []string{common.EnableMatchKey, common.EnableAnalyzerKey} {
		t.Run(key+" restored from snapshot", func(t *testing.T) {
			task := buildTask(key, true)
			task.fromSnapshot = true
			require.NoError(t, task.prepareSchema(context.TODO()))
		})
		t.Run(key+" public create preserve=false", func(t *testing.T) {
			task := buildTask(key, false)
			err := task.prepareSchema(context.TODO())
			if key == common.EnableMatchKey {
				require.ErrorIs(t, err, merr.ErrParameterInvalid)
				require.ErrorContains(t, err, "requires enable_analyzer")
			} else {
				require.NoError(t, err)
			}
		})
	}
	t.Run("preserve_field_ids leaves unmarked legacy children unmarked regardless of analyzer validity", func(t *testing.T) {
		task := buildTask(common.EnableMatchKey, true)
		require.NoError(t, task.prepareSchema(context.TODO()))
		require.NoError(t, task.admitCollectionAnalyzers(context.TODO(), task.body.CollectionSchema))
		badMatchChild := task.body.CollectionSchema.StructArrayFields[0].Fields[0]
		require.False(t, typeutil.IsTextMatchEnabled(badMatchChild))
		require.False(t, typeutil.CreateFieldSchemaHelper(badMatchChild).EnableAnalyzer())

		task2 := buildTask(common.EnableAnalyzerKey, true)
		unmarkedValidChild := task2.body.CollectionSchema.StructArrayFields[0].Fields[0]
		unmarkedValidChild.TypeParams = append(unmarkedValidChild.TypeParams, &commonpb.KeyValuePair{Key: common.EnableMatchKey, Value: "true"})
		require.NoError(t, task2.prepareSchema(context.TODO()))
		require.NoError(t, task2.admitCollectionAnalyzers(context.TODO(), task2.body.CollectionSchema))
		require.False(t, typeutil.IsTextMatchEnabled(unmarkedValidChild))
		require.False(t, typeutil.CreateFieldSchemaHelper(unmarkedValidChild).EnableAnalyzer())
	})
	t.Run("preserve_field_ids keeps valid marked child active", func(t *testing.T) {
		task := buildTask(common.EnableAnalyzerKey, true)
		markedChild := task.body.CollectionSchema.StructArrayFields[0].Fields[0]
		markedChild.TypeParams = append(markedChild.TypeParams, &commonpb.KeyValuePair{Key: common.EnableMatchKey, Value: "true"})
		schemautil.MarkStructSubFieldTextMatch(markedChild)
		require.NoError(t, task.prepareSchema(context.TODO()))
		require.True(t, typeutil.IsTextMatchEnabled(markedChild))
		require.True(t, typeutil.CreateFieldSchemaHelper(markedChild).EnableAnalyzer())
	})
	t.Run("preserve_field_ids fails create when marked child analyzer validation fails", func(t *testing.T) {
		task := buildTask(common.EnableAnalyzerKey, true)
		markedChild := task.body.CollectionSchema.StructArrayFields[0].Fields[0]
		markedChild.TypeParams = append(markedChild.TypeParams,
			&commonpb.KeyValuePair{Key: common.EnableMatchKey, Value: "true"},
			&commonpb.KeyValuePair{Key: common.AnalyzerParamKey, Value: `{"tokenizer":"missing_resource"}`})
		schemautil.MarkStructSubFieldTextMatch(markedChild)

		mockValidate := mockey.Mock((*Core).validateAnalyzerInfos).Return(nil, merr.WrapErrParameterInvalidMsg("file resource does not exist")).Build()
		defer mockValidate.UnPatch()

		require.NoError(t, task.prepareSchema(context.TODO()))
		err := task.admitCollectionAnalyzers(context.TODO(), task.body.CollectionSchema)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, "file resource does not exist")
	})
	t.Run("preserve_field_ids fails create when marked child has invalid analyzer params or match without analyzer", func(t *testing.T) {
		task := buildTask(common.EnableMatchKey, true)
		markedBadMatch := task.body.CollectionSchema.StructArrayFields[0].Fields[0]
		markedBadMatch.TypeParams = append(markedBadMatch.TypeParams, &commonpb.KeyValuePair{Key: common.ArrayTextMatchKey, Value: "true"})
		err := task.prepareSchema(context.TODO())
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, "requires enable_analyzer")

		taskInvalidParams := buildTask(common.EnableAnalyzerKey, true)
		markedInvalidParams := taskInvalidParams.body.CollectionSchema.StructArrayFields[0].Fields[0]
		markedInvalidParams.TypeParams = append(markedInvalidParams.TypeParams,
			&commonpb.KeyValuePair{Key: common.EnableMatchKey, Value: "true"},
			&commonpb.KeyValuePair{Key: common.AnalyzerParamKey, Value: `{invalid json`})
		schemautil.MarkStructSubFieldTextMatch(markedInvalidParams)
		require.NoError(t, taskInvalidParams.prepareSchema(context.TODO()))
		err = taskInvalidParams.admitCollectionAnalyzers(context.TODO(), taskInvalidParams.body.CollectionSchema)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, "invalid analyzer parameters")
	})
	t.Run("preserve_field_ids propagates transient analyzer validation errors on marked child", func(t *testing.T) {
		task := buildTask(common.EnableAnalyzerKey, true)
		child := task.body.CollectionSchema.StructArrayFields[0].Fields[0]
		child.TypeParams = append(child.TypeParams, &commonpb.KeyValuePair{Key: common.AnalyzerParamKey, Value: `{"tokenizer":"standard"}`})
		schemautil.MarkStructSubFieldTextMatch(child)
		mockValidate := mockey.Mock((*Core).validateAnalyzerInfos).Return(nil, merr.WrapErrServiceUnavailable("streamingnode down")).Build()
		defer mockValidate.UnPatch()

		require.NoError(t, task.prepareSchema(context.TODO()))
		err := task.admitCollectionAnalyzers(context.TODO(), task.body.CollectionSchema)
		require.ErrorIs(t, err, merr.ErrServiceUnavailable)
		require.True(t, typeutil.CreateFieldSchemaHelper(child).EnableAnalyzer())
	})
	t.Run("snapshot legacy analyzer metadata remains inactive", func(t *testing.T) {
		task := buildTask(common.EnableMatchKey, true)
		task.fromSnapshot = true
		child := task.body.CollectionSchema.StructArrayFields[0].Fields[0]
		child.TypeParams = append(child.TypeParams,
			&commonpb.KeyValuePair{Key: common.EnableAnalyzerKey, Value: "true"},
			&commonpb.KeyValuePair{Key: common.AnalyzerParamKey, Value: "invalid legacy analyzer"},
			&commonpb.KeyValuePair{Key: "multi_analyzer_params", Value: "invalid legacy multi analyzer"})
		before := proto.Clone(child)
		require.NoError(t, task.prepareSchema(context.TODO()))
		require.NoError(t, task.admitCollectionAnalyzers(context.TODO(), task.body.CollectionSchema))
		require.True(t, proto.Equal(before, child), "restoring does not migrate stored children")
		require.False(t, typeutil.IsTextMatchEnabled(child))
		require.False(t, typeutil.CreateFieldSchemaHelper(child).EnableAnalyzer())
	})
	t.Run("public child without preserve_field_ids gets trusted admission", func(t *testing.T) {
		task := buildTask(common.EnableAnalyzerKey, false)
		child := task.body.CollectionSchema.StructArrayFields[0].Fields[0]
		child.TypeParams = append(child.TypeParams, &commonpb.KeyValuePair{Key: common.EnableMatchKey, Value: "true"})
		require.NoError(t, task.prepareSchema(context.TODO()))
		require.True(t, typeutil.IsTextMatchEnabled(child))
	})
	t.Run("plain varchar struct child is not marked", func(t *testing.T) {
		task := buildTask(common.MaxLengthKey, false)
		child := task.body.CollectionSchema.StructArrayFields[0].Fields[0]
		child.TypeParams = child.TypeParams[:2]
		require.NoError(t, task.prepareSchema(context.TODO()))
		for _, kv := range child.GetTypeParams() {
			require.NotEqual(t, common.ArrayTextMatchKey, kv.GetKey())
		}
	})
	for _, preserve := range []bool{false, true} {
		t.Run(fmt.Sprintf("valid marker accepted without duplicating and invalid analyzer fails preserve=%t", preserve), func(t *testing.T) {
			task := buildTask(common.EnableAnalyzerKey, preserve)
			child := task.body.CollectionSchema.StructArrayFields[0].Fields[0]
			child.TypeParams = append(child.TypeParams, &commonpb.KeyValuePair{Key: common.EnableMatchKey, Value: "true"})
			schemautil.MarkStructSubFieldTextMatch(child)
			require.NoError(t, task.prepareSchema(context.TODO()))
			require.True(t, typeutil.IsTextMatchEnabled(child))
			markerCount := 0
			for _, kv := range child.GetTypeParams() {
				if kv.GetKey() == common.ArrayTextMatchKey {
					markerCount++
				}
			}
			require.Equal(t, 1, markerCount)

			badTask := buildTask(common.EnableMatchKey, preserve)
			badChild := badTask.body.CollectionSchema.StructArrayFields[0].Fields[0]
			badChild.TypeParams = append(badChild.TypeParams, &commonpb.KeyValuePair{Key: common.ArrayTextMatchKey, Value: "true"})
			err := badTask.prepareSchema(context.TODO())
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			require.ErrorContains(t, err, "requires enable_analyzer")

			noAnalyzerTask := buildTask(common.ArrayTextMatchKey, preserve)
			err = noAnalyzerTask.prepareSchema(context.TODO())
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			require.ErrorContains(t, err, "requires enable_analyzer=true")

			disabledTask := buildTask(common.ArrayTextMatchKey, preserve)
			disabledChild := disabledTask.body.CollectionSchema.StructArrayFields[0].Fields[0]
			disabledChild.TypeParams = append(disabledChild.TypeParams, &commonpb.KeyValuePair{Key: common.EnableAnalyzerKey, Value: "false"})
			err = disabledTask.prepareSchema(context.TODO())
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			require.ErrorContains(t, err, "requires enable_analyzer=true")
		})
		t.Run(fmt.Sprintf("public origin marker rejected preserve=%t", preserve), func(t *testing.T) {
			task := buildTask(common.EnableAnalyzerKey, preserve)
			child := task.body.CollectionSchema.StructArrayFields[0].Fields[0]
			schemautil.MarkAddedStructSubField(child)
			err := task.prepareSchema(context.TODO())
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			require.ErrorContains(t, err, common.StructSubFieldAddedKey)
		})
	}
	t.Run("snapshot preserves admitted child", func(t *testing.T) {
		task := buildTask(common.EnableAnalyzerKey, true)
		task.fromSnapshot = true
		child := task.body.CollectionSchema.StructArrayFields[0].Fields[0]
		child.TypeParams = append(child.TypeParams, &commonpb.KeyValuePair{Key: common.EnableMatchKey, Value: "true"})
		schemautil.MarkStructSubFieldTextMatch(child)
		before := proto.Clone(child)
		require.NoError(t, task.prepareSchema(context.TODO()))
		require.True(t, proto.Equal(before, child))
		require.True(t, typeutil.IsTextMatchEnabled(child))
	})
}

func TestPrepareSchemaOrdinaryExternalStruct(t *testing.T) {
	for _, mapping := range []string{"", "raw_items[other]"} {
		t.Run(fmt.Sprintf("mapping=%s", mapping), func(t *testing.T) {
			read := mockey.Mock(packed.ReadMilvusTableSnapshotMetadata).Return(nil, merr.ErrServiceInternal).Build()
			defer read.UnPatch()
			schema := &schemapb.CollectionSchema{
				Name: "external_struct", ExternalSource: "s3://bucket/data",
				ExternalSpec: `{"format":"parquet","extfs":{"cloud_provider":"aws","region":"us-east-1","anonymous":"true"}}`,
				Fields: []*schemapb.FieldSchema{
					{Name: common.VirtualPKFieldName, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
					{Name: "vec", DataType: schemapb.DataType_FloatVector, ExternalField: "vec", TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "8"}}},
				},
				StructArrayFields: []*schemapb.StructArrayFieldSchema{{Name: "items", ExternalField: "raw_items", Fields: []*schemapb.FieldSchema{{Name: "items[score]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, ExternalField: mapping, TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "16"}}}}}},
			}
			task := &createCollectionTask{Req: &milvuspb.CreateCollectionRequest{CollectionName: schema.Name}, body: &message.CreateCollectionRequest{CollectionSchema: schema}}
			err := task.prepareSchema(context.Background())
			require.Zero(t, read.Times(), "ordinary source must not read Milvus snapshot metadata")
			if mapping != "" {
				require.ErrorContains(t, err, "must map to")
				return
			}
			require.NoError(t, err)
			parent := schema.GetStructArrayFields()[0]
			child := parent.GetFields()[0]
			require.True(t, parent.GetNullable())
			require.True(t, child.GetNullable())
			require.Equal(t, "raw_items", parent.GetExternalField())
			require.Equal(t, "raw_items[score]", child.GetExternalField())
			require.GreaterOrEqual(t, parent.GetFieldID(), int64(StartOfUserFieldID))
			require.Greater(t, child.GetFieldID(), parent.GetFieldID())
			pk, err := typeutil.GetPrimaryFieldSchema(schema)
			require.NoError(t, err)
			require.Equal(t, common.VirtualPKFieldName, pk.GetName())
			require.False(t, pk.GetNullable())
		})
	}
}

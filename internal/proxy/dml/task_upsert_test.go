// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package dml

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	promtest "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/hook"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	grpcmixcoordclient "github.com/milvus-io/milvus/internal/distributed/mixcoord/client"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/mocks/distributed/mock_streaming"
	"github.com/milvus-io/milvus/internal/proxy/channelmgr"
	"github.com/milvus-io/milvus/internal/proxy/dql"
	"github.com/milvus-io/milvus/internal/proxy/fieldvalidator"
	"github.com/milvus-io/milvus/internal/proxy/metacache"
	"github.com/milvus-io/milvus/internal/proxy/shardclient"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/internal/util/function/embedding"
	"github.com/milvus-io/milvus/internal/util/function/models"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/internal/util/segcore"
	streamingstatus "github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mq/msgstream"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/rootcoordpb"
	streamingmessage "github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	streamingtypes "github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/commonpbutil"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/requestutil"
	"github.com/milvus-io/milvus/pkg/v3/util/testutils"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestUpsertTask_CheckAligned(t *testing.T) {
	var err error

	// passed NumRows is less than 0
	case1 := UpsertTask{
		req: &milvuspb.UpsertRequest{
			NumRows: 0,
		},
		upsertMsg: &msgstream.UpsertMsg{
			InsertMsg: &msgstream.InsertMsg{
				InsertRequest: &msgpb.InsertRequest{},
			},
		},
	}
	case1.upsertMsg.InsertMsg.InsertRequest = &msgpb.InsertRequest{
		Base: commonpbutil.NewMsgBase(
			commonpbutil.WithMsgType(commonpb.MsgType_Insert),
		),
		CollectionName: case1.req.CollectionName,
		PartitionName:  case1.req.PartitionName,
		FieldsData:     case1.req.FieldsData,
		NumRows:        uint64(case1.req.NumRows),
		Version:        msgpb.InsertDataVersion_ColumnBased,
	}

	err = case1.upsertMsg.InsertMsg.CheckAligned()
	assert.NoError(t, err)

	// checkFieldsDataBySchema was already checked by TestUpsertTask_checkFieldsDataBySchema

	boolFieldSchema := &schemapb.FieldSchema{FieldID: common.StartOfUserFieldID, Name: "Bool", DataType: schemapb.DataType_Bool}
	int8FieldSchema := &schemapb.FieldSchema{FieldID: common.StartOfUserFieldID + 1, Name: "Int8", DataType: schemapb.DataType_Int8}
	int16FieldSchema := &schemapb.FieldSchema{FieldID: common.StartOfUserFieldID + 2, Name: "Int16", DataType: schemapb.DataType_Int16}
	int32FieldSchema := &schemapb.FieldSchema{FieldID: common.StartOfUserFieldID + 3, Name: "Int32", DataType: schemapb.DataType_Int32}
	int64FieldSchema := &schemapb.FieldSchema{FieldID: common.StartOfUserFieldID + 4, Name: "Int64", DataType: schemapb.DataType_Int64}
	floatFieldSchema := &schemapb.FieldSchema{FieldID: common.StartOfUserFieldID + 5, Name: "Float", DataType: schemapb.DataType_Float}
	doubleFieldSchema := &schemapb.FieldSchema{FieldID: common.StartOfUserFieldID + 6, Name: "Double", DataType: schemapb.DataType_Double}
	floatVectorFieldSchema := &schemapb.FieldSchema{FieldID: common.StartOfUserFieldID + 7, Name: "FloatVector", DataType: schemapb.DataType_FloatVector}
	binaryVectorFieldSchema := &schemapb.FieldSchema{FieldID: common.StartOfUserFieldID + 8, Name: "BinaryVector", DataType: schemapb.DataType_BinaryVector}
	varCharFieldSchema := &schemapb.FieldSchema{FieldID: common.StartOfUserFieldID + 9, Name: "VarChar", DataType: schemapb.DataType_VarChar}

	numRows := 20
	dim := 128
	collSchema := &schemapb.CollectionSchema{
		Name:        "TestUpsertTask_checkRowNums",
		Description: "TestUpsertTask_checkRowNums",
		AutoID:      false,
		Fields: []*schemapb.FieldSchema{
			boolFieldSchema,
			int8FieldSchema,
			int16FieldSchema,
			int32FieldSchema,
			int64FieldSchema,
			floatFieldSchema,
			doubleFieldSchema,
			floatVectorFieldSchema,
			binaryVectorFieldSchema,
			varCharFieldSchema,
		},
	}
	schema := mustNewSchemaInfo(collSchema)
	case2 := UpsertTask{
		req: &milvuspb.UpsertRequest{
			NumRows:    uint32(numRows),
			FieldsData: []*schemapb.FieldData{},
		},
		rowIDs:     testutils.GenerateInt64Array(numRows),
		timestamps: testutils.GenerateUint64Array(numRows),
		schema:     schema,
		upsertMsg: &msgstream.UpsertMsg{
			InsertMsg: &msgstream.InsertMsg{
				InsertRequest: &msgpb.InsertRequest{},
			},
		},
	}

	// satisfied
	case2.req.FieldsData = []*schemapb.FieldData{
		newScalarFieldData(boolFieldSchema, "Bool", numRows),
		newScalarFieldData(int8FieldSchema, "Int8", numRows),
		newScalarFieldData(int16FieldSchema, "Int16", numRows),
		newScalarFieldData(int32FieldSchema, "Int32", numRows),
		newScalarFieldData(int64FieldSchema, "Int64", numRows),
		newScalarFieldData(floatFieldSchema, "Float", numRows),
		newScalarFieldData(doubleFieldSchema, "Double", numRows),
		newFloatVectorFieldData("FloatVector", numRows, dim),
		newBinaryVectorFieldData("BinaryVector", numRows, dim),
		newScalarFieldData(varCharFieldSchema, "VarChar", numRows),
	}
	case2.upsertMsg.InsertMsg.InsertRequest = &msgpb.InsertRequest{
		Base: commonpbutil.NewMsgBase(
			commonpbutil.WithMsgType(commonpb.MsgType_Insert),
		),
		CollectionName: case2.req.CollectionName,
		PartitionName:  case2.req.PartitionName,
		FieldsData:     case2.req.FieldsData,
		NumRows:        uint64(case2.req.NumRows),
		RowIDs:         case2.rowIDs,
		Timestamps:     case2.timestamps,
		Version:        msgpb.InsertDataVersion_ColumnBased,
	}
	err = case2.upsertMsg.InsertMsg.CheckAligned()
	assert.NoError(t, err)

	// less bool data
	case2.req.FieldsData[0] = newScalarFieldData(boolFieldSchema, "Bool", numRows/2)
	case2.upsertMsg.InsertMsg.FieldsData = case2.req.FieldsData
	err = case2.upsertMsg.InsertMsg.CheckAligned()
	assert.Error(t, err)
	// more bool data
	case2.req.FieldsData[0] = newScalarFieldData(boolFieldSchema, "Bool", numRows*2)
	case2.upsertMsg.InsertMsg.FieldsData = case2.req.FieldsData
	err = case2.upsertMsg.InsertMsg.CheckAligned()
	assert.Error(t, err)
	// revert
	case2.req.FieldsData[0] = newScalarFieldData(boolFieldSchema, "Bool", numRows)
	case2.upsertMsg.InsertMsg.FieldsData = case2.req.FieldsData
	err = case2.upsertMsg.InsertMsg.CheckAligned()
	assert.NoError(t, nil, err)

	// less int8 data
	case2.req.FieldsData[1] = newScalarFieldData(int8FieldSchema, "Int8", numRows/2)
	case2.upsertMsg.InsertMsg.FieldsData = case2.req.FieldsData
	err = case2.upsertMsg.InsertMsg.CheckAligned()
	assert.Error(t, err)
	// more int8 data
	case2.req.FieldsData[1] = newScalarFieldData(int8FieldSchema, "Int8", numRows*2)
	case2.upsertMsg.InsertMsg.FieldsData = case2.req.FieldsData
	err = case2.upsertMsg.InsertMsg.CheckAligned()
	assert.Error(t, err)
	// revert
	case2.req.FieldsData[1] = newScalarFieldData(int8FieldSchema, "Int8", numRows)
	case2.upsertMsg.InsertMsg.FieldsData = case2.req.FieldsData
	err = case2.upsertMsg.InsertMsg.CheckAligned()
	assert.NoError(t, err)

	// less int16 data
	case2.req.FieldsData[2] = newScalarFieldData(int16FieldSchema, "Int16", numRows/2)
	case2.upsertMsg.InsertMsg.FieldsData = case2.req.FieldsData
	err = case2.upsertMsg.InsertMsg.CheckAligned()
	assert.Error(t, err)
	// more int16 data
	case2.req.FieldsData[2] = newScalarFieldData(int16FieldSchema, "Int16", numRows*2)
	case2.upsertMsg.InsertMsg.FieldsData = case2.req.FieldsData
	err = case2.upsertMsg.InsertMsg.CheckAligned()
	assert.Error(t, err)
	// revert
	case2.req.FieldsData[2] = newScalarFieldData(int16FieldSchema, "Int16", numRows)
	case2.upsertMsg.InsertMsg.FieldsData = case2.req.FieldsData
	err = case2.upsertMsg.InsertMsg.CheckAligned()
	assert.NoError(t, err)

	// less int32 data
	case2.req.FieldsData[3] = newScalarFieldData(int32FieldSchema, "Int32", numRows/2)
	case2.upsertMsg.InsertMsg.FieldsData = case2.req.FieldsData
	err = case2.upsertMsg.InsertMsg.CheckAligned()
	assert.Error(t, err)
	// more int32 data
	case2.req.FieldsData[3] = newScalarFieldData(int32FieldSchema, "Int32", numRows*2)
	case2.upsertMsg.InsertMsg.FieldsData = case2.req.FieldsData
	err = case2.upsertMsg.InsertMsg.CheckAligned()
	assert.Error(t, err)
	// revert
	case2.req.FieldsData[3] = newScalarFieldData(int32FieldSchema, "Int32", numRows)
	case2.upsertMsg.InsertMsg.FieldsData = case2.req.FieldsData
	err = case2.upsertMsg.InsertMsg.CheckAligned()
	assert.NoError(t, err)

	// less int64 data
	case2.req.FieldsData[4] = newScalarFieldData(int64FieldSchema, "Int64", numRows/2)
	case2.upsertMsg.InsertMsg.FieldsData = case2.req.FieldsData
	err = case2.upsertMsg.InsertMsg.CheckAligned()
	assert.Error(t, err)
	// more int64 data
	case2.req.FieldsData[4] = newScalarFieldData(int64FieldSchema, "Int64", numRows*2)
	case2.upsertMsg.InsertMsg.FieldsData = case2.req.FieldsData
	err = case2.upsertMsg.InsertMsg.CheckAligned()
	assert.Error(t, err)
	// revert
	case2.req.FieldsData[4] = newScalarFieldData(int64FieldSchema, "Int64", numRows)
	case2.upsertMsg.InsertMsg.FieldsData = case2.req.FieldsData
	err = case2.upsertMsg.InsertMsg.CheckAligned()
	assert.NoError(t, err)

	// less float data
	case2.req.FieldsData[5] = newScalarFieldData(floatFieldSchema, "Float", numRows/2)
	case2.upsertMsg.InsertMsg.FieldsData = case2.req.FieldsData
	err = case2.upsertMsg.InsertMsg.CheckAligned()
	assert.Error(t, err)
	// more float data
	case2.req.FieldsData[5] = newScalarFieldData(floatFieldSchema, "Float", numRows*2)
	case2.upsertMsg.InsertMsg.FieldsData = case2.req.FieldsData
	err = case2.upsertMsg.InsertMsg.CheckAligned()
	assert.Error(t, err)
	// revert
	case2.req.FieldsData[5] = newScalarFieldData(floatFieldSchema, "Float", numRows)
	case2.upsertMsg.InsertMsg.FieldsData = case2.req.FieldsData
	err = case2.upsertMsg.InsertMsg.CheckAligned()
	assert.NoError(t, nil, err)

	// less double data
	case2.req.FieldsData[6] = newScalarFieldData(doubleFieldSchema, "Double", numRows/2)
	case2.upsertMsg.InsertMsg.FieldsData = case2.req.FieldsData
	err = case2.upsertMsg.InsertMsg.CheckAligned()
	assert.Error(t, err)
	// more double data
	case2.req.FieldsData[6] = newScalarFieldData(doubleFieldSchema, "Double", numRows*2)
	case2.upsertMsg.InsertMsg.FieldsData = case2.req.FieldsData
	err = case2.upsertMsg.InsertMsg.CheckAligned()
	assert.Error(t, err)
	// revert
	case2.req.FieldsData[6] = newScalarFieldData(doubleFieldSchema, "Double", numRows)
	case2.upsertMsg.InsertMsg.FieldsData = case2.req.FieldsData
	err = case2.upsertMsg.InsertMsg.CheckAligned()
	assert.NoError(t, nil, err)

	// less float vectors
	case2.req.FieldsData[7] = newFloatVectorFieldData("FloatVector", numRows/2, dim)
	case2.upsertMsg.InsertMsg.FieldsData = case2.req.FieldsData
	err = case2.upsertMsg.InsertMsg.CheckAligned()
	assert.Error(t, err)
	// more float vectors
	case2.req.FieldsData[7] = newFloatVectorFieldData("FloatVector", numRows*2, dim)
	case2.upsertMsg.InsertMsg.FieldsData = case2.req.FieldsData
	err = case2.upsertMsg.InsertMsg.CheckAligned()
	assert.Error(t, err)
	// revert
	case2.req.FieldsData[7] = newFloatVectorFieldData("FloatVector", numRows, dim)
	case2.upsertMsg.InsertMsg.FieldsData = case2.req.FieldsData
	err = case2.upsertMsg.InsertMsg.CheckAligned()
	assert.NoError(t, err)

	// less binary vectors
	case2.req.FieldsData[7] = newBinaryVectorFieldData("BinaryVector", numRows/2, dim)
	case2.upsertMsg.InsertMsg.FieldsData = case2.req.FieldsData
	err = case2.upsertMsg.InsertMsg.CheckAligned()
	assert.Error(t, err)
	// more binary vectors
	case2.req.FieldsData[7] = newBinaryVectorFieldData("BinaryVector", numRows*2, dim)
	case2.upsertMsg.InsertMsg.FieldsData = case2.req.FieldsData
	err = case2.upsertMsg.InsertMsg.CheckAligned()
	assert.Error(t, err)
	// revert
	case2.req.FieldsData[7] = newBinaryVectorFieldData("BinaryVector", numRows, dim)
	case2.upsertMsg.InsertMsg.FieldsData = case2.req.FieldsData
	err = case2.upsertMsg.InsertMsg.CheckAligned()
	assert.NoError(t, err)

	// less double data
	case2.req.FieldsData[8] = newScalarFieldData(varCharFieldSchema, "VarChar", numRows/2)
	case2.upsertMsg.InsertMsg.FieldsData = case2.req.FieldsData
	err = case2.upsertMsg.InsertMsg.CheckAligned()
	assert.Error(t, err)
	// more double data
	case2.req.FieldsData[8] = newScalarFieldData(varCharFieldSchema, "VarChar", numRows*2)
	case2.upsertMsg.InsertMsg.FieldsData = case2.req.FieldsData
	err = case2.upsertMsg.InsertMsg.CheckAligned()
	assert.Error(t, err)
	// revert
	case2.req.FieldsData[8] = newScalarFieldData(varCharFieldSchema, "VarChar", numRows)
	case2.upsertMsg.InsertMsg.FieldsData = case2.req.FieldsData
	err = case2.upsertMsg.InsertMsg.CheckAligned()
	assert.NoError(t, err)
}

func TestUpsertTask(t *testing.T) {
	t.Run("test GetChannels", func(t *testing.T) {
		collectionID := UniqueID(0)
		collectionName := "col-0"
		channels := []pChan{"mock-chan-0", "mock-chan-1"}
		cache := NewMockCache(t)
		cache.On("GetCollectionID",
			mock.Anything, // context.Context
			mock.AnythingOfType("string"),
			mock.AnythingOfType("string"),
		).Return(collectionID, nil)

		chMgr := channelmgr.NewMockChannelsMgr(t)
		chMgr.EXPECT().GetChannels(mock.Anything).Return(channels, nil)
		ut := UpsertTask{
			baseTask: baseTask{MetaCache: cache},
			ctx:      context.Background(),
			req: &milvuspb.UpsertRequest{
				CollectionName: collectionName,
			},
			chMgr: chMgr,
		}
		err := ut.SetChannels()
		assert.NoError(t, err)
		resChannels := ut.GetChannels()
		assert.ElementsMatch(t, channels, resChannels)
		assert.ElementsMatch(t, channels, ut.pChannels)
	})
}

func TestUpsertTask_Function(t *testing.T) {
	paramtable.Init()
	paramtable.Get().CredentialCfg.Credential.GetFunc = func() map[string]string {
		return map[string]string{
			"mock.apikey": "mock",
		}
	}
	ts := embedding.CreateOpenAIEmbeddingServer()
	defer ts.Close()
	paramtable.Get().FunctionCfg.TextEmbeddingProviders.GetFunc = func() map[string]string {
		return map[string]string{
			"openai.url": ts.URL,
		}
	}

	data := []*schemapb.FieldData{}
	f1 := schemapb.FieldData{
		Type:      schemapb.DataType_Int64,
		FieldId:   100,
		FieldName: "id",
		IsDynamic: false,
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_LongData{
					LongData: &schemapb.LongArray{
						Data: []int64{0, 1},
					},
				},
			},
		},
	}
	data = append(data, &f1)
	f2 := schemapb.FieldData{
		Type:      schemapb.DataType_VarChar,
		FieldId:   101,
		FieldName: "text",
		IsDynamic: false,
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_StringData{
					StringData: &schemapb.StringArray{
						Data: []string{"sentence", "sentence"},
					},
				},
			},
		},
	}
	data = append(data, &f2)
	collectionName := "TestUpsertTask_function"
	schema := &schemapb.CollectionSchema{
		Name:        collectionName,
		Description: "TestUpsertTask_function",
		AutoID:      true,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true, AutoID: true},
			{
				FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: "max_length", Value: "200"},
				},
			},
			{
				FieldID: 102, Name: "vector", DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: "dim", Value: "4"},
				},
				IsFunctionOutput: true,
			},
		},
		Functions: []*schemapb.FunctionSchema{
			{
				Name:             "test_function",
				Type:             schemapb.FunctionType_TextEmbedding,
				InputFieldIds:    []int64{101},
				InputFieldNames:  []string{"text"},
				OutputFieldIds:   []int64{102},
				OutputFieldNames: []string{"vector"},
				Params: []*commonpb.KeyValuePair{
					{Key: "provider", Value: "openai"},
					{Key: "model_name", Value: "text-embedding-ada-002"},
					{Key: "credential", Value: "mock"},
					{Key: "dim", Value: "4"},
				},
			},
		},
	}

	info := mustNewSchemaInfo(schema)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	idAllocator := &allocator.IDAllocator{}
	nextID := int64(100)
	allocationPatch := mockey.Mock((*allocator.IDAllocator).Alloc).To(func(_ *allocator.IDAllocator, count uint32) (int64, int64, error) {
		begin := nextID
		nextID += int64(count)
		return begin, nextID, nil
	}).Build()
	defer allocationPatch.UnPatch()
	// PK replacement must preserve function output generated during preparation.
	queryPatch := mockey.Mock(retrieveByPKs).Return(&milvuspb.QueryResults{
		Status:     merr.Success(),
		FieldsData: []*schemapb.FieldData{partialUpdateCASPKFieldData([]int64{0})},
	}, segcore.StorageCost{}, nil).Build()
	defer queryPatch.UnPatch()
	task := UpsertTask{
		baseTask: baseTask{MetaCache: &metacache.MetaCache{}},
		ctx:      context.Background(),
		req: &milvuspb.UpsertRequest{
			CollectionName: collectionName,
		},
		upsertMsg: &msgstream.UpsertMsg{
			InsertMsg: &msgstream.InsertMsg{
				InsertRequest: &msgpb.InsertRequest{
					Base: commonpbutil.NewMsgBase(
						commonpbutil.WithMsgType(commonpb.MsgType_Insert),
					),
					CollectionName: collectionName,
					DbName:         "hooooooo",
					Version:        msgpb.InsertDataVersion_ColumnBased,
					FieldsData:     data,
					NumRows:        2,
					PartitionName:  paramtable.Get().CommonCfg.DefaultPartitionName.GetValue(),
				},
			},
			DeleteMsg: &msgstream.DeleteMsg{
				DeleteRequest: &msgpb.DeleteRequest{
					PartitionName: paramtable.Get().CommonCfg.DefaultPartitionName.GetValue(),
				},
			},
		},
		idAllocator: idAllocator,
		schema:      info,
		result:      &milvuspb.MutationResult{},
	}
	err := task.prepareUpsert(ctx)
	require.NoError(t, err)
	err = task.insertPreExecute(ctx)
	require.NoError(t, err)
	require.Equal(t, []int64{0, 100}, task.result.GetIDs().GetIntId().GetData())
	require.Equal(t, []int64{101, 102}, task.rowIDs)
	require.Equal(t, []int64{0}, task.upsertMsg.DeleteMsg.GetPrimaryKeys().GetIntId().GetData())
	require.Len(t, task.upsertMsg.InsertMsg.GetFieldsData()[2].GetVectors().GetFloatVector().GetData(), 8)

	// process failed
	{
		oldRows := task.upsertMsg.InsertMsg.NumRows
		task.upsertMsg.InsertMsg.NumRows = 10000
		err = task.insertPreExecute(ctx)
		assert.Error(t, err)
		task.upsertMsg.InsertMsg.NumRows = oldRows
	}
}

func TestUpsertTaskForSchemaMismatch(t *testing.T) {
	metacache.MockWriteSchemaForTest(t)
	mockCache := NewMockCache(t)
	ctx := context.Background()

	t.Run("schema ts mismatch", func(t *testing.T) {
		ut := UpsertTask{
			baseTask: baseTask{MetaCache: mockCache},
			ctx:      ctx,
			req: &milvuspb.UpsertRequest{
				CollectionName: "col-0",
				NumRows:        10,
			},
			schemaTimestamp: 99,
		}
		mockCache.EXPECT().GetCollectionID(mock.Anything, mock.Anything, mock.Anything).Return(0, nil)
		mockCache.EXPECT().GetCollectionInfo(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(&collectionInfo{
			UpdateTimestamp: 100,
			Schema: mustNewSchemaInfo(&schemapb.CollectionSchema{
				Name: "col-0",
				Fields: []*schemapb.FieldSchema{
					{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				},
			}),
		}, nil)
		err := ut.PreExecute(ctx)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrCollectionSchemaMismatch)
	})
}

// Helper function to create test updateTask
func createTestUpdateTask() *UpsertTask {
	mcClient := &grpcmixcoordclient.Client{}

	UpsertTask := &UpsertTask{
		baseTask:  baseTask{MetaCache: newTestCache()},
		Condition: NewTaskCondition(context.Background()),
		req: &milvuspb.UpsertRequest{
			Base: commonpbutil.NewMsgBase(
				commonpbutil.WithMsgType(commonpb.MsgType_Upsert),
			),
			DbName:         "test_db",
			CollectionName: "test_collection",
			PartitionName:  "_default",
			FieldsData: []*schemapb.FieldData{
				{
					FieldName: "id",
					FieldId:   100,
					Type:      schemapb.DataType_Int64,
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_LongData{
								LongData: &schemapb.LongArray{Data: []int64{1, 2, 3}},
							},
						},
					},
				},
				{
					FieldName: "name",
					FieldId:   102,
					Type:      schemapb.DataType_VarChar,
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_StringData{
								StringData: &schemapb.StringArray{Data: []string{"test1", "test2", "test3"}},
							},
						},
					},
				},
				{
					FieldName: "vector",
					FieldId:   101,
					Type:      schemapb.DataType_FloatVector,
					Field: &schemapb.FieldData_Vectors{
						Vectors: &schemapb.VectorField{
							Dim: 128,
							Data: &schemapb.VectorField_FloatVector{
								FloatVector: &schemapb.FloatArray{Data: make([]float32, 384)}, // 3 * 128
							},
						},
					},
				},
			},
			NumRows: 3,
		},
		ctx:          context.Background(),
		schema:       createTestSchema(),
		collectionID: 1001,
		node: &mockUpsertNode{
			mixCoord: mcClient,
			lbPolicy: shardclient.NewLBPolicyImpl(nil),
		},
	}

	return UpsertTask
}

// Helper function to create test schema
func createTestSchema() *schemaInfo {
	schema := &schemapb.CollectionSchema{
		Name: "test_collection",
		Fields: []*schemapb.FieldSchema{
			{
				FieldID:      100,
				Name:         "id",
				IsPrimaryKey: true,
				DataType:     schemapb.DataType_Int64,
			},
			{
				FieldID:  101,
				Name:     "vector",
				DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: "dim", Value: "128"},
				},
			},
			{
				FieldID:  102,
				Name:     "name",
				DataType: schemapb.DataType_VarChar,
			},
		},
	}
	return mustNewSchemaInfo(schema)
}

type partialUpdateCASTestWAL struct {
	streaming.WALAccesser
	term            int64
	resolveErr      error
	resolveHook     func(string)
	resolveCalls    int
	appendCalls     int
	appendHook      func(context.Context, ...streamingmessage.MutableMessage) streaming.AppendResponses
	appended        []streamingmessage.MutableMessage
	appendedBatches [][]streamingmessage.MutableMessage
}

func newPartialUpdateCASTestWAL(t *testing.T, term int64) *partialUpdateCASTestWAL {
	t.Helper()

	w := &partialUpdateCASTestWAL{term: term}
	record := func(w *partialUpdateCASTestWAL, ctx context.Context, msgs ...streamingmessage.MutableMessage) streaming.AppendResponses {
		w.appendCalls++
		w.appended = append([]streamingmessage.MutableMessage(nil), msgs...)
		w.appendedBatches = append(w.appendedBatches, append([]streamingmessage.MutableMessage(nil), msgs...))
		if w.appendHook != nil {
			return w.appendHook(ctx, msgs...)
		}
		responses := make([]streaming.AppendResponse, len(msgs))
		for idx := range responses {
			responses[idx].AppendResult = &streamingtypes.AppendResult{TimeTick: uint64(idx + 1)}
		}
		return streaming.AppendResponses{Responses: responses}
	}
	appendMock := mockey.Mock((*partialUpdateCASTestWAL).AppendMessages).To(record).Build()
	t.Cleanup(func() { appendMock.UnPatch() })
	// InsertTask.Execute appends through the options variant so the append can
	// carry the idempotency key; route it to the same recorder, otherwise it
	// falls through to the nil embedded WALAccesser.
	appendWithOptionsMock := mockey.Mock((*partialUpdateCASTestWAL).AppendMessagesWithOptions).To(
		func(w *partialUpdateCASTestWAL, ctx context.Context, msgs []streamingmessage.MutableMessage, _ ...streaming.AppendOption) streaming.AppendResponses {
			return record(w, ctx, msgs...)
		},
	).Build()
	t.Cleanup(func() { appendWithOptionsMock.UnPatch() })
	return w
}

func (w *partialUpdateCASTestWAL) ResolvePChannelInfo(_ context.Context, vchannel string) (streamingtypes.PChannelInfo, error) {
	w.resolveCalls++
	if w.resolveHook != nil {
		w.resolveHook(vchannel)
	}
	if w.resolveErr != nil {
		return streamingtypes.PChannelInfo{}, w.resolveErr
	}
	term := w.term
	if term == 0 {
		term = 9
	}
	return streamingtypes.PChannelInfo{
		Name:       funcutil.ToPhysicalChannel(vchannel),
		Term:       term,
		AccessMode: streamingtypes.AccessModeRW,
	}, nil
}

type partialUpdateCASExpected struct{}

func expectedPartialUpdateCASGroups(t *testing.T, ids *schemapb.IDs, vchannels []string) map[string]partialUpdateCASExpected {
	t.Helper()

	channelIndexes, err := typeutil.HashPK2Channels(ids, vchannels)
	require.NoError(t, err)
	require.Equal(t, typeutil.GetSizeOfIDs(ids), len(channelIndexes))

	groups := make(map[string]partialUpdateCASExpected, len(vchannels))
	for _, channelIndex := range channelIndexes {
		require.Less(t, int(channelIndex), len(vchannels))
		vchannel := vchannels[channelIndex]
		groups[vchannel] = partialUpdateCASExpected{}
	}
	return groups
}

func requireAppendedPartialUpdateCASGroups(
	t *testing.T,
	msgs []streamingmessage.MutableMessage,
	expected map[string]partialUpdateCASExpected,
	readTS uint64,
	term int64,
) {
	t.Helper()

	seen := make(map[string]struct{}, len(expected))
	for _, msg := range msgs {
		meta := partialUpdateCASOf(t, msg)
		if meta == nil {
			continue
		}
		_, ok := expected[msg.VChannel()]
		require.True(t, ok, "unexpected partial update CAS for vchannel %s", msg.VChannel())
		require.Equal(t, streamingmessage.MessageTypeInsert, msg.MessageType())
		require.Equal(t, readTS, meta.GetReadTs())
		require.EqualValues(t, term, meta.GetObservedPchannelTerm())
		seen[msg.VChannel()] = struct{}{}
	}
	require.Len(t, seen, len(expected))
}

// partialUpdateCASOf reads the CAS metadata from the body of a marked insert
// message. It returns nil when the message is not marked.
func partialUpdateCASOf(t *testing.T, msg streamingmessage.MutableMessage) *messagespb.PartialUpdateCAS {
	t.Helper()
	if !streamingmessage.HasPartialUpdateCAS(msg) {
		return nil
	}
	body := streamingmessage.MustAsMutableInsertMessageV1(msg).MustBody()
	meta, err := streamingmessage.DecodePartialUpdateCASMetadata(body.GetBase().GetProperties()["_puc"])
	require.NoError(t, err)
	return meta
}

func requireFirstPartialUpdateCAS(t *testing.T, msgs []streamingmessage.MutableMessage) *messagespb.PartialUpdateCAS {
	t.Helper()

	for _, msg := range msgs {
		meta := partialUpdateCASOf(t, msg)
		if meta != nil {
			return meta
		}
	}
	require.Fail(t, "partial update CAS metadata not found")
	return nil
}

func partialUpdateCASIDs(data []int64) *schemapb.IDs {
	return &schemapb.IDs{
		IdField: &schemapb.IDs_IntId{
			IntId: &schemapb.LongArray{Data: data},
		},
	}
}

func partialUpdateCASPKFieldData(data []int64) *schemapb.FieldData {
	return &schemapb.FieldData{
		FieldName: "id",
		FieldId:   100,
		Type:      schemapb.DataType_Int64,
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_LongData{
					LongData: &schemapb.LongArray{Data: data},
				},
			},
		},
	}
}

func partialUpdateCASStringIDs(data []string) *schemapb.IDs {
	return &schemapb.IDs{
		IdField: &schemapb.IDs_StrId{
			StrId: &schemapb.StringArray{Data: data},
		},
	}
}

func partialUpdateCASStringPKFieldData(data []string) *schemapb.FieldData {
	return &schemapb.FieldData{
		FieldName: "id",
		FieldId:   100,
		Type:      schemapb.DataType_VarChar,
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_StringData{
					StringData: &schemapb.StringArray{Data: data},
				},
			},
		},
	}
}

var partialUpdateCASTestVChannels = []string{
	"by-dev-rootcoord-dml_0_1001v0",
	"by-dev-rootcoord-dml_1_1001v1",
}

func setPartialUpdateCASTestChannels(task *UpsertTask, vchannels []string) {
	task.chMgr = channelmgr.NewChannelsMgr(func(collectionID typeutil.UniqueID) (channelmgr.ChannelInfo, error) {
		vchans := make([]string, 0, len(vchannels))
		pchans := make([]string, 0, len(vchannels))
		for _, vchannel := range vchannels {
			vchans = append(vchans, vchannel)
			pchans = append(pchans, funcutil.ToPhysicalChannel(vchannel))
		}
		return channelmgr.ChannelInfo{VChans: vchans, PChans: pchans}, nil
	})
	proxy := task.node.(*mockUpsertNode)
	if proxy.tsoAllocator == nil {
		proxy.tsoAllocator = &mockTsoAllocator{}
	}
}

func preparePartialUpdateCASTestGroups(t *testing.T, task *UpsertTask) {
	t.Helper()
	require.NoError(t, task.preparePartialUpdateCASGroups(context.Background()))
	bindPartialUpdateCASTestReadTimestamps(t, task, 1000)
}

// Supply query response read timestamps to tests focused on append and retry control.
func bindPartialUpdateCASTestReadTimestamps(t *testing.T, task *UpsertTask, readTs uint64) {
	t.Helper()
	channelReadTs := typeutil.NewConcurrentMap[string, uint64]()
	for channel := range task.partialUpdateCASGroups {
		channelReadTs.Insert(channel, readTs)
	}
	require.NoError(t, task.bindPartialUpdateReadTimestamps(channelReadTs))
}

func buildPartialUpdateCASTestMessages(
	t *testing.T,
	collectionID int64,
	vchannels []string,
	insertPKs []int64,
	deletePKs []int64,
	casGroups map[string]*messagespb.PartialUpdateCAS,
) ([]streamingmessage.MutableMessage, []streamingmessage.MutableMessage) {
	insertGroups := groupPartialUpdateCASIntPKs(t, insertPKs, vchannels)
	insertMsgs := make([]streamingmessage.MutableMessage, 0, len(insertGroups))
	for vchannel, pks := range insertGroups {
		builder := streamingmessage.NewInsertMessageBuilderV1().
			WithVChannel(vchannel).
			WithHeader(&streamingmessage.InsertMessageHeader{
				CollectionId: collectionID,
				Partitions: []*streamingmessage.PartitionSegmentAssignment{{
					PartitionId: 100,
					Rows:        uint64(len(pks)),
				}},
			}).
			WithBody(&msgpb.InsertRequest{
				CollectionID: collectionID,
				NumRows:      uint64(len(pks)),
				FieldsData:   []*schemapb.FieldData{partialUpdateCASPKFieldData(pks)},
			})
		if casGroups != nil {
			meta, ok := casGroups[vchannel]
			require.True(t, ok)
			require.NoError(t, builder.AddPartialUpdateCAS(meta))
		}
		insertMsg, err := builder.BuildMutable()
		require.NoError(t, err)
		insertMsgs = append(insertMsgs, insertMsg)
	}

	deleteGroups := groupPartialUpdateCASIntPKs(t, deletePKs, vchannels)
	deleteMsgs := make([]streamingmessage.MutableMessage, 0, len(deleteGroups))
	for vchannel, pks := range deleteGroups {
		deleteMsg, err := streamingmessage.NewDeleteMessageBuilderV1().
			WithVChannel(vchannel).
			WithHeader(&streamingmessage.DeleteMessageHeader{
				CollectionId: collectionID,
				Rows:         uint64(len(pks)),
			}).
			WithBody(&msgpb.DeleteRequest{
				CollectionID: collectionID,
				NumRows:      int64(len(pks)),
				PrimaryKeys:  partialUpdateCASIDs(pks),
			}).
			BuildMutable()
		require.NoError(t, err)
		deleteMsgs = append(deleteMsgs, deleteMsg)
	}
	return insertMsgs, deleteMsgs
}

func buildPartialUpdateCASStringTestMessages(
	t *testing.T,
	collectionID int64,
	vchannels []string,
	insertPKs []string,
	deletePKs []string,
	casGroups map[string]*messagespb.PartialUpdateCAS,
) ([]streamingmessage.MutableMessage, []streamingmessage.MutableMessage) {
	insertGroups := groupPartialUpdateCASStringPKs(t, insertPKs, vchannels)
	insertMsgs := make([]streamingmessage.MutableMessage, 0, len(insertGroups))
	for vchannel, pks := range insertGroups {
		builder := streamingmessage.NewInsertMessageBuilderV1().
			WithVChannel(vchannel).
			WithHeader(&streamingmessage.InsertMessageHeader{
				CollectionId: collectionID,
				Partitions: []*streamingmessage.PartitionSegmentAssignment{{
					PartitionId: 100,
					Rows:        uint64(len(pks)),
				}},
			}).
			WithBody(&msgpb.InsertRequest{
				CollectionID: collectionID,
				NumRows:      uint64(len(pks)),
				FieldsData:   []*schemapb.FieldData{partialUpdateCASStringPKFieldData(pks)},
			})
		if casGroups != nil {
			meta, ok := casGroups[vchannel]
			require.True(t, ok)
			require.NoError(t, builder.AddPartialUpdateCAS(meta))
		}
		insertMsg, err := builder.BuildMutable()
		require.NoError(t, err)
		insertMsgs = append(insertMsgs, insertMsg)
	}

	deleteGroups := groupPartialUpdateCASStringPKs(t, deletePKs, vchannels)
	deleteMsgs := make([]streamingmessage.MutableMessage, 0, len(deleteGroups))
	for vchannel, pks := range deleteGroups {
		deleteMsg, err := streamingmessage.NewDeleteMessageBuilderV1().
			WithVChannel(vchannel).
			WithHeader(&streamingmessage.DeleteMessageHeader{
				CollectionId: collectionID,
				Rows:         uint64(len(pks)),
			}).
			WithBody(&msgpb.DeleteRequest{
				CollectionID: collectionID,
				NumRows:      int64(len(pks)),
				PrimaryKeys:  partialUpdateCASStringIDs(pks),
			}).
			BuildMutable()
		require.NoError(t, err)
		deleteMsgs = append(deleteMsgs, deleteMsg)
	}
	return insertMsgs, deleteMsgs
}

func groupPartialUpdateCASIntPKs(t *testing.T, pks []int64, vchannels []string) map[string][]int64 {
	t.Helper()
	groups := make(map[string][]int64)
	if len(pks) == 0 {
		return groups
	}
	indexes, err := typeutil.HashPK2Channels(partialUpdateCASIDs(pks), vchannels)
	require.NoError(t, err)
	for idx, channelIndex := range indexes {
		vchannel := vchannels[channelIndex]
		groups[vchannel] = append(groups[vchannel], pks[idx])
	}
	return groups
}

func groupPartialUpdateCASStringPKs(t *testing.T, pks []string, vchannels []string) map[string][]string {
	t.Helper()
	groups := make(map[string][]string)
	if len(pks) == 0 {
		return groups
	}
	indexes, err := typeutil.HashPK2Channels(partialUpdateCASStringIDs(pks), vchannels)
	require.NoError(t, err)
	for idx, channelIndex := range indexes {
		vchannel := vchannels[channelIndex]
		groups[vchannel] = append(groups[vchannel], pks[idx])
	}
	return groups
}

func partialUpdateCASTestTask(
	t *testing.T,
	partial bool,
	originalPKs []int64,
	finalInsertPKs []int64,
	deletePKs []int64,
) (*UpsertTask, []streamingmessage.MutableMessage, []streamingmessage.MutableMessage) {
	task := createTestUpdateTask()
	task.SetTs(12345)
	task.req.PartialUpdate = partial
	task.req.FieldOps = []*schemapb.FieldPartialUpdateOp{{
		FieldName: "name",
		Op:        schemapb.FieldPartialUpdateOp_ARRAY_APPEND,
	}}
	task.req.NumRows = uint32(len(originalPKs))
	task.req.FieldsData[0] = partialUpdateCASPKFieldData(originalPKs)
	task.partialUpdateOriginalFields = cloneFieldDataList(task.req.GetFieldsData())
	task.result = &milvuspb.MutationResult{
		IDs: partialUpdateCASIDs(finalInsertPKs),
	}
	task.deletePKs = partialUpdateCASIDs(deletePKs)
	task.upsertMsg = &msgstream.UpsertMsg{
		InsertMsg: &msgstream.InsertMsg{InsertRequest: &msgpb.InsertRequest{}},
		DeleteMsg: &msgstream.DeleteMsg{DeleteRequest: &msgpb.DeleteRequest{}},
	}
	setPartialUpdateCASTestChannels(task, partialUpdateCASTestVChannels)
	insertMsgs, deleteMsgs := buildPartialUpdateCASTestMessages(t, task.collectionID, partialUpdateCASTestVChannels, finalInsertPKs, deletePKs, nil)
	initPreparedPartialTestState(t, task)
	return task, insertMsgs, deleteMsgs
}

func partialUpdateCASRealPackTestTask(
	t *testing.T,
	originalPKs []int64,
	finalInsertPKs []int64,
	deletePKs []int64,
) *UpsertTask {
	require.Len(t, finalInsertPKs, len(originalPKs))
	rowIDs := make([]int64, len(finalInsertPKs))
	timestamps := make([]uint64, len(finalInsertPKs))
	for i := range finalInsertPKs {
		rowIDs[i] = int64(101 + i)
	}

	task := createTestUpdateTask()
	task.SetTs(12345)
	for i := range timestamps {
		timestamps[i] = task.BeginTs()
	}
	task.req.PartialUpdate = true
	task.req.Base = commonpbutil.NewMsgBase(
		commonpbutil.WithMsgType(commonpb.MsgType_Upsert),
		commonpbutil.WithMsgID(10000),
		commonpbutil.WithTimeStamp(task.BeginTs()),
	)
	task.req.FieldOps = []*schemapb.FieldPartialUpdateOp{{
		FieldName: "name",
		Op:        schemapb.FieldPartialUpdateOp_ARRAY_APPEND,
	}}
	task.req.NumRows = uint32(len(originalPKs))
	task.req.FieldsData[0] = partialUpdateCASPKFieldData(originalPKs)
	task.partialUpdateOriginalFields = cloneFieldDataList(task.req.GetFieldsData())
	task.result = &milvuspb.MutationResult{
		IDs: partialUpdateCASIDs(finalInsertPKs),
	}
	task.deletePKs = partialUpdateCASIDs(deletePKs)
	task.idAllocator = &allocator.IDAllocator{}
	setPartialUpdateCASTestChannels(task, partialUpdateCASTestVChannels[:1])
	task.upsertMsg = &msgstream.UpsertMsg{
		InsertMsg: &msgstream.InsertMsg{
			BaseMsg: msgstream.BaseMsg{
				Ctx:            context.Background(),
				BeginTimestamp: task.BeginTs(),
				EndTimestamp:   task.BeginTs(),
			},
			InsertRequest: &msgpb.InsertRequest{
				Base: commonpbutil.NewMsgBase(
					commonpbutil.WithMsgType(commonpb.MsgType_Insert),
					commonpbutil.WithTimeStamp(task.BeginTs()),
				),
				CollectionName: task.req.GetCollectionName(),
				CollectionID:   task.collectionID,
				PartitionName:  task.req.GetPartitionName(),
				FieldsData:     []*schemapb.FieldData{partialUpdateCASPKFieldData(finalInsertPKs)},
				NumRows:        uint64(len(finalInsertPKs)),
				Version:        msgpb.InsertDataVersion_ColumnBased,
				DbName:         task.req.GetDbName(),
				RowIDs:         rowIDs,
				Timestamps:     timestamps,
			},
		},
		DeleteMsg: &msgstream.DeleteMsg{
			DeleteRequest: &msgpb.DeleteRequest{
				Base: commonpbutil.NewMsgBase(
					commonpbutil.WithMsgType(commonpb.MsgType_Delete),
					commonpbutil.WithTimeStamp(task.BeginTs()),
				),
				DbName:         task.req.GetDbName(),
				CollectionName: task.req.GetCollectionName(),
				CollectionID:   task.collectionID,
				PrimaryKeys:    partialUpdateCASIDs(deletePKs),
				NumRows:        int64(len(deletePKs)),
				PartitionName:  task.req.GetPartitionName(),
			},
		},
	}
	initPreparedPartialTestState(t, task)
	return task
}

func TestRepackInsertDataForStreamingServiceCASMetadata(t *testing.T) {
	mockCache := &metacache.MetaCache{}
	partitionPatch := mockey.Mock((*metacache.MetaCache).GetPartitionID).Return(int64(200), nil).Build()
	defer partitionPatch.UnPatch()

	newInput := func() (*UpsertTask, string, map[string]*messagespb.PartialUpdateCAS) {
		task := partialUpdateCASRealPackTestTask(t, []int64{10}, []int64{10}, nil)
		vchannel := partialUpdateCASTestVChannels[0]
		return task, vchannel, map[string]*messagespb.PartialUpdateCAS{
			vchannel: {
				ReadTs:               100,
				ObservedPchannelTerm: 1,
			},
		}
	}

	task, vchannel, groups := newInput()
	msgs, err := repackInsertDataForStreamingService(
		context.Background(),
		mockCache,
		[]string{vchannel},
		task.upsertMsg.InsertMsg,
		task.result,
		nil,
		1,
		groups,
		nil,
	)
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	require.True(t, streamingmessage.HasPartialUpdateCAS(msgs[0]))

	task, vchannel, _ = newInput()
	_, err = repackInsertDataForStreamingService(
		context.Background(),
		mockCache,
		[]string{vchannel},
		task.upsertMsg.InsertMsg,
		task.result,
		nil,
		1,
		map[string]*messagespb.PartialUpdateCAS{},
		nil,
	)
	require.Error(t, err)

	task, vchannel, _ = newInput()
	_, err = repackInsertDataForStreamingService(
		context.Background(),
		mockCache,
		[]string{vchannel},
		task.upsertMsg.InsertMsg,
		task.result,
		nil,
		1,
		map[string]*messagespb.PartialUpdateCAS{vchannel: nil},
		nil,
	)
	require.Error(t, err)

	task, vchannel, groups = newInput()
	groups[vchannel].ReadTs = 0
	_, err = repackInsertDataForStreamingService(
		context.Background(),
		mockCache,
		[]string{vchannel},
		task.upsertMsg.InsertMsg,
		task.result,
		nil,
		1,
		groups,
		nil,
	)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
}

func TestRepackInsertDataForStreamingServiceProducesSingleMessageWithCASMetadata(t *testing.T) {
	oldSplitChunkProxy := paramtable.Get().ProxyCfg.SplitChunkProxy.SwapTempValue("false")
	t.Cleanup(func() { paramtable.Get().ProxyCfg.SplitChunkProxy.SwapTempValue(oldSplitChunkProxy) })
	mockCache := &metacache.MetaCache{}
	partitionPatch := mockey.Mock((*metacache.MetaCache).GetPartitionID).Return(int64(200), nil).Build()
	defer partitionPatch.UnPatch()

	pks := []int64{10, 20}
	task := partialUpdateCASRealPackTestTask(t, pks, pks, nil)
	vchannel := partialUpdateCASTestVChannels[0]
	groups := map[string]*messagespb.PartialUpdateCAS{
		vchannel: {
			ReadTs:               100,
			ObservedPchannelTerm: 1,
		},
	}

	msgs, err := repackInsertDataForStreamingService(
		context.Background(),
		mockCache,
		[]string{vchannel},
		task.upsertMsg.InsertMsg,
		task.result,
		nil,
		1,
		groups,
		nil,
	)
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	require.True(t, streamingmessage.HasPartialUpdateCAS(msgs[0]))
	meta := partialUpdateCASOf(t, msgs[0])
	require.True(t, proto.Equal(groups[vchannel], meta))

	insert := streamingmessage.MustAsMutableInsertMessageV1(msgs[0])
	require.Equal(t, uint64(len(pks)), insert.Header().GetPartitions()[0].GetRows())
	require.Equal(t, []int64{101, 102}, insert.MustBody().GetRowIDs())
}

func TestRepackInsertDataForStreamingServiceSwitchesCASChunkOwner(t *testing.T) {
	mockCache := &metacache.MetaCache{}
	partitionPatch := mockey.Mock((*metacache.MetaCache).GetPartitionID).Return(int64(200), nil).Build()
	defer partitionPatch.UnPatch()

	pks := []int64{10, 20}
	task := partialUpdateCASRealPackTestTask(t, pks, pks, nil)
	vchannel := partialUpdateCASTestVChannels[0]
	groups := map[string]*messagespb.PartialUpdateCAS{
		vchannel: {
			ReadTs:               100,
			ObservedPchannelTerm: 1,
		},
	}

	oldSplitChunkProxy := paramtable.Get().ProxyCfg.SplitChunkProxy.SwapTempValue("false")
	t.Cleanup(func() { paramtable.Get().ProxyCfg.SplitChunkProxy.SwapTempValue(oldSplitChunkProxy) })
	unsplit, err := repackInsertDataForStreamingService(
		context.Background(),
		mockCache,
		[]string{vchannel},
		task.upsertMsg.InsertMsg,
		task.result,
		nil,
		1,
		groups,
		nil,
	)
	require.NoError(t, err)
	require.Len(t, unsplit, 1)

	oldMaxMessageSize := paramtable.Get().PulsarCfg.MaxMessageSize.SwapTempValue(strconv.Itoa(unsplit[0].EstimateSize() - 1))
	t.Cleanup(func() { paramtable.Get().PulsarCfg.MaxMessageSize.SwapTempValue(oldMaxMessageSize) })

	paramtable.Get().ProxyCfg.SplitChunkProxy.SwapTempValue("true")
	proxySplit, err := repackInsertDataForStreamingService(
		context.Background(),
		mockCache,
		[]string{vchannel},
		task.upsertMsg.InsertMsg,
		task.result,
		nil,
		1,
		groups,
		nil,
	)
	require.NoError(t, err)
	require.Len(t, proxySplit, 2)
	for _, msg := range proxySplit {
		require.LessOrEqual(t, msg.EstimateSize(), unsplit[0].EstimateSize()-1)
		require.True(t, streamingmessage.HasPartialUpdateCAS(msg))
	}

	paramtable.Get().ProxyCfg.SplitChunkProxy.SwapTempValue("false")
	snSplit, err := repackInsertDataForStreamingService(
		context.Background(),
		mockCache,
		[]string{vchannel},
		task.upsertMsg.InsertMsg,
		task.result,
		nil,
		1,
		groups,
		nil,
	)
	require.NoError(t, err)
	require.Len(t, snSplit, 1)
}

func TestRepackInsertDataByPartitionForStreamingServiceRejectsMisalignedSource(t *testing.T) {
	oldSplitChunkProxy := paramtable.Get().ProxyCfg.SplitChunkProxy.SwapTempValue("false")
	t.Cleanup(func() { paramtable.Get().ProxyCfg.SplitChunkProxy.SwapTempValue(oldSplitChunkProxy) })
	task := partialUpdateCASRealPackTestTask(t, []int64{10}, []int64{10}, nil)
	// A source column shorter than NumRows is a proxy-internal contract
	// violation and must fail before materialization.
	task.upsertMsg.InsertMsg.FieldsData = []*schemapb.FieldData{
		{
			Type: schemapb.DataType_VarChar,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_StringData{
						StringData: &schemapb.StringArray{},
					},
				},
			},
		},
	}

	_, err := repackInsertDataByPartitionForStreamingService(
		context.Background(),
		200,
		"_default",
		[]int{0},
		partialUpdateCASTestVChannels[0],
		task.upsertMsg.InsertMsg,
		nil,
		1,
		nil,
		nil,
	)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
}

func TestRepackInsertDataWithPartitionKeyForStreamingServiceCASMetadata(t *testing.T) {
	mockCache := NewMockCache(t)
	mockCache.EXPECT().
		GetPartitions(mock.Anything, mock.Anything, mock.Anything).
		Return(map[string]int64{"_default_0": 200}, nil).
		Maybe()
	mockCache.EXPECT().
		GetPartitionID(mock.Anything, mock.Anything, mock.Anything, "_default_0").
		Return(int64(200), nil).
		Maybe()

	newInput := func() (*UpsertTask, string, map[string]*messagespb.PartialUpdateCAS) {
		task := partialUpdateCASRealPackTestTask(t, []int64{10}, []int64{10}, nil)
		task.partitionKeys = partialUpdateCASPKFieldData([]int64{10})
		vchannel := partialUpdateCASTestVChannels[0]
		return task, vchannel, map[string]*messagespb.PartialUpdateCAS{
			vchannel: {
				ReadTs:               100,
				ObservedPchannelTerm: 1,
			},
		}
	}

	task, vchannel, groups := newInput()
	msgs, err := repackInsertDataWithPartitionKeyForStreamingService(
		context.Background(),
		mockCache,
		[]string{vchannel},
		task.upsertMsg.InsertMsg,
		task.result,
		task.partitionKeys,
		nil,
		task.schema.CollectionSchema,
		1,
		groups,
		nil,
	)
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	require.True(t, streamingmessage.HasPartialUpdateCAS(msgs[0]))

	task, vchannel, _ = newInput()
	_, err = repackInsertDataWithPartitionKeyForStreamingService(
		context.Background(),
		mockCache,
		[]string{vchannel},
		task.upsertMsg.InsertMsg,
		task.result,
		task.partitionKeys,
		nil,
		task.schema.CollectionSchema,
		1,
		map[string]*messagespb.PartialUpdateCAS{},
		nil,
	)
	require.Error(t, err)

	task, vchannel, _ = newInput()
	_, err = repackInsertDataWithPartitionKeyForStreamingService(
		context.Background(),
		mockCache,
		[]string{vchannel},
		task.upsertMsg.InsertMsg,
		task.result,
		task.partitionKeys,
		nil,
		task.schema.CollectionSchema,
		1,
		map[string]*messagespb.PartialUpdateCAS{vchannel: nil},
		nil,
	)
	require.Error(t, err)

	task, vchannel, groups = newInput()
	groups[vchannel].ReadTs = 0
	_, err = repackInsertDataWithPartitionKeyForStreamingService(
		context.Background(),
		mockCache,
		[]string{vchannel},
		task.upsertMsg.InsertMsg,
		task.result,
		task.partitionKeys,
		nil,
		task.schema.CollectionSchema,
		1,
		groups,
		nil,
	)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
}

func TestRepackInsertDataWithPartitionKeyForStreamingServiceProducesSingleMessageWithCASMetadata(t *testing.T) {
	oldSplitChunkProxy := paramtable.Get().ProxyCfg.SplitChunkProxy.SwapTempValue("false")
	t.Cleanup(func() { paramtable.Get().ProxyCfg.SplitChunkProxy.SwapTempValue(oldSplitChunkProxy) })
	mockCache := NewMockCache(t)
	mockCache.EXPECT().
		GetPartitions(mock.Anything, mock.Anything, mock.Anything).
		Return(map[string]int64{"_default_0": 200}, nil).
		Maybe()
	mockCache.EXPECT().
		GetPartitionID(mock.Anything, mock.Anything, mock.Anything, "_default_0").
		Return(int64(200), nil).
		Maybe()

	pks := []int64{10, 20}
	task := partialUpdateCASRealPackTestTask(t, pks, pks, nil)
	task.partitionKeys = partialUpdateCASPKFieldData(pks)
	vchannel := partialUpdateCASTestVChannels[0]
	groups := map[string]*messagespb.PartialUpdateCAS{
		vchannel: {
			ReadTs:               100,
			ObservedPchannelTerm: 1,
		},
	}

	msgs, err := repackInsertDataWithPartitionKeyForStreamingService(
		context.Background(),
		mockCache,
		[]string{vchannel},
		task.upsertMsg.InsertMsg,
		task.result,
		task.partitionKeys,
		nil,
		task.schema.CollectionSchema,
		1,
		groups,
		nil,
	)
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	require.True(t, streamingmessage.HasPartialUpdateCAS(msgs[0]))
	meta := partialUpdateCASOf(t, msgs[0])
	require.True(t, proto.Equal(groups[vchannel], meta))

	insert := streamingmessage.MustAsMutableInsertMessageV1(msgs[0])
	require.Equal(t, uint64(len(pks)), insert.Header().GetPartitions()[0].GetRows())
	require.Equal(t, []int64{101, 102}, insert.MustBody().GetRowIDs())
}

func TestInsertTaskExecuteSelectsPartitionRouting(t *testing.T) {
	for _, partitionKey := range []bool{false, true} {
		t.Run(map[bool]string{false: "primary key", true: "partition key"}[partitionKey], func(t *testing.T) {
			primaryPatch := mockey.Mock(repackInsertDataForStreamingService).
				Return([]streamingmessage.MutableMessage{}, nil).
				Build()
			defer primaryPatch.UnPatch()
			partitionPatch := mockey.Mock(repackInsertDataWithPartitionKeyForStreamingService).
				Return([]streamingmessage.MutableMessage{}, nil).
				Build()
			defer partitionPatch.UnPatch()

			fakeWAL := newPartialUpdateCASTestWAL(t, 1)
			oldWAL := streaming.WAL()
			streaming.SetWALForTest(fakeWAL)
			t.Cleanup(func() { streaming.SetWALForTest(oldWAL) })

			task := &InsertTask{
				baseTask:     baseTask{MetaCache: NewMockCache(t)},
				ctx:          context.Background(),
				collectionID: 1001,
				insertMsg: &msgstream.InsertMsg{InsertRequest: &msgpb.InsertRequest{
					Base:           &commonpb.MsgBase{},
					DbName:         "test_db",
					CollectionName: "test_collection",
					CollectionID:   2002,
				}},
				result: &milvuspb.MutationResult{},
				chMgr: channelmgr.NewChannelsMgr(func(typeutil.UniqueID) (channelmgr.ChannelInfo, error) {
					return channelmgr.ChannelInfo{
						VChans: []string{partialUpdateCASTestVChannels[0]},
						PChans: []string{funcutil.ToPhysicalChannel(partialUpdateCASTestVChannels[0])},
					}, nil
				}),
				schema: &schemapb.CollectionSchema{},
			}
			if partitionKey {
				task.partitionKeys = partialUpdateCASPKFieldData([]int64{10})
			}

			require.NoError(t, task.Execute(context.Background()))
			require.Equal(t, int64(1001), task.insertMsg.GetCollectionID())
			require.Equal(t, 1, fakeWAL.appendCalls)
		})
	}
}

func TestPackInsertMessageUsesPartitionKeyRouting(t *testing.T) {
	task := partialUpdateCASRealPackTestTask(t, []int64{10, 20}, []int64{20, 10}, nil)
	task.partitionKeys = partialUpdateCASPKFieldData([]int64{20, 10})
	task.partialState.writeChannels = nil
	collectionPatch := mockey.Mock((*metacache.MetaCache).GetCollectionID).Return(task.collectionID, nil).Build()
	defer collectionPatch.UnPatch()
	partitionPatch := mockey.Mock(repackInsertDataWithPartitionKeyForStreamingService).To(
		func(_ context.Context, _ Cache, channels []string, insert *msgstream.InsertMsg,
			result *milvuspb.MutationResult, _ *schemapb.FieldData, _ *streamingmessage.CipherConfig,
			_ *schemapb.CollectionSchema, _ int32, _ map[string]*messagespb.PartialUpdateCAS,
			_ *insertIdempotencyDecoration,
		) ([]streamingmessage.MutableMessage, error) {
			require.Same(t, task.result, result)
			require.Equal(t, []int64{20, 10}, result.GetIDs().GetIntId().GetData())
			_, err := assignChannelsByPK(result.GetIDs(), channels, insert)
			return nil, err
		},
	).Build()
	defer partitionPatch.UnPatch()

	msgs, err := task.packInsertMessage(context.Background(), nil)
	require.NoError(t, err)
	require.Empty(t, msgs)
	require.Equal(t, []string{partialUpdateCASTestVChannels[0], partialUpdateCASTestVChannels[0]}, task.partialState.writeChannels)
}

func TestPackInsertMessageUsesFinalInsertIDsForRouting(t *testing.T) {
	task := partialUpdateCASRealPackTestTask(t, []int64{10, 20}, []int64{10, 1001}, []int64{10})
	task.req.PartialUpdate = false
	task.partialState = nil
	// Packing must use the collection resolved during PreExecute, not resolve
	// the mutable request name again.
	task.MetaCache = NewMockCache(t)
	task.upsertMsg.InsertMsg.CollectionName = "moving_alias"
	task.upsertMsg.InsertMsg.CollectionID = task.collectionID + 1

	var routingIDs *schemapb.IDs
	repackPatch := mockey.Mock(repackInsertDataForStreamingService).To(
		func(
			_ context.Context,
			_ Cache,
			_ []string,
			insertMsg *msgstream.InsertMsg,
			result *milvuspb.MutationResult,
			_ *streamingmessage.CipherConfig,
			_ int32,
			_ map[string]*messagespb.PartialUpdateCAS,
			_ *insertIdempotencyDecoration,
		) ([]streamingmessage.MutableMessage, error) {
			require.Equal(t, task.collectionID, insertMsg.GetCollectionID())
			routingIDs = result.GetIDs()
			primaryData, err := typeutil.GetPrimaryFieldData(insertMsg.GetFieldsData(), task.schema.GetFields()[0])
			require.NoError(t, err)
			payloadIDs, err := parsePrimaryFieldData2IDs(primaryData)
			require.NoError(t, err)
			require.True(t, proto.Equal(payloadIDs, routingIDs))
			return nil, nil
		},
	).Build()
	defer repackPatch.UnPatch()

	msgs, err := task.packInsertMessage(context.Background(), nil)
	require.NoError(t, err)
	require.Empty(t, msgs)
	require.Equal(t, []int64{10, 1001}, routingIDs.GetIntId().GetData())
	require.True(t, proto.Equal(routingIDs, task.result.GetIDs()))
}

func TestPackDeleteMessageSkipsEmptyPrimaryKeys(t *testing.T) {
	task := &UpsertTask{
		upsertMsg: &msgstream.UpsertMsg{
			DeleteMsg: &msgstream.DeleteMsg{DeleteRequest: &msgpb.DeleteRequest{
				PrimaryKeys: &schemapb.IDs{},
			}},
		},
	}

	msgs, err := task.packDeleteMessage(context.Background(), nil)
	require.NoError(t, err)
	require.Empty(t, msgs)
}

// The message cipher is registered once per process. Re-exec this test so the
// fixture cannot replace, or leak into, another test's cipher registration.
func TestUpsertDeleteMessageCipher(t *testing.T) {
	if os.Getenv("MILVUS_TEST_UPSERT_DELETE_CIPHER") == "" {
		executable, err := os.Executable()
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		cmd := exec.CommandContext(ctx, executable, "-test.run=^TestUpsertDeleteMessageCipher$", "-test.v") // #nosec G204 -- Re-exec the current test binary with a fixed test filter.
		cmd.Env = append(os.Environ(), "MILVUS_TEST_UPSERT_DELETE_CIPHER=1")
		output, err := cmd.CombinedOutput()
		t.Logf("%s", output)
		require.NoError(t, err)
		return
	}

	paramtable.Init()
	oldSplit := paramtable.Get().ProxyCfg.SplitChunkProxy.SwapTempValue("false")
	t.Cleanup(func() { paramtable.Get().ProxyCfg.SplitChunkProxy.SwapTempValue(oldSplit) })
	key := make([]byte, 32)
	_, err := rand.Read(key)
	require.NoError(t, err)
	block, err := aes.NewCipher(key)
	require.NoError(t, err)
	aead, err := cipher.NewGCM(block)
	require.NoError(t, err)
	fixture := &upsertMessageTestCipher{aead: aead}
	streamingmessage.RegisterCipher(fixture)

	for _, tc := range []struct {
		name           string
		clusterEnabled bool
		collectionEZ   bool
		stringPK       bool
		failGet        bool
		failEncrypt    bool
	}{
		{name: "cmek_int64", clusterEnabled: true, collectionEZ: true},
		{name: "cmek_varchar", clusterEnabled: true, collectionEZ: true, stringPK: true},
		{name: "plain_int64", clusterEnabled: true},
		{name: "plain_varchar", clusterEnabled: true, stringPK: true},
		{name: "cluster_disabled", collectionEZ: true},
		{name: "delete_key_unavailable", clusterEnabled: true, collectionEZ: true, failGet: true},
		{name: "delete_encrypt_failure", clusterEnabled: true, collectionEZ: true, failEncrypt: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			*fixture = upsertMessageTestCipher{aead: aead, failGet: tc.failGet, failEncrypt: tc.failEncrypt}
			patch := mockey.Mock(hookutil.IsClusterEncryptionEnabled).Return(tc.clusterEnabled).Build()
			t.Cleanup(func() { patch.UnPatch() })
			allocPatch := mockey.Mock((*allocator.IDAllocator).Alloc).Return(int64(1000), int64(1001), nil).Build()
			t.Cleanup(func() { allocPatch.UnPatch() })

			ids := &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{101, 202}}}}
			field := &schemapb.FieldData{
				FieldId: 100, FieldName: "pk", Type: schemapb.DataType_Int64,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: ids.GetIntId()}}},
			}
			if tc.stringPK {
				ids = &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: []string{"private-upsert-pk-alpha", "private-upsert-pk-beta"}}}}
				field.Type = schemapb.DataType_VarChar
				field.Field = &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_StringData{StringData: ids.GetStrId()}}}
			}
			collectionSchema := &schemapb.CollectionSchema{Name: "upsert_cipher", Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: field.Type},
			}}
			if tc.collectionEZ {
				collectionSchema.Properties = []*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: "7"}}
			}
			schema, err := newSchemaInfo(collectionSchema)
			require.NoError(t, err)
			cache := NewMockCache(t)
			cache.EXPECT().GetPartitionID(mock.Anything, "db", "upsert_cipher", "_default").Return(int64(20), nil)
			channels := channelmgr.NewMockChannelsMgr(t)
			channels.EXPECT().GetVChannels(int64(10)).Return([]string{"test_10v0"}, nil)
			task := &UpsertTask{
				baseTask: baseTask{MetaCache: cache},
				ctx:      context.Background(), req: &milvuspb.UpsertRequest{Base: &commonpb.MsgBase{MsgID: 1}, CollectionName: "upsert_cipher"},
				collectionID: 10, schema: schema, chMgr: channels, idAllocator: &allocator.IDAllocator{}, oldIDs: ids,
				result: &milvuspb.MutationResult{IDs: ids},
				upsertMsg: &msgstream.UpsertMsg{
					InsertMsg: &msgstream.InsertMsg{BaseMsg: msgstream.BaseMsg{BeginTimestamp: 12345}, InsertRequest: &msgpb.InsertRequest{
						Base: &commonpb.MsgBase{}, DbName: "db", CollectionName: "upsert_cipher", PartitionName: "_default",
						NumRows: 2, RowIDs: []int64{1, 2}, Timestamps: []uint64{12345, 12345}, FieldsData: []*schemapb.FieldData{field}, Version: msgpb.InsertDataVersion_ColumnBased,
					}},
					DeleteMsg: &msgstream.DeleteMsg{DeleteRequest: &msgpb.DeleteRequest{DbName: "db", CollectionName: "upsert_cipher", CollectionID: 10, PartitionID: 20, PartitionName: "_default"}},
				},
			}
			task.SetTs(12345)
			wal := mock_streaming.NewMockWALAccesser(t)
			oldWAL := streaming.WAL()
			streaming.SetWALForTest(wal)
			t.Cleanup(func() { streaming.SetWALForTest(oldWAL) })
			var persisted []*messagespb.Message
			if !tc.failGet && !tc.failEncrypt {
				wal.EXPECT().AppendMessages(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(
					func(_ context.Context, msgs ...streamingmessage.MutableMessage) streaming.AppendResponses {
						responses := streamingtypes.NewAppendResponseN(len(msgs))
						for i, msg := range msgs {
							// WAL backends serialize this representation. Payload() would
							// decrypt first and cannot prove what is actually written.
							persisted = append(persisted, proto.Clone(msg.IntoMessageProto()).(*messagespb.Message))
							responses.FillResponseAtIdx(streamingtypes.AppendResponse{AppendResult: &streamingtypes.AppendResult{TimeTick: 12346}}, i)
						}
						return responses
					}).Once()
			}
			err = task.Execute(context.Background())
			if tc.failGet || tc.failEncrypt {
				require.ErrorIs(t, err, merr.ErrServiceInternal)
				wal.AssertNotCalled(t, "AppendMessages", mock.Anything, mock.Anything, mock.Anything)
				require.Len(t, fixture.encryptorContexts, 2, "insert must succeed before the delete failure")
				return
			}
			require.NoError(t, err)
			require.Len(t, persisted, 2)
			encrypted := tc.clusterEnabled && tc.collectionEZ
			for _, wire := range persisted {
				restored := streamingmessage.NewMutableMessageBeforeAppend(wire.Payload, wire.Properties)
				if encrypted {
					if restored.MessageType() == streamingmessage.MessageTypeDelete {
						plain := &msgpb.DeleteRequest{}
						require.False(t, proto.Unmarshal(wire.Payload, plain) == nil && proto.Equal(ids, plain.PrimaryKeys), "WAL raw delete payload exposes primary keys without decryption")
					}
					require.NotContains(t, string(wire.Payload), "upsert_cipher")
					header := &messagespb.CipherHeader{}
					require.NoError(t, streamingmessage.DecodeProto(wire.Properties["_ch"], header))
					require.Equal(t, int64(7), header.EzId)
					require.Equal(t, int64(10), header.CollectionId)
					require.Equal(t, []byte("test-edek"), header.SafeKey)
				} else {
					require.NotContains(t, wire.Properties, "_ch")
				}
				switch restored.MessageType() {
				case streamingmessage.MessageTypeInsert:
					body, err := streamingmessage.MustAsMutableInsertMessageV1(restored).Body(context.Background())
					require.NoError(t, err)
					require.True(t, proto.Equal(field, body.FieldsData[0]))
				case streamingmessage.MessageTypeDelete:
					body, err := streamingmessage.MustAsMutableDeleteMessageV1(restored).Body(context.Background())
					require.NoError(t, err)
					require.True(t, proto.Equal(ids, body.PrimaryKeys))
					require.Equal(t, []uint64{12345, 12345}, body.Timestamps)
					require.Equal(t, int64(10), body.CollectionID)
					require.Equal(t, int64(2), body.NumRows)
					plain, err := proto.Marshal(body)
					require.NoError(t, err)
					if encrypted {
						require.NotEqual(t, plain, wire.Payload)
					} else {
						require.Equal(t, plain, wire.Payload)
					}
				default:
					t.Fatalf("unexpected message type %v", restored.MessageType())
				}
			}
			if encrypted {
				require.Equal(t, []streamingmessage.CipherConfig{{EzID: 7, CollectionID: 10}, {EzID: 7, CollectionID: 10}}, fixture.encryptorContexts)
			} else {
				require.Empty(t, fixture.encryptorContexts)
			}
		})
	}
}

type upsertMessageTestCipher struct {
	hook.Cipher
	aead              cipher.AEAD
	encryptorContexts []streamingmessage.CipherConfig
	encryptCalls      int
	failGet           bool
	failEncrypt       bool
}

func (c *upsertMessageTestCipher) GetEncryptor(ezID, collectionID int64) (hook.Encryptor, []byte, error) {
	c.encryptorContexts = append(c.encryptorContexts, streamingmessage.CipherConfig{EzID: ezID, CollectionID: collectionID})
	if c.failGet && len(c.encryptorContexts) == 2 {
		return nil, nil, merr.ErrServiceInternal
	}
	return c, []byte("test-edek"), nil
}

func (c *upsertMessageTestCipher) GetDecryptor(ezID, collectionID int64, safeKey []byte) (hook.Decryptor, error) {
	if ezID != 7 || collectionID != 10 || string(safeKey) != "test-edek" {
		return nil, merr.ErrServiceInternal
	}
	return c, nil
}

func (c *upsertMessageTestCipher) Encrypt(plain []byte) ([]byte, error) {
	c.encryptCalls++
	if c.failEncrypt && c.encryptCalls == 2 {
		return nil, merr.ErrServiceInternal
	}
	nonce := make([]byte, c.aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return nil, err
	}
	return c.aead.Seal(nonce, nonce, plain, nil), nil
}

func (c *upsertMessageTestCipher) Decrypt(data []byte) ([]byte, error) {
	if len(data) < c.aead.NonceSize() {
		return nil, merr.ErrServiceInternal
	}
	return c.aead.Open(nil, data[:c.aead.NonceSize()], data[c.aead.NonceSize():], nil)
}

func TestFullAutoIDRoutesExistingInsertAndDeleteTogether(t *testing.T) {
	metacache.MockWriteSchemaForTest(t)
	const (
		existingPK  = int64(10)
		generatedPK = int64(1001)
	)
	task := newFullAutoIDUpsertPreExecuteTask()
	task.EnableWriteUsage()
	task.MetaCache = &metacache.MetaCache{}
	task.collectionID = 1001
	task.req.Base = commonpbutil.NewMsgBase(commonpbutil.WithMsgType(commonpb.MsgType_Upsert))
	task.SetTs(12345)
	setPartialUpdateCASTestChannels(task, partialUpdateCASTestVChannels)

	m := mockey.Mock((*metacache.MetaCache).GetCollectionID).Return(task.collectionID, nil).Build()
	defer m.UnPatch()
	m = mockey.Mock((*metacache.MetaCache).GetCollectionInfo).Return(&collectionInfo{Schema: task.schema}, nil).Build()
	defer m.UnPatch()
	m = mockey.Mock((*metacache.MetaCache).GetCollectionSchema).Return(task.schema, nil).Build()
	defer m.UnPatch()
	m = mockey.Mock((*metacache.MetaCache).GetPartitionInfo).Return(&partitionInfo{Name: "_default"}, nil).Build()
	defer m.UnPatch()
	m = mockey.Mock(dql.IsPartitionKeyMode).Return(false, nil).Build()
	defer m.UnPatch()
	m = mockey.Mock((*metacache.MetaCache).GetPartitionID).Return(int64(200), nil).Build()
	defer m.UnPatch()
	nextID := generatedPK
	m = mockey.Mock((*allocator.IDAllocator).Alloc).To(func(_ *allocator.IDAllocator, count uint32) (int64, int64, error) {
		begin := nextID
		nextID += int64(count)
		return begin, nextID, nil
	}).Build()
	defer m.UnPatch()
	m = mockey.Mock(channelmgr.GetActiveWALName).Return(streamingmessage.WALNameRocksmq).Build()
	defer m.UnPatch()
	reads := 0
	m = mockey.Mock(retrieveByPKs).To(func(_ context.Context, _ *UpsertTask, ids *schemapb.IDs, outputFields []string) (*milvuspb.QueryResults, segcore.StorageCost, error) {
		reads++
		require.Equal(t, []int64{existingPK, 20}, ids.GetIntId().GetData())
		require.Equal(t, []string{"id"}, outputFields)
		return &milvuspb.QueryResults{Status: merr.Success(), FieldsData: []*schemapb.FieldData{partialUpdateCASPKFieldData([]int64{existingPK})}}, segcore.StorageCost{}, nil
	}).Build()
	defer m.UnPatch()
	fakeWAL := newPartialUpdateCASTestWAL(t, 9)
	oldWAL := streaming.WAL()
	streaming.SetWALForTest(fakeWAL)
	defer streaming.SetWALForTest(oldWAL)

	require.NoError(t, task.PreExecute(context.Background()))
	require.Equal(t, []int64{generatedPK + 1, generatedPK + 2}, task.rowIDs)
	require.NoError(t, task.Execute(context.Background()))
	require.NoError(t, task.PostExecute(context.Background()))
	require.EqualValues(t, 2*(8+4)+8, task.WriteBytes())
	require.Equal(t, 1, reads)
	require.Equal(t, 1, fakeWAL.appendCalls)
	require.Zero(t, fakeWAL.resolveCalls, "Full Upsert must not prepare CAS terms")
	var insertMsgs, deleteMsgs []streamingmessage.MutableMessage
	for _, msg := range fakeWAL.appended {
		proof := partialUpdateCASOf(t, msg)
		require.Nil(t, proof)
		if msg.MessageType() == streamingmessage.MessageTypeInsert {
			insertMsgs = append(insertMsgs, msg)
		} else {
			require.Equal(t, streamingmessage.MessageTypeDelete, msg.MessageType())
			deleteMsgs = append(deleteMsgs, msg)
		}
	}

	insertChannels := make(map[int64]string)
	for _, msg := range insertMsgs {
		body := streamingmessage.MustAsMutableInsertMessageV1(msg).MustBody()
		primaryData, err := typeutil.GetPrimaryFieldData(body.GetFieldsData(), task.schema.GetFields()[0])
		require.NoError(t, err)
		ids, err := parsePrimaryFieldData2IDs(primaryData)
		require.NoError(t, err)
		for _, id := range ids.GetIntId().GetData() {
			insertChannels[id] = msg.VChannel()
		}
	}
	require.Contains(t, insertChannels, existingPK)
	require.Contains(t, insertChannels, generatedPK)
	require.Equal(t, []int64{existingPK, generatedPK}, task.result.GetIDs().GetIntId().GetData())
	expectedChannels := groupPartialUpdateCASIntPKs(t, task.result.GetIDs().GetIntId().GetData(), partialUpdateCASTestVChannels)
	for channel, ids := range expectedChannels {
		for _, id := range ids {
			require.Equal(t, channel, insertChannels[id])
		}
	}

	deleteChannels := make(map[int64]string)
	for _, msg := range deleteMsgs {
		body := streamingmessage.MustAsMutableDeleteMessageV1(msg).MustBody()
		for _, id := range body.GetPrimaryKeys().GetIntId().GetData() {
			deleteChannels[id] = msg.VChannel()
		}
	}
	require.Equal(t, map[int64]string{existingPK: insertChannels[existingPK]}, deleteChannels)
	require.NotContains(t, deleteChannels, generatedPK)
}

func TestAppendUpsertAttemptMapsSchemaVersionMismatch(t *testing.T) {
	task, insertMsgs, _ := partialUpdateCASTestTask(t, false, []int64{10}, []int64{10}, nil)
	fakeWAL := newPartialUpdateCASTestWAL(t, 1)
	fakeWAL.appendHook = func(context.Context, ...streamingmessage.MutableMessage) streaming.AppendResponses {
		return streaming.AppendResponses{Responses: []streaming.AppendResponse{{
			Error: streamingstatus.NewSchemaVersionMismatch("schema changed"),
		}}}
	}
	oldWAL := streaming.WAL()
	streaming.SetWALForTest(fakeWAL)
	t.Cleanup(func() { streaming.SetWALForTest(oldWAL) })
	insertPatch := mockey.Mock((*UpsertTask).packInsertMessage).Return(insertMsgs, nil).Build()
	defer insertPatch.UnPatch()
	deletePatch := mockey.Mock((*UpsertTask).packDeleteMessage).Return(nil, nil).Build()
	defer deletePatch.UnPatch()

	err := task.appendUpsertAttempt(context.Background(), nil)
	require.ErrorIs(t, err, merr.ErrCollectionSchemaMismatch)
}

func TestAttachPartialUpdateCASRejectsMissingMarker(t *testing.T) {
	task, insertMsgs, _ := partialUpdateCASTestTask(t, true, []int64{10}, []int64{10}, nil)
	require.NotEmpty(t, insertMsgs)
	task.partialUpdateCASGroups = map[string]*messagespb.PartialUpdateCAS{
		insertMsgs[0].VChannel(): {
			ReadTs:               100,
			ObservedPchannelTerm: 1,
		},
	}
	err := task.attachPartialUpdateCAS(insertMsgs[:1])
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	require.Contains(t, err.Error(), "missing CAS metadata")
}

func partialUpdateCASStringTestTask(
	t *testing.T,
	originalPKs []string,
	finalInsertPKs []string,
	deletePKs []string,
) (*UpsertTask, []streamingmessage.MutableMessage, []streamingmessage.MutableMessage) {
	task := createTestUpdateTask()
	task.SetTs(12345)
	task.schema.CollectionSchema.Fields[0].DataType = schemapb.DataType_VarChar
	task.req.PartialUpdate = true
	task.req.FieldOps = []*schemapb.FieldPartialUpdateOp{{
		FieldName: "name",
		Op:        schemapb.FieldPartialUpdateOp_ARRAY_APPEND,
	}}
	task.req.NumRows = uint32(len(originalPKs))
	task.req.FieldsData[0] = partialUpdateCASStringPKFieldData(originalPKs)
	task.partialUpdateOriginalFields = cloneFieldDataList(task.req.GetFieldsData())
	task.result = &milvuspb.MutationResult{
		IDs: partialUpdateCASStringIDs(finalInsertPKs),
	}
	task.deletePKs = partialUpdateCASStringIDs(deletePKs)
	task.upsertMsg = &msgstream.UpsertMsg{
		InsertMsg: &msgstream.InsertMsg{InsertRequest: &msgpb.InsertRequest{}},
		DeleteMsg: &msgstream.DeleteMsg{DeleteRequest: &msgpb.DeleteRequest{}},
	}
	setPartialUpdateCASTestChannels(task, partialUpdateCASTestVChannels)
	insertMsgs, deleteMsgs := buildPartialUpdateCASStringTestMessages(t, task.collectionID, partialUpdateCASTestVChannels, finalInsertPKs, deletePKs, nil)
	initPreparedPartialTestState(t, task)
	return task, insertMsgs, deleteMsgs
}

func TestPartialUpdateAppendAcceptsBuilderCASMetadata(t *testing.T) {
	task, _, _ := partialUpdateCASTestTask(t, true, []int64{10, 20, 30}, []int64{20, 10, 30}, []int64{20})
	fakeWAL := newPartialUpdateCASTestWAL(t, 9)
	oldWAL := streaming.WAL()
	streaming.SetWALForTest(fakeWAL)
	defer streaming.SetWALForTest(oldWAL)
	preparePartialUpdateCASTestGroups(t, task)
	insertMsgs, deleteMsgs := buildPartialUpdateCASTestMessages(
		t,
		task.collectionID,
		partialUpdateCASTestVChannels,
		[]int64{20, 10, 30},
		[]int64{20},
		task.partialUpdateCASGroups,
	)

	m := mockey.Mock((*UpsertTask).packInsertMessage).Return(insertMsgs, nil).Build()
	defer m.UnPatch()
	m = mockey.Mock((*UpsertTask).packDeleteMessage).Return(deleteMsgs, nil).Build()
	defer m.UnPatch()

	err := task.Execute(context.Background())
	require.NoError(t, err)
	expected := expectedPartialUpdateCASGroups(t, partialUpdateCASIDs([]int64{10, 20, 30}), partialUpdateCASTestVChannels)
	require.Equal(t, len(expected), fakeWAL.resolveCalls)
	require.Equal(t, 1, fakeWAL.appendCalls)
	require.Len(t, fakeWAL.appended, len(insertMsgs)+len(deleteMsgs))
	requireAppendedPartialUpdateCASGroups(t, fakeWAL.appended, expected, 1000, 9)
}

func TestPartialUpdateAppendPacksMessagesAndAttachesCASMetadata(t *testing.T) {
	task := partialUpdateCASRealPackTestTask(t, []int64{10, 20, 30}, []int64{20, 10, 30}, []int64{20})
	fakeWAL := newPartialUpdateCASTestWAL(t, 9)
	oldWAL := streaming.WAL()
	streaming.SetWALForTest(fakeWAL)
	defer streaming.SetWALForTest(oldWAL)
	preparePartialUpdateCASTestGroups(t, task)

	m := mockey.Mock((*metacache.MetaCache).GetCollectionID).Return(task.collectionID, nil).Build()
	defer m.UnPatch()
	m = mockey.Mock((*metacache.MetaCache).GetPartitionID).Return(UniqueID(100), nil).Build()
	defer m.UnPatch()
	m = mockey.Mock((*allocator.IDAllocator).Alloc).Return(UniqueID(1000), UniqueID(1001), nil).Build()
	defer m.UnPatch()

	err := task.Execute(context.Background())
	require.NoError(t, err)
	expected := expectedPartialUpdateCASGroups(t, partialUpdateCASIDs([]int64{10, 20, 30}), partialUpdateCASTestVChannels[:1])
	require.Equal(t, 1, fakeWAL.resolveCalls)
	require.Equal(t, 1, fakeWAL.appendCalls)
	require.Len(t, fakeWAL.appended, 2)
	requireAppendedPartialUpdateCASGroups(t, fakeWAL.appended, expected, 1000, 9)
	require.Equal(t, []int64{20, 10, 30}, task.result.GetIDs().GetIntId().GetData())
	insert := streamingmessage.MustAsMutableInsertMessageV1(fakeWAL.appended[0])
	primaryData, err := typeutil.GetPrimaryFieldData(insert.MustBody().GetFieldsData(), task.schema.GetFields()[0])
	require.NoError(t, err)
	payloadIDs, err := parsePrimaryFieldData2IDs(primaryData)
	require.NoError(t, err)
	require.True(t, proto.Equal(payloadIDs, task.result.GetIDs()))
}

func TestPartialUpdateRetriesAfterCASConflict(t *testing.T) {
	readSchema := mockey.Mock((*UpsertTask).upsertReadSchema).To(func(task *UpsertTask, _ context.Context, _ []string) (*metacache.SchemaInfo, error) {
		return task.schema, nil
	}).Build()
	defer readSchema.UnPatch()
	task, _, _ := partialUpdateCASTestTask(t, true, []int64{10, 20, 30}, []int64{20, 10, 30}, []int64{20})
	task.req.FieldOps[0].Op = schemapb.FieldPartialUpdateOp_REPLACE
	task.node.(*mockUpsertNode).tsoAllocator = &mockTsoAllocator{}
	initialTs := task.BeginTs()
	initialID := task.ID()

	fakeWAL := newPartialUpdateCASTestWAL(t, 9)
	fakeWAL.appendHook = func(ctx context.Context, msgs ...streamingmessage.MutableMessage) streaming.AppendResponses {
		resp := streamingtypes.NewAppendResponseN(len(msgs))
		if fakeWAL.appendCalls == 1 {
			fakeWAL.term = 10
			resp.FillAllError(streamingstatus.NewPartialUpdateRetryable("conflict"))
			return resp
		}
		resp.FillAllResponse(streaming.AppendResponse{
			AppendResult: &streamingtypes.AppendResult{TimeTick: 200},
		})
		return resp
	}
	oldWAL := streaming.WAL()
	streaming.SetWALForTest(fakeWAL)
	defer streaming.SetWALForTest(oldWAL)
	preparePartialUpdateCASTestGroups(t, task)
	firstAttemptReadTS := uint64(1000)

	m := mockey.Mock((*UpsertTask).packInsertMessage).To(
		func(task *UpsertTask, ctx context.Context, ez *streamingmessage.CipherConfig) ([]streamingmessage.MutableMessage, error) {
			insertMsgs, _ := buildPartialUpdateCASTestMessages(
				t,
				task.collectionID,
				partialUpdateCASTestVChannels,
				[]int64{20, 10, 30},
				[]int64{20},
				task.partialUpdateCASGroups,
			)
			return insertMsgs, nil
		},
	).Build()
	defer m.UnPatch()
	m = mockey.Mock((*UpsertTask).packDeleteMessage).To(
		func(task *UpsertTask, ctx context.Context, ez *streamingmessage.CipherConfig) ([]streamingmessage.MutableMessage, error) {
			_, deleteMsgs := buildPartialUpdateCASTestMessages(
				t,
				task.collectionID,
				partialUpdateCASTestVChannels,
				[]int64{20, 10, 30},
				[]int64{20},
				nil,
			)
			return deleteMsgs, nil
		},
	).Build()
	defer m.UnPatch()

	task.partitionKeyMode = true
	// The retry must not allocate a separate fixed timestamp before querying.
	task.node.(*mockUpsertNode).tsoAllocator = nil
	queryPatch := mockey.Mock((*mockUpsertNode).query).To(func(_ *mockUpsertNode, _ context.Context, qt *dql.QueryTask, _ trace.Span) (*milvuspb.QueryResults, segcore.StorageCost, error) {
		require.Equal(t, commonpb.ConsistencyLevel_Strong, qt.Request().GetConsistencyLevel())
		require.Zero(t, qt.Request().GetGuaranteeTimestamp())
		require.Zero(t, qt.GetMvccTimestamp())
		require.False(t, qt.CanSkipAllocTimestamp())
		for channel, meta := range task.partialUpdateCASGroups {
			require.EqualValues(t, 10, meta.GetObservedPchannelTerm())
			qt.RecordChannelMvcc(channel, 2000)
		}
		return &milvuspb.QueryResults{Status: merr.Success()}, segcore.StorageCost{}, nil
	}).Build()
	defer queryPatch.UnPatch()
	requeryCalls := 0
	m = mockey.Mock((*UpsertTask).queryPreExecute).To(func(task *UpsertTask, ctx context.Context) ([]int, error) {
		requeryCalls++
		task.partialState.writeRows = []int{1, 0, 2}
		require.Equal(t, initialTs, task.BeginTs())
		require.Equal(t, initialID, task.ID())
		for _, meta := range task.partialUpdateCASGroups {
			require.Zero(t, meta.GetReadTs())
		}
		_, _, err := retrieveByPKs(ctx, task, partialUpdateCASIDs([]int64{10, 20, 30}), []string{"*"})
		return nil, err
	}).Build()
	defer m.UnPatch()
	m = mockey.Mock((*UpsertTask).insertPreExecute).Return(nil).Build()
	defer m.UnPatch()
	m = mockey.Mock((*UpsertTask).deletePreExecute).Return(nil).Build()
	defer m.UnPatch()

	err := task.Execute(context.Background())
	require.NoError(t, err)
	require.Equal(t, 2, fakeWAL.appendCalls)
	require.Equal(t, 1, requeryCalls)
	require.Len(t, fakeWAL.appendedBatches, 2)

	firstCAS := requireFirstPartialUpdateCAS(t, fakeWAL.appendedBatches[0])
	secondCAS := requireFirstPartialUpdateCAS(t, fakeWAL.appendedBatches[1])
	require.Equal(t, firstAttemptReadTS, firstCAS.GetReadTs())
	require.Greater(t, secondCAS.GetReadTs(), firstCAS.GetReadTs())
	require.EqualValues(t, 9, firstCAS.GetObservedPchannelTerm())
	require.EqualValues(t, 10, secondCAS.GetObservedPchannelTerm())
	require.Equal(t, initialTs, task.BeginTs())
	require.Equal(t, initialID, task.ID())
	require.Equal(t, uint64(200), task.result.GetTimestamp())
	require.NoError(t, task.PostExecute(context.Background()))
	require.Equal(t, uint64(2000), task.result.GetTimestamp())
}

func TestPartialUpdateCASConflictProjection(t *testing.T) {
	for _, tc := range []struct {
		name             string
		canRetryConflict bool
		expectedError    error
		expectedRetry    bool
	}{
		{
			name:          "relative update",
			expectedError: merr.ErrCollectionPartialUpdateConflict,
		},
		{
			name:             "replace retry exhausted",
			canRetryConflict: true,
			expectedError:    merr.ErrServiceUnavailable,
			expectedRetry:    true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			task, _, _ := partialUpdateCASTestTask(t, true, []int64{10}, []int64{10}, []int64{10})
			if tc.canRetryConflict {
				task.req.FieldOps[0].Op = schemapb.FieldPartialUpdateOp_REPLACE
			}
			casErr := streamingstatus.NewPartialUpdateRetryable("conflict")
			appendPatch := mockey.Mock((*UpsertTask).appendUpsertAttempt).
				Return(casErr).Build()
			defer appendPatch.UnPatch()
			preparePatch := mockey.Mock((*UpsertTask).preparePartialUpdateRetryAttempt).Return(nil).Build()
			defer preparePatch.UnPatch()

			err := task.executePartialUpdateWithCASRetry(context.Background(), nil)
			require.Error(t, err)
			require.ErrorIs(t, err, tc.expectedError)
			require.ErrorIs(t, err, casErr)
			resultStatus := merr.Status(err)
			require.Equal(t, merr.Code(tc.expectedError), resultStatus.GetCode())
			require.Equal(t, tc.expectedRetry, resultStatus.GetRetriable())
		})
	}
}

func TestPartialUpdateCASRetryRequiresOriginalFields(t *testing.T) {
	task, _, _ := partialUpdateCASTestTask(t, true, []int64{10}, []int64{10}, []int64{10})
	task.req.FieldOps[0].Op = schemapb.FieldPartialUpdateOp_REPLACE
	task.partialUpdateOriginalFields = nil

	err := task.executePartialUpdateWithCASRetry(context.Background(), nil)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
}

func TestPartialUpdateCASRetryStopsWhenAttemptPreparationFails(t *testing.T) {
	task, _, _ := partialUpdateCASTestTask(t, true, []int64{10}, []int64{10}, []int64{10})
	task.req.FieldOps[0].Op = schemapb.FieldPartialUpdateOp_REPLACE
	casErr := streamingstatus.NewPartialUpdateRetryable("conflict")
	prepareErr := merr.WrapErrServiceInternalMsg("prepare retry attempt failed")

	appendCalls := 0
	appendPatch := mockey.Mock((*UpsertTask).appendUpsertAttempt).To(
		func(task *UpsertTask, ctx context.Context, ez *streamingmessage.CipherConfig) error {
			appendCalls++
			return casErr
		},
	).Build()
	defer appendPatch.UnPatch()
	preparePatch := mockey.Mock((*UpsertTask).preparePartialUpdateRetryAttempt).Return(prepareErr).Build()
	defer preparePatch.UnPatch()

	err := task.executePartialUpdateWithCASRetry(context.Background(), nil)
	require.ErrorIs(t, err, prepareErr)
	require.Equal(t, 1, appendCalls)
}

func TestUnwrapPartialUpdateAppendErrorRejectsMixedOutcome(t *testing.T) {
	casErr := streamingstatus.NewPartialUpdateRetryable("conflict")
	unknownErr := context.DeadlineExceeded

	err := unwrapStreamingMutationError(streaming.AppendResponses{
		Responses: []streaming.AppendResponse{
			{Error: casErr},
			{Error: unknownErr},
		},
	}, newStreamingErrorTestMessages("v1", "v2"))
	require.ErrorIs(t, err, unknownErr)

	err = unwrapStreamingMutationError(streaming.AppendResponses{
		Responses: []streaming.AppendResponse{
			{Error: casErr},
			{AppendResult: &streamingtypes.AppendResult{TimeTick: 100}},
		},
	}, newStreamingErrorTestMessages("v1", "v2"))
	require.ErrorIs(t, err, casErr)
}

func TestPartialUpdateQueryAccumulatesStorageCost(t *testing.T) {
	schema := createTestSchema()
	upsertData := []*schemapb.FieldData{
		partialUpdateCASPKFieldData([]int64{1}),
		{
			FieldName: "name",
			FieldId:   102,
			Type:      schemapb.DataType_VarChar,
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: []string{"new"}}},
			}},
		},
	}
	queryResult := &milvuspb.QueryResults{
		Status: merr.Success(),
		FieldsData: []*schemapb.FieldData{
			partialUpdateCASPKFieldData([]int64{1}),
			{
				FieldName: "name",
				FieldId:   102,
				Type:      schemapb.DataType_VarChar,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: []string{"old"}}},
				}},
			},
		},
	}
	task := &UpsertTask{
		ctx:    context.Background(),
		schema: schema,
		req: &milvuspb.UpsertRequest{
			FieldsData: upsertData,
			NumRows:    1,
		},
		upsertMsg: &msgstream.UpsertMsg{InsertMsg: &msgstream.InsertMsg{
			InsertRequest: &msgpb.InsertRequest{FieldsData: upsertData, NumRows: 1},
		}},
		node:        &mockUpsertNode{},
		storageCost: segcore.StorageCost{ScannedRemoteBytes: 5, ScannedTotalBytes: 10},
	}
	retrievePatch := mockey.Mock(retrieveByPKs).Return(queryResult, segcore.StorageCost{
		ScannedRemoteBytes: 7,
		ScannedTotalBytes:  20,
	}, nil).Build()
	defer retrievePatch.UnPatch()

	task.req.PartialUpdate = true

	_, queryErr := task.queryPreExecute(context.Background())

	require.NoError(t, queryErr)
	require.EqualValues(t, 12, task.storageCost.ScannedRemoteBytes)
	require.EqualValues(t, 30, task.storageCost.ScannedTotalBytes)
}

func TestPartialUpdateRetryRestoresOriginalFieldsBeforeQuery(t *testing.T) {
	task := createTestUpdateTask()
	task.req.PartialUpdate = true
	task.result = &milvuspb.MutationResult{}
	task.upsertMsg = &msgstream.UpsertMsg{
		InsertMsg: &msgstream.InsertMsg{InsertRequest: &msgpb.InsertRequest{}},
		DeleteMsg: &msgstream.DeleteMsg{DeleteRequest: &msgpb.DeleteRequest{}},
	}
	task.upsertMsg.InsertMsg.FieldsData = []*schemapb.FieldData{
		partialUpdateCASPKFieldData([]int64{10}),
		partialUpdateCASPKFieldData([]int64{20}),
		partialUpdateCASPKFieldData([]int64{30}),
		partialUpdateCASPKFieldData([]int64{40}),
	}
	task.node.(*mockUpsertNode).tsoAllocator = &mockTsoAllocator{}
	setPartialUpdateCASTestChannels(task, partialUpdateCASTestVChannels)
	fakeWAL := newPartialUpdateCASTestWAL(t, 9)
	oldWAL := streaming.WAL()
	streaming.SetWALForTest(fakeWAL)
	defer streaming.SetWALForTest(oldWAL)

	m := mockey.Mock((*UpsertTask).queryPreExecute).To(func(task *UpsertTask, ctx context.Context) ([]int, error) {
		require.Len(t, task.upsertMsg.InsertMsg.GetFieldsData(), len(task.req.GetFieldsData()))
		for i, field := range task.req.GetFieldsData() {
			require.Same(t, field, task.upsertMsg.InsertMsg.GetFieldsData()[i])
		}
		return nil, nil
	}).Build()
	defer m.UnPatch()
	m = mockey.Mock((*UpsertTask).insertPreExecute).Return(nil).Build()
	defer m.UnPatch()
	m = mockey.Mock((*UpsertTask).deletePreExecute).Return(nil).Build()
	defer m.UnPatch()

	task.partialUpdateOriginalFields = cloneFieldDataList(task.req.GetFieldsData())
	require.NoError(t, task.preparePartialUpdateRetryAttempt(context.Background()))
}

func TestPartialUpdateRetryRefreshesMutationResultCounts(t *testing.T) {
	task := createTestUpdateTask()
	task.req.PartialUpdate = true
	task.result = &milvuspb.MutationResult{
		DeleteCnt: 1,
		InsertCnt: 1,
		UpsertCnt: 1,
	}
	task.upsertMsg = &msgstream.UpsertMsg{
		InsertMsg: &msgstream.InsertMsg{InsertRequest: &msgpb.InsertRequest{
			FieldsData: task.req.GetFieldsData(),
			NumRows:    uint64(task.req.GetNumRows()),
		}},
		DeleteMsg: &msgstream.DeleteMsg{DeleteRequest: &msgpb.DeleteRequest{}},
	}
	task.node.(*mockUpsertNode).tsoAllocator = &mockTsoAllocator{}
	setPartialUpdateCASTestChannels(task, partialUpdateCASTestVChannels)
	fakeWAL := newPartialUpdateCASTestWAL(t, 9)
	oldWAL := streaming.WAL()
	streaming.SetWALForTest(fakeWAL)
	defer streaming.SetWALForTest(oldWAL)

	m := mockey.Mock((*UpsertTask).queryPreExecute).To(func(task *UpsertTask, ctx context.Context) ([]int, error) {
		task.insertFieldData = cloneFieldDataList(task.req.GetFieldsData())
		task.deletePKs = partialUpdateCASIDs([]int64{1, 2})
		return nil, nil
	}).Build()
	defer m.UnPatch()
	m = mockey.Mock((*UpsertTask).insertPreExecute).Return(nil).Build()
	defer m.UnPatch()
	m = mockey.Mock((*UpsertTask).deletePreExecute).Return(nil).Build()
	defer m.UnPatch()

	task.partialUpdateOriginalFields = cloneFieldDataList(task.req.GetFieldsData())
	err := task.preparePartialUpdateRetryAttempt(context.Background())
	require.NoError(t, err)
	require.EqualValues(t, 2, task.result.GetDeleteCnt())
	require.EqualValues(t, 3, task.result.GetInsertCnt())
	require.EqualValues(t, 3, task.result.GetUpsertCnt())
}

func TestPartialUpdateRetryResolvesTermBeforeQuery(t *testing.T) {
	task, _, _ := partialUpdateCASTestTask(t, true, []int64{10, 20, 30}, []int64{20, 10, 30}, []int64{20})
	task.result = &milvuspb.MutationResult{}
	task.node.(*mockUpsertNode).tsoAllocator = &mockTsoAllocator{}

	events := make([]string, 0, len(partialUpdateCASTestVChannels)+1)
	fakeWAL := newPartialUpdateCASTestWAL(t, 11)
	fakeWAL.resolveHook = func(string) {
		events = append(events, "resolve")
	}
	oldWAL := streaming.WAL()
	streaming.SetWALForTest(fakeWAL)
	defer streaming.SetWALForTest(oldWAL)

	m := mockey.Mock((*UpsertTask).queryPreExecute).To(func(task *UpsertTask, ctx context.Context) ([]int, error) {
		events = append(events, "query")
		return nil, nil
	}).Build()
	defer m.UnPatch()
	m = mockey.Mock((*UpsertTask).insertPreExecute).Return(nil).Build()
	defer m.UnPatch()
	m = mockey.Mock((*UpsertTask).deletePreExecute).Return(nil).Build()
	defer m.UnPatch()

	task.partialUpdateOriginalFields = cloneFieldDataList(task.req.GetFieldsData())
	err := task.preparePartialUpdateRetryAttempt(context.Background())
	require.NoError(t, err)
	require.Len(t, events, len(partialUpdateCASTestVChannels)+1)
	for _, event := range events[:len(events)-1] {
		require.Equal(t, "resolve", event)
	}
	require.Equal(t, "query", events[len(events)-1])
}

func TestPartialUpdateAppendAcceptsBuilderCASMetadataForVarCharPK(t *testing.T) {
	task, _, _ := partialUpdateCASStringTestTask(
		t,
		[]string{"pk10", "pk20", "pk30"},
		[]string{"pk20", "pk10", "pk30"},
		[]string{"pk20"},
	)
	fakeWAL := newPartialUpdateCASTestWAL(t, 9)
	oldWAL := streaming.WAL()
	streaming.SetWALForTest(fakeWAL)
	defer streaming.SetWALForTest(oldWAL)
	preparePartialUpdateCASTestGroups(t, task)
	insertMsgs, deleteMsgs := buildPartialUpdateCASStringTestMessages(
		t,
		task.collectionID,
		partialUpdateCASTestVChannels,
		[]string{"pk20", "pk10", "pk30"},
		[]string{"pk20"},
		task.partialUpdateCASGroups,
	)

	m := mockey.Mock((*UpsertTask).packInsertMessage).Return(insertMsgs, nil).Build()
	defer m.UnPatch()
	m = mockey.Mock((*UpsertTask).packDeleteMessage).Return(deleteMsgs, nil).Build()
	defer m.UnPatch()

	err := task.Execute(context.Background())
	require.NoError(t, err)
	expected := expectedPartialUpdateCASGroups(t, partialUpdateCASStringIDs([]string{"pk10", "pk20", "pk30"}), partialUpdateCASTestVChannels)
	require.Equal(t, len(expected), fakeWAL.resolveCalls)
	require.Equal(t, 1, fakeWAL.appendCalls)
	require.Len(t, fakeWAL.appended, len(insertMsgs)+len(deleteMsgs))
	requireAppendedPartialUpdateCASGroups(t, fakeWAL.appended, expected, 1000, 9)
}

func TestPartialUpdateAutoIDPreparesAllDestinationChannels(t *testing.T) {
	// One original PK covers only one channel; allocation can target the other.
	task, _, _ := partialUpdateCASTestTask(t, true, []int64{10}, []int64{10}, nil)
	task.schema.CollectionSchema.Fields[0].AutoID = true
	fakeWAL := newPartialUpdateCASTestWAL(t, 9)
	oldWAL := streaming.WAL()
	streaming.SetWALForTest(fakeWAL)
	defer streaming.SetWALForTest(oldWAL)

	require.NoError(t, task.preparePartialUpdateCASGroups(context.Background()))
	require.Len(t, task.partialUpdateCASGroups, len(partialUpdateCASTestVChannels))
	for _, vchannel := range partialUpdateCASTestVChannels {
		proof := task.partialUpdateCASGroups[vchannel]
		require.NotNil(t, proof)
		require.EqualValues(t, 9, proof.GetObservedPchannelTerm())
		require.Zero(t, proof.GetReadTs(), "snapshots must come from the subsequent query")
	}
	require.Equal(t, len(partialUpdateCASTestVChannels), fakeWAL.resolveCalls)
	require.Zero(t, fakeWAL.appendCalls)
}

func TestNonPartialUpsertDoesNotAttachCASMetadata(t *testing.T) {
	task, insertMsgs, deleteMsgs := partialUpdateCASTestTask(t, false, []int64{10, 20, 30}, []int64{20, 10, 30}, []int64{20})
	fakeWAL := newPartialUpdateCASTestWAL(t, 9)
	oldWAL := streaming.WAL()
	streaming.SetWALForTest(fakeWAL)
	defer streaming.SetWALForTest(oldWAL)

	m := mockey.Mock((*UpsertTask).packInsertMessage).Return(insertMsgs, nil).Build()
	defer m.UnPatch()
	m = mockey.Mock((*UpsertTask).packDeleteMessage).Return(deleteMsgs, nil).Build()
	defer m.UnPatch()

	err := task.Execute(context.Background())
	require.NoError(t, err)
	require.Equal(t, 0, fakeWAL.resolveCalls)
	require.Equal(t, 1, fakeWAL.appendCalls)
	require.Len(t, fakeWAL.appended, len(insertMsgs)+len(deleteMsgs))
	for _, msg := range fakeWAL.appended {
		meta := partialUpdateCASOf(t, msg)
		require.Nil(t, meta)
	}
}

func TestPreparePartialUpdateCASGroupsResolveErrorStopsBeforeQuery(t *testing.T) {
	task, _, _ := partialUpdateCASTestTask(t, true, []int64{10, 20, 30}, []int64{20, 10, 30}, []int64{20})
	fakeWAL := newPartialUpdateCASTestWAL(t, 9)
	fakeWAL.resolveErr = errors.New("resolve pchannel failed")
	oldWAL := streaming.WAL()
	streaming.SetWALForTest(fakeWAL)
	defer streaming.SetWALForTest(oldWAL)

	err := task.preparePartialUpdateCASGroups(context.Background())
	require.Error(t, err)
	require.Equal(t, 1, fakeWAL.resolveCalls)
	require.Equal(t, 0, fakeWAL.appendCalls)
	require.Empty(t, fakeWAL.appended)
}

func TestPreparePartialUpdateCASGroupsRejectsInvalidTerm(t *testing.T) {
	task, _, _ := partialUpdateCASTestTask(t, true, []int64{10, 20, 30}, []int64{20, 10, 30}, []int64{20})
	fakeWAL := newPartialUpdateCASTestWAL(t, -1)
	oldWAL := streaming.WAL()
	streaming.SetWALForTest(fakeWAL)
	defer streaming.SetWALForTest(oldWAL)

	err := task.preparePartialUpdateCASGroups(context.Background())
	require.Error(t, err)
	require.Contains(t, err.Error(), "invalid term")
	require.Empty(t, task.partialUpdateCASGroups)
}

func TestAttachPartialUpdateCASRequiresMetadataSnapshot(t *testing.T) {
	task, insertMsgs, deleteMsgs := partialUpdateCASTestTask(t, true, []int64{10, 20, 30}, []int64{20, 10, 30}, []int64{20})

	err := task.attachPartialUpdateCAS(append(insertMsgs, deleteMsgs...))
	require.Error(t, err)
	require.Contains(t, err.Error(), "metadata snapshot is empty")
}

func TestPreparePartialUpdateCASGroupsSetsEveryVChannelTerm(t *testing.T) {
	task, _, _ := partialUpdateCASTestTask(t, true, []int64{10, 20, 30}, []int64{20, 10, 30}, []int64{20})
	fakeWAL := newPartialUpdateCASTestWAL(t, 9)
	oldWAL := streaming.WAL()
	streaming.SetWALForTest(fakeWAL)
	defer streaming.SetWALForTest(oldWAL)
	preparePartialUpdateCASTestGroups(t, task)

	require.NotEmpty(t, task.partialUpdateCASGroups)
	for _, meta := range task.partialUpdateCASGroups {
		require.Equal(t, int64(9), meta.GetObservedPchannelTerm())
	}
}

func TestAttachPartialUpdateCASValidatesPreparedGroups(t *testing.T) {
	task, _, _ := partialUpdateCASTestTask(t, true, []int64{10, 20, 30}, []int64{20, 10, 30}, []int64{20})
	fakeWAL := newPartialUpdateCASTestWAL(t, 9)
	oldWAL := streaming.WAL()
	streaming.SetWALForTest(fakeWAL)
	defer streaming.SetWALForTest(oldWAL)
	preparePartialUpdateCASTestGroups(t, task)
	insertMsgs, deleteMsgs := buildPartialUpdateCASTestMessages(
		t,
		task.collectionID,
		partialUpdateCASTestVChannels,
		[]int64{20, 10, 30},
		[]int64{20},
		task.partialUpdateCASGroups,
	)

	// Validation uses the attempt-scoped channel snapshot and does not rebuild
	// metadata from the request payload after message encryption.
	task.req.FieldsData = nil
	err := task.attachPartialUpdateCAS(append(insertMsgs, deleteMsgs...))
	require.NoError(t, err)
}

func TestAttachPartialUpdateCASRejectsVChannelMismatch(t *testing.T) {
	newMeta := func() *messagespb.PartialUpdateCAS {
		return &messagespb.PartialUpdateCAS{
			ReadTs:               100,
			ObservedPchannelTerm: 1,
		}
	}

	t.Run("message vchannel is not in snapshot", func(t *testing.T) {
		task, _, _ := partialUpdateCASTestTask(t, true, []int64{10}, []int64{10}, nil)
		knownChannel := partialUpdateCASTestVChannels[0]
		unknownChannel := partialUpdateCASTestVChannels[1]
		task.partialUpdateCASGroups = map[string]*messagespb.PartialUpdateCAS{
			knownChannel: newMeta(),
		}
		messageGroups := map[string]*messagespb.PartialUpdateCAS{
			unknownChannel: newMeta(),
		}
		insertMsgs, _ := buildPartialUpdateCASTestMessages(
			t,
			task.collectionID,
			[]string{unknownChannel},
			[]int64{10},
			nil,
			messageGroups,
		)

		err := task.attachPartialUpdateCAS(insertMsgs)
		require.ErrorIs(t, err, merr.ErrServiceInternal)
		require.Contains(t, err.Error(), "no CAS metadata")
	})

	t.Run("snapshot vchannel has no insert message", func(t *testing.T) {
		task, _, _ := partialUpdateCASTestTask(t, true, []int64{10}, []int64{10}, nil)
		presentChannel := partialUpdateCASTestVChannels[0]
		missingChannel := partialUpdateCASTestVChannels[1]
		task.partialUpdateCASGroups = map[string]*messagespb.PartialUpdateCAS{
			presentChannel: newMeta(),
			missingChannel: newMeta(),
		}
		insertMsgs, _ := buildPartialUpdateCASTestMessages(
			t,
			task.collectionID,
			[]string{presentChannel},
			[]int64{10},
			nil,
			task.partialUpdateCASGroups,
		)

		err := task.attachPartialUpdateCAS(insertMsgs)
		require.ErrorIs(t, err, merr.ErrServiceInternal)
		require.Contains(t, err.Error(), "no insert message")
	})
}

func TestPartialUpdateCASMetadataSizeIsBounded(t *testing.T) {
	smallTask, _, _ := partialUpdateCASTestTask(t, true, []int64{10}, []int64{10}, nil)
	setPartialUpdateCASTestChannels(smallTask, partialUpdateCASTestVChannels[:1])
	smallGroups, err := smallTask.buildPartialUpdateCASGroups()
	require.NoError(t, err)

	largePKs := make([]int64, 1000)
	for idx := range largePKs {
		largePKs[idx] = int64(idx + 1)
	}
	largeTask, _, _ := partialUpdateCASTestTask(t, true, largePKs, largePKs, nil)
	setPartialUpdateCASTestChannels(largeTask, partialUpdateCASTestVChannels[:1])
	largeGroups, err := largeTask.buildPartialUpdateCASGroups()
	require.NoError(t, err)

	smallEncoded, err := streamingmessage.EncodeProto(smallGroups[partialUpdateCASTestVChannels[0]])
	require.NoError(t, err)
	largeEncoded, err := streamingmessage.EncodeProto(largeGroups[partialUpdateCASTestVChannels[0]])
	require.NoError(t, err)
	require.Equal(t, len(smallEncoded), len(largeEncoded))
}

func TestAttachPartialUpdateCASAcceptsEveryBuilderMarkedInsertChunk(t *testing.T) {
	task, _, _ := partialUpdateCASTestTask(t, true, []int64{10, 20}, []int64{10, 20}, nil)
	setPartialUpdateCASTestChannels(task, partialUpdateCASTestVChannels[:1])
	fakeWAL := newPartialUpdateCASTestWAL(t, 9)
	oldWAL := streaming.WAL()
	streaming.SetWALForTest(fakeWAL)
	defer streaming.SetWALForTest(oldWAL)
	preparePartialUpdateCASTestGroups(t, task)

	first, _ := buildPartialUpdateCASTestMessages(t, task.collectionID, partialUpdateCASTestVChannels[:1], []int64{10}, nil, task.partialUpdateCASGroups)
	second, _ := buildPartialUpdateCASTestMessages(t, task.collectionID, partialUpdateCASTestVChannels[:1], []int64{20}, nil, task.partialUpdateCASGroups)
	msgs := []streamingmessage.MutableMessage{first[0], second[0]}
	require.NoError(t, task.attachPartialUpdateCAS(msgs))

	for _, msg := range msgs {
		meta := partialUpdateCASOf(t, msg)
		require.NotNil(t, meta)
	}
}

func TestRetrieveByPKs_Success(t *testing.T) {
	readSchema := mockey.Mock((*UpsertTask).upsertReadSchema).To(func(task *UpsertTask, _ context.Context, _ []string) (*metacache.SchemaInfo, error) {
		return task.schema, nil
	}).Build()
	defer readSchema.UnPatch()
	readUsage := mockey.Mock((*dql.QueryTask).ReadUsage).Return(&internalpb.QueryReadUsage{DataBytes: 64}).Build()
	defer readUsage.UnPatch()
	for _, partitionKeyMode := range []bool{false, true} {
		t.Run(fmt.Sprintf("partitionKeyMode=%t", partitionKeyMode), func(t *testing.T) {
			task, _, _ := partialUpdateCASTestTask(t, true, []int64{10, 20}, []int64{10, 20}, nil)
			task.partitionKeyMode = partitionKeyMode
			task.EnableQueryReadUsage()
			replacedVector := task.req.GetFieldsData()[2]
			require.Equal(t, "vector", replacedVector.GetFieldName())
			oldVector := proto.Clone(replacedVector).(*schemapb.FieldData)
			oldVector.GetVectors().GetFloatVector().Data = make([]float32, 256)
			fields := []*schemapb.FieldData{partialUpdateCASPKFieldData([]int64{10, 20}), oldVector}
			task.upsertMsg.DeleteMsg.PartitionName = "_default"
			beginTS := task.BeginTs()
			fakeWAL := newPartialUpdateCASTestWAL(t, 9)
			oldWAL := streaming.WAL()
			streaming.SetWALForTest(fakeWAL)
			defer streaming.SetWALForTest(oldWAL)
			require.NoError(t, task.preparePartialUpdateCASGroups(context.Background()))

			partition := mockey.Mock((*metacache.MetaCache).GetPartitionID).To(func(_ *metacache.MetaCache, _ context.Context, _, _, _ string) (UniqueID, error) {
				require.False(t, partitionKeyMode, "partition-key reads must cover all partitions")
				return 1002, nil
			}).Build()
			defer partition.UnPatch()
			query := mockey.Mock((*mockUpsertNode).query).To(func(_ *mockUpsertNode, _ context.Context, qt *dql.QueryTask, _ trace.Span) (*milvuspb.QueryResults, segcore.StorageCost, error) {
				require.Equal(t, commonpb.ConsistencyLevel_Strong, qt.Request().GetConsistencyLevel())
				require.Equal(t, commonpb.ConsistencyLevel_Strong, qt.GetConsistencyLevel())
				require.Equal(t, []string{"*"}, qt.Request().GetOutputFields())
				require.True(t, qt.GetCollectQueryReadUsage())
				require.Empty(t, qt.GetQueryReadFieldIds())
				require.Zero(t, qt.Request().GetBase().GetTimestamp())
				require.Zero(t, qt.Request().GetGuaranteeTimestamp())
				require.Zero(t, qt.GetMvccTimestamp())
				if partitionKeyMode {
					require.Equal(t, []int64{common.AllPartitionsID}, qt.GetPartitionIDs())
					require.Empty(t, qt.Request().GetPartitionNames())
				} else {
					require.Equal(t, []int64{1002}, qt.GetPartitionIDs())
					require.Equal(t, []string{"_default"}, qt.Request().GetPartitionNames())
				}
				for channel := range task.partialUpdateCASGroups {
					qt.RecordChannelMvcc(channel, 70)
				}
				return &milvuspb.QueryResults{
					Status: merr.Success(), FieldsData: fields,
				}, segcore.StorageCost{}, nil
			}).Build()
			defer query.UnPatch()

			result, _, err := retrieveByPKs(context.Background(), task, partialUpdateCASIDs([]int64{10, 20}), []string{"*"})
			require.NoError(t, err)
			require.Len(t, result.GetFieldsData(), 2)
			bytes, metered := task.QueryReadBytes()
			require.True(t, metered)
			require.EqualValues(t, 64+2*8+256*4, bytes, "count all returned values including the vector replaced by the request")
			require.Equal(t, beginTS, task.BeginTs())
			for _, meta := range task.partialUpdateCASGroups {
				require.EqualValues(t, 70, meta.GetReadTs())
			}

			fields = nil
			result, _, err = retrieveByPKs(t.Context(), task, partialUpdateCASIDs([]int64{30}), []string{"*"})
			require.NoError(t, err)
			require.Empty(t, result.GetFieldsData())
			bytes, metered = task.QueryReadBytes()
			require.True(t, metered)
			require.EqualValues(t, 2*64+2*8+256*4, bytes, "a zero-hit lookup only adds the planned read")
		})
	}
}

func TestRetrieveByPKsUsesStrongQueryForFullAutoID(t *testing.T) {
	readSchema := mockey.Mock((*UpsertTask).upsertReadSchema).To(func(task *UpsertTask, _ context.Context, _ []string) (*metacache.SchemaInfo, error) {
		return task.schema, nil
	}).Build()
	defer readSchema.UnPatch()
	const beginTS = uint64(200)
	var captured *dql.QueryTask
	var returned []*schemapb.FieldData

	m := mockey.Mock((*mockUpsertNode).query).To(func(_ *mockUpsertNode, _ context.Context, task *dql.QueryTask, _ trace.Span) (*milvuspb.QueryResults, segcore.StorageCost, error) {
		captured = task
		return &milvuspb.QueryResults{Status: merr.Success(), FieldsData: returned}, segcore.StorageCost{}, nil
	}).Build()
	defer m.UnPatch()
	m = mockey.Mock((*metacache.MetaCache).GetPartitionID).Return(int64(10), nil).Build()
	defer m.UnPatch()

	readUsage := mockey.Mock((*dql.QueryTask).ReadUsage).Return(&internalpb.QueryReadUsage{DataBytes: 64}).Build()
	defer readUsage.UnPatch()
	task := createTestUpdateTask()
	task.schema = mustNewSchemaInfo(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true, AutoID: true},
	}})
	task.EnableQueryReadUsage()
	task.SetTs(beginTS)
	task.partitionKeyMode = false
	task.upsertMsg = &msgstream.UpsertMsg{
		DeleteMsg: &msgstream.DeleteMsg{
			DeleteRequest: &msgpb.DeleteRequest{
				PartitionName: "_default",
			},
		},
	}
	ids := &schemapb.IDs{
		IdField: &schemapb.IDs_IntId{
			IntId: &schemapb.LongArray{Data: []int64{1}},
		},
	}
	_, _, err := retrieveByPKs(context.Background(), task, ids, []string{"id"})

	require.NoError(t, err)
	require.NotNil(t, captured)
	require.Equal(t, commonpb.ConsistencyLevel_Strong, captured.Request().GetConsistencyLevel())
	require.Equal(t, commonpb.ConsistencyLevel_Strong, captured.GetConsistencyLevel())
	require.False(t, captured.Request().GetUseDefaultConsistency())
	require.Zero(t, captured.Request().GetGuaranteeTimestamp())
	require.Zero(t, captured.GetGuaranteeTimestamp())
	require.Zero(t, captured.Request().GetBase().GetTimestamp())
	require.False(t, captured.CanSkipAllocTimestamp(), "the Query must obtain its own Strong-read timestamp")
	require.Equal(t, []string{"id"}, captured.Request().GetOutputFields())
	require.True(t, captured.GetCollectQueryReadUsage())
	require.Empty(t, captured.GetQueryReadFieldIds())
	require.Zero(t, captured.GetMvccTimestamp())
	require.False(t, captured.HasRecordedChannelMvcc())
	require.Empty(t, task.partialUpdateCASGroups)
	require.Equal(t, beginTS, task.BeginTs())
	bytes, metered := task.QueryReadBytes()
	require.True(t, metered)
	require.EqualValues(t, 64, bytes, "an empty lookup still counts its planned primary key column")

	returned = []*schemapb.FieldData{partialUpdateCASPKFieldData([]int64{1})}
	_, _, err = retrieveByPKs(t.Context(), task, ids, []string{"id"})
	require.NoError(t, err)
	bytes, metered = task.QueryReadBytes()
	require.True(t, metered)
	require.EqualValues(t, 128, bytes, "the existence lookup has no merge payload")
}

func TestQueryPreExecuteFullAutoIDPreservesRequestOrder(t *testing.T) {
	logs := captureProxyLogs(t)
	primaryField := &schemapb.FieldSchema{
		FieldID:      100,
		Name:         "id",
		IsPrimaryKey: true,
		AutoID:       true,
		DataType:     schemapb.DataType_Int64,
	}
	queryResult := &milvuspb.QueryResults{
		Status: merr.Success(),
		FieldsData: []*schemapb.FieldData{
			// Query PKs are used as a set, regardless of order or repetition.
			partialUpdateCASPKFieldData([]int64{30, 10, 30}),
		},
	}
	m := mockey.Mock(retrieveByPKs).Return(queryResult, segcore.StorageCost{}, nil).Build()
	defer m.UnPatch()

	task := createTestUpdateTask()
	task.schema = mustNewSchemaInfo(&schemapb.CollectionSchema{
		Name:   "test_collection",
		Fields: []*schemapb.FieldSchema{primaryField},
	})
	fields := []*schemapb.FieldData{partialUpdateCASPKFieldData([]int64{10, 20, 30})}
	task.upsertMsg = &msgstream.UpsertMsg{InsertMsg: &msgstream.InsertMsg{InsertRequest: &msgpb.InsertRequest{FieldsData: fields, NumRows: 3}}}
	missingRows, err := task.queryPreExecute(context.Background())
	require.NoError(t, err)
	require.Equal(t, []int{1}, missingRows)
	require.Equal(t, []int64{10, 30}, task.deletePKs.GetIntId().GetData())
	require.Same(t, fields[0], task.insertFieldData[0])
	require.Empty(t, task.partialUpdateCASGroups)
	require.Empty(t, task.partialUpdateAllocatedIDs)
	require.Regexp(t, `INFO.*retrieveByPKs cost.*resultNum=3.*latency=[0-9]+.*partialUpdate=false.*existingCount=2.*notFoundCount=1`, logs.String())
	require.NotContains(t, logs.String(), "classified full AutoID Upsert primary keys")
}

func TestQueryPreExecuteFullAutoIDRejectsMalformedResults(t *testing.T) {
	primaryField := &schemapb.FieldSchema{
		FieldID: 100, Name: "id", IsPrimaryKey: true, AutoID: true, DataType: schemapb.DataType_Int64,
	}
	valueField := &schemapb.FieldSchema{FieldID: 101, Name: "value", DataType: schemapb.DataType_Int32}
	for _, tc := range []struct {
		name       string
		fieldsData []*schemapb.FieldData
	}{
		{
			name: "missing primary key field",
			fieldsData: []*schemapb.FieldData{{
				FieldName: "value",
				FieldId:   101,
				Type:      schemapb.DataType_Int32,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: []int32{1}}},
				}},
			}},
		},
		{
			name: "invalid primary key data",
			fieldsData: []*schemapb.FieldData{{
				FieldName: "id",
				FieldId:   100,
				Type:      schemapb.DataType_Int64,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: []int32{10}}},
				}},
			}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			queryResult := &milvuspb.QueryResults{
				Status:     merr.Success(),
				FieldsData: tc.fieldsData,
			}
			m := mockey.Mock(retrieveByPKs).Return(queryResult, segcore.StorageCost{}, nil).Build()
			defer m.UnPatch()

			task := newFullAutoIDUpsertPreExecuteTask()
			task.schema = mustNewSchemaInfo(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{primaryField, valueField}})
			missingRows, err := task.queryPreExecute(context.Background())
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			// ErrorIs also matches inner errors; check the code to reject reclassification.
			require.Equal(t, merr.Code(merr.ErrParameterInvalid), merr.Code(err))
			require.Nil(t, missingRows)
		})
	}
}

func TestUpsertModeNormalizesFieldOpsForAutoID(t *testing.T) {
	metacache.MockWriteSchemaForTest(t)
	schema := mustNewSchemaInfo(&schemapb.CollectionSchema{
		Name: "test_collection",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", IsPrimaryKey: true, AutoID: true, DataType: schemapb.DataType_Int64},
			{
				FieldID: 101, Name: "tags", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "10"}},
			},
		},
	})
	newRequest := func() *milvuspb.UpsertRequest {
		return &milvuspb.UpsertRequest{
			Base:           commonpbutil.NewMsgBase(commonpbutil.WithMsgType(commonpb.MsgType_Upsert)),
			DbName:         "test_db",
			CollectionName: "test_collection",
			NumRows:        1,
			FieldsData: []*schemapb.FieldData{
				partialUpdateCASPKFieldData([]int64{10}),
				{
					FieldName: "tags",
					FieldId:   101,
					Type:      schemapb.DataType_Array,
					Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
						Data: &schemapb.ScalarField_ArrayData{ArrayData: &schemapb.ArrayArray{
							ElementType: schemapb.DataType_Int64,
							Data: []*schemapb.ScalarField{{
								Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{1}}},
							}},
						}},
					}},
				},
			},
		}
	}
	installMetadataMocks := func(t *testing.T) {
		t.Helper()
		collectionIDPatch := mockey.Mock((*metacache.MetaCache).GetCollectionID).Return(int64(1001), nil).Build()
		t.Cleanup(func() { collectionIDPatch.UnPatch() })
		collectionInfoPatch := mockey.Mock((*metacache.MetaCache).GetCollectionInfo).Return(&collectionInfo{
			UpdateTimestamp: 12345,
			Schema:          schema,
		}, nil).Build()
		t.Cleanup(func() { collectionInfoPatch.UnPatch() })
		collectionSchemaPatch := mockey.Mock((*metacache.MetaCache).GetCollectionSchema).Return(schema, nil).Build()
		t.Cleanup(func() { collectionSchemaPatch.UnPatch() })
		partitionModePatch := mockey.Mock(dql.IsPartitionKeyMode).Return(false, nil).Build()
		t.Cleanup(func() { partitionModePatch.UnPatch() })
		partitionInfoPatch := mockey.Mock((*metacache.MetaCache).GetPartitionInfo).Return(&partitionInfo{Name: "_default"}, nil).Build()
		t.Cleanup(func() { partitionInfoPatch.UnPatch() })
	}

	t.Run("non replace field op promotes to partial", func(t *testing.T) {
		installMetadataMocks(t)
		m := mockey.Mock((*UpsertTask).preparePartialUpdateCASGroups).Return(nil).Build()
		defer m.UnPatch()
		m = mockey.Mock((*UpsertTask).queryPreExecute).Return(nil, nil).Build()
		defer m.UnPatch()
		m = mockey.Mock((*UpsertTask).insertPreExecute).Return(nil).Build()
		defer m.UnPatch()
		m = mockey.Mock((*UpsertTask).deletePreExecute).Return(nil).Build()
		defer m.UnPatch()

		req := newRequest()
		req.FieldOps = []*schemapb.FieldPartialUpdateOp{{
			FieldName: "tags",
			Op:        schemapb.FieldPartialUpdateOp_ARRAY_APPEND,
		}}
		task := &UpsertTask{
			baseTask: baseTask{MetaCache: &metacache.MetaCache{}},
			ctx:      context.Background(),
			req:      req,
		}
		task.SetTs(100)

		require.NoError(t, task.PreExecute(context.Background()))
		require.True(t, task.req.GetPartialUpdate())
	})
}

func newFullAutoIDUpsertPreExecuteTask() *UpsertTask {
	primaryField := &schemapb.FieldSchema{
		FieldID:      100,
		Name:         "id",
		IsPrimaryKey: true,
		AutoID:       true,
		DataType:     schemapb.DataType_Int64,
	}
	schema := mustNewSchemaInfo(&schemapb.CollectionSchema{
		Name: "test_collection",
		Fields: []*schemapb.FieldSchema{
			primaryField,
			{FieldID: 101, Name: "value", DataType: schemapb.DataType_Int32},
		},
	})
	fields := []*schemapb.FieldData{
		partialUpdateCASPKFieldData([]int64{10, 20}),
		{
			FieldName: "value",
			FieldId:   101,
			Type:      schemapb.DataType_Int32,
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: []int32{1, 2}}},
			}},
		},
	}
	return &UpsertTask{
		ctx:         context.Background(),
		schema:      schema,
		idAllocator: &allocator.IDAllocator{},
		req: &milvuspb.UpsertRequest{
			CollectionName: "test_collection",
			FieldsData:     fields,
			NumRows:        2,
		},
		upsertMsg: &msgstream.UpsertMsg{
			InsertMsg: &msgstream.InsertMsg{InsertRequest: &msgpb.InsertRequest{
				CollectionName: "test_collection",
				PartitionName:  paramtable.Get().CommonCfg.DefaultPartitionName.GetValue(),
				FieldsData:     fields,
				NumRows:        2,
				Version:        msgpb.InsertDataVersion_ColumnBased,
			}},
			DeleteMsg: &msgstream.DeleteMsg{DeleteRequest: &msgpb.DeleteRequest{}},
		},
		result: &milvuspb.MutationResult{},
		node:   &mockUpsertNode{},
	}
}

func TestInsertPreExecuteKeepsFullPayloadValidation(t *testing.T) {
	for _, autoID := range []bool{false, true} {
		for _, mode := range []string{"required", "nullable", "default"} {
			t.Run(fmt.Sprintf("autoID=%t/%s", autoID, mode), func(t *testing.T) {
				task := newFullAutoIDUpsertPreExecuteTask()
				task.schema.GetFields()[0].AutoID = autoID
				valueSchema := task.schema.GetFields()[1]
				valueSchema.Nullable = mode == "nullable"
				if mode == "default" {
					valueSchema.DefaultValue = &schemapb.ValueField{Data: &schemapb.ValueField_IntData{IntData: 7}}
				}
				task.upsertMsg.InsertMsg.FieldsData = task.upsertMsg.InsertMsg.FieldsData[:1]
				reads, allocations := 0, 0
				read := mockey.Mock(retrieveByPKs).To(func(context.Context, *UpsertTask, *schemapb.IDs, []string) (*milvuspb.QueryResults, segcore.StorageCost, error) {
					reads++
					return &milvuspb.QueryResults{Status: merr.Success(), FieldsData: []*schemapb.FieldData{partialUpdateCASPKFieldData([]int64{10, 20})}}, segcore.StorageCost{}, nil
				}).Build()
				defer read.UnPatch()
				alloc := mockey.Mock(common.AllocAutoID).To(func(func(uint32) (typeutil.UniqueID, typeutil.UniqueID, error), uint32, uint64) (int64, int64, error) {
					allocations++
					return 1000, 1002, nil
				}).Build()
				defer alloc.UnPatch()

				require.NoError(t, task.prepareUpsert(context.Background()))
				err := task.insertPreExecute(context.Background())
				if autoID {
					require.Equal(t, 1, reads)
				} else {
					require.Zero(t, reads)
				}
				if mode == "required" {
					require.ErrorIs(t, err, merr.ErrParameterInvalid)
					require.Equal(t, 1, allocations)
					require.Equal(t, []int64{1000, 1001}, task.rowIDs)
					return
				}
				require.NoError(t, err)
				require.Equal(t, 1, allocations)
				require.Equal(t, []int64{10, 20}, task.result.GetIDs().GetIntId().GetData())
				require.Len(t, task.upsertMsg.InsertMsg.FieldsData, 2)
				value := task.upsertMsg.InsertMsg.FieldsData[1]
				if mode == "default" {
					require.Equal(t, []int32{7, 7}, value.GetScalars().GetIntData().GetData())
				} else {
					require.Equal(t, []bool{false, false}, typeutil.GetFieldDataValidData(value))
				}
			})
		}
	}
}

func TestPartialUpdateAutoIDPreservesOmittedFields(t *testing.T) {
	for _, mode := range []string{"required", "nullable", "default"} {
		t.Run(mode, func(t *testing.T) {
			logs := captureProxyLogs(t)
			task := partialUpdateAutoIDInsertTestTask(t, false)
			valueSchema := task.schema.GetFields()[1]
			valueSchema.Nullable = mode == "nullable"
			if mode == "default" {
				valueSchema.DefaultValue = &schemapb.ValueField{Data: &schemapb.ValueField_IntData{IntData: 7}}
			}
			oldFields := cloneFieldDataList(task.req.FieldsData)
			oldFields[1].GetScalars().GetIntData().Data = []int32{10, 20}
			if mode == "nullable" {
				typeutil.SetFieldDataValidData(oldFields[1], []bool{true, true})
			}
			task.req.FieldsData = task.req.FieldsData[:1]
			task.upsertMsg.InsertMsg.FieldsData = task.req.FieldsData
			task.partialUpdateOriginalFields = cloneFieldDataList(task.req.FieldsData)

			fakeWAL := newPartialUpdateCASTestWAL(t, 9)
			oldWAL := streaming.WAL()
			streaming.SetWALForTest(fakeWAL)
			defer streaming.SetWALForTest(oldWAL)
			reads, allocations := 0, 0
			read := mockey.Mock(retrieveByPKs).To(func(_ context.Context, task *UpsertTask, _ *schemapb.IDs, fields []string) (*milvuspb.QueryResults, segcore.StorageCost, error) {
				reads++
				require.Equal(t, []string{"*"}, fields)
				for _, proof := range task.partialUpdateCASGroups {
					proof.ReadTs = 1001
				}
				return &milvuspb.QueryResults{Status: merr.Success(), FieldsData: oldFields}, segcore.StorageCost{}, nil
			}).Build()
			defer read.UnPatch()
			alloc := mockey.Mock(common.AllocAutoID).To(func(func(uint32) (typeutil.UniqueID, typeutil.UniqueID, error), uint32, uint64) (int64, int64, error) {
				allocations++
				return 1000, 1002, nil
			}).Build()
			defer alloc.UnPatch()

			// Unlike Full Upsert, Partial must merge before complete-payload
			// validation: omitted fields retain old values, not nulls/defaults.
			require.NoError(t, task.prepareUpsert(context.Background()))
			require.Zero(t, allocations)
			require.NoError(t, task.insertPreExecute(context.Background()))
			require.Equal(t, 1, reads)
			require.Equal(t, 1, allocations)
			require.Equal(t, []int64{1, 2}, task.result.GetIDs().GetIntId().GetData())
			require.Equal(t, []int64{1, 2}, task.upsertMsg.DeleteMsg.GetPrimaryKeys().GetIntId().GetData())
			require.Equal(t, []int32{10, 20}, task.upsertMsg.InsertMsg.FieldsData[1].GetScalars().GetIntData().GetData())
			require.Len(t, task.partialUpdateOriginalFields, 1)
			require.NotEmpty(t, task.partialUpdateCASGroups)
			require.Empty(t, task.partialUpdateAllocatedIDs)
			require.Regexp(t, `INFO.*retrieveByPKs cost.*resultNum=2.*latency=[0-9]+.*partialUpdate=true.*existingCount=2.*notFoundCount=0`, logs.String())
			require.NotContains(t, logs.String(), "classified upsert primary keys")
		})
	}
}

func TestFullAutoIDUpsertInsertsMissingTarget(t *testing.T) {
	retrievePatch := mockey.Mock(retrieveByPKs).Return(
		&milvuspb.QueryResults{
			Status: merr.Success(),
			FieldsData: []*schemapb.FieldData{
				partialUpdateCASPKFieldData([]int64{10}),
			},
		},
		segcore.StorageCost{},
		nil,
	).Build()
	defer retrievePatch.UnPatch()
	allocationCalls := 0
	var allocationSizes []uint32
	allocationPatch := mockey.Mock(common.AllocAutoID).To(
		func(_ func(uint32) (typeutil.UniqueID, typeutil.UniqueID, error), count uint32, _ uint64) (int64, int64, error) {
			allocationCalls++
			allocationSizes = append(allocationSizes, count)
			begin := int64(allocationCalls * 1000)
			return begin, begin + int64(count), nil
		},
	).Build()
	defer allocationPatch.UnPatch()

	task := newFullAutoIDUpsertPreExecuteTask()

	require.NoError(t, task.prepareUpsert(context.Background()))
	require.Empty(t, task.rowIDs)
	err := task.insertPreExecute(context.Background())
	require.NoError(t, err)
	require.Equal(t, []uint32{1, 2}, allocationSizes)
	require.Equal(t, []int64{10, 1000}, task.result.GetIDs().GetIntId().GetData())
	require.Equal(t, []int64{2000, 2001}, task.rowIDs)
	require.Equal(t, []int64{10}, task.upsertMsg.DeleteMsg.GetPrimaryKeys().GetIntId().GetData())
}

func TestPrepareUpsertFullAutoIDPropagatesQueryError(t *testing.T) {
	queryErr := merr.WrapErrServiceUnavailable("full AutoID Upsert classification query failed")
	retrievePatch := mockey.Mock(retrieveByPKs).Return(
		(*milvuspb.QueryResults)(nil),
		segcore.StorageCost{},
		queryErr,
	).Build()
	defer retrievePatch.UnPatch()
	allocationCalls := 0
	allocationPatch := mockey.Mock(common.AllocAutoID).To(
		func(func(uint32) (typeutil.UniqueID, typeutil.UniqueID, error), uint32, uint64) (int64, int64, error) {
			allocationCalls++
			return 1000, 1002, nil
		},
	).Build()
	defer allocationPatch.UnPatch()

	task := newFullAutoIDUpsertPreExecuteTask()
	task.SetTs(100)
	err := task.prepareUpsert(context.Background())

	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	require.Zero(t, allocationCalls)
	require.Empty(t, task.rowIDs)
	require.Empty(t, task.timestamps)
	require.Empty(t, task.result.GetSuccIndex())
	require.Nil(t, task.result.GetIDs())
	require.Nil(t, task.upsertMsg.DeleteMsg.GetPrimaryKeys())
}

func TestPrepareUpsertFullAutoIDAllocationFailures(t *testing.T) {
	for _, failAt := range []int{1, 2} {
		t.Run(fmt.Sprintf("allocation=%d", failAt), func(t *testing.T) {
			task := newFullAutoIDUpsertPreExecuteTask()
			expected := merr.WrapErrServiceUnavailable("allocator unavailable")
			read := mockey.Mock(retrieveByPKs).Return(&milvuspb.QueryResults{
				Status: merr.Success(), FieldsData: []*schemapb.FieldData{partialUpdateCASPKFieldData([]int64{10})},
			}, segcore.StorageCost{}, nil).Build()
			defer read.UnPatch()
			calls := 0
			alloc := mockey.Mock(common.AllocAutoID).To(func(_ func(uint32) (typeutil.UniqueID, typeutil.UniqueID, error), count uint32, _ uint64) (int64, int64, error) {
				calls++
				if calls == failAt {
					return 0, 0, expected
				}
				return 1000, 1000 + int64(count), nil
			}).Build()
			defer alloc.UnPatch()

			err := task.prepareUpsert(context.Background())
			if failAt == 2 {
				require.NoError(t, err)
				err = task.insertPreExecute(context.Background())
			}
			require.ErrorIs(t, err, expected)
			require.Equal(t, merr.Code(expected), merr.Code(err))
			require.Equal(t, failAt, calls)
			require.Empty(t, task.rowIDs)
			require.Nil(t, task.result.GetIDs())
			pk := task.upsertMsg.InsertMsg.FieldsData[0].GetScalars().GetLongData().GetData()
			if failAt == 1 {
				require.Equal(t, []int64{10, 20}, pk)
				require.Nil(t, task.upsertMsg.DeleteMsg.GetPrimaryKeys())
			} else {
				require.Equal(t, []int64{10, 1000}, pk)
				require.Equal(t, []int64{10}, task.upsertMsg.DeleteMsg.GetPrimaryKeys().GetIntId().GetData())
			}
		})
	}
}

func TestPrepareUpsertFullAutoIDPreparesMixedRows(t *testing.T) {
	primaryField := &schemapb.FieldSchema{
		FieldID: 100, Name: "id", IsPrimaryKey: true, AutoID: true, DataType: schemapb.DataType_Int64,
	}
	schema := mustNewSchemaInfo(&schemapb.CollectionSchema{
		Name: "test_collection",
		Fields: []*schemapb.FieldSchema{
			primaryField,
			{FieldID: 101, Name: "value", DataType: schemapb.DataType_Int32},
		},
	})
	fields := []*schemapb.FieldData{
		partialUpdateCASPKFieldData([]int64{10, 20, 30}),
		{
			FieldName: "value",
			FieldId:   101,
			Type:      schemapb.DataType_Int32,
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: []int32{1, 2, 3}}},
			}},
		},
	}
	retrievePatch := mockey.Mock(retrieveByPKs).Return(
		&milvuspb.QueryResults{
			Status: merr.Success(),
			FieldsData: []*schemapb.FieldData{
				partialUpdateCASPKFieldData([]int64{30, 10}),
			},
		},
		segcore.StorageCost{},
		nil,
	).Build()
	defer retrievePatch.UnPatch()
	allocationCalls := 0
	allocationPatch := mockey.Mock(common.AllocAutoID).To(func(_ func(uint32) (typeutil.UniqueID, typeutil.UniqueID, error), count uint32, _ uint64) (int64, int64, error) {
		allocationCalls++
		begin := int64(allocationCalls * 1000)
		return begin, begin + int64(count), nil
	}).Build()
	defer allocationPatch.UnPatch()

	task := &UpsertTask{
		ctx:         context.Background(),
		schema:      schema,
		idAllocator: &allocator.IDAllocator{},
		req: &milvuspb.UpsertRequest{
			CollectionName: "test_collection",
			FieldsData:     fields,
			NumRows:        3,
		},
		upsertMsg: &msgstream.UpsertMsg{
			InsertMsg: &msgstream.InsertMsg{InsertRequest: &msgpb.InsertRequest{
				CollectionName: "test_collection",
				PartitionName:  paramtable.Get().CommonCfg.DefaultPartitionName.GetValue(),
				FieldsData:     fields,
				NumRows:        3,
				Version:        msgpb.InsertDataVersion_ColumnBased,
			}},
			DeleteMsg: &msgstream.DeleteMsg{DeleteRequest: &msgpb.DeleteRequest{}},
		},
		result: &milvuspb.MutationResult{},
		node:   &mockUpsertNode{},
	}
	task.SetTs(500)

	require.NoError(t, task.prepareUpsert(context.Background()))
	require.NoError(t, task.insertPreExecute(context.Background()))
	task.refreshMutationResultCounts()
	require.Equal(t, 2, allocationCalls)
	require.Equal(t, []int64{2000, 2001, 2002}, task.rowIDs)
	require.Equal(t, []uint64{500, 500, 500}, task.upsertMsg.InsertMsg.GetTimestamps())
	require.Equal(t, []uint32{0, 1, 2}, task.result.GetSuccIndex())
	require.Equal(t, []int64{10, 1000, 30}, task.result.GetIDs().GetIntId().GetData())
	require.Equal(t, []int64{10, 30}, task.upsertMsg.DeleteMsg.GetPrimaryKeys().GetIntId().GetData())
	require.Equal(t, int64(2), task.upsertMsg.DeleteMsg.GetNumRows())
	require.Equal(t, int64(2), task.result.GetDeleteCnt())
	require.Equal(t, int64(3), task.result.GetInsertCnt())
	require.Equal(t, int64(3), task.result.GetUpsertCnt())
}

func TestPrepareUpsertFullAutoIDUsesMixedFinalIDs(t *testing.T) {
	for _, tc := range []struct {
		name           string
		primaryField   *schemapb.FieldSchema
		requestIDs     *schemapb.IDs
		requestField   *schemapb.FieldData
		existing       []bool
		expectedIDs    *schemapb.IDs
		expectedDelete *schemapb.IDs
	}{
		{
			name:           "Int64",
			primaryField:   &schemapb.FieldSchema{FieldID: 100, Name: "id", IsPrimaryKey: true, AutoID: true, DataType: schemapb.DataType_Int64},
			requestIDs:     partialUpdateCASIDs([]int64{10, 20, 30}),
			requestField:   partialUpdateCASPKFieldData([]int64{10, 20, 30}),
			existing:       []bool{true, false, true},
			expectedIDs:    partialUpdateCASIDs([]int64{10, 1000, 30}),
			expectedDelete: partialUpdateCASIDs([]int64{10, 30}),
		},
		{
			name:           "VarChar",
			primaryField:   &schemapb.FieldSchema{FieldID: 100, Name: "id", IsPrimaryKey: true, AutoID: true, DataType: schemapb.DataType_VarChar},
			requestIDs:     partialUpdateCASStringIDs([]string{"existing", "lookup", "30"}),
			requestField:   partialUpdateCASStringPKFieldData([]string{"existing", "lookup", "30"}),
			existing:       []bool{true, false, true},
			expectedIDs:    partialUpdateCASStringIDs([]string{"existing", "1000", "30"}),
			expectedDelete: partialUpdateCASStringIDs([]string{"existing", "30"}),
		},
		{
			name:           "nonconsecutive missing rows",
			primaryField:   &schemapb.FieldSchema{FieldID: 100, Name: "id", IsPrimaryKey: true, AutoID: true, DataType: schemapb.DataType_Int64},
			requestIDs:     partialUpdateCASIDs([]int64{10, 20, 30}),
			requestField:   partialUpdateCASPKFieldData([]int64{10, 20, 30}),
			existing:       []bool{false, true, false},
			expectedIDs:    partialUpdateCASIDs([]int64{1000, 20, 1001}),
			expectedDelete: partialUpdateCASIDs([]int64{20}),
		},
		{
			name:           "all existing",
			primaryField:   &schemapb.FieldSchema{FieldID: 100, Name: "id", IsPrimaryKey: true, AutoID: true, DataType: schemapb.DataType_Int64},
			requestIDs:     partialUpdateCASIDs([]int64{10, 20, 30}),
			requestField:   partialUpdateCASPKFieldData([]int64{10, 20, 30}),
			existing:       []bool{true, true, true},
			expectedIDs:    partialUpdateCASIDs([]int64{10, 20, 30}),
			expectedDelete: partialUpdateCASIDs([]int64{10, 20, 30}),
		},
		{
			name:           "all missing",
			primaryField:   &schemapb.FieldSchema{FieldID: 100, Name: "id", IsPrimaryKey: true, AutoID: true, DataType: schemapb.DataType_VarChar},
			requestIDs:     partialUpdateCASStringIDs([]string{"first", "second", "third"}),
			requestField:   partialUpdateCASStringPKFieldData([]string{"first", "second", "third"}),
			existing:       []bool{false, false, false},
			expectedIDs:    partialUpdateCASStringIDs([]string{"1000", "1001", "1002"}),
			expectedDelete: &schemapb.IDs{},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tc.primaryField.TypeParams = []*commonpb.KeyValuePair{{Key: "max_length", Value: "100"}}
			schema, err := newSchemaInfo(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{tc.primaryField}})
			require.NoError(t, err)
			requestIDs, err := parsePrimaryFieldData2IDs(tc.requestField)
			require.NoError(t, err)
			originalField := proto.Clone(tc.requestField)
			queryPK := proto.Clone(tc.requestField).(*schemapb.FieldData)
			queryIDs := &schemapb.IDs{}
			for i := len(tc.existing) - 1; i >= 0; i-- {
				if tc.existing[i] {
					typeutil.AppendIDs(queryIDs, requestIDs, i)
				}
			}
			if tc.primaryField.GetDataType() == schemapb.DataType_Int64 {
				queryPK.GetScalars().GetLongData().Data = queryIDs.GetIntId().GetData()
			} else {
				queryPK.GetScalars().GetStringData().Data = queryIDs.GetStrId().GetData()
			}
			reads := 0
			read := mockey.Mock(retrieveByPKs).To(func(_ context.Context, _ *UpsertTask, ids *schemapb.IDs, outputFields []string) (*milvuspb.QueryResults, segcore.StorageCost, error) {
				reads++
				require.True(t, proto.Equal(tc.requestIDs, ids), "only the original lookup IDs are queried")
				require.Equal(t, []string{"id"}, outputFields)
				return &milvuspb.QueryResults{Status: merr.Success(), FieldsData: []*schemapb.FieldData{queryPK}}, segcore.StorageCost{}, nil
			}).Build()
			defer read.UnPatch()
			var allocationSizes []uint32
			alloc := mockey.Mock(common.AllocAutoID).To(func(_ func(uint32) (typeutil.UniqueID, typeutil.UniqueID, error), count uint32, _ uint64) (int64, int64, error) {
				allocationSizes = append(allocationSizes, count)
				begin := int64(len(allocationSizes) * 1000)
				return begin, begin + int64(count), nil
			}).Build()
			defer alloc.UnPatch()
			task := &UpsertTask{
				ctx:         context.Background(),
				schema:      schema,
				idAllocator: &allocator.IDAllocator{},
				req:         &milvuspb.UpsertRequest{CollectionName: "test_collection", NumRows: 3, FieldsData: []*schemapb.FieldData{tc.requestField}},
				upsertMsg: &msgstream.UpsertMsg{
					InsertMsg: &msgstream.InsertMsg{InsertRequest: &msgpb.InsertRequest{
						CollectionName: "test_collection", PartitionName: paramtable.Get().CommonCfg.DefaultPartitionName.GetValue(),
						FieldsData: []*schemapb.FieldData{tc.requestField}, NumRows: 3, Version: msgpb.InsertDataVersion_ColumnBased,
					}},
					DeleteMsg: &msgstream.DeleteMsg{DeleteRequest: &msgpb.DeleteRequest{}},
				},
				result: &milvuspb.MutationResult{},
			}

			require.NoError(t, task.prepareUpsert(context.Background()))
			require.Empty(t, task.rowIDs)
			require.NoError(t, task.insertPreExecute(context.Background()))
			require.Equal(t, 1, reads)
			missingCount := uint32(len(tc.existing) - typeutil.GetSizeOfIDs(tc.expectedDelete))
			rowIDBegin := int64(1000)
			if missingCount > 0 {
				require.Equal(t, []uint32{missingCount, 3}, allocationSizes)
				rowIDBegin = 2000
			} else {
				require.Equal(t, []uint32{3}, allocationSizes)
			}
			require.Empty(t, task.partialUpdateCASGroups)
			require.Nil(t, task.partialUpdateAllocatedIDs)
			require.Nil(t, task.partialUpdateOriginalFields)
			require.Nil(t, task.partialUpdateResultIDs)
			require.True(t, proto.Equal(tc.expectedIDs, task.result.GetIDs()))
			require.True(t, proto.Equal(tc.expectedIDs, task.oldIDs))
			require.True(t, proto.Equal(originalField, tc.requestField))
			require.Equal(t, []int64{rowIDBegin, rowIDBegin + 1, rowIDBegin + 2}, task.rowIDs)
			require.True(t, proto.Equal(tc.expectedDelete, task.upsertMsg.DeleteMsg.GetPrimaryKeys()))
			require.EqualValues(t, typeutil.GetSizeOfIDs(tc.expectedDelete), task.upsertMsg.DeleteMsg.GetNumRows())

			primaryData, err := typeutil.GetPrimaryFieldData(task.upsertMsg.InsertMsg.GetFieldsData(), tc.primaryField)
			require.NoError(t, err)
			actualIDs, err := parsePrimaryFieldData2IDs(primaryData)
			require.NoError(t, err)
			require.True(t, proto.Equal(tc.expectedIDs, actualIDs))
		})
	}
}

func TestPrepareUpsertFullAutoIDRejectsInvalidPrimaryDataBeforeQuery(t *testing.T) {
	for _, tc := range []struct {
		name string
		pk   *schemapb.FieldData
	}{
		{name: "missing primary key"},
		{name: "row count mismatch", pk: partialUpdateCASPKFieldData([]int64{10})},
		{name: "type mismatch", pk: partialUpdateCASStringPKFieldData([]string{"10", "20"})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			task := newFullAutoIDUpsertPreExecuteTask()
			if tc.pk == nil {
				task.upsertMsg.InsertMsg.FieldsData = task.upsertMsg.InsertMsg.FieldsData[1:]
			} else {
				task.upsertMsg.InsertMsg.FieldsData[0] = tc.pk
			}
			reads, allocations := 0, 0
			read := mockey.Mock(retrieveByPKs).To(func(context.Context, *UpsertTask, *schemapb.IDs, []string) (*milvuspb.QueryResults, segcore.StorageCost, error) {
				reads++
				return nil, segcore.StorageCost{}, merr.WrapErrServiceInternalMsg("unexpected query")
			}).Build()
			defer read.UnPatch()
			alloc := mockey.Mock(common.AllocAutoID).To(func(func(uint32) (typeutil.UniqueID, typeutil.UniqueID, error), uint32, uint64) (int64, int64, error) {
				allocations++
				return 1000, 1002, nil
			}).Build()
			defer alloc.UnPatch()

			require.Error(t, task.prepareUpsert(context.Background()))
			require.Zero(t, reads)
			require.Zero(t, allocations)
			require.Nil(t, task.result.GetIDs())
			require.Nil(t, task.upsertMsg.DeleteMsg.GetPrimaryKeys())
		})
	}
}

func TestPrepareUpsertFullAutoIDAcceptsAllocatorValueEqualToLookupKey(t *testing.T) {
	task := newFullAutoIDUpsertPreExecuteTask()
	task.upsertMsg.InsertMsg.FieldsData[0] = partialUpdateCASPKFieldData([]int64{1000})
	task.upsertMsg.InsertMsg.FieldsData[1].GetScalars().GetIntData().Data = []int32{1}
	task.upsertMsg.InsertMsg.NumRows = 1
	task.req.NumRows = 1
	read := mockey.Mock(retrieveByPKs).Return(&milvuspb.QueryResults{
		Status: merr.Success(), FieldsData: []*schemapb.FieldData{partialUpdateCASPKFieldData(nil)},
	}, segcore.StorageCost{}, nil).Build()
	defer read.UnPatch()
	allocationCalls := 0
	alloc := mockey.Mock(common.AllocAutoID).To(func(_ func(uint32) (typeutil.UniqueID, typeutil.UniqueID, error), count uint32, _ uint64) (int64, int64, error) {
		allocationCalls++
		begin := int64(allocationCalls * 1000)
		return begin, begin + int64(count), nil
	}).Build()
	defer alloc.UnPatch()

	require.NoError(t, task.prepareUpsert(context.Background()))
	require.NoError(t, task.insertPreExecute(context.Background()))
	require.Equal(t, []int64{1000}, task.result.GetIDs().GetIntId().GetData())
	require.Equal(t, []int64{2000}, task.rowIDs)
	require.Zero(t, task.upsertMsg.DeleteMsg.GetNumRows())
	require.NotNil(t, task.upsertMsg.DeleteMsg.GetPrimaryKeys())
	require.Zero(t, typeutil.GetSizeOfIDs(task.upsertMsg.DeleteMsg.GetPrimaryKeys()))
}

func TestPrepareUpsertFullAutoIDRejectsAllocatedIDCollision(t *testing.T) {
	task := newFullAutoIDUpsertPreExecuteTask()
	field := partialUpdateCASPKFieldData([]int64{1001, 20})
	original := proto.Clone(field)
	task.upsertMsg.InsertMsg.FieldsData[0] = field
	read := mockey.Mock(retrieveByPKs).Return(&milvuspb.QueryResults{
		Status: merr.Success(), FieldsData: []*schemapb.FieldData{partialUpdateCASPKFieldData([]int64{1001})},
	}, segcore.StorageCost{}, nil).Build()
	defer read.UnPatch()
	alloc := mockey.Mock(common.AllocAutoID).Return(int64(1001), int64(1002), nil).Build()
	defer alloc.UnPatch()

	err := task.prepareUpsert(context.Background())
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	require.EqualError(t, err, merr.WrapErrServiceInternalMsg("upsert: duplicate primary keys after applying allocated AutoIDs").Error())
	require.True(t, proto.Equal(original, field))
	require.Same(t, field, task.upsertMsg.InsertMsg.FieldsData[0])
	require.Nil(t, task.result.GetIDs())
	require.Nil(t, task.upsertMsg.DeleteMsg.GetPrimaryKeys())
}

func TestRetrieveByPKsStrongReadBindsActualSnapshots(t *testing.T) {
	readSchema := mockey.Mock((*UpsertTask).upsertReadSchema).To(func(task *UpsertTask, _ context.Context, _ []string) (*metacache.SchemaInfo, error) {
		return task.schema, nil
	}).Build()
	defer readSchema.UnPatch()
	task, _, _ := partialUpdateCASTestTask(t, true, []int64{10, 20, 30}, []int64{10, 20, 30}, nil)
	task.partitionKeyMode = true
	fakeWAL := newPartialUpdateCASTestWAL(t, 9)
	oldWAL := streaming.WAL()
	streaming.SetWALForTest(fakeWAL)
	defer streaming.SetWALForTest(oldWAL)
	// The dedicated fixed-snapshot allocator must not be used on this path.
	task.node.(*mockUpsertNode).tsoAllocator = nil
	require.NoError(t, task.preparePartialUpdateCASGroups(context.Background()))

	patch := mockey.Mock((*mockUpsertNode).query).To(func(_ *mockUpsertNode, ctx context.Context, qt *dql.QueryTask, _ trace.Span) (*milvuspb.QueryResults, segcore.StorageCost, error) {
		require.Equal(t, commonpb.ConsistencyLevel_Strong, qt.Request().GetConsistencyLevel())
		require.Zero(t, qt.Request().GetGuaranteeTimestamp())
		require.Zero(t, qt.GetMvccTimestamp())
		require.False(t, qt.CanSkipAllocTimestamp())
		for i, ch := range partialUpdateCASTestVChannels {
			qt.RecordChannelMvcc(ch, uint64(70+i*20))
		}
		return &milvuspb.QueryResults{Status: merr.Success()}, segcore.StorageCost{}, nil
	}).Build()
	defer patch.UnPatch()
	_, _, err := retrieveByPKs(context.Background(), task, partialUpdateCASIDs([]int64{10, 20, 30}), []string{"*"})
	require.NoError(t, err)
	for ch, meta := range task.partialUpdateCASGroups {
		expected := uint64(70)
		if ch == partialUpdateCASTestVChannels[1] {
			expected = 90
		}
		require.Equal(t, expected, meta.GetReadTs())
		require.EqualValues(t, 9, meta.GetObservedPchannelTerm())
	}
	require.Zero(t, fakeWAL.appendCalls)
}

// A retried read must not reuse the failed attempt's query task, read schema or
// snapshots, and only the successful attempt's snapshots become CAS proofs.
func TestRetrieveByPKsRebuildsEachAttempt(t *testing.T) {
	readSchemas := 0
	readSchema := mockey.Mock((*UpsertTask).upsertReadSchema).To(func(task *UpsertTask, _ context.Context, _ []string) (*metacache.SchemaInfo, error) {
		readSchemas++
		return task.schema, nil
	}).Build()
	defer readSchema.UnPatch()
	task, _, _ := partialUpdateCASTestTask(t, true, []int64{10, 20, 30}, []int64{10, 20, 30}, nil)
	task.partitionKeyMode = true
	task.node.(*mockUpsertNode).retryOnce = true
	fakeWAL := newPartialUpdateCASTestWAL(t, 9)
	oldWAL := streaming.WAL()
	streaming.SetWALForTest(fakeWAL)
	defer streaming.SetWALForTest(oldWAL)
	require.NoError(t, task.preparePartialUpdateCASGroups(context.Background()))

	var queries []*dql.QueryTask
	patch := mockey.Mock((*mockUpsertNode).query).To(func(_ *mockUpsertNode, _ context.Context, qt *dql.QueryTask, _ trace.Span) (*milvuspb.QueryResults, segcore.StorageCost, error) {
		queries = append(queries, qt)
		if len(queries) == 1 {
			for ch := range task.partialUpdateCASGroups {
				qt.RecordChannelMvcc(ch, 70)
			}
			return nil, segcore.StorageCost{ScannedRemoteBytes: 3}, merr.Wrap(merr.ErrQueryViewNotReady, "view retired")
		}
		for ch := range task.partialUpdateCASGroups {
			qt.RecordChannelMvcc(ch, 90)
		}
		return &milvuspb.QueryResults{Status: merr.Success()}, segcore.StorageCost{ScannedRemoteBytes: 5}, nil
	}).Build()
	defer patch.UnPatch()

	result, cost, err := retrieveByPKs(context.Background(), task, partialUpdateCASIDs([]int64{10, 20, 30}), []string{"*"})

	require.NoError(t, err)
	require.NotNil(t, result)
	require.Len(t, queries, 2)
	require.NotSame(t, queries[0], queries[1])
	require.Equal(t, 2, readSchemas)
	require.EqualValues(t, 5, cost.ScannedRemoteBytes)
	for _, meta := range task.partialUpdateCASGroups {
		require.EqualValues(t, 90, meta.GetReadTs())
	}
	require.Zero(t, fakeWAL.appendCalls)
}

func TestConditionalUpsertReadUsage(t *testing.T) {
	readSchema := mockey.Mock((*UpsertTask).upsertReadSchema).To(func(task *UpsertTask, _ context.Context, _ []string) (*metacache.SchemaInfo, error) {
		return task.schema, nil
	}).Build()
	defer readSchema.UnPatch()

	task, _, _ := partialUpdateCASTestTask(t, true, []int64{10}, []int64{10}, nil)
	task.partitionKeyMode = true
	task.schema, _ = newSchemaInfo(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "version", DataType: schemapb.DataType_Int64},
	}})
	task.req.WriteCondition = &milvuspb.WriteCondition{Field: "version", Op: milvuspb.WriteCondition_GT}
	task.EnableQueryReadUsage()

	fakeWAL := newPartialUpdateCASTestWAL(t, 9)
	oldWAL := streaming.WAL()
	streaming.SetWALForTest(fakeWAL)
	defer streaming.SetWALForTest(oldWAL)
	require.NoError(t, task.preparePartialUpdateCASGroups(t.Context()))

	var readErr error
	version := partialUpdateCASPKFieldData([]int64{1, 2})
	version.FieldName = "version"
	version.FieldId = 101
	executeQuery := mockey.Mock((*mockUpsertNode).query).To(func(_ *mockUpsertNode, _ context.Context, qt *dql.QueryTask, _ trace.Span) (*milvuspb.QueryResults, segcore.StorageCost, error) {
		require.True(t, qt.GetCollectQueryReadUsage())
		require.Equal(t, []int64{101}, qt.GetQueryReadFieldIds())
		for channel := range task.partialUpdateCASGroups {
			qt.RecordChannelMvcc(channel, 90)
		}
		return &milvuspb.QueryResults{Status: merr.Status(readErr), FieldsData: []*schemapb.FieldData{version}}, segcore.StorageCost{}, readErr
	}).Build()
	defer executeQuery.UnPatch()

	part := &internalpb.QueryReadUsage{DataBytes: 24, ValidityBits: map[int64]uint64{101: 2}}
	readUsage := mockey.Mock((*dql.QueryTask).ReadUsage).To(func(*dql.QueryTask) *internalpb.QueryReadUsage { return part }).Build()
	defer readUsage.UnPatch()
	_, _, err := retrieveByPKs(t.Context(), task, partialUpdateCASIDs([]int64{10}), []string{"*"})
	require.NoError(t, err)
	part = &internalpb.QueryReadUsage{DataBytes: 16, ValidityBits: map[int64]uint64{101: 2}}
	_, _, err = retrieveByPKs(t.Context(), task, partialUpdateCASIDs([]int64{10}), []string{"*"})
	require.NoError(t, err)
	bytes, metered := task.QueryReadBytes()
	require.True(t, metered)
	require.EqualValues(t, 41+2*2*8, bytes)

	readErr = merr.ErrServiceUnavailable
	_, _, err = retrieveByPKs(t.Context(), task, partialUpdateCASIDs([]int64{10}), []string{"*"})
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	readErr = nil
	part = nil
	_, _, err = retrieveByPKs(t.Context(), task, partialUpdateCASIDs([]int64{10}), []string{"*"})
	require.ErrorContains(t, err, "did not report read usage")
	bytes, _ = task.QueryReadBytes()
	require.EqualValues(t, 41+2*2*8, bytes)
	require.Zero(t, fakeWAL.appendCalls)
}

func TestRetrieveByPKsRequiresQueryRunner(t *testing.T) {
	task := createTestUpdateTask()
	task.node = &mockTaskNode{}
	_, _, err := retrieveByPKs(context.Background(), task, partialUpdateCASIDs([]int64{1}), []string{"id"})
	require.ErrorIs(t, err, merr.ErrServiceInternal)
}

func TestRetrieveByPKsStrongReadRejectsMissingProofBeforeMerge(t *testing.T) {
	readSchema := mockey.Mock((*UpsertTask).upsertReadSchema).To(func(task *UpsertTask, _ context.Context, _ []string) (*metacache.SchemaInfo, error) {
		return task.schema, nil
	}).Build()
	defer readSchema.UnPatch()
	for _, scenario := range []string{"missing", "zero", "query_error"} {
		t.Run(scenario, func(t *testing.T) {
			task, _, _ := partialUpdateCASTestTask(t, true, []int64{10, 20, 30}, []int64{10, 20, 30}, nil)
			task.partitionKeyMode = true
			fakeWAL := newPartialUpdateCASTestWAL(t, 9)
			oldWAL := streaming.WAL()
			streaming.SetWALForTest(fakeWAL)
			defer streaming.SetWALForTest(oldWAL)
			require.NoError(t, task.preparePartialUpdateCASGroups(context.Background()))
			original := cloneFieldDataList(task.req.GetFieldsData())
			calls := 0
			expectedErr := errors.New("query dependency unavailable")
			patch := mockey.Mock((*mockUpsertNode).query).To(func(_ *mockUpsertNode, ctx context.Context, qt *dql.QueryTask, _ trace.Span) (*milvuspb.QueryResults, segcore.StorageCost, error) {
				calls++
				cost := segcore.StorageCost{ScannedRemoteBytes: 3, ScannedTotalBytes: 5}
				require.True(t, qt.HasRecordedChannelMvcc())
				for ch := range task.partialUpdateCASGroups {
					if scenario == "zero" {
						qt.RecordChannelMvcc(ch, 0)
					}
					if scenario == "query_error" {
						qt.RecordChannelMvcc(ch, 70)
					}
				}
				if scenario == "missing" {
					qt.RecordChannelMvcc("unrelated-channel", 70)
				}
				if scenario == "query_error" {
					return nil, cost, expectedErr
				}
				return &milvuspb.QueryResults{Status: merr.Success()}, cost, nil
			}).Build()
			defer patch.UnPatch()
			result, cost, err := retrieveByPKs(context.Background(), task, partialUpdateCASIDs([]int64{10, 20, 30}), []string{"*"})
			require.Error(t, err)
			require.Nil(t, result)
			if scenario == "query_error" {
				require.ErrorIs(t, err, expectedErr)
			} else {
				require.ErrorIs(t, err, merr.ErrServiceInternal)
				require.Equal(t, merr.SystemError, merr.GetErrorType(err))
				require.ErrorContains(t, err, "query succeeded but read timestamp is "+scenario+" for candidate write channel")
			}
			require.Equal(t, 1, calls)
			require.EqualValues(t, 3, cost.ScannedRemoteBytes)
			require.EqualValues(t, 5, cost.ScannedTotalBytes)
			require.Zero(t, fakeWAL.appendCalls)
			for _, meta := range task.partialUpdateCASGroups {
				require.Zero(t, meta.GetReadTs())
			}
			for i, field := range original {
				require.True(t, proto.Equal(field, task.req.FieldsData[i]))
			}
		})
	}
}

func TestBindPartialUpdateReadTimestampsRequiresCompleteAttempt(t *testing.T) {
	task := &UpsertTask{partialUpdateCASGroups: map[string]*messagespb.PartialUpdateCAS{
		"ch0": {ObservedPchannelTerm: 2}, "ch1": {ObservedPchannelTerm: 3},
	}}
	channelReadTs := typeutil.NewConcurrentMap[string, uint64]()
	channelReadTs.Insert("ch0", 70)
	err := task.bindPartialUpdateReadTimestamps(channelReadTs)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	require.ErrorContains(t, err, `read timestamp is missing for candidate write channel "ch1"`)
	require.Zero(t, task.partialUpdateCASGroups["ch0"].ReadTs)
	require.Zero(t, task.partialUpdateCASGroups["ch1"].ReadTs)
	channelReadTs.Insert("ch1", 0)
	err = task.bindPartialUpdateReadTimestamps(channelReadTs)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	require.ErrorContains(t, err, `read timestamp is zero for candidate write channel "ch1"`)
	require.Zero(t, task.partialUpdateCASGroups["ch0"].ReadTs)
	require.Zero(t, task.partialUpdateCASGroups["ch1"].ReadTs)
	channelReadTs.Insert("ch1", 90)
	require.NoError(t, task.bindPartialUpdateReadTimestamps(channelReadTs))
	require.EqualValues(t, 70, task.partialUpdateCASGroups["ch0"].ReadTs)
	require.EqualValues(t, 90, task.partialUpdateCASGroups["ch1"].ReadTs)
	err = (&UpsertTask{}).bindPartialUpdateReadTimestamps(channelReadTs)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	require.ErrorContains(t, err, "CAS candidate write channel groups are empty")
}

func TestRetrieveByPKs_GetPrimaryFieldSchemaError(t *testing.T) {
	readSchema := mockey.Mock((*UpsertTask).upsertReadSchema).To(func(task *UpsertTask, _ context.Context, _ []string) (*metacache.SchemaInfo, error) {
		return task.schema, nil
	}).Build()
	defer readSchema.UnPatch()
	expectedErr := merr.WrapErrParameterInvalidMsg("primary field not found")
	patch := mockey.Mock(typeutil.GetPrimaryFieldSchema).Return(nil, expectedErr).Build()
	defer patch.UnPatch()

	task := createTestUpdateTask()
	task.req.PartialUpdate = true
	result, _, err := retrieveByPKs(context.Background(), task, partialUpdateCASIDs([]int64{1, 2}), []string{"*"})
	require.ErrorIs(t, err, expectedErr)
	require.Nil(t, result)
}

func TestUpdateTask_queryPreExecute_Success(t *testing.T) {
	t.Run("mocked dependencies", func(t *testing.T) {
		// Setup mocks
		patch1 := mockey.Mock(typeutil.GetPrimaryFieldSchema).Return(&schemapb.FieldSchema{
			FieldID:      100,
			Name:         "id",
			IsPrimaryKey: true,
			DataType:     schemapb.DataType_Int64,
		}, nil).Build()
		defer patch1.UnPatch()

		patch2 := mockey.Mock(typeutil.GetPrimaryFieldData).Return(&schemapb.FieldData{
			FieldName: "id",
			FieldId:   100,
			Type:      schemapb.DataType_Int64,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_LongData{
						LongData: &schemapb.LongArray{Data: []int64{1, 2, 3}},
					},
				},
			},
		}, nil).Build()
		defer patch2.UnPatch()

		patch3 := mockey.Mock(parsePrimaryFieldData2IDs).Return(&schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: []int64{1, 2, 3}},
			},
		}, nil).Build()
		defer patch3.UnPatch()

		patch4 := mockey.Mock(typeutil.GetSizeOfIDs).Return(3).Build()
		defer patch4.UnPatch()

		patch5 := mockey.Mock(retrieveByPKs).Return(&milvuspb.QueryResults{
			Status: merr.Success(),
			FieldsData: []*schemapb.FieldData{
				{
					FieldName: "id",
					FieldId:   100,
					Type:      schemapb.DataType_Int64,
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_LongData{
								LongData: &schemapb.LongArray{Data: []int64{1, 2}},
							},
						},
					},
				},
				{
					FieldName: "name",
					FieldId:   102,
					Type:      schemapb.DataType_VarChar,
					Field: &schemapb.FieldData_Scalars{
						Scalars: &schemapb.ScalarField{
							Data: &schemapb.ScalarField_StringData{
								StringData: &schemapb.StringArray{Data: []string{"old1", "old2"}},
							},
						},
					},
				},
				{
					FieldName: "vector",
					FieldId:   101,
					Type:      schemapb.DataType_FloatVector,
					Field: &schemapb.FieldData_Vectors{
						Vectors: &schemapb.VectorField{
							Dim: 128,
							Data: &schemapb.VectorField_FloatVector{
								FloatVector: &schemapb.FloatArray{Data: make([]float32, 256)}, // 2 * 128
							},
						},
					},
				},
			},
		}, segcore.StorageCost{}, nil).Build()
		defer patch5.UnPatch()

		patch6 := mockey.Mock(typeutil.NewIDsChecker).Return(&typeutil.IDsChecker{}, nil).Build()
		defer patch6.UnPatch()

		// Execute test
		task := createTestUpdateTask()
		task.schema = createTestSchema()
		task.upsertMsg = &msgstream.UpsertMsg{
			InsertMsg: &msgstream.InsertMsg{
				InsertRequest: &msgpb.InsertRequest{
					FieldsData: []*schemapb.FieldData{
						{
							FieldName: "id",
							FieldId:   100,
							Type:      schemapb.DataType_Int64,
							Field: &schemapb.FieldData_Scalars{
								Scalars: &schemapb.ScalarField{
									Data: &schemapb.ScalarField_LongData{
										LongData: &schemapb.LongArray{Data: []int64{1, 2, 3}},
									},
								},
							},
						},
						{
							FieldName: "name",
							FieldId:   102,
							Type:      schemapb.DataType_VarChar,
							Field: &schemapb.FieldData_Scalars{
								Scalars: &schemapb.ScalarField{
									Data: &schemapb.ScalarField_StringData{
										StringData: &schemapb.StringArray{Data: []string{"test1", "test2", "test3"}},
									},
								},
							},
						},
						{
							FieldName: "vector",
							FieldId:   101,
							Type:      schemapb.DataType_FloatVector,
							Field: &schemapb.FieldData_Vectors{
								Vectors: &schemapb.VectorField{
									Dim: 128,
									Data: &schemapb.VectorField_FloatVector{
										FloatVector: &schemapb.FloatArray{Data: make([]float32, 384)}, // 3 * 128
									},
								},
							},
						},
					},
					NumRows: 3,
				},
			},
		}

		task.req.PartialUpdate = true

		_, err := task.queryPreExecute(context.Background())

		// Verify results
		assert.NoError(t, err)
		assert.NotNil(t, task.deletePKs)
		assert.NotNil(t, task.insertFieldData)
	})
}

func TestUpdateTask_queryPreExecute_GetPrimaryFieldSchemaError(t *testing.T) {
	t.Run("mocked dependencies", func(t *testing.T) {
		expectedErr := merr.WrapErrParameterInvalidMsg("primary field not found")
		patch1 := mockey.Mock(typeutil.GetPrimaryFieldSchema).Return(nil, expectedErr).Build()
		defer patch1.UnPatch()

		task := createTestUpdateTask()
		task.schema = createTestSchema()
		task.req.PartialUpdate = true

		_, err := task.queryPreExecute(context.Background())

		assert.Error(t, err)
		assert.Contains(t, err.Error(), "primary field not found")
	})
}

func TestUpdateTask_queryPreExecute_GetPrimaryFieldDataError(t *testing.T) {
	t.Run("mocked dependencies", func(t *testing.T) {
		patch1 := mockey.Mock(typeutil.GetPrimaryFieldSchema).Return(&schemapb.FieldSchema{
			FieldID:      100,
			Name:         "id",
			IsPrimaryKey: true,
			DataType:     schemapb.DataType_Int64,
		}, nil).Build()
		defer patch1.UnPatch()

		expectedErr := merr.WrapErrParameterInvalidMsg("primary field data not found")
		patch2 := mockey.Mock(typeutil.GetPrimaryFieldData).Return(nil, expectedErr).Build()
		defer patch2.UnPatch()

		task := createTestUpdateTask()
		task.schema = createTestSchema()

		task.req.PartialUpdate = true

		_, err := task.queryPreExecute(context.Background())

		assert.Error(t, err)
		assert.Contains(t, err.Error(), "must assign pk when upsert")
	})
}

func TestUpdateTask_queryPreExecute_EmptyOldIDs(t *testing.T) {
	t.Run("mocked dependencies", func(t *testing.T) {
		patch1 := mockey.Mock(typeutil.GetPrimaryFieldSchema).Return(&schemapb.FieldSchema{
			FieldID:      100,
			Name:         "id",
			IsPrimaryKey: true,
			DataType:     schemapb.DataType_Int64,
		}, nil).Build()
		defer patch1.UnPatch()

		patch2 := mockey.Mock(typeutil.GetPrimaryFieldData).Return(&schemapb.FieldData{
			FieldName: "id",
			FieldId:   100,
			Type:      schemapb.DataType_Int64,
		}, nil).Build()
		defer patch2.UnPatch()

		patch3 := mockey.Mock(parsePrimaryFieldData2IDs).Return(&schemapb.IDs{}, nil).Build()
		defer patch3.UnPatch()

		patch4 := mockey.Mock(typeutil.GetSizeOfIDs).Return(0).Build()
		defer patch4.UnPatch()

		task := createTestUpdateTask()
		task.schema = createTestSchema()
		task.req.PartialUpdate = true
		task.upsertMsg = &msgstream.UpsertMsg{InsertMsg: &msgstream.InsertMsg{
			InsertRequest: &msgpb.InsertRequest{FieldsData: task.req.GetFieldsData()},
		}}

		_, err := task.queryPreExecute(context.Background())

		assert.NoError(t, err)
		assert.NotNil(t, task.deletePKs)
		assert.Equal(t, task.req.GetFieldsData(), task.insertFieldData)
	})
}

func TestUpdateTask_PreExecute_Success(t *testing.T) {
	metacache.MockWriteSchemaForTest(t)
	t.Run("mocked dependencies", func(t *testing.T) {
		patch1 := mockey.Mock((*metacache.MetaCache).GetCollectionID).Return(int64(1001), nil).Build()
		defer patch1.UnPatch()

		schema := createTestSchema()
		patch2 := mockey.Mock((*metacache.MetaCache).GetCollectionInfo).Return(&collectionInfo{
			UpdateTimestamp: 12345,
			Schema:          schema,
		}, nil).Build()
		defer patch2.UnPatch()

		patch3 := mockey.Mock((*metacache.MetaCache).GetCollectionSchema).Return(schema, nil).Build()
		defer patch3.UnPatch()

		patch4 := mockey.Mock(dql.IsPartitionKeyMode).Return(false, nil).Build()
		defer patch4.UnPatch()

		patch5 := mockey.Mock((*metacache.MetaCache).GetPartitionInfo).Return(&partitionInfo{
			Name: "_default",
		}, nil).Build()
		defer patch5.UnPatch()

		events := make([]string, 0, 2)
		fakeWAL := newPartialUpdateCASTestWAL(t, 9)
		fakeWAL.resolveHook = func(string) {
			events = append(events, "resolve")
		}
		oldWAL := streaming.WAL()
		streaming.SetWALForTest(fakeWAL)
		defer streaming.SetWALForTest(oldWAL)

		patch6 := mockey.Mock((*UpsertTask).queryPreExecute).To(func(task *UpsertTask, ctx context.Context) ([]int, error) {
			events = append(events, "query")
			return nil, nil
		}).Build()
		defer patch6.UnPatch()

		patch7 := mockey.Mock((*UpsertTask).insertPreExecute).Return(nil).Build()
		defer patch7.UnPatch()

		patch8 := mockey.Mock((*UpsertTask).deletePreExecute).Return(nil).Build()
		defer patch8.UnPatch()

		// Execute test
		task := createTestUpdateTask()
		task.req.PartialUpdate = true
		setPartialUpdateCASTestChannels(task, partialUpdateCASTestVChannels)

		err := task.PreExecute(context.Background())

		// Verify results
		assert.NoError(t, err)
		assert.NotNil(t, task.result)
		assert.Equal(t, int64(1001), task.collectionID)
		assert.NotNil(t, task.schema)
		assert.NotNil(t, task.upsertMsg)
		require.GreaterOrEqual(t, len(events), 2)
		for _, event := range events[:len(events)-1] {
			require.Equal(t, "resolve", event)
		}
		require.Equal(t, "query", events[len(events)-1])
	})
}

func TestUpdateTaskPreExecuteSnapshotsOriginalPartialFieldsBeforeMerge(t *testing.T) {
	metacache.MockWriteSchemaForTest(t)
	m := mockey.Mock((*metacache.MetaCache).GetCollectionID).Return(int64(1001), nil).Build()
	defer m.UnPatch()
	schema := createTestSchema()
	m = mockey.Mock((*metacache.MetaCache).GetCollectionInfo).Return(&collectionInfo{
		UpdateTimestamp: 12345,
		Schema:          schema,
	}, nil).Build()
	defer m.UnPatch()
	m = mockey.Mock((*metacache.MetaCache).GetCollectionSchema).Return(schema, nil).Build()
	defer m.UnPatch()
	m = mockey.Mock(dql.IsPartitionKeyMode).Return(false, nil).Build()
	defer m.UnPatch()
	m = mockey.Mock((*metacache.MetaCache).GetPartitionInfo).Return(&partitionInfo{Name: "_default"}, nil).Build()
	defer m.UnPatch()

	fakeWAL := newPartialUpdateCASTestWAL(t, 9)
	oldWAL := streaming.WAL()
	streaming.SetWALForTest(fakeWAL)
	defer streaming.SetWALForTest(oldWAL)

	m = mockey.Mock((*UpsertTask).queryPreExecute).To(func(task *UpsertTask, ctx context.Context) ([]int, error) {
		typeutil.SetFieldDataValidData(task.req.FieldsData[1], []bool{true, false, true})
		return nil, nil
	}).Build()
	defer m.UnPatch()
	m = mockey.Mock((*UpsertTask).insertPreExecute).Return(nil).Build()
	defer m.UnPatch()
	m = mockey.Mock((*UpsertTask).deletePreExecute).Return(nil).Build()
	defer m.UnPatch()

	task := createTestUpdateTask()
	task.EnableWriteUsage()
	task.req.PartialUpdate = true
	setPartialUpdateCASTestChannels(task, partialUpdateCASTestVChannels)
	originalFields := cloneFieldDataList(task.req.GetFieldsData())

	err := task.PreExecute(context.Background())
	require.NoError(t, err)
	require.EqualValues(t, 3*(8+5+128*4), task.WriteBytes())
	require.Equal(t, originalFields, task.partialUpdateOriginalFields)
	require.NotSame(t, task.req.GetFieldsData()[0], task.partialUpdateOriginalFields[0])
}

func TestUpdateTask_PreExecute_GetCollectionIDError(t *testing.T) {
	mockey.PatchConvey("TestUpdateTask_PreExecute_GetCollectionIDError", t, func() {
		expectedErr := merr.WrapErrCollectionNotFound("test_collection")
		mockey.Mock((*metacache.MetaCache).GetCollectionID).Return(int64(0), expectedErr).Build()

		task := createTestUpdateTask()

		err := task.PreExecute(context.Background())

		assert.Error(t, err)
	})
}

func TestUpdateTask_PreExecute_PartitionKeyModeError(t *testing.T) {
	metacache.MockWriteSchemaForTest(t)
	mockey.PatchConvey("TestUpdateTask_PreExecute_PartitionKeyModeError", t, func() {
		schema := createTestSchema()
		schema.HasPartitionKeyField = true
		mockey.Mock((*metacache.MetaCache).GetCollectionID).Return(int64(1001), nil).Build()
		mockey.Mock((*metacache.MetaCache).GetCollectionInfo).Return(&collectionInfo{
			UpdateTimestamp: 12345,
			Schema:          schema,
		}, nil).Build()

		task := createTestUpdateTask()
		task.req.PartitionName = "custom_partition" // This should cause error in partition key mode

		err := task.PreExecute(context.Background())

		assert.Error(t, err)
		assert.Contains(t, err.Error(), "not support manually specifying the partition names if partition key mode is used")
	})
}

func TestUpdateTask_PreExecute_InvalidNumRows(t *testing.T) {
	metacache.MockWriteSchemaForTest(t)
	mockey.PatchConvey("TestUpdateTask_PreExecute_InvalidNumRows", t, func() {
		schema := createTestSchema()
		mockey.Mock((*metacache.MetaCache).GetCollectionID).Return(int64(1001), nil).Build()
		mockey.Mock((*metacache.MetaCache).GetCollectionInfo).Return(&collectionInfo{
			UpdateTimestamp: 12345,
			Schema:          schema,
		}, nil).Build()
		mockey.Mock((*metacache.MetaCache).GetCollectionSchema).Return(schema, nil).Build()
		mockey.Mock(dql.IsPartitionKeyMode).Return(false, nil).Build()
		mockey.Mock((*metacache.MetaCache).GetPartitionInfo).Return(&partitionInfo{
			Name: "_default",
		}, nil).Build()

		task := createTestUpdateTask()
		task.req.FieldsData = []*schemapb.FieldData{}
		task.req.NumRows = 0 // Invalid num_rows

		err := task.PreExecute(context.Background())

		assert.Error(t, err)
		assert.Contains(t, err.Error(), "invalid num_rows")
	})
}

func TestUpdateTask_PreExecute_QueryPreExecuteError(t *testing.T) {
	metacache.MockWriteSchemaForTest(t)
	t.Run("mocked dependencies", func(t *testing.T) {
		schema := createTestSchema()
		patch1 := mockey.Mock((*metacache.MetaCache).GetCollectionID).Return(int64(1001), nil).Build()
		defer patch1.UnPatch()
		patch2 := mockey.Mock((*metacache.MetaCache).GetCollectionInfo).Return(&collectionInfo{
			UpdateTimestamp: 12345,
			Schema:          schema,
		}, nil).Build()
		defer patch2.UnPatch()
		patch3 := mockey.Mock((*metacache.MetaCache).GetCollectionSchema).Return(schema, nil).Build()
		defer patch3.UnPatch()
		patch4 := mockey.Mock(dql.IsPartitionKeyMode).Return(false, nil).Build()
		defer patch4.UnPatch()
		patch5 := mockey.Mock((*metacache.MetaCache).GetPartitionInfo).Return(&partitionInfo{
			Name: "_default",
		}, nil).Build()
		defer patch5.UnPatch()

		expectedErr := merr.WrapErrParameterInvalidMsg("query pre-execute failed")
		patch6 := mockey.Mock((*UpsertTask).queryPreExecute).Return(nil, expectedErr).Build()
		defer patch6.UnPatch()
		fakeWAL := newPartialUpdateCASTestWAL(t, 9)
		oldWAL := streaming.WAL()
		streaming.SetWALForTest(fakeWAL)
		defer streaming.SetWALForTest(oldWAL)

		task := createTestUpdateTask()
		task.req.PartialUpdate = true
		setPartialUpdateCASTestChannels(task, partialUpdateCASTestVChannels)

		err := task.PreExecute(context.Background())

		assert.Error(t, err)
		assert.Contains(t, err.Error(), "query pre-execute failed")
	})
}

func TestUpsertTask_queryPreExecute_MixLogic(t *testing.T) {
	// Schema for the test collection
	schema := mustNewSchemaInfo(&schemapb.CollectionSchema{
		Name: "test_merge_collection",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
			{FieldID: 101, Name: "value", DataType: schemapb.DataType_Int32},
			{FieldID: 102, Name: "extra", DataType: schemapb.DataType_VarChar, Nullable: true},
		},
	})

	// Upsert IDs: 1 (update), 2 (update), 3 (insert)
	upsertData := []*schemapb.FieldData{
		{
			FieldName: "id", FieldId: 100, Type: schemapb.DataType_Int64,
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{1, 2, 3}}}}},
		},
		{
			FieldName: "value", FieldId: 101, Type: schemapb.DataType_Int32,
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: []int32{100, 200, 300}}}}},
		},
	}
	numRows := uint64(len(upsertData[0].GetScalars().GetLongData().GetData()))

	// Query result for existing PKs: 1, 2
	mockQueryResult := &milvuspb.QueryResults{
		Status: merr.Success(),
		FieldsData: []*schemapb.FieldData{
			{
				FieldName: "id", FieldId: 100, Type: schemapb.DataType_Int64,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{1, 2}}}}},
			},
			{
				FieldName: "value", FieldId: 101, Type: schemapb.DataType_Int32,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: []int32{10, 20}}}}},
			},
			{
				FieldName: "extra", FieldId: 102, Type: schemapb.DataType_VarChar,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{ValidData: []bool{true, true}, Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: []string{"old1", "old2"}}}}},
			},
		},
	}

	task := &UpsertTask{
		ctx:    context.Background(),
		schema: schema,
		req: &milvuspb.UpsertRequest{
			FieldsData: upsertData,
			NumRows:    uint32(numRows),
		},
		upsertMsg: &msgstream.UpsertMsg{
			InsertMsg: &msgstream.InsertMsg{
				InsertRequest: &msgpb.InsertRequest{
					FieldsData: upsertData,
					NumRows:    numRows,
				},
			},
		},
		node: &mockUpsertNode{},
	}

	mockRetrieve := mockey.Mock(retrieveByPKs).Return(mockQueryResult, segcore.StorageCost{}, nil).Build()
	defer mockRetrieve.UnPatch()

	task.req.PartialUpdate = true

	_, err := task.queryPreExecute(context.Background())
	assert.NoError(t, err)

	// Verify delete PKs
	deletePks := task.deletePKs.GetIntId().GetData()
	assert.ElementsMatch(t, []int64{1, 2}, deletePks)

	// Verify merged insert data
	primaryFieldSchema, err := typeutil.GetPrimaryFieldSchema(schema.CollectionSchema)
	assert.NoError(t, err)
	idField, err := typeutil.GetPrimaryFieldData(task.insertFieldData, primaryFieldSchema)
	assert.NoError(t, err)
	ids, err := parsePrimaryFieldData2IDs(idField)
	assert.NoError(t, err)
	insertPKs := ids.GetIntId().GetData()
	assert.Equal(t, []int64{1, 2, 3}, insertPKs)

	var valueField *schemapb.FieldData
	for _, f := range task.insertFieldData {
		if f.GetFieldName() == "value" {
			valueField = f
			break
		}
	}
	assert.NotNil(t, valueField)
	assert.Equal(t, []int32{100, 200, 300}, valueField.GetScalars().GetIntData().GetData())
}

func partialUpdateAutoIDInsertTestTask(t *testing.T, stringPK bool) *UpsertTask {
	t.Helper()
	pk := partialUpdateCASPKFieldData([]int64{1, 2})
	pk.FieldName = "id"
	pk.FieldId = 100
	if stringPK {
		pk = partialUpdateCASStringPKFieldData([]string{"1", "2"})
		pk.FieldName = "id"
		pk.FieldId = 100
	}
	schema := mustNewSchemaInfo(&schemapb.CollectionSchema{
		Name: "test_autoid_partial_update", AutoID: true,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", IsPrimaryKey: true, AutoID: true, DataType: pk.Type, TypeParams: []*commonpb.KeyValuePair{{Key: "max_length", Value: "100"}}},
			{FieldID: 101, Name: "value", DataType: schemapb.DataType_Int32},
		},
	})
	fields := []*schemapb.FieldData{pk, {
		FieldName: "value", FieldId: 101, Type: schemapb.DataType_Int32,
		Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: []int32{100, 200}}}}},
	}}
	task := &UpsertTask{
		baseTask: baseTask{MetaCache: newTestCache()},
		ctx:      context.Background(), schema: schema, idAllocator: &allocator.IDAllocator{}, collectionID: 100,
		req: &milvuspb.UpsertRequest{Base: commonpbutil.NewMsgBase(), FieldsData: fields, NumRows: 2, PartialUpdate: true, CollectionName: schema.GetName()},
		upsertMsg: &msgstream.UpsertMsg{
			InsertMsg: &msgstream.InsertMsg{InsertRequest: &msgpb.InsertRequest{
				Base:           commonpbutil.NewMsgBase(),
				CollectionName: schema.GetName(), CollectionID: 100, PartitionName: "_default",
				FieldsData: fields, NumRows: 2, Version: msgpb.InsertDataVersion_ColumnBased,
			}},
			DeleteMsg: &msgstream.DeleteMsg{DeleteRequest: &msgpb.DeleteRequest{Base: commonpbutil.NewMsgBase(), CollectionName: schema.GetName(), CollectionID: 100, PartitionName: "_default"}},
		},
		node: &mockUpsertNode{}, result: &milvuspb.MutationResult{},
		partialUpdateOriginalFields: cloneFieldDataList(fields),
	}
	task.SetTs(12345)
	setPartialUpdateCASTestChannels(task, partialUpdateCASTestVChannels)
	return task
}

func TestPartialUpdateAutoIDInsertAndRetry(t *testing.T) {
	for _, testCase := range []struct {
		stringPK    bool
		allocatedID int64
	}{
		{false, 2}, {false, 1000}, {true, 2}, {true, 1000},
	} {
		t.Run(fmt.Sprintf("stringPK=%t/id=%d", testCase.stringPK, testCase.allocatedID), func(t *testing.T) {
			stringPK := testCase.stringPK
			task := partialUpdateAutoIDInsertTestTask(t, stringPK)
			partition := mockey.Mock((*metacache.MetaCache).GetPartitionID).Return(UniqueID(100), nil).Build()
			defer partition.UnPatch()
			originalFields := cloneFieldDataList(task.req.FieldsData)
			fakeWAL := newPartialUpdateCASTestWAL(t, 9)
			oldWAL := streaming.WAL()
			streaming.SetWALForTest(fakeWAL)
			defer streaming.SetWALForTest(oldWAL)
			allocations := 0
			alloc := mockey.Mock((*allocator.IDAllocator).Alloc).To(func(_ *allocator.IDAllocator, count uint32) (int64, int64, error) {
				allocations++
				begin := int64(1000 * allocations)
				if allocations == 1 {
					begin = testCase.allocatedID
				}
				return begin, begin + int64(count), nil
			}).Build()
			defer alloc.UnPatch()
			reads := 0
			committed := false
			read := mockey.Mock(retrieveByPKs).To(func(ctx context.Context, task *UpsertTask, ids *schemapb.IDs, fields []string) (*milvuspb.QueryResults, segcore.StorageCost, error) {
				reads++
				require.Len(t, task.partialUpdateCASGroups, len(partialUpdateCASTestVChannels), "all possible destination terms must be captured before reading")
				actualPK, err := typeutil.GetPrimaryFieldData(task.req.FieldsData, task.schema.Fields[0])
				require.NoError(t, err)
				respPK := proto.Clone(actualPK).(*schemapb.FieldData)
				if !committed {
					if stringPK {
						respPK.GetScalars().GetStringData().Data = respPK.GetScalars().GetStringData().Data[:1]
					} else {
						respPK.GetScalars().GetLongData().Data = respPK.GetScalars().GetLongData().Data[:1]
					}
				}
				value := proto.Clone(originalFields[1]).(*schemapb.FieldData)
				if !committed {
					value.GetScalars().GetIntData().Data = []int32{10}
				}
				for _, proof := range task.partialUpdateCASGroups {
					proof.ReadTs = uint64(1000 + reads)
				}
				return &milvuspb.QueryResults{Status: merr.Success(), FieldsData: []*schemapb.FieldData{respPK, value}}, segcore.StorageCost{}, nil
			}).Build()
			defer read.UnPatch()
			require.NoError(t, task.prepareUpsert(context.Background()))
			require.Equal(t, 1, reads)
			require.Equal(t, 1, allocations)
			require.Equal(t, map[int]int64{1: testCase.allocatedID}, task.partialUpdateAllocatedIDs)
			for i, field := range originalFields {
				require.True(t, proto.Equal(field, task.partialUpdateOriginalFields[i]))
			}
			pk, err := typeutil.GetPrimaryFieldData(task.req.FieldsData, task.schema.Fields[0])
			require.NoError(t, err)
			destinationIDs, err := parsePrimaryFieldData2IDs(pk)
			require.NoError(t, err)
			destinationIDs = proto.Clone(destinationIDs).(*schemapb.IDs)
			if stringPK {
				require.Equal(t, []string{"1", strconv.FormatInt(testCase.allocatedID, 10)}, destinationIDs.GetStrId().GetData())
			} else {
				require.Equal(t, []int64{1, testCase.allocatedID}, destinationIDs.GetIntId().GetData())
			}
			expectedGroups := expectedPartialUpdateCASGroups(t, destinationIDs, partialUpdateCASTestVChannels)
			require.Len(t, task.partialUpdateCASGroups, len(expectedGroups))
			for channel := range expectedGroups {
				require.EqualValues(t, 1001, task.partialUpdateCASGroups[channel].ReadTs)
			}
			require.Equal(t, 1, typeutil.GetSizeOfIDs(task.deletePKs))
			require.Equal(t, []int32{100, 200}, task.insertFieldData[1].GetScalars().GetIntData().GetData())

			// The generated row is still absent after a rejected attempt. Retry
			// must keep its ID, including in the response after insert validation.
			// This also holds when the allocated ID equals the missing source PK.
			task.req.FieldsData[1].GetScalars().GetIntData().Data[0] = 999
			require.NoError(t, task.preparePartialUpdateRetryAttempt(context.Background()))
			require.Equal(t, 2, reads)
			require.True(t, proto.Equal(destinationIDs, task.result.IDs))
			require.Equal(t, 2, allocations) // one PK range, one internal RowID range
			require.Equal(t, []int32{100, 200}, task.req.FieldsData[1].GetScalars().GetIntData().GetData())
			// Rebuilt working fields must not alias the saved response IDs.
			if stringPK {
				task.req.FieldsData[0].GetScalars().GetStringData().Data[0] = "999"
			} else {
				task.req.FieldsData[0].GetScalars().GetLongData().Data[0] = 999
			}
			require.True(t, proto.Equal(destinationIDs, task.partialUpdateResultIDs))
			// Another channel can have committed before a CAS retry. Re-querying
			// the generated ID must update that same entity, not allocate a third.
			committed = true
			require.NoError(t, task.preparePartialUpdateRetryAttempt(context.Background()))
			require.Equal(t, 3, reads)
			require.Equal(t, 3, allocations)
			require.True(t, proto.Equal(destinationIDs, task.result.IDs))
			require.True(t, proto.Equal(destinationIDs, task.deletePKs))
			require.Equal(t, []int32{100, 200}, task.insertFieldData[1].GetScalars().GetIntData().GetData())
			require.Equal(t, map[int]int64{1: testCase.allocatedID}, task.partialUpdateAllocatedIDs)
			for i, field := range originalFields {
				require.True(t, proto.Equal(field, task.partialUpdateOriginalFields[i]))
			}
		})
	}
}

func TestPartialUpdateAutoIDMixedCommitRetry(t *testing.T) {
	task := partialUpdateAutoIDInsertTestTask(t, false)
	// Put the missing row first to verify the result mapping after merge reorder.
	task.req.FieldsData[0].GetScalars().GetLongData().Data = []int64{2, 1}
	task.partialUpdateOriginalFields = cloneFieldDataList(task.req.FieldsData)
	partition := mockey.Mock((*metacache.MetaCache).GetPartitionID).Return(UniqueID(100), nil).Build()
	defer partition.UnPatch()
	collection := mockey.Mock((*metacache.MetaCache).GetCollectionID).Return(task.collectionID, nil).Build()
	defer collection.UnPatch()
	originalChannels, err := typeutil.HashPK2Channels(partialUpdateCASIDs([]int64{1}), partialUpdateCASTestVChannels)
	require.NoError(t, err)
	newID := int64(1000)
	var newChannel string
	for {
		channels, err := typeutil.HashPK2Channels(partialUpdateCASIDs([]int64{newID}), partialUpdateCASTestVChannels)
		require.NoError(t, err)
		if channels[0] != originalChannels[0] {
			newChannel = partialUpdateCASTestVChannels[channels[0]]
			break
		}
		newID++
	}
	allocations := 0
	alloc := mockey.Mock((*allocator.IDAllocator).Alloc).To(func(_ *allocator.IDAllocator, count uint32) (int64, int64, error) {
		allocations++
		begin := newID + int64(allocations-1)*100
		return begin, begin + int64(count), nil
	}).Build()
	defer alloc.UnPatch()
	fakeWAL := newPartialUpdateCASTestWAL(t, 9)
	oldWAL := streaming.WAL()
	streaming.SetWALForTest(fakeWAL)
	defer streaming.SetWALForTest(oldWAL)
	stored := map[int64]int32{1: 10}
	reads := 0
	read := mockey.Mock(retrieveByPKs).To(func(ctx context.Context, task *UpsertTask, ids *schemapb.IDs, fields []string) (*milvuspb.QueryResults, segcore.StorageCost, error) {
		reads++
		var pks []int64
		var values []int32
		for _, id := range ids.GetIntId().GetData() {
			if value, ok := stored[id]; ok {
				pks = append(pks, id)
				values = append(values, value)
			}
		}
		valueField := proto.Clone(task.req.FieldsData[1]).(*schemapb.FieldData)
		valueField.GetScalars().GetIntData().Data = values
		for _, proof := range task.partialUpdateCASGroups {
			proof.ReadTs = uint64(1000 + reads)
		}
		return &milvuspb.QueryResults{Status: merr.Success(), FieldsData: []*schemapb.FieldData{partialUpdateCASPKFieldData(pks), valueField}}, segcore.StorageCost{}, nil
	}).Build()
	defer read.UnPatch()
	fakeWAL.appendHook = func(ctx context.Context, msgs ...streamingmessage.MutableMessage) streaming.AppendResponses {
		responses := streamingtypes.NewAppendResponseN(len(msgs))
		if fakeWAL.appendCalls > 1 {
			for _, msg := range msgs {
				require.NotEqual(t, newChannel, msg.VChannel(), "successful channel must never be replayed")
			}
		}
		for index, msg := range msgs {
			if fakeWAL.appendCalls == 1 && msg.VChannel() != newChannel {
				responses.FillResponseAtIdx(streaming.AppendResponse{Error: streamingstatus.NewPartialUpdateRetryable("conflict on existing row")}, index)
				continue
			}
			if msg.MessageType() == streamingmessage.MessageTypeInsert {
				body := streamingmessage.MustAsMutableInsertMessageV1(msg).MustBody()
				pks := body.GetFieldsData()[0].GetScalars().GetLongData().GetData()
				values := body.GetFieldsData()[1].GetScalars().GetIntData().GetData()
				for row, pk := range pks {
					require.NotEqualValues(t, 2, pk, "missing supplied PK must never reach WAL")
					offset := slices.Index(task.result.GetIDs().GetIntId().GetData(), pk)
					require.NotEqual(t, -1, offset)
					require.Equal(t, msg.VChannel(), task.partialState.writeChannels[offset])
					stored[pk] = values[row]
				}
			}
			responses.FillResponseAtIdx(streaming.AppendResponse{AppendResult: &streamingtypes.AppendResult{TimeTick: 2000}}, index)
		}
		return responses
	}
	require.NoError(t, task.preparePartialUpdateCASGroups(context.Background()))
	task.req.PartialUpdate = true
	_, queryErr := task.queryPreExecute(context.Background())
	require.NoError(t, queryErr)
	task.upsertMsg.InsertMsg.FieldsData = task.insertFieldData
	task.upsertMsg.DeleteMsg.PrimaryKeys = task.deletePKs
	task.upsertMsg.DeleteMsg.NumRows = int64(typeutil.GetSizeOfIDs(task.deletePKs))
	require.NoError(t, task.insertPreExecute(context.Background()))
	require.NoError(t, task.deletePreExecute(context.Background()))
	// Packing must still use merge order, which differs from request order.
	require.Equal(t, []int64{1, newID}, task.result.IDs.GetIntId().GetData())
	require.NoError(t, task.Execute(context.Background()))
	require.Equal(t, 2, fakeWAL.appendCalls)
	require.Equal(t, 2, reads)
	require.Equal(t, 5, allocations) // one PK range, two RowID ranges, two Delete message ID ranges
	require.Equal(t, map[int64]int32{1: 200, newID: 100}, stored)
	// Only the rejected channel is rebuilt; the successful insert is frozen.
	require.Equal(t, []int64{1}, task.deletePKs.GetIntId().GetData())
	require.NoError(t, task.PostExecute(context.Background()))
	require.Equal(t, []int64{newID, 1}, task.result.IDs.GetIntId().GetData())
}

func TestPartialUpdateAutoIDDestinationSnapshotFromQueryRPC(t *testing.T) {
	metacache.MockWriteSchemaForTest(t)
	t.Skip("TODO: end-to-end query channel assertion needs rework in dml package")
	for _, scenario := range []struct {
		name      string
		namespace bool
		missing   bool
		zero      bool
	}{
		{name: "empty_destination"},
		{name: "missing_destination_snapshot", missing: true},
		{name: "zero_destination_snapshot", zero: true},
		{name: "fixed_namespace_channel", namespace: true},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			ctx := context.Background()
			task := partialUpdateAutoIDInsertTestTask(t, false)
			vchannels := partialUpdateCASTestVChannels
			channelForPK := func(pk int64) string {
				indexes, err := typeutil.HashPK2Channels(partialUpdateCASIDs([]int64{pk}), vchannels)
				require.NoError(t, err)
				return vchannels[indexes[0]]
			}
			originalID, newID := int64(1), int64(1000)
			source := channelForPK(originalID)
			for channelForPK(newID) == source {
				newID++
			}
			destination := channelForPK(newID)
			channelReadTs := map[string]uint64{source: 70, destination: 90}
			terms := map[string]int64{source: 7, destination: 9}
			task.req.NumRows = 1
			task.upsertMsg.InsertMsg.NumRows = 1
			task.req.FieldsData[0].GetScalars().GetLongData().Data = []int64{originalID}
			task.req.FieldsData[1].GetScalars().GetIntData().Data = []int32{100}
			if scenario.namespace {
				// Fix routing to the source channel even though the new PK hashes elsewhere.
				namespace := "tenant"
				for vchannels[typeutil.HashNamespace2Channels(namespace, vchannels)] != source {
					namespace += "x"
				}
				schema := proto.Clone(task.schema.CollectionSchema).(*schemapb.CollectionSchema)
				schema.EnableNamespace = true
				schema.Properties = []*commonpb.KeyValuePair{{Key: common.NamespaceShardingEnabledKey, Value: "true"}}
				schema.Fields = append(schema.Fields, &schemapb.FieldSchema{
					FieldID: 102, Name: common.NamespaceFieldName, DataType: schemapb.DataType_VarChar,
					IsPartitionKey: true, TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "100"}},
				})
				task.schema = mustNewSchemaInfo(schema)
				task.partitionKeyMode = true
				task.upsertMsg.InsertMsg.PartitionName = ""
				task.upsertMsg.DeleteMsg.PartitionName = ""
				task.req.Namespace = &namespace
				task.upsertMsg.InsertMsg.Namespace = &namespace
				require.NoError(t, addNamespaceData(schema, task.upsertMsg.InsertMsg))
				task.req.FieldsData = task.upsertMsg.InsertMsg.FieldsData
				destination = source
			}
			task.partialUpdateOriginalFields = cloneFieldDataList(task.req.FieldsData)
			patch := func(target any, values ...any) {
				m := mockey.Mock(target).Return(values...).Build()
				t.Cleanup(func() { m.UnPatch() })
			}
			patch((*metacache.MetaCache).GetCollectionID, task.collectionID, nil)
			patch((*metacache.MetaCache).GetCollectionInfo, &collectionInfo{Schema: task.schema}, nil)
			patch((*metacache.MetaCache).GetCollectionSchema, task.schema, nil)
			patch((*metacache.MetaCache).GetPartitionID, int64(100), nil)
			patch((*metacache.MetaCache).GetPartitionsIndex, []string{"_default_0"}, nil)
			patch(dql.GetPartitionIDs, []int64{100}, nil)
			patch(getDefaultPartitionsInPartitionKeyMode, []string{"_default_0"}, nil)
			allocated := 0
			alloc := mockey.Mock((*allocator.IDAllocator).Alloc).To(func(_ *allocator.IDAllocator, count uint32) (int64, int64, error) {
				begin := newID + int64(allocated)
				allocated += int(count)
				return begin, begin + int64(count), nil
			}).Build()
			t.Cleanup(func() { alloc.UnPatch() })
			fakeWAL := newPartialUpdateCASTestWAL(t, 9)
			fakeWAL.resolveHook = func(channel string) { fakeWAL.term = terms[channel] }
			oldWAL := streaming.WAL()
			streaming.SetWALForTest(fakeWAL)
			t.Cleanup(func() { streaming.SetWALForTest(oldWAL) })

			type queryClient struct{ types.QueryNodeClient }
			var queriesMu sync.Mutex
			var queriedChannels []string
			rpc := mockey.Mock((*queryClient).Query).To(func(_ *queryClient, _ context.Context, req *querypb.QueryRequest, _ ...grpc.CallOption) (*internalpb.RetrieveResults, error) {
				channel := req.GetDmlChannels()[0]
				queriesMu.Lock()
				queriedChannels = append(queriedChannels, channel)
				queriesMu.Unlock()
				assert.Equal(t, commonpb.ConsistencyLevel_Strong, req.Req.GetConsistencyLevel())
				assert.Zero(t, req.Req.GetMvccTimestamp())
				var plan planpb.PlanNode
				if err := proto.Unmarshal(req.Req.GetSerializedExprPlan(), &plan); err != nil {
					return nil, err
				}
				values := plan.GetQuery().GetPredicates().GetTermExpr().GetValues()
				if assert.Len(t, values, 1) {
					assert.Equal(t, originalID, values[0].GetInt64Val(), "freshly allocated IDs must not be queried again")
				}
				ts := channelReadTs[channel]
				if scenario.zero && channel == destination {
					ts = 0
				}
				// An empty shard still reports its executed snapshot.
				return &internalpb.RetrieveResults{Status: merr.Success(), Ids: partialUpdateCASIDs(nil), MvccTimestamp: ts}, nil
			}).Build()
			t.Cleanup(func() { rpc.UnPatch() })
			channels := vchannels
			if scenario.missing {
				channels = []string{source}
			}
			patch((*shardclient.LBPolicyImpl).GetShardLeaderList, channels, nil)
			patch((*shardclient.LBPolicyImpl).UpdateCostMetrics)
			dispatch := mockey.Mock((*shardclient.LBPolicyImpl).ExecuteWithRetry).To(func(_ *shardclient.LBPolicyImpl, ctx context.Context, workload shardclient.ChannelWorkload) error {
				return workload.Exec(ctx, 1, &queryClient{}, workload.Channel)
			}).Build()
			t.Cleanup(func() { dispatch.UnPatch() })
			node := task.node.(*mockUpsertNode)
			node.lbPolicy = &shardclient.LBPolicyImpl{}
			node.chMgr = task.chMgr
			// Replace queue scheduling, but execute the real query preparation,
			// fan-out, RPC snapshot collection, and result reduction.
			queryCalls := 0
			query := mockey.Mock((*mockUpsertNode).query).To(func(_ *mockUpsertNode, ctx context.Context, qt *dql.QueryTask, _ trace.Span) (*milvuspb.QueryResults, segcore.StorageCost, error) {
				queryCalls++
				require.True(t, qt.IsInternalTask())
				qt.SetTs(50)
				for _, execute := range []func(context.Context) error{qt.PreExecute, qt.Execute, qt.PostExecute} {
					if err := execute(ctx); err != nil {
						return nil, segcore.StorageCost{}, err
					}
				}
				return qt.Result(), qt.StorageCost(), nil
			}).Build()
			t.Cleanup(func() { query.UnPatch() })

			err := task.prepareUpsert(ctx)
			wantChannels := channels
			if scenario.namespace {
				wantChannels = []string{destination}
			}
			require.ElementsMatch(t, wantChannels, queriedChannels)
			require.Equal(t, 1, queryCalls)
			if scenario.missing || scenario.zero {
				require.ErrorIs(t, err, merr.ErrServiceInternal)
				require.ErrorContains(t, err, destination)
				if scenario.missing {
					require.ErrorContains(t, err, "read timestamp is missing")
				} else {
					require.ErrorContains(t, err, "read timestamp is zero")
				}
				require.Zero(t, allocated)
				require.Zero(t, fakeWAL.appendCalls)
				return
			}
			require.NoError(t, err)
			require.Equal(t, len(wantChannels), fakeWAL.resolveCalls, "capture terms before reading, including empty destinations")
			require.Len(t, task.partialUpdateCASGroups, 1, "only the final write channel keeps its proof")
			require.Contains(t, task.partialUpdateCASGroups, destination)
			require.NoError(t, task.insertPreExecute(ctx))
			require.NoError(t, task.deletePreExecute(ctx))
			require.NoError(t, task.Execute(ctx))
			require.Equal(t, 1, queryCalls)
			require.Equal(t, 1, fakeWAL.appendCalls)
			require.Len(t, fakeWAL.appended, 1, "a missing PK produces only an insert, with no source-channel delete")
			msg := fakeWAL.appended[0]
			require.Equal(t, destination, msg.VChannel())
			require.Equal(t, streamingmessage.MessageTypeInsert, msg.MessageType())
			proof := requireFirstPartialUpdateCAS(t, fakeWAL.appended)
			require.Equal(t, channelReadTs[destination], proof.GetReadTs())
			require.Equal(t, terms[destination], proof.GetObservedPchannelTerm())
			body := streamingmessage.MustAsMutableInsertMessageV1(msg).MustBody()
			pk, err := typeutil.GetPrimaryFieldData(body.GetFieldsData(), task.schema.Fields[0])
			require.NoError(t, err)
			require.Equal(t, []int64{newID}, pk.GetScalars().GetLongData().GetData())
			require.NoError(t, task.PostExecute(ctx))
			require.Equal(t, []int64{newID}, task.result.IDs.GetIntId().GetData())
		})
	}
}

func TestPartialUpdateAutoIDReadPreparation(t *testing.T) {
	for _, scenario := range []string{"existing", "all_missing", "read_error", "term_lookup_unavailable_after_read", "missing_destination_snapshot", "allocation_error", "empty_response", "missing_pk", "invalid_pk"} {
		t.Run(scenario, func(t *testing.T) {
			task := partialUpdateAutoIDInsertTestTask(t, false)
			fakeWAL := newPartialUpdateCASTestWAL(t, 9)
			oldWAL := streaming.WAL()
			streaming.SetWALForTest(fakeWAL)
			defer streaming.SetWALForTest(oldWAL)
			expected := merr.WrapErrServiceUnavailableMsg("injected preparation failure")
			nextID := int64(1000)
			alloc := mockey.Mock((*allocator.IDAllocator).Alloc).To(func(_ *allocator.IDAllocator, count uint32) (int64, int64, error) {
				if scenario == "allocation_error" {
					return 0, 0, expected
				}
				begin := nextID
				nextID += int64(count)
				return begin, nextID, nil
			}).Build()
			defer alloc.UnPatch()
			reads := 0
			read := mockey.Mock(retrieveByPKs).To(func(ctx context.Context, task *UpsertTask, ids *schemapb.IDs, fields []string) (*milvuspb.QueryResults, segcore.StorageCost, error) {
				reads++
				if scenario == "read_error" {
					return nil, segcore.StorageCost{}, expected
				}
				if scenario == "empty_response" {
					return &milvuspb.QueryResults{Status: merr.Success()}, segcore.StorageCost{}, nil
				}
				if scenario == "missing_pk" || scenario == "invalid_pk" {
					field := proto.Clone(task.req.FieldsData[1]).(*schemapb.FieldData)
					if scenario == "invalid_pk" {
						field.FieldName = "id"
						field.FieldId = 100
					}
					return &milvuspb.QueryResults{Status: merr.Success(), FieldsData: []*schemapb.FieldData{field}}, segcore.StorageCost{}, nil
				}
				if scenario == "term_lookup_unavailable_after_read" {
					fakeWAL.resolveErr = expected
				}
				pks := []int64{1, 2}
				values := []int32{10, 20}
				if scenario != "existing" {
					pks, values = nil, nil
				}
				valueField := proto.Clone(task.req.FieldsData[1]).(*schemapb.FieldData)
				valueField.GetScalars().GetIntData().Data = values
				for _, proof := range task.partialUpdateCASGroups {
					proof.ReadTs = uint64(1000 + reads)
					if scenario == "missing_destination_snapshot" {
						proof.ReadTs = 0
					}
				}
				return &milvuspb.QueryResults{Status: merr.Success(), FieldsData: []*schemapb.FieldData{partialUpdateCASPKFieldData(pks), valueField}}, segcore.StorageCost{}, nil
			}).Build()
			defer read.UnPatch()
			require.NoError(t, task.preparePartialUpdateCASGroups(context.Background()))
			task.req.PartialUpdate = true
			_, err := task.queryPreExecute(context.Background())
			switch scenario {
			case "existing":
				require.NoError(t, err)
				require.Equal(t, 1, reads)
				require.EqualValues(t, 1000, nextID)
				require.Empty(t, task.partialUpdateAllocatedIDs)
				task.result.IDs = partialUpdateCASIDs([]int64{1, 2})
				task.partialState.written[0] = int64(1)
				task.partialState.written[1] = int64(2)
				require.NoError(t, task.PostExecute(context.Background()))
				require.Equal(t, []int64{1, 2}, task.result.IDs.GetIntId().GetData())
			case "all_missing", "term_lookup_unavailable_after_read":
				require.NoError(t, err)
				require.Equal(t, 1, reads)
				for _, proof := range task.partialUpdateCASGroups {
					require.EqualValues(t, 9, proof.GetObservedPchannelTerm())
					require.EqualValues(t, 1001, proof.GetReadTs())
				}
				require.EqualValues(t, 1002, nextID)
				require.Len(t, task.partialUpdateAllocatedIDs, 2)
				require.Equal(t, task.req.FieldsData[0].GetScalars().GetLongData().GetData(), task.partialUpdateResultIDs.GetIntId().GetData())
				require.Equal(t, 0, typeutil.GetSizeOfIDs(task.deletePKs))
				require.ElementsMatch(t, []int64{1000, 1001}, task.insertFieldData[0].GetScalars().GetLongData().GetData())
			case "missing_destination_snapshot":
				require.ErrorIs(t, err, merr.ErrServiceInternal)
				require.ErrorContains(t, err, "read snapshot is missing for destination channel")
			case "empty_response", "missing_pk", "invalid_pk":
				require.Error(t, err)
			default:
				require.ErrorIs(t, err, expected)
			}
			require.Zero(t, fakeWAL.appendCalls)
		})
	}
}

func TestPartialUpdateAutoIDRejectsMalformedPrimaryPayload(t *testing.T) {
	for _, stringPK := range []bool{false, true} {
		for _, scenario := range []string{"wrong_type", "nil_payload", "short_payload"} {
			t.Run(strconv.FormatBool(stringPK)+"/"+scenario, func(t *testing.T) {
				task := partialUpdateAutoIDInsertTestTask(t, stringPK)
				pk := task.req.FieldsData[0]
				switch scenario {
				case "wrong_type":
					other := partialUpdateAutoIDInsertTestTask(t, !stringPK).req.FieldsData[0]
					pk.Field = other.Field
				case "nil_payload":
					pk.Field = nil
				case "short_payload":
					if stringPK {
						pk.GetScalars().GetStringData().Data = []string{"1"}
					} else {
						pk.GetScalars().GetLongData().Data = []int64{1}
					}
				}
				original := cloneFieldDataList(task.req.FieldsData)
				alloc := mockey.Mock((*allocator.IDAllocator).Alloc).To(func(_ *allocator.IDAllocator, count uint32) (int64, int64, error) {
					t.Fatal("invalid PK payload must be rejected before allocation")
					return 0, 0, nil
				}).Build()
				defer alloc.UnPatch()
				_, err := task.allocateMissingAutoIDs([]int{0, 1})
				require.ErrorIs(t, err, merr.ErrParameterInvalid)
				require.Equal(t, merr.InputError, merr.GetErrorType(err))
				require.False(t, merr.Status(err).GetRetriable())
				require.Empty(t, task.partialUpdateAllocatedIDs)
				require.Equal(t, original, task.req.FieldsData)
			})
		}
	}
}

func TestPartialUpdateAutoIDReusesUnchangedFunctionOutputs(t *testing.T) {
	for _, scenario := range []struct {
		name     string
		stringPK bool
	}{
		{name: "int_pk"},
		{name: "string_pk", stringPK: true},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			task := partialUpdateAutoIDInsertTestTask(t, scenario.stringPK)
			schema := proto.Clone(task.schema.CollectionSchema).(*schemapb.CollectionSchema)
			// Allocation must retain the scalar expansion and assigned field ID.
			schema.Fields[1].Nullable = true
			valueField := task.req.FieldsData[1]
			valueField.FieldId = 0
			valueField.GetScalars().GetIntData().Data = []int32{200}
			typeutil.SetFieldDataValidData(valueField, []bool{false, true})
			schema.Fields = append(schema.Fields,
				&schemapb.FieldSchema{FieldID: 102, Name: "text", DataType: schemapb.DataType_VarChar},
				&schemapb.FieldSchema{FieldID: 103, Name: "text_vector", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "2"}}},
			)
			schema.Functions = []*schemapb.FunctionSchema{{
				Name: "text_embedding", Type: schemapb.FunctionType_TextEmbedding,
				InputFieldIds: []int64{102}, InputFieldNames: []string{"text"},
				OutputFieldIds: []int64{103}, OutputFieldNames: []string{"text_vector"},
			}}
			vector := func(name string, fieldID int64, values []float32) *schemapb.FieldData {
				return &schemapb.FieldData{
					FieldName: name, FieldId: fieldID, Type: schemapb.DataType_FloatVector,
					Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{Dim: 2, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: values}}}},
				}
			}
			text := partialUpdateCASStringPKFieldData([]string{"hello", "world"})
			text.FieldName, text.FieldId = "text", 102
			task.req.FieldsData = append(task.req.FieldsData, text)
			task.schema = mustNewSchemaInfo(schema)
			task.partialUpdateOriginalFields = cloneFieldDataList(task.req.FieldsData)
			task.upsertMsg.InsertMsg.FieldsData = task.req.FieldsData
			var selected []*schemapb.FunctionSchema
			factory := mockey.Mock(embedding.NewFunctionExecutor).To(func(_ *schemapb.CollectionSchema, functions []*schemapb.FunctionSchema, _ *models.ModelExtraInfo) (*embedding.FunctionExecutor, error) {
				selected = functions
				return &embedding.FunctionExecutor{}, nil
			}).Build()
			defer factory.UnPatch()
			calls := map[string]int{}
			process := mockey.Mock((*embedding.FunctionExecutor).ProcessInsert).To(func(_ *embedding.FunctionExecutor, ctx context.Context, msg *msgstream.InsertMsg) error {
				for _, function := range selected {
					calls[function.GetName()]++
					values := []float32{10, 10, 20, 20}
					msg.FieldsData = append(msg.FieldsData, vector(function.OutputFieldNames[0], function.OutputFieldIds[0], values))
				}
				return nil
			}).Build()
			defer process.UnPatch()
			fakeWAL := newPartialUpdateCASTestWAL(t, 9)
			oldWAL := streaming.WAL()
			streaming.SetWALForTest(fakeWAL)
			defer streaming.SetWALForTest(oldWAL)
			alloc := mockey.Mock((*allocator.IDAllocator).Alloc).Return(int64(1000), int64(1002), nil).Build()
			defer alloc.UnPatch()
			reads := 0
			read := mockey.Mock(retrieveByPKs).To(func(ctx context.Context, task *UpsertTask, ids *schemapb.IDs, fields []string) (*milvuspb.QueryResults, segcore.StorageCost, error) {
				reads++
				for _, proof := range task.partialUpdateCASGroups {
					proof.ReadTs = uint64(1000 + reads)
				}
				// A real wildcard retrieve returns stored function-output fields even
				// though this attempt has not generated its new output yet.
				samples := append(cloneFieldDataList(task.upsertMsg.InsertMsg.FieldsData), vector("text_vector", 103, nil))
				resultFields := typeutil.PrepareResultFieldData(samples, 0)
				for _, field := range resultFields {
					fieldSchema, err := task.schema.SchemaHelper.GetFieldFromName(field.GetFieldName())
					require.NoError(t, err)
					field.FieldId = fieldSchema.GetFieldID()
				}
				return &milvuspb.QueryResults{Status: merr.Success(), FieldsData: resultFields}, segcore.StorageCost{}, nil
			}).Build()
			defer read.UnPatch()
			require.NoError(t, task.preparePartialUpdateCASGroups(task.ctx))
			task.req.PartialUpdate = true
			_, err := task.queryPreExecute(task.ctx)
			require.Equal(t, 1, calls["text_embedding"])
			require.NoError(t, err)
			require.Equal(t, 1, reads)
			// No full-payload restore after allocation: normalized columns stay intact.
			require.Same(t, valueField, task.req.FieldsData[1])
			require.EqualValues(t, 101, valueField.GetFieldId())
			require.Equal(t, []int32{0, 200}, valueField.GetScalars().GetIntData().GetData())
			require.Equal(t, []int32{200}, task.partialUpdateOriginalFields[1].GetScalars().GetIntData().GetData())
			require.Zero(t, task.partialUpdateOriginalFields[1].GetFieldId())
			outputs := map[string][]float32{}
			for _, field := range task.insertFieldData {
				if field.GetType() == schemapb.DataType_FloatVector {
					outputs[field.GetFieldName()] = field.GetVectors().GetFloatVector().GetData()
				}
			}
			require.Equal(t, []float32{10, 10, 20, 20}, outputs["text_vector"])
		})
	}
}

func TestCheckUpsertPrimaryFieldDataAllocatedIDs(t *testing.T) {
	for _, stringPK := range []bool{false, true} {
		for _, scenario := range []struct {
			name         string
			allocatedIDs map[int]int64
			invalid      bool
		}{
			{name: "preserve"},
			{name: "replace_missing", allocatedIDs: map[int]int64{1: 1000}},
			{name: "same_as_source", allocatedIDs: map[int]int64{1: 2}},
			{name: "restore_multiple", allocatedIDs: map[int]int64{0: 1000, 1: 1001}},
			{name: "collision_with_existing", allocatedIDs: map[int]int64{1: 1}, invalid: true},
			{name: "collision_between_allocations", allocatedIDs: map[int]int64{0: 1000, 1: 1000}, invalid: true},
			{name: "negative_offset", allocatedIDs: map[int]int64{-1: 1000}, invalid: true},
			{name: "offset_out_of_range", allocatedIDs: map[int]int64{2: 1000}, invalid: true},
		} {
			t.Run(fmt.Sprintf("stringPK=%t/%s", stringPK, scenario.name), func(t *testing.T) {
				task := partialUpdateAutoIDInsertTestTask(t, stringPK)
				original := cloneFieldDataList(task.req.FieldsData)
				originalPK := task.req.FieldsData[0]
				ids, err := checkUpsertPrimaryFieldData(task.schema, task.req.FieldsData, 2, scenario.allocatedIDs)
				if scenario.invalid {
					require.ErrorIs(t, err, merr.ErrServiceInternal)
					require.Nil(t, ids)
					require.Same(t, originalPK, task.req.FieldsData[0])
				} else {
					require.NoError(t, err)
					expected := []int64{1, 2}
					for row, id := range scenario.allocatedIDs {
						expected[row] = id
					}
					if stringPK {
						require.Equal(t, []string{strconv.FormatInt(expected[0], 10), strconv.FormatInt(expected[1], 10)}, ids.GetStrId().GetData())
						require.Equal(t, ids.GetStrId().GetData(), task.req.FieldsData[0].GetScalars().GetStringData().GetData())
					} else {
						require.Equal(t, expected, ids.GetIntId().GetData())
						require.Equal(t, expected, task.req.FieldsData[0].GetScalars().GetLongData().GetData())
					}
				}
				require.True(t, proto.Equal(original[0], originalPK), "the input PK must not be mutated through an alias")
				require.True(t, proto.Equal(original[1], task.req.FieldsData[1]))
			})
		}
	}
}

func TestPartialUpdateAutoIDAllocationDependencyErrors(t *testing.T) {
	for _, dependency := range []string{"checker", "contains", "primary_field", "generate", "replace", "duplicate_check", "parse"} {
		t.Run(dependency, func(t *testing.T) {
			task := partialUpdateAutoIDInsertTestTask(t, false)
			original := cloneFieldDataList(task.req.FieldsData)
			expected := merr.WrapErrServiceInternalMsg("injected dependency failure")
			alloc := mockey.Mock((*allocator.IDAllocator).Alloc).Return(int64(1000), int64(1001), nil).Build()
			defer alloc.UnPatch()
			var patch *mockey.MockBuilder
			switch dependency {
			case "checker":
				patch = mockey.Mock(typeutil.NewIDsChecker).Return(nil, expected)
			case "contains":
				patch = mockey.Mock((*typeutil.IDsChecker).Contains).Return(false, expected)
			case "primary_field":
				patch = mockey.Mock(typeutil.GetPrimaryFieldData).Return(nil, expected)
			case "generate":
				patch = mockey.Mock(autoGenPrimaryFieldData).Return(nil, expected)
			case "replace":
				patch = mockey.Mock(typeutil.UpdateFieldDataByColumn).Return(expected)
			case "duplicate_check":
				patch = mockey.Mock(CheckDuplicatePkExist).Return(false, expected)
			case "parse":
				patch = mockey.Mock(parsePrimaryFieldData2IDs).Return(nil, expected)
			}
			mock := patch.Build()
			defer mock.UnPatch()
			var err error
			if dependency == "checker" || dependency == "contains" {
				read := mockey.Mock(retrieveByPKs).Return(&milvuspb.QueryResults{
					Status: merr.Success(), FieldsData: []*schemapb.FieldData{partialUpdateCASPKFieldData([]int64{1})},
				}, segcore.StorageCost{}, nil).Build()
				defer read.UnPatch()
				task.req.PartialUpdate = true
				_, err = task.queryPreExecute(context.Background())
			} else {
				_, err = task.allocateMissingAutoIDs([]int{1})
			}
			require.ErrorIs(t, err, expected)
			require.Empty(t, task.partialUpdateAllocatedIDs)
			for index, field := range original {
				require.True(t, proto.Equal(field, task.req.FieldsData[index]))
			}
		})
	}
}

func TestPartialUpdateAutoIDPostExecuteUsesSavedIDs(t *testing.T) {
	for _, stringPK := range []bool{false, true} {
		t.Run(strconv.FormatBool(stringPK), func(t *testing.T) {
			task := partialUpdateAutoIDInsertTestTask(t, stringPK)
			alloc := mockey.Mock((*allocator.IDAllocator).Alloc).Return(int64(1000), int64(1002), nil).Build()
			defer alloc.UnPatch()
			saved, err := task.allocateMissingAutoIDs([]int{0, 1})
			require.NoError(t, err)
			require.NotNil(t, saved)
			task.req = nil
			task.schema = nil
			require.NoError(t, task.PostExecute(context.Background()))
			require.Same(t, saved, task.result.IDs)
		})
	}
}

func TestPartialUpdateAutoIDAllocationFailures(t *testing.T) {
	for _, testCase := range []string{"allocation", "collision", "missing_retry_payload"} {
		t.Run(testCase, func(t *testing.T) {
			task := partialUpdateAutoIDInsertTestTask(t, false)
			original := cloneFieldDataList(task.req.FieldsData)
			expected := merr.WrapErrServiceUnavailableMsg("allocator unavailable")
			var allocErr error
			if testCase == "allocation" {
				allocErr = expected
			}
			if testCase == "missing_retry_payload" {
				task.partialUpdateOriginalFields = nil
			}
			alloc := mockey.Mock((*allocator.IDAllocator).Alloc).Return(int64(1), int64(2), allocErr).Build()
			defer alloc.UnPatch()
			_, err := task.allocateMissingAutoIDs([]int{1})
			if testCase == "allocation" {
				require.ErrorIs(t, err, expected)
			} else {
				require.ErrorIs(t, err, merr.ErrServiceInternal)
			}
			require.Empty(t, task.partialUpdateAllocatedIDs)
			for index, field := range original {
				require.True(t, proto.Equal(field, task.req.FieldsData[index]))
			}
		})
	}
}

func TestPartialUpdateMissingPKInsertError(t *testing.T) {
	for _, autoID := range []bool{false, true} {
		for _, stringPK := range []bool{false, true} {
			t.Run(fmt.Sprintf("autoID=%t/stringPK=%t", autoID, stringPK), func(t *testing.T) {
				task := partialUpdateAutoIDInsertTestTask(t, stringPK)
				task.schema.Fields[0].AutoID = autoID
				task.schema.AutoID = autoID
				task.req.FieldsData = task.req.FieldsData[:1]
				task.upsertMsg.InsertMsg.FieldsData = task.req.FieldsData
				pk := proto.Clone(task.req.FieldsData[0]).(*schemapb.FieldData)
				if stringPK {
					pk.GetScalars().GetStringData().Data = []string{"1"}
				} else {
					pk.GetScalars().GetLongData().Data = []int64{1}
				}
				value := proto.Clone(task.partialUpdateOriginalFields[1]).(*schemapb.FieldData)
				value.GetScalars().GetIntData().Data = []int32{10}
				read := mockey.Mock(retrieveByPKs).Return(&milvuspb.QueryResults{
					Status: merr.Success(), FieldsData: []*schemapb.FieldData{pk, value},
				}, segcore.StorageCost{}, nil).Build()
				defer read.UnPatch()
				alloc := mockey.Mock((*allocator.IDAllocator).Alloc).To(func(_ *allocator.IDAllocator, _ uint32) (int64, int64, error) {
					t.Fatal("missing required fields must be rejected before allocation")
					return 0, 0, nil
				}).Build()
				defer alloc.UnPatch()
				task.req.PartialUpdate = true
				_, err := task.queryPreExecute(context.Background())
				require.ErrorIs(t, err, merr.ErrParameterInvalid)
				require.EqualError(t, err, `partial update: primary key 2 does not exist in the query scope; cannot insert a new entity: missing required field "value": invalid parameter`)
				require.False(t, merr.Status(err).GetRetriable())
				require.Empty(t, task.partialUpdateAllocatedIDs)
				require.Nil(t, task.partialUpdateResultIDs)
			})
		}
	}
}

func TestUpsertTask_queryPreExecute_PureInsert(t *testing.T) {
	// Schema for the test collection
	schema := mustNewSchemaInfo(&schemapb.CollectionSchema{
		Name: "test_merge_collection",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
			{FieldID: 101, Name: "value", DataType: schemapb.DataType_Int32},
			{FieldID: 102, Name: "extra", DataType: schemapb.DataType_VarChar, Nullable: true},
		},
	})

	// Upsert IDs: 4, 5
	upsertData := []*schemapb.FieldData{
		{
			FieldName: "id", FieldId: 100, Type: schemapb.DataType_Int64,
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{4, 5}}}}},
		},
		{
			FieldName: "value", FieldId: 101, Type: schemapb.DataType_Int32,
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: []int32{400, 500}}}}},
		},
	}
	numRows := uint64(len(upsertData[0].GetScalars().GetLongData().GetData()))

	// Query result is empty, but schema is preserved
	mockQueryResult := &milvuspb.QueryResults{Status: merr.Success(), FieldsData: []*schemapb.FieldData{
		{
			FieldName: "id", FieldId: 100, Type: schemapb.DataType_Int64,
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{}}}}},
		},
		{
			FieldName: "value", FieldId: 101, Type: schemapb.DataType_Int32,
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: []int32{}}}}},
		},
		{
			FieldName: "extra", FieldId: 102, Type: schemapb.DataType_VarChar,
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: []string{}}}}},
		},
	}}

	task := &UpsertTask{
		ctx:    context.Background(),
		schema: schema,
		req: &milvuspb.UpsertRequest{
			FieldsData: upsertData,
			NumRows:    uint32(numRows),
		},
		upsertMsg: &msgstream.UpsertMsg{
			InsertMsg: &msgstream.InsertMsg{
				InsertRequest: &msgpb.InsertRequest{
					FieldsData: upsertData,
					NumRows:    numRows,
				},
			},
		},
		node: &mockUpsertNode{},
	}

	mockRetrieve := mockey.Mock(retrieveByPKs).Return(mockQueryResult, segcore.StorageCost{}, nil).Build()
	defer mockRetrieve.UnPatch()

	task.req.PartialUpdate = true

	_, err := task.queryPreExecute(context.Background())
	assert.NoError(t, err)

	// Verify delete PKs
	deletePks := task.deletePKs.GetIntId().GetData()
	assert.Empty(t, deletePks)

	// Verify merged insert data
	primaryFieldSchema, err := typeutil.GetPrimaryFieldSchema(schema.CollectionSchema)
	assert.NoError(t, err)
	idField, err := typeutil.GetPrimaryFieldData(task.insertFieldData, primaryFieldSchema)
	assert.NoError(t, err)
	ids, err := parsePrimaryFieldData2IDs(idField)
	assert.NoError(t, err)
	insertPKs := ids.GetIntId().GetData()
	assert.Equal(t, []int64{4, 5}, insertPKs)

	var valueField *schemapb.FieldData
	for _, f := range task.insertFieldData {
		if f.GetFieldName() == "value" {
			valueField = f
			break
		}
	}
	assert.NotNil(t, valueField)
	assert.Equal(t, []int32{400, 500}, valueField.GetScalars().GetIntData().GetData())
}

func TestUpsertTask_queryPreExecute_PureUpdate(t *testing.T) {
	// Schema for the test collection
	schema := mustNewSchemaInfo(&schemapb.CollectionSchema{
		Name: "test_merge_collection",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
			{FieldID: 101, Name: "value", DataType: schemapb.DataType_Int32},
			{FieldID: 102, Name: "extra", DataType: schemapb.DataType_VarChar, Nullable: true},
		},
	})

	// Upsert IDs: 6, 7
	upsertData := []*schemapb.FieldData{
		{
			FieldName: "id", FieldId: 100, Type: schemapb.DataType_Int64,
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{6, 7}}}}},
		},
		{
			FieldName: "value", FieldId: 101, Type: schemapb.DataType_Int32,
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: []int32{600, 700}}}}},
		},
	}
	numRows := uint64(len(upsertData[0].GetScalars().GetLongData().GetData()))

	// Query result for existing PKs: 6, 7
	mockQueryResult := &milvuspb.QueryResults{
		Status: merr.Success(),
		FieldsData: []*schemapb.FieldData{
			{
				FieldName: "id", FieldId: 100, Type: schemapb.DataType_Int64,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{6, 7}}}}},
			},
			{
				FieldName: "value", FieldId: 101, Type: schemapb.DataType_Int32,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: []int32{60, 70}}}}},
			},
		},
	}

	task := &UpsertTask{
		ctx:    context.Background(),
		schema: schema,
		req: &milvuspb.UpsertRequest{
			FieldsData: upsertData,
			NumRows:    uint32(numRows),
		},
		upsertMsg: &msgstream.UpsertMsg{
			InsertMsg: &msgstream.InsertMsg{
				InsertRequest: &msgpb.InsertRequest{
					FieldsData: upsertData,
					NumRows:    numRows,
				},
			},
		},
		node: &mockUpsertNode{},
	}

	mockRetrieve := mockey.Mock(retrieveByPKs).Return(mockQueryResult, segcore.StorageCost{}, nil).Build()
	defer mockRetrieve.UnPatch()

	task.req.PartialUpdate = true

	_, err := task.queryPreExecute(context.Background())
	assert.NoError(t, err)

	// Verify delete PKs
	deletePks := task.deletePKs.GetIntId().GetData()
	assert.ElementsMatch(t, []int64{6, 7}, deletePks)

	// Verify merged insert data
	primaryFieldSchema, err := typeutil.GetPrimaryFieldSchema(schema.CollectionSchema)
	assert.NoError(t, err)
	idField, err := typeutil.GetPrimaryFieldData(task.insertFieldData, primaryFieldSchema)
	assert.NoError(t, err)
	ids, err := parsePrimaryFieldData2IDs(idField)
	assert.NoError(t, err)
	insertPKs := ids.GetIntId().GetData()
	assert.Equal(t, []int64{6, 7}, insertPKs)

	var valueField *schemapb.FieldData
	for _, f := range task.insertFieldData {
		if f.GetFieldName() == "value" {
			valueField = f
			break
		}
	}
	assert.NotNil(t, valueField)
	assert.Equal(t, []int32{600, 700}, valueField.GetScalars().GetIntData().GetData())
}

func TestUpsertTask_queryPreExecute_StructWholeReplace(t *testing.T) {
	schema := mustNewSchemaInfo(&schemapb.CollectionSchema{
		Name: "test_struct_partial_update",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
			{FieldID: 101, Name: "value", DataType: schemapb.DataType_Int32},
		},
		StructArrayFields: []*schemapb.StructArrayFieldSchema{
			{
				FieldID:  200,
				Name:     "profile",
				Nullable: true,
				Fields: []*schemapb.FieldSchema{
					{FieldID: 201, Name: "profile[age]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int32, Nullable: true},
				},
			},
		},
	})

	idField := func(ids ...int64) *schemapb.FieldData {
		return &schemapb.FieldData{
			FieldName: "id", FieldId: 100, Type: schemapb.DataType_Int64,
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: ids}}}},
		}
	}
	valueField := func(values ...int32) *schemapb.FieldData {
		return &schemapb.FieldData{
			FieldName: "value", FieldId: 101, Type: schemapb.DataType_Int32,
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: values}}}},
		}
	}
	profileField := func(values ...int32) *schemapb.FieldData {
		rows := make([]*schemapb.ScalarField, 0, len(values))
		for _, value := range values {
			rows = append(rows, &schemapb.ScalarField{
				Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: []int32{value}}},
			})
		}
		return &schemapb.FieldData{
			FieldName: "profile",
			FieldId:   200,
			Type:      schemapb.DataType_ArrayOfStruct,
			Field: &schemapb.FieldData_StructArrays{
				StructArrays: &schemapb.StructArrayField{
					Fields: []*schemapb.FieldData{
						{
							FieldName: "age",
							FieldId:   201,
							Type:      schemapb.DataType_Array,
							Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_ArrayData{ArrayData: &schemapb.ArrayArray{
								ElementType: schemapb.DataType_Int32,
								Data:        rows,
							}}}},
						},
					},
				},
			},
		}
	}
	profileCompactField := func(values []int32, validData []bool) *schemapb.FieldData {
		rows := make([]*schemapb.ScalarField, 0, len(values))
		for _, value := range values {
			rows = append(rows, &schemapb.ScalarField{
				Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: []int32{value}}},
			})
		}
		field := profileField()
		subField := field.GetStructArrays().GetFields()[0]
		typeutil.SetFieldDataValidData(subField, validData)
		subField.GetScalars().GetArrayData().Data = rows
		return field
	}
	queryResult := func() *milvuspb.QueryResults {
		return &milvuspb.QueryResults{
			Status: merr.Success(),
			FieldsData: []*schemapb.FieldData{
				idField(1, 2),
				valueField(10, 20),
				profileField(11, 22),
			},
		}
	}
	run := func(fields []*schemapb.FieldData) (*UpsertTask, error) {
		task := &UpsertTask{
			ctx:    context.Background(),
			schema: schema,
			req: &milvuspb.UpsertRequest{
				FieldsData:     fields,
				NumRows:        2,
				PartialUpdate:  true,
				CollectionName: "test_struct_partial_update",
			},
			upsertMsg: &msgstream.UpsertMsg{InsertMsg: &msgstream.InsertMsg{
				InsertRequest: &msgpb.InsertRequest{
					FieldsData: fields,
					NumRows:    2,
					Version:    msgpb.InsertDataVersion_ColumnBased,
				},
			}},
			node: &mockUpsertNode{},
		}
		mockRetrieve := mockey.Mock(retrieveByPKs).Return(queryResult(), segcore.StorageCost{}, nil).Build()
		defer mockRetrieve.UnPatch()
		task.req.PartialUpdate = true
		_, err := task.queryPreExecute(context.Background())
		return task, err
	}
	structValues := func(field *schemapb.FieldData) []int32 {
		rows := field.GetStructArrays().GetFields()[0].GetScalars().GetArrayData().GetData()
		values := make([]int32, 0, len(rows))
		for _, row := range rows {
			values = append(values, row.GetIntData().GetData()[0])
		}
		return values
	}
	findProfile := func(task *UpsertTask) *schemapb.FieldData {
		for _, field := range task.insertFieldData {
			if field.GetFieldName() == "profile" {
				return field
			}
		}
		return nil
	}

	t.Run("omitted struct preserves old value", func(t *testing.T) {
		task, err := run([]*schemapb.FieldData{
			idField(1, 2),
			valueField(100, 200),
		})
		assert.NoError(t, err)
		profile := findProfile(task)
		if assert.NotNil(t, profile) {
			assert.Equal(t, []int32{11, 22}, structValues(profile))
		}
	})

	t.Run("provided top-level struct replaces whole struct", func(t *testing.T) {
		task, err := run([]*schemapb.FieldData{
			idField(1, 2),
			valueField(100, 200),
			profileField(111, 222),
		})
		assert.NoError(t, err)
		profile := findProfile(task)
		if assert.NotNil(t, profile) {
			assert.Equal(t, []int32{111, 222}, structValues(profile))
		}
	})

	t.Run("nullable struct compact payload is compressed after merge", func(t *testing.T) {
		task, err := run([]*schemapb.FieldData{
			idField(1, 2),
			valueField(100, 200),
			profileCompactField([]int32{111}, []bool{true, false}),
		})
		assert.NoError(t, err)
		profile := findProfile(task)
		if assert.NotNil(t, profile) {
			subField := profile.GetStructArrays().GetFields()[0]
			assert.Equal(t, []bool{true, false}, typeutil.GetFieldDataValidData(subField))
			rows := subField.GetScalars().GetArrayData().GetData()
			require.Len(t, rows, 1)
			assert.Equal(t, []int32{111}, rows[0].GetIntData().GetData())
		}
	})

	t.Run("nullable struct dense payload with null row is rejected", func(t *testing.T) {
		_, err := run([]*schemapb.FieldData{
			idField(1, 2),
			valueField(100, 200),
			profileCompactField([]int32{111, 222}, []bool{true, false}),
		})
		require.Error(t, err)
		assert.Contains(t, err.Error(), "payload must be compact")
	})

	t.Run("mixed insert update keeps request struct rows", func(t *testing.T) {
		task := &UpsertTask{
			ctx:    context.Background(),
			schema: schema,
			req: &milvuspb.UpsertRequest{
				FieldsData: []*schemapb.FieldData{
					idField(1, 3),
					valueField(100, 300),
					profileField(111, 333),
				},
				NumRows:        2,
				PartialUpdate:  true,
				CollectionName: "test_struct_partial_update",
			},
			upsertMsg: &msgstream.UpsertMsg{InsertMsg: &msgstream.InsertMsg{
				InsertRequest: &msgpb.InsertRequest{
					FieldsData: []*schemapb.FieldData{
						idField(1, 3),
						valueField(100, 300),
						profileField(111, 333),
					},
					NumRows: 2,
					Version: msgpb.InsertDataVersion_ColumnBased,
				},
			}},
			node: &mockUpsertNode{},
		}
		mockRetrieve := mockey.Mock(retrieveByPKs).Return(&milvuspb.QueryResults{
			Status: merr.Success(),
			FieldsData: []*schemapb.FieldData{
				idField(1),
				valueField(10),
				profileField(11),
			},
		}, segcore.StorageCost{}, nil).Build()
		defer mockRetrieve.UnPatch()

		task.req.PartialUpdate = true

		_, err := task.queryPreExecute(context.Background())
		assert.NoError(t, err)
		profile := findProfile(task)
		if assert.NotNil(t, profile) {
			assert.Equal(t, []int32{111, 333}, structValues(profile))
		}
	})

	t.Run("direct struct sub-field update is rejected", func(t *testing.T) {
		subField := profileField(111, 222).GetStructArrays().GetFields()[0]
		subField.FieldName = "profile[age]"
		_, err := run([]*schemapb.FieldData{
			idField(1, 2),
			valueField(100, 200),
			subField,
		})
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "partial struct update is not supported")
	})
}

// TestUpsertTask_queryPreExecute_NullableStructMixedBatch merges a nullable
// struct for a batch that mixes existing rows, some with a null struct, and new
// primary keys. Each case runs with the struct omitted and with the struct
// supplied in the request.
func TestUpsertTask_queryPreExecute_NullableStructMixedBatch(t *testing.T) {
	const dim = 2
	nestedTypeSchema := &schemapb.TypeSchema{
		Kind: &schemapb.TypeSchema_ArrayElement{
			ArrayElement: &schemapb.TypeSchema{
				TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "16"}},
				Kind: &schemapb.TypeSchema_ArrayElement{
					ArrayElement: &schemapb.TypeSchema{
						Kind: &schemapb.TypeSchema_LeafType{LeafType: schemapb.DataType_Int32},
					},
				},
			},
		},
	}
	schema := mustNewSchemaInfo(&schemapb.CollectionSchema{
		Name: "test_nullable_struct_mixed_batch",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
			{FieldID: 101, Name: "value", DataType: schemapb.DataType_Int32},
		},
		StructArrayFields: []*schemapb.StructArrayFieldSchema{
			{
				FieldID:  200,
				Name:     "profile",
				Nullable: true,
				Fields: []*schemapb.FieldSchema{
					{
						FieldID: 201, Name: "profile[age]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int32, Nullable: true,
						TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "16"}},
					},
					{
						FieldID: 202, Name: "profile[tags]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Array, Nullable: true,
						TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "16"}},
						TypeSchema: nestedTypeSchema,
					},
					{
						FieldID: 203, Name: "profile[emb]", DataType: schemapb.DataType_ArrayOfVector, ElementType: schemapb.DataType_FloatVector, Nullable: true,
						TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "2"}, {Key: common.MaxCapacityKey, Value: "16"}},
					},
				},
			},
		},
	})

	// A valid struct row of id has 1+id%2 elements; element j is age id*10+j,
	// tags [id*100+j], and emb [id, j]. The offset keeps request values apart
	// from stored ones.
	elementCount := func(id int64) int { return 1 + int(id%2) }
	ageRow := func(id, offset int64) *schemapb.ScalarField {
		values := make([]int32, elementCount(id))
		for j := range values {
			values[j] = int32(offset + id*10 + int64(j))
		}
		return &schemapb.ScalarField{Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: values}}}
	}
	tagsRow := func(id, offset int64) *schemapb.ScalarField {
		elements := make([]*schemapb.ScalarField, elementCount(id))
		for j := range elements {
			elements[j] = &schemapb.ScalarField{Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{
				Data: []int32{int32(offset + id*100 + int64(j))},
			}}}
		}
		return &schemapb.ScalarField{Data: &schemapb.ScalarField_ArrayData{ArrayData: &schemapb.ArrayArray{
			ElementType: schemapb.DataType_Int32,
			Data:        elements,
		}}}
	}
	embRow := func(id, offset int64) *schemapb.VectorField {
		values := make([]float32, 0, elementCount(id)*dim)
		for j := 0; j < elementCount(id); j++ {
			values = append(values, float32(offset+id), float32(j))
		}
		return &schemapb.VectorField{Dim: dim, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: values}}}
	}
	// profileField returns a struct column for ids. dense adds a placeholder
	// payload row for each null row, as query results do; otherwise the
	// payload is compact, as a request sends it.
	profileField := func(ids []int64, nullIDs []int64, offset int64, dense bool) *schemapb.FieldData {
		validData := make([]bool, len(ids))
		var ages, tags []*schemapb.ScalarField
		var embs []*schemapb.VectorField
		for i, id := range ids {
			validData[i] = !slices.Contains(nullIDs, id)
			switch {
			case validData[i]:
				ages = append(ages, ageRow(id, offset))
				tags = append(tags, tagsRow(id, offset))
				embs = append(embs, embRow(id, offset))
			case dense:
				ages = append(ages, &schemapb.ScalarField{})
				tags = append(tags, &schemapb.ScalarField{})
				embs = append(embs, &schemapb.VectorField{Dim: dim, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{}}})
			}
		}
		subFields := []*schemapb.FieldData{
			{
				FieldName: "age", FieldId: 201, Type: schemapb.DataType_Array,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_ArrayData{ArrayData: &schemapb.ArrayArray{
					ElementType: schemapb.DataType_Int32, Data: ages,
				}}}},
			},
			{
				FieldName: "tags", FieldId: 202, Type: schemapb.DataType_Array,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_ArrayData{ArrayData: &schemapb.ArrayArray{
					ElementType: schemapb.DataType_Array, Data: tags,
				}}}},
			},
			{
				FieldName: "emb", FieldId: 203, Type: schemapb.DataType_ArrayOfVector,
				Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{Dim: dim, Data: &schemapb.VectorField_VectorArray{VectorArray: &schemapb.VectorArray{
					Dim: dim, ElementType: schemapb.DataType_FloatVector, Data: embs,
				}}}},
			},
		}
		for _, subField := range subFields {
			typeutil.SetFieldDataValidData(subField, slices.Clone(validData))
		}
		return &schemapb.FieldData{
			FieldName: "profile", FieldId: 200, Type: schemapb.DataType_ArrayOfStruct,
			Field: &schemapb.FieldData_StructArrays{StructArrays: &schemapb.StructArrayField{Fields: subFields}},
		}
	}
	idField := func(ids []int64) *schemapb.FieldData {
		return &schemapb.FieldData{
			FieldName: "id", FieldId: 100, Type: schemapb.DataType_Int64,
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: ids}}}},
		}
	}
	valueField := func(ids []int64, offset int32) *schemapb.FieldData {
		values := make([]int32, len(ids))
		for i, id := range ids {
			values[i] = offset + int32(id)
		}
		return &schemapb.FieldData{
			FieldName: "value", FieldId: 101, Type: schemapb.DataType_Int32,
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: values}}}},
		}
	}

	testCases := []struct {
		name string
		// existing rows in query result order, and those with a null struct
		existing, existingNull []int64
		// request order of primary keys; ids not in existing are new
		request []int64
		// with the struct in the request, the ids it sets to null
		requestNull []int64
	}{
		{name: "one null one valid one new", existing: []int64{1, 2}, existingNull: []int64{2}, request: []int64{1, 2, 3}, requestNull: []int64{3}},
		{name: "five existing one null one new", existing: []int64{1, 2, 3, 4, 5}, existingNull: []int64{3}, request: []int64{1, 2, 3, 4, 5, 6}, requestNull: []int64{1}},
		{name: "several new interleaved", existing: []int64{3, 1, 5}, existingNull: []int64{1, 5}, request: []int64{1, 7, 3, 8, 5, 9}, requestNull: []int64{7, 5}},
		{name: "existing all null", existing: []int64{1, 2}, existingNull: []int64{1, 2}, request: []int64{1, 2, 3}, requestNull: []int64{1, 2, 3}},
		{name: "existing all valid", existing: []int64{1, 2}, request: []int64{1, 2, 3}},
		{name: "only existing", existing: []int64{1, 2, 3}, existingNull: []int64{2}, request: []int64{3, 2, 1}, requestNull: []int64{2}},
		{name: "only new", request: []int64{4, 5}, requestNull: []int64{5}},
	}
	for _, tc := range testCases {
		for _, withStruct := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/struct_in_request=%v", tc.name, withStruct), func(t *testing.T) {
				const requestOffset = 1000
				fields := []*schemapb.FieldData{idField(tc.request), valueField(tc.request, requestOffset)}
				if withStruct {
					fields = append(fields, profileField(tc.request, tc.requestNull, requestOffset, false))
				}
				task := &UpsertTask{
					ctx:    context.Background(),
					schema: schema,
					req: &milvuspb.UpsertRequest{
						FieldsData:     fields,
						NumRows:        uint32(len(tc.request)),
						PartialUpdate:  true,
						CollectionName: "test_nullable_struct_mixed_batch",
					},
					upsertMsg: &msgstream.UpsertMsg{InsertMsg: &msgstream.InsertMsg{
						InsertRequest: &msgpb.InsertRequest{
							FieldsData: fields,
							NumRows:    uint64(len(tc.request)),
							Version:    msgpb.InsertDataVersion_ColumnBased,
						},
					}},
					node: &mockUpsertNode{},
				}
				mockRetrieve := mockey.Mock(retrieveByPKs).Return(&milvuspb.QueryResults{
					Status: merr.Success(),
					FieldsData: []*schemapb.FieldData{
						idField(tc.existing),
						valueField(tc.existing, 0),
						profileField(tc.existing, tc.existingNull, 0, true),
					},
				}, segcore.StorageCost{}, nil).Build()
				defer mockRetrieve.UnPatch()

				_, err := task.queryPreExecute(context.Background())
				require.NoError(t, err)

				var outIDs []int64
				var profile *schemapb.FieldData
				for _, field := range task.insertFieldData {
					switch field.GetFieldName() {
					case "id":
						outIDs = field.GetScalars().GetLongData().GetData()
					case "profile":
						profile = field
					}
				}
				require.ElementsMatch(t, tc.request, outIDs)
				require.NotNil(t, profile)

				// The expected struct of each output row, in output order.
				var wantValid []bool
				var wantAges, wantTags []*schemapb.ScalarField
				var wantEmbs []*schemapb.VectorField
				for _, id := range outIDs {
					valid := false
					var offset int64
					if withStruct {
						valid, offset = !slices.Contains(tc.requestNull, id), requestOffset
					} else {
						valid = slices.Contains(tc.existing, id) && !slices.Contains(tc.existingNull, id)
					}
					wantValid = append(wantValid, valid)
					if valid {
						wantAges = append(wantAges, ageRow(id, offset))
						wantTags = append(wantTags, tagsRow(id, offset))
						wantEmbs = append(wantEmbs, embRow(id, offset))
					}
				}
				subFields := profile.GetStructArrays().GetFields()
				require.Len(t, subFields, 3)
				for _, subField := range subFields {
					assert.Equal(t, wantValid, typeutil.GetFieldDataValidData(subField), subField.GetFieldName())
					switch subField.GetFieldName() {
					case "age":
						assertProtoSlicesEqual(t, wantAges, subField.GetScalars().GetArrayData().GetData())
					case "tags":
						assertProtoSlicesEqual(t, wantTags, subField.GetScalars().GetArrayData().GetData())
					case "emb":
						assertProtoSlicesEqual(t, wantEmbs, subField.GetVectors().GetVectorArray().GetData())
					default:
						t.Fatalf("unexpected sub-field %q", subField.GetFieldName())
					}
				}

				// insertPreExecute flattens the merged struct next; it accepts only
				// a compact payload that matches ValidData.
				require.NoError(t, checkAndFlattenStructFieldData(schema.CollectionSchema, &msgstream.InsertMsg{
					InsertRequest: &msgpb.InsertRequest{
						FieldsData: task.insertFieldData,
						NumRows:    uint64(len(outIDs)),
						Version:    msgpb.InsertDataVersion_ColumnBased,
					},
				}))
			})
		}
	}
}

func assertProtoSlicesEqual[T proto.Message](t *testing.T, want, got []T) {
	t.Helper()
	require.Len(t, got, len(want))
	for i := range want {
		assert.True(t, proto.Equal(want[i], got[i]), "row %d: want %v, got %v", i, want[i], got[i])
	}
}

func TestValidateWholeStructFieldDataForPartialUpdateOmittedNullableChild(t *testing.T) {
	structSchema := &schemapb.StructArrayFieldSchema{
		FieldID: 200, Name: "profile", Nullable: true,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 201, Name: "profile[age]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int32, Nullable: true},
			{FieldID: 202, Name: "profile[new]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int32, Nullable: true, ElementNullable: true},
		},
	}
	schema := &schemapb.CollectionSchema{StructArrayFields: []*schemapb.StructArrayFieldSchema{structSchema}}
	schemaHelper, err := typeutil.CreateSchemaHelper(schema)
	require.NoError(t, err)
	ref := structElementCountTestScalarArray("age", []int32{1, 2})
	fieldData := &schemapb.FieldData{
		FieldName: "profile", Type: schemapb.DataType_ArrayOfStruct,
		Field: &schemapb.FieldData_StructArrays{StructArrays: &schemapb.StructArrayField{Fields: []*schemapb.FieldData{ref}}},
	}
	require.NoError(t, fillOmittedStructSubFields(structSchema, fieldData.GetStructArrays(), 1))
	require.NoError(t, validateWholeStructFieldDataForPartialUpdate(schemaHelper, structSchema, fieldData, 1))
	require.Len(t, fieldData.GetStructArrays().GetFields(), 2)
	assert.Equal(t, int64(202), fieldData.GetStructArrays().GetFields()[1].GetFieldId())
	assert.Equal(t, []bool{false, false}, fieldData.GetStructArrays().GetFields()[1].GetScalars().GetArrayData().GetData()[0].GetValidData())

	merged := &schemapb.FieldData{FieldName: "profile", FieldId: 200, Type: schemapb.DataType_ArrayOfStruct}
	typeutil.AppendFieldDataByColumn(merged, fieldData, []int64{0})
	require.Len(t, merged.GetStructArrays().GetFields(), 2)
	assert.Equal(t, int64(202), merged.GetStructArrays().GetFields()[1].GetFieldId())
}

func TestValidateWholeStructFieldDataForPartialUpdateNestedArray(t *testing.T) {
	typeSchema := &schemapb.TypeSchema{
		Kind: &schemapb.TypeSchema_ArrayElement{
			ArrayElement: &schemapb.TypeSchema{
				TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "16"}},
				Kind: &schemapb.TypeSchema_ArrayElement{
					ArrayElement: &schemapb.TypeSchema{
						Kind: &schemapb.TypeSchema_LeafType{LeafType: schemapb.DataType_Int32},
					},
				},
			},
		},
	}
	collectionSchema := &schemapb.CollectionSchema{
		StructArrayFields: []*schemapb.StructArrayFieldSchema{
			{
				FieldID: 200,
				Name:    "profile",
				Fields: []*schemapb.FieldSchema{
					{
						FieldID:     201,
						Name:        "profile[values]",
						DataType:    schemapb.DataType_Array,
						ElementType: schemapb.DataType_Array,
						TypeParams:  []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "32"}},
						TypeSchema:  typeSchema,
					},
				},
			},
		},
	}
	schemaHelper, err := typeutil.CreateSchemaHelper(collectionSchema)
	require.NoError(t, err)
	nestedRow := &schemapb.ScalarField{
		Data: &schemapb.ScalarField_ArrayData{
			ArrayData: &schemapb.ArrayArray{ElementType: schemapb.DataType_Int32},
		},
	}
	subFieldData := &schemapb.FieldData{
		FieldName: "values",
		FieldId:   201,
		Type:      schemapb.DataType_Array,
		Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_ArrayData{
					ArrayData: &schemapb.ArrayArray{
						ElementType: schemapb.DataType_Array,
						Data:        []*schemapb.ScalarField{nestedRow},
					},
				},
			},
		},
	}
	fieldData := &schemapb.FieldData{
		FieldName: "profile",
		FieldId:   200,
		Type:      schemapb.DataType_ArrayOfStruct,
		Field: &schemapb.FieldData_StructArrays{
			StructArrays: &schemapb.StructArrayField{
				Fields: []*schemapb.FieldData{subFieldData},
			},
		},
	}

	require.NoError(t, validateWholeStructFieldDataForPartialUpdate(
		schemaHelper,
		collectionSchema.GetStructArrayFields()[0],
		fieldData,
		1,
	))
}

func TestCheckDynamicFieldDataForPartialUpdate(t *testing.T) {
	t.Run("preserves $meta keys matching static field names after schema evolution", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{
			Name:               "test_collection",
			EnableDynamicField: true,
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
				{FieldID: 101, Name: "dfA", DataType: schemapb.DataType_Int64},
				{FieldID: 102, Name: "$meta", DataType: schemapb.DataType_JSON, IsDynamic: true},
			},
		}

		// $meta contains {"dfA": 111, "dfB": "keep_me", "dfC": 999}
		// All keys must be preserved — including "dfA" which matches a static field name.
		metaJSON, _ := json.Marshal(map[string]interface{}{"dfA": 111, "dfB": "keep_me", "dfC": 999})
		insertMsg := &msgstream.InsertMsg{
			InsertRequest: &msgpb.InsertRequest{
				FieldsData: []*schemapb.FieldData{
					{
						FieldName: "$meta", FieldId: 102, Type: schemapb.DataType_JSON, IsDynamic: true,
						Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_JsonData{
							JsonData: &schemapb.JSONArray{Data: [][]byte{metaJSON}},
						}}},
					},
				},
			},
		}

		err := checkDynamicFieldDataForPartialUpdate(schema, insertMsg)
		assert.NoError(t, err)

		jsonData := insertMsg.FieldsData[0].GetScalars().GetJsonData().GetData()
		assert.Len(t, jsonData, 1)

		var m map[string]interface{}
		err = json.Unmarshal(jsonData[0], &m)
		assert.NoError(t, err)
		assert.Contains(t, m, "dfA", "key matching static field name must be preserved")
		assert.Contains(t, m, "dfB", "non-conflicting key must be preserved")
		assert.Equal(t, "keep_me", m["dfB"])
		assert.Contains(t, m, "dfC", "non-conflicting key must be preserved")
	})

	t.Run("rejects $meta key in dynamic field", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{
			Name:               "test_collection",
			EnableDynamicField: true,
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
				{FieldID: 102, Name: "$meta", DataType: schemapb.DataType_JSON, IsDynamic: true},
			},
		}

		metaJSON := []byte(`{"$meta": "bad_value"}`)
		insertMsg := &msgstream.InsertMsg{
			InsertRequest: &msgpb.InsertRequest{
				FieldsData: []*schemapb.FieldData{
					{
						FieldName: "$meta", FieldId: 102, Type: schemapb.DataType_JSON, IsDynamic: true,
						Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_JsonData{
							JsonData: &schemapb.JSONArray{Data: [][]byte{metaJSON}},
						}}},
					},
				},
			},
		}

		err := checkDynamicFieldDataForPartialUpdate(schema, insertMsg)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "$meta")
	})

	t.Run("rejects malformed JSON", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{
			Name:               "test_collection",
			EnableDynamicField: true,
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
				{FieldID: 102, Name: "$meta", DataType: schemapb.DataType_JSON, IsDynamic: true},
			},
		}

		insertMsg := &msgstream.InsertMsg{
			InsertRequest: &msgpb.InsertRequest{
				FieldsData: []*schemapb.FieldData{
					{
						FieldName: "$meta", FieldId: 102, Type: schemapb.DataType_JSON, IsDynamic: true,
						Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_JsonData{
							JsonData: &schemapb.JSONArray{Data: [][]byte{[]byte(`{invalid json`)}},
						}}},
					},
				},
			},
		}

		err := checkDynamicFieldDataForPartialUpdate(schema, insertMsg)
		assert.Error(t, err)
	})

	t.Run("rejects dynamic field when dynamic schema is disabled", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{
			Name:               "test_collection",
			EnableDynamicField: false,
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
			},
		}

		metaJSON := []byte(`{"key": "value"}`)
		insertMsg := &msgstream.InsertMsg{
			InsertRequest: &msgpb.InsertRequest{
				FieldsData: []*schemapb.FieldData{
					{
						FieldName: "$meta", FieldId: 102, Type: schemapb.DataType_JSON, IsDynamic: true,
						Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_JsonData{
							JsonData: &schemapb.JSONArray{Data: [][]byte{metaJSON}},
						}}},
					},
				},
			},
		}

		err := checkDynamicFieldDataForPartialUpdate(schema, insertMsg)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "without dynamic schema enabled")
	})

	t.Run("auto-generates empty dynamic field when none present", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{
			Name:               "test_collection",
			EnableDynamicField: true,
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
			},
		}

		insertMsg := &msgstream.InsertMsg{
			InsertRequest: &msgpb.InsertRequest{
				NumRows: 2,
				Version: msgpb.InsertDataVersion_ColumnBased,
				FieldsData: []*schemapb.FieldData{
					{
						FieldName: "id", FieldId: 100, Type: schemapb.DataType_Int64,
						Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{
							LongData: &schemapb.LongArray{Data: []int64{1, 2}},
						}}},
					},
				},
			},
		}

		err := checkDynamicFieldDataForPartialUpdate(schema, insertMsg)
		assert.NoError(t, err)
		// Should have appended a dynamic field
		assert.Len(t, insertMsg.FieldsData, 2)
		assert.True(t, insertMsg.FieldsData[1].IsDynamic)
		assert.Len(t, insertMsg.FieldsData[1].GetScalars().GetJsonData().GetData(), 2)
	})

	t.Run("strict checkDynamicFieldData rejects what partial update allows", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{
			Name:               "test_collection",
			EnableDynamicField: true,
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
				{FieldID: 101, Name: "end_timestamp", DataType: schemapb.DataType_Int64},
				{FieldID: 102, Name: "$meta", DataType: schemapb.DataType_JSON, IsDynamic: true},
			},
		}

		makeMsg := func() *msgstream.InsertMsg {
			metaJSON := []byte(`{"end_timestamp": 1234, "color": "red"}`)
			return &msgstream.InsertMsg{
				InsertRequest: &msgpb.InsertRequest{
					FieldsData: []*schemapb.FieldData{
						{
							FieldName: "$meta", FieldId: 102, Type: schemapb.DataType_JSON, IsDynamic: true,
							Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_JsonData{
								JsonData: &schemapb.JSONArray{Data: [][]byte{metaJSON}},
							}}},
						},
					},
				},
			}
		}

		// Strict path must reject: $meta contains "end_timestamp" which is a static field
		err := checkDynamicFieldData(schema, makeMsg())
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "end_timestamp")

		// Partial update path must allow the same data
		err = checkDynamicFieldDataForPartialUpdate(schema, makeMsg())
		assert.NoError(t, err)
	})

	t.Run("multiple rows with mixed dynamic keys", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{
			Name:               "test_collection",
			EnableDynamicField: true,
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
				{FieldID: 101, Name: "status", DataType: schemapb.DataType_VarChar},
				{FieldID: 102, Name: "$meta", DataType: schemapb.DataType_JSON, IsDynamic: true},
			},
		}

		row1 := []byte(`{"status": "active", "color": "red"}`)   // "status" matches static field
		row2 := []byte(`{"color": "blue", "size": 42}`)          // no conflict
		row3 := []byte(`{"status": "done", "tag": "important"}`) // "status" matches static field

		insertMsg := &msgstream.InsertMsg{
			InsertRequest: &msgpb.InsertRequest{
				FieldsData: []*schemapb.FieldData{
					{
						FieldName: "$meta", FieldId: 102, Type: schemapb.DataType_JSON, IsDynamic: true,
						Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_JsonData{
							JsonData: &schemapb.JSONArray{Data: [][]byte{row1, row2, row3}},
						}}},
					},
				},
			},
		}

		err := checkDynamicFieldDataForPartialUpdate(schema, insertMsg)
		assert.NoError(t, err)

		// Verify all 3 rows preserved intact
		jsonRows := insertMsg.FieldsData[0].GetScalars().GetJsonData().GetData()
		assert.Len(t, jsonRows, 3)
		for i, row := range jsonRows {
			var m map[string]interface{}
			assert.NoError(t, json.Unmarshal(row, &m), "row %d must be valid JSON", i)
		}
	})

	t.Run("multiple static fields with overlapping keys in $meta", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{
			Name:               "test_collection",
			EnableDynamicField: true,
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
				{FieldID: 101, Name: "fieldA", DataType: schemapb.DataType_Int64},
				{FieldID: 102, Name: "fieldB", DataType: schemapb.DataType_VarChar},
				{FieldID: 103, Name: "fieldC", DataType: schemapb.DataType_Float},
				{FieldID: 104, Name: "$meta", DataType: schemapb.DataType_JSON, IsDynamic: true},
			},
		}

		// $meta contains keys matching ALL 3 static fields plus an extra dynamic key
		metaJSON := []byte(`{"fieldA": 1, "fieldB": "val", "fieldC": 3.14, "extra": true}`)
		insertMsg := &msgstream.InsertMsg{
			InsertRequest: &msgpb.InsertRequest{
				FieldsData: []*schemapb.FieldData{
					{
						FieldName: "$meta", FieldId: 104, Type: schemapb.DataType_JSON, IsDynamic: true,
						Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_JsonData{
							JsonData: &schemapb.JSONArray{Data: [][]byte{metaJSON}},
						}}},
					},
				},
			},
		}

		err := checkDynamicFieldDataForPartialUpdate(schema, insertMsg)
		assert.NoError(t, err)

		var m map[string]interface{}
		err = json.Unmarshal(insertMsg.FieldsData[0].GetScalars().GetJsonData().GetData()[0], &m)
		assert.NoError(t, err)
		assert.Contains(t, m, "fieldA")
		assert.Contains(t, m, "fieldB")
		assert.Contains(t, m, "fieldC")
		assert.Contains(t, m, "extra")
	})

	t.Run("sets FieldName to $meta for IsDynamic field", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{
			Name:               "test_collection",
			EnableDynamicField: true,
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
				{FieldID: 102, Name: "$meta", DataType: schemapb.DataType_JSON, IsDynamic: true},
			},
		}

		metaJSON := []byte(`{"color": "green"}`)
		insertMsg := &msgstream.InsertMsg{
			InsertRequest: &msgpb.InsertRequest{
				FieldsData: []*schemapb.FieldData{
					{
						FieldName: "original_name", FieldId: 102, Type: schemapb.DataType_JSON, IsDynamic: true,
						Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_JsonData{
							JsonData: &schemapb.JSONArray{Data: [][]byte{metaJSON}},
						}}},
					},
				},
			},
		}

		err := checkDynamicFieldDataForPartialUpdate(schema, insertMsg)
		assert.NoError(t, err)
		// The function must normalize FieldName to "$meta"
		assert.Equal(t, "$meta", insertMsg.FieldsData[0].GetFieldName())
	})

	t.Run("non-conflicting keys pass both strict and partial update", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{
			Name:               "test_collection",
			EnableDynamicField: true,
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
				{FieldID: 101, Name: "status", DataType: schemapb.DataType_VarChar},
				{FieldID: 102, Name: "$meta", DataType: schemapb.DataType_JSON, IsDynamic: true},
			},
		}

		makeMsg := func() *msgstream.InsertMsg {
			metaJSON := []byte(`{"color": "blue", "size": 42}`)
			return &msgstream.InsertMsg{
				InsertRequest: &msgpb.InsertRequest{
					FieldsData: []*schemapb.FieldData{
						{
							FieldName: "$meta", FieldId: 102, Type: schemapb.DataType_JSON, IsDynamic: true,
							Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_JsonData{
								JsonData: &schemapb.JSONArray{Data: [][]byte{metaJSON}},
							}}},
						},
					},
				},
			}
		}

		// Both paths must accept $meta with no static field conflicts
		err := checkDynamicFieldData(schema, makeMsg())
		assert.NoError(t, err)

		err = checkDynamicFieldDataForPartialUpdate(schema, makeMsg())
		assert.NoError(t, err)
	})

	t.Run("empty JSON object in $meta", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{
			Name:               "test_collection",
			EnableDynamicField: true,
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
				{FieldID: 101, Name: "value", DataType: schemapb.DataType_Int64},
				{FieldID: 102, Name: "$meta", DataType: schemapb.DataType_JSON, IsDynamic: true},
			},
		}

		insertMsg := &msgstream.InsertMsg{
			InsertRequest: &msgpb.InsertRequest{
				FieldsData: []*schemapb.FieldData{
					{
						FieldName: "$meta", FieldId: 102, Type: schemapb.DataType_JSON, IsDynamic: true,
						Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_JsonData{
							JsonData: &schemapb.JSONArray{Data: [][]byte{[]byte(`{}`)}},
						}}},
					},
				},
			},
		}

		err := checkDynamicFieldDataForPartialUpdate(schema, insertMsg)
		assert.NoError(t, err)
	})
}

// Test ToCompressedFormatNullable for Geometry and Timestamptz types
func TestToCompressedFormatNullable_GeometryAndTimestamptz(t *testing.T) {
	t.Run("timestamptz with null values", func(t *testing.T) {
		field := &schemapb.FieldData{
			Type:      schemapb.DataType_Timestamptz,
			FieldName: "timestamp_field",
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					ValidData: []bool{true, false, true, false},
					Data: &schemapb.ScalarField_TimestamptzData{
						TimestamptzData: &schemapb.TimestamptzArray{
							Data: []int64{1000, 0, 3000, 0},
						},
					},
				},
			},
		}

		err := ToCompressedFormatNullable(field)
		assert.NoError(t, err)
		assert.Equal(t, []int64{1000, 3000}, field.GetScalars().GetTimestamptzData().GetData())
		assert.Equal(t, []bool{true, false, true, false}, typeutil.GetFieldDataValidData(field))
	})

	t.Run("geometry WKT with null values", func(t *testing.T) {
		field := &schemapb.FieldData{
			Type:      schemapb.DataType_Geometry,
			FieldName: "geometry_field",
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					ValidData: []bool{true, false, true},
					Data: &schemapb.ScalarField_GeometryWktData{
						GeometryWktData: &schemapb.GeometryWktArray{
							Data: []string{"POINT (1 2)", "", "POINT (5 6)"},
						},
					},
				},
			},
		}

		err := ToCompressedFormatNullable(field)
		assert.NoError(t, err)
		assert.Equal(t, []string{"POINT (1 2)", "POINT (5 6)"}, field.GetScalars().GetGeometryWktData().GetData())
	})

	t.Run("geometry WKB with null values", func(t *testing.T) {
		field := &schemapb.FieldData{
			Type:      schemapb.DataType_Geometry,
			FieldName: "geometry_field",
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					ValidData: []bool{true, false, true},
					Data: &schemapb.ScalarField_GeometryData{
						GeometryData: &schemapb.GeometryArray{
							Data: [][]byte{{0x01, 0x02}, nil, {0x05, 0x06}},
						},
					},
				},
			},
		}

		err := ToCompressedFormatNullable(field)
		assert.NoError(t, err)
		assert.Equal(t, [][]byte{{0x01, 0x02}, {0x05, 0x06}}, field.GetScalars().GetGeometryData().GetData())
	})
}

// Test GenNullableFieldData for Geometry and Timestamptz types
func TestGenNullableFieldData_GeometryAndTimestamptz(t *testing.T) {
	t.Run("generate timestamptz nullable field", func(t *testing.T) {
		field := &schemapb.FieldSchema{
			FieldID:   100,
			Name:      "timestamp_field",
			DataType:  schemapb.DataType_Timestamptz,
			IsDynamic: false,
		}

		upsertIDSize := 5
		fieldData, err := GenNullableFieldData(field, upsertIDSize)

		assert.NoError(t, err)
		assert.NotNil(t, fieldData)
		assert.Equal(t, int64(100), fieldData.FieldId)
		assert.Equal(t, "timestamp_field", fieldData.FieldName)
		assert.Len(t, typeutil.GetFieldDataValidData(fieldData), upsertIDSize)
		assert.Equal(t, schemapb.DataType_Timestamptz, fieldData.GetType())
		assert.Equal(t, make([]string, upsertIDSize), fieldData.GetScalars().GetStringData().GetData())
	})

	t.Run("generate geometry nullable field", func(t *testing.T) {
		field := &schemapb.FieldSchema{
			FieldID:   101,
			Name:      "geometry_field",
			DataType:  schemapb.DataType_Geometry,
			IsDynamic: false,
		}

		upsertIDSize := 3
		fieldData, err := GenNullableFieldData(field, upsertIDSize)

		assert.NoError(t, err)
		assert.NotNil(t, fieldData)
		assert.Equal(t, int64(101), fieldData.FieldId)
		assert.Equal(t, "geometry_field", fieldData.FieldName)
		assert.Len(t, typeutil.GetFieldDataValidData(fieldData), upsertIDSize)
		assert.Len(t, fieldData.GetScalars().GetGeometryWktData().GetData(), upsertIDSize)
	})
}

func TestUpsertTask_DuplicatePK_Int64(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Name: "test_duplicate_pk",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
			{FieldID: 101, Name: "value", DataType: schemapb.DataType_Int32},
		},
	}

	// Data with duplicate primary keys: 1, 2, 1 (duplicate)
	fieldsData := []*schemapb.FieldData{
		{
			FieldName: "id",
			FieldId:   100,
			Type:      schemapb.DataType_Int64,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_LongData{
						LongData: &schemapb.LongArray{Data: []int64{1, 2, 1}},
					},
				},
			},
		},
		{
			FieldName: "value",
			FieldId:   101,
			Type:      schemapb.DataType_Int32,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_IntData{
						IntData: &schemapb.IntArray{Data: []int32{100, 200, 300}},
					},
				},
			},
		},
	}

	// Test CheckDuplicatePkExist directly
	primaryFieldSchema, err := typeutil.GetPrimaryFieldSchema(schema)
	assert.NoError(t, err)
	hasDuplicate, err := CheckDuplicatePkExist(primaryFieldSchema, fieldsData)
	assert.NoError(t, err)
	assert.True(t, hasDuplicate, "should detect duplicate primary keys")
}

func TestUpsertTask_DuplicatePK_VarChar(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Name: "test_duplicate_pk_varchar",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", IsPrimaryKey: true, DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{{Key: "max_length", Value: "100"}}},
			{FieldID: 101, Name: "value", DataType: schemapb.DataType_Int32},
		},
	}

	// Data with duplicate primary keys: "a", "b", "a" (duplicate)
	fieldsData := []*schemapb.FieldData{
		{
			FieldName: "id",
			FieldId:   100,
			Type:      schemapb.DataType_VarChar,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_StringData{
						StringData: &schemapb.StringArray{Data: []string{"a", "b", "a"}},
					},
				},
			},
		},
		{
			FieldName: "value",
			FieldId:   101,
			Type:      schemapb.DataType_Int32,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_IntData{
						IntData: &schemapb.IntArray{Data: []int32{100, 200, 300}},
					},
				},
			},
		},
	}

	// Test CheckDuplicatePkExist directly
	primaryFieldSchema, err := typeutil.GetPrimaryFieldSchema(schema)
	assert.NoError(t, err)
	hasDuplicate, err := CheckDuplicatePkExist(primaryFieldSchema, fieldsData)
	assert.NoError(t, err)
	assert.True(t, hasDuplicate, "should detect duplicate primary keys")
}

func TestUpsertTask_NoDuplicatePK(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Name: "test_no_duplicate_pk",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
			{FieldID: 101, Name: "value", DataType: schemapb.DataType_Int32},
		},
	}

	// Data with unique primary keys: 1, 2, 3
	fieldsData := []*schemapb.FieldData{
		{
			FieldName: "id",
			FieldId:   100,
			Type:      schemapb.DataType_Int64,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_LongData{
						LongData: &schemapb.LongArray{Data: []int64{1, 2, 3}},
					},
				},
			},
		},
		{
			FieldName: "value",
			FieldId:   101,
			Type:      schemapb.DataType_Int32,
			Field: &schemapb.FieldData_Scalars{
				Scalars: &schemapb.ScalarField{
					Data: &schemapb.ScalarField_IntData{
						IntData: &schemapb.IntArray{Data: []int32{100, 200, 300}},
					},
				},
			},
		},
	}

	// Call CheckDuplicatePkExist directly to verify no duplicate error
	primaryFieldSchema, err := typeutil.GetPrimaryFieldSchema(schema)
	assert.NoError(t, err)
	hasDuplicate, err := CheckDuplicatePkExist(primaryFieldSchema, fieldsData)
	assert.NoError(t, err)
	assert.False(t, hasDuplicate, "should not have duplicate primary keys")
}

// TestUpsertTask_queryPreExecute_EmptyDataArray tests the scenario where:
// 1. Partial update is enabled
// 2. Three columns are passed: pk (a), vector (b), scalar (c)
// 3. Columns a and b have 10 rows of data, column c has FieldData but empty data array
// 4. Verifies both nullable and non-nullable scenarios for column c
func TestUpsertTask_queryPreExecute_EmptyDataArray(t *testing.T) {
	metacache.MockWriteSchemaForTest(t)
	numRows := 10
	dim := 128

	t.Run("scalar field with empty data array nullable field", func(t *testing.T) {
		// Schema with nullable scalar field c
		schema := mustNewSchemaInfo(&schemapb.CollectionSchema{
			Name: "test_empty_data_array",
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "a", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
				{
					FieldID:  101,
					Name:     "b",
					DataType: schemapb.DataType_FloatVector,
					TypeParams: []*commonpb.KeyValuePair{
						{Key: "dim", Value: "128"},
					},
				},
				{FieldID: 102, Name: "c", DataType: schemapb.DataType_Int32, Nullable: true},
			},
		})

		// Upsert data: a (pk, 10 rows), b (vector, 10 rows), c (scalar, FieldData exists but data array is empty)
		pkData := make([]int64, numRows)
		for i := 0; i < numRows; i++ {
			pkData[i] = int64(i + 1)
		}
		vectorData := make([]float32, numRows*dim)

		upsertData := []*schemapb.FieldData{
			{
				FieldName: "a", FieldId: 100, Type: schemapb.DataType_Int64,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: pkData}}}},
			},
			{
				FieldName: "b", FieldId: 101, Type: schemapb.DataType_FloatVector,
				Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{Dim: int64(dim), Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: vectorData}}}},
			},
			{
				// c has FieldData but empty data array
				FieldName: "c", FieldId: 102, Type: schemapb.DataType_Int32,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: []int32{}}}}},
			},
		}

		// Query result returns empty (all are new inserts)
		mockQueryResult := &milvuspb.QueryResults{
			Status: merr.Success(),
			FieldsData: []*schemapb.FieldData{
				{
					FieldName: "a", FieldId: 100, Type: schemapb.DataType_Int64,
					Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{}}}}},
				},
				{
					FieldName: "b", FieldId: 101, Type: schemapb.DataType_FloatVector,
					Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{Dim: int64(dim), Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: []float32{}}}}},
				},
				{
					FieldName: "c", FieldId: 102, Type: schemapb.DataType_Int32,
					Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: []int32{}}}}},
				},
			},
		}

		mockey.PatchConvey("test nullable field", t, func() {
			// Setup mocks using mockey
			mockey.Mock((*metacache.MetaCache).GetCollectionID).Return(int64(1001), nil).Build()
			mockey.Mock((*metacache.MetaCache).GetCollectionInfo).Return(&collectionInfo{UpdateTimestamp: 12345, Schema: schema}, nil).Build()
			mockey.Mock((*metacache.MetaCache).GetCollectionSchema).Return(schema, nil).Build()
			mockey.Mock(dql.IsPartitionKeyMode).Return(false, nil).Build()
			mockey.Mock((*metacache.MetaCache).GetPartitionInfo).Return(&partitionInfo{Name: "_default"}, nil).Build()
			mockey.Mock((*metacache.MetaCache).GetDatabaseInfo).Return(&databaseInfo{DBID: 0}, nil).Build()
			mockey.Mock(retrieveByPKs).Return(mockQueryResult, segcore.StorageCost{}, nil).Build()

			// Setup idAllocator
			ctx := context.Background()
			rc := mocks.NewMockRootCoordClient(t)
			rc.EXPECT().AllocID(mock.Anything, mock.Anything).Return(&rootcoordpb.AllocIDResponse{
				Status: merr.Status(nil),
				ID:     1000,
				Count:  uint32(numRows),
			}, nil).Maybe()
			idAllocator, err := allocator.NewIDAllocator(ctx, rc, 0)
			assert.NoError(t, err)
			idAllocator.Start()
			defer idAllocator.Close()

			task := &UpsertTask{
				baseTask: baseTask{MetaCache: &metacache.MetaCache{}},
				ctx:      ctx,
				schema:   schema,
				req: &milvuspb.UpsertRequest{
					CollectionName: "test_empty_data_array",
					FieldsData:     upsertData,
					NumRows:        uint32(numRows),
				},
				upsertMsg: &msgstream.UpsertMsg{
					InsertMsg: &msgstream.InsertMsg{
						InsertRequest: &msgpb.InsertRequest{
							CollectionName: "test_empty_data_array",
							FieldsData:     upsertData,
							NumRows:        uint64(numRows),
						},
					},
				},
				idAllocator: idAllocator,
				result:      &milvuspb.MutationResult{},
				node:        &mockUpsertNode{},
			}

			// case1: test upsert
			err = task.PreExecute(ctx)
			assert.Error(t, err)

			// case2: test partial update
			task.req.PartialUpdate = true
			err = task.PreExecute(ctx)
			assert.Error(t, err)
		})
	})

	t.Run("scalar field with empty data array - non-nullable field", func(t *testing.T) {
		// Schema with non-nullable scalar field c
		schema := mustNewSchemaInfo(&schemapb.CollectionSchema{
			Name: "test_empty_data_array_non_nullable",
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "a", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
				{
					FieldID:  101,
					Name:     "b",
					DataType: schemapb.DataType_FloatVector,
					TypeParams: []*commonpb.KeyValuePair{
						{Key: "dim", Value: "128"},
					},
				},
				{FieldID: 102, Name: "c", DataType: schemapb.DataType_Int32, Nullable: false},
			},
		})

		// Upsert data: a (pk, 10 rows), b (vector, 10 rows), c (scalar, FieldData exists but data array is empty)
		pkData := make([]int64, numRows)
		for i := 0; i < numRows; i++ {
			pkData[i] = int64(i + 1)
		}
		vectorData := make([]float32, numRows*dim)

		upsertData := []*schemapb.FieldData{
			{
				FieldName: "a", FieldId: 100, Type: schemapb.DataType_Int64,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: pkData}}}},
			},
			{
				FieldName: "b", FieldId: 101, Type: schemapb.DataType_FloatVector,
				Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{Dim: int64(dim), Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: vectorData}}}},
			},
			{
				// c has FieldData but empty data array - this should cause validation error for non-nullable field
				FieldName: "c", FieldId: 102, Type: schemapb.DataType_Int32,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: []int32{}}}}},
			},
		}

		// Query result returns empty (all are new inserts)
		mockQueryResult := &milvuspb.QueryResults{
			Status: merr.Success(),
			FieldsData: []*schemapb.FieldData{
				{
					FieldName: "a", FieldId: 100, Type: schemapb.DataType_Int64,
					Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{}}}}},
				},
				{
					FieldName: "b", FieldId: 101, Type: schemapb.DataType_FloatVector,
					Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{Dim: int64(dim), Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: []float32{}}}}},
				},
				{
					FieldName: "c", FieldId: 102, Type: schemapb.DataType_Int32,
					Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: []int32{}}}}},
				},
			},
		}

		mockey.PatchConvey("test non-nullable field", t, func() {
			// Setup mocks using mockey
			mockey.Mock((*metacache.MetaCache).GetCollectionID).Return(int64(1001), nil).Build()
			mockey.Mock((*metacache.MetaCache).GetCollectionInfo).Return(&collectionInfo{UpdateTimestamp: 12345, Schema: schema}, nil).Build()
			mockey.Mock((*metacache.MetaCache).GetCollectionSchema).Return(schema, nil).Build()
			mockey.Mock(dql.IsPartitionKeyMode).Return(false, nil).Build()
			mockey.Mock((*metacache.MetaCache).GetPartitionInfo).Return(&partitionInfo{Name: "_default"}, nil).Build()
			mockey.Mock((*metacache.MetaCache).GetDatabaseInfo).Return(&databaseInfo{DBID: 0}, nil).Build()
			mockey.Mock(retrieveByPKs).Return(mockQueryResult, segcore.StorageCost{}, nil).Build()

			// Setup idAllocator
			ctx := context.Background()
			rc := mocks.NewMockRootCoordClient(t)
			rc.EXPECT().AllocID(mock.Anything, mock.Anything).Return(&rootcoordpb.AllocIDResponse{
				Status: merr.Status(nil),
				ID:     1000,
				Count:  uint32(numRows),
			}, nil).Maybe()
			idAllocator, err := allocator.NewIDAllocator(ctx, rc, 0)
			assert.NoError(t, err)
			idAllocator.Start()
			defer idAllocator.Close()

			task := &UpsertTask{
				baseTask: baseTask{MetaCache: &metacache.MetaCache{}},
				ctx:      ctx,
				schema:   schema,
				req: &milvuspb.UpsertRequest{
					CollectionName: "test_empty_data_array_non_nullable",
					FieldsData:     upsertData,
					NumRows:        uint32(numRows),
				},
				upsertMsg: &msgstream.UpsertMsg{
					InsertMsg: &msgstream.InsertMsg{
						InsertRequest: &msgpb.InsertRequest{
							CollectionName: "test_empty_data_array_non_nullable",
							FieldsData:     upsertData,
							NumRows:        uint64(numRows),
						},
					},
				},
				idAllocator: idAllocator,
				result:      &milvuspb.MutationResult{},
				node:        &mockUpsertNode{},
			}

			// case1: test upsert
			err = task.PreExecute(ctx)
			assert.Error(t, err)

			// case2: test partial update
			task.req.PartialUpdate = true
			err = task.PreExecute(ctx)
			assert.Error(t, err)
		})
	})
}

func TestInsertPreExecute_FilterBM25AndMinHashOutputFields(t *testing.T) {
	paramtable.Init()

	numRows := 2

	getFieldNames := func(data []*schemapb.FieldData) []string {
		names := make([]string, 0, len(data))
		for _, fd := range data {
			names = append(names, fd.GetFieldName())
		}
		return names
	}

	t.Run("partial update filters BM25 and MinHash output fields", func(t *testing.T) {
		m := mockey.Mock(common.AllocAutoID).Return(int64(1000), int64(1000+numRows), nil).Build()
		defer m.UnPatch()

		schema := mustNewSchemaInfo(&schemapb.CollectionSchema{
			Name:   "test_filter_bm25_minhash",
			AutoID: true,
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true, AutoID: true},
				{FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{{Key: "max_length", Value: "2000"}}},
				{FieldID: 102, Name: "vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "4"}}},
				{FieldID: 103, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector, IsFunctionOutput: true},
				{FieldID: 104, Name: "mh", DataType: schemapb.DataType_BinaryVector, IsFunctionOutput: true, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "512"}}},
			},
			Functions: []*schemapb.FunctionSchema{
				{
					Name:             "bm25",
					Type:             schemapb.FunctionType_BM25,
					InputFieldIds:    []int64{101},
					InputFieldNames:  []string{"text"},
					OutputFieldIds:   []int64{103},
					OutputFieldNames: []string{"sparse"},
				},
				{
					Name:             "minhash",
					Type:             schemapb.FunctionType_MinHash,
					InputFieldIds:    []int64{101},
					InputFieldNames:  []string{"text"},
					OutputFieldIds:   []int64{104},
					OutputFieldNames: []string{"mh"},
				},
			},
		})

		fieldsData := []*schemapb.FieldData{
			{
				FieldName: "text", FieldId: 101, Type: schemapb.DataType_VarChar,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: []string{"hello", "world"}}}}},
			},
			{
				FieldName: "vec", FieldId: 102, Type: schemapb.DataType_FloatVector,
				Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{Dim: 4, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: make([]float32, numRows*4)}}}},
			},
			{
				FieldName: "sparse", FieldId: 103, Type: schemapb.DataType_SparseFloatVector,
				Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{Data: &schemapb.VectorField_SparseFloatVector{}}},
			},
			{
				FieldName: "mh", FieldId: 104, Type: schemapb.DataType_BinaryVector,
				Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{Dim: 512, Data: &schemapb.VectorField_BinaryVector{BinaryVector: make([]byte, numRows*512/8)}}},
			},
		}

		task := &UpsertTask{
			ctx:         context.Background(),
			schema:      schema,
			idAllocator: &allocator.IDAllocator{},
			req: &milvuspb.UpsertRequest{
				CollectionName: "test_filter_bm25_minhash",
				PartialUpdate:  true,
			},
			upsertMsg: &msgstream.UpsertMsg{
				InsertMsg: &msgstream.InsertMsg{
					InsertRequest: &msgpb.InsertRequest{
						CollectionName: "test_filter_bm25_minhash",
						Version:        msgpb.InsertDataVersion_ColumnBased,
						FieldsData:     fieldsData,
						NumRows:        uint64(numRows),
						PartitionName:  paramtable.Get().CommonCfg.DefaultPartitionName.GetValue(),
					},
				},
			},
			result: &milvuspb.MutationResult{},
		}

		_ = task.insertPreExecute(context.Background())

		remainingFields := getFieldNames(task.upsertMsg.InsertMsg.GetFieldsData())
		assert.NotContains(t, remainingFields, "sparse")
		assert.NotContains(t, remainingFields, "mh")
		assert.Contains(t, remainingFields, "text")
		assert.Contains(t, remainingFields, "vec")
	})

	t.Run("partial update preserves non-BM25/MinHash function output fields", func(t *testing.T) {
		m := mockey.Mock(common.AllocAutoID).Return(int64(1000), int64(1000+numRows), nil).Build()
		defer m.UnPatch()

		// Schema with a text embedding function (non-BM25/MinHash)
		schema := mustNewSchemaInfo(&schemapb.CollectionSchema{
			Name:   "test_preserve_embedding",
			AutoID: true,
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true, AutoID: true},
				{FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{{Key: "max_length", Value: "2000"}}},
				{FieldID: 102, Name: "embedding", DataType: schemapb.DataType_FloatVector, IsFunctionOutput: true, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "4"}}},
			},
			Functions: []*schemapb.FunctionSchema{
				{
					Name:             "text_embedding",
					Type:             schemapb.FunctionType_TextEmbedding,
					InputFieldIds:    []int64{101},
					InputFieldNames:  []string{"text"},
					OutputFieldIds:   []int64{102},
					OutputFieldNames: []string{"embedding"},
				},
			},
		})

		fieldsData := []*schemapb.FieldData{
			{
				FieldName: "text", FieldId: 101, Type: schemapb.DataType_VarChar,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: []string{"hello", "world"}}}}},
			},
			{
				FieldName: "embedding", FieldId: 102, Type: schemapb.DataType_FloatVector,
				Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{Dim: 4, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: make([]float32, numRows*4)}}}},
			},
		}

		task := &UpsertTask{
			ctx:         context.Background(),
			schema:      schema,
			idAllocator: &allocator.IDAllocator{},
			req: &milvuspb.UpsertRequest{
				CollectionName: "test_preserve_embedding",
				PartialUpdate:  true,
			},
			upsertMsg: &msgstream.UpsertMsg{
				InsertMsg: &msgstream.InsertMsg{
					InsertRequest: &msgpb.InsertRequest{
						CollectionName: "test_preserve_embedding",
						Version:        msgpb.InsertDataVersion_ColumnBased,
						FieldsData:     fieldsData,
						NumRows:        uint64(numRows),
						PartitionName:  paramtable.Get().CommonCfg.DefaultPartitionName.GetValue(),
					},
				},
			},
			result: &milvuspb.MutationResult{},
		}

		_ = task.insertPreExecute(context.Background())

		// embedding (text embedding output) should NOT be filtered
		remainingFields := getFieldNames(task.upsertMsg.InsertMsg.GetFieldsData())
		assert.Contains(t, remainingFields, "text")
		assert.Contains(t, remainingFields, "embedding")
		assert.Len(t, remainingFields, 2)
	})

	t.Run("partial update with no functions keeps all fields", func(t *testing.T) {
		m := mockey.Mock(common.AllocAutoID).Return(int64(1000), int64(1000+numRows), nil).Build()
		defer m.UnPatch()

		noFuncSchema := mustNewSchemaInfo(&schemapb.CollectionSchema{
			Name:   "test_no_func",
			AutoID: true,
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true, AutoID: true},
				{FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{{Key: "max_length", Value: "2000"}}},
				{FieldID: 102, Name: "vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "4"}}},
			},
		})

		noFuncFieldsData := []*schemapb.FieldData{
			{
				FieldName: "text", FieldId: 101, Type: schemapb.DataType_VarChar,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: []string{"hello", "world"}}}}},
			},
			{
				FieldName: "vec", FieldId: 102, Type: schemapb.DataType_FloatVector,
				Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{Dim: 4, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: make([]float32, numRows*4)}}}},
			},
		}

		task := &UpsertTask{
			ctx:         context.Background(),
			schema:      noFuncSchema,
			idAllocator: &allocator.IDAllocator{},
			req: &milvuspb.UpsertRequest{
				CollectionName: "test_no_func",
				PartialUpdate:  true,
			},
			upsertMsg: &msgstream.UpsertMsg{
				InsertMsg: &msgstream.InsertMsg{
					InsertRequest: &msgpb.InsertRequest{
						CollectionName: "test_no_func",
						Version:        msgpb.InsertDataVersion_ColumnBased,
						FieldsData:     noFuncFieldsData,
						NumRows:        uint64(numRows),
						PartitionName:  paramtable.Get().CommonCfg.DefaultPartitionName.GetValue(),
					},
				},
			},
			result: &milvuspb.MutationResult{},
		}

		_ = task.insertPreExecute(context.Background())

		remainingFields := getFieldNames(task.upsertMsg.InsertMsg.GetFieldsData())
		assert.Contains(t, remainingFields, "text")
		assert.Contains(t, remainingFields, "vec")
		assert.Len(t, remainingFields, 2)
	})
}

func TestInsertPreExecutePreservesAutoIDPrimaryKeyForPartialUpdate(t *testing.T) {
	m := mockey.Mock(common.AllocAutoID).Return(int64(1000), int64(1001), nil).Build()
	defer m.UnPatch()

	schema := mustNewSchemaInfo(&schemapb.CollectionSchema{
		Name:   "test_autoid_partial_update",
		AutoID: true,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true, AutoID: true},
			{FieldID: 101, Name: "value", DataType: schemapb.DataType_Int32},
		},
	})
	fieldsData := []*schemapb.FieldData{
		{
			FieldName: "id", FieldId: 100, Type: schemapb.DataType_Int64,
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{10}}}}},
		},
		{
			FieldName: "value", FieldId: 101, Type: schemapb.DataType_Int32,
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: []int32{20}}}}},
		},
	}
	task := &UpsertTask{
		ctx:         context.Background(),
		schema:      schema,
		idAllocator: &allocator.IDAllocator{},
		req: &milvuspb.UpsertRequest{
			CollectionName: "test_autoid_partial_update",
			PartialUpdate:  true,
		},
		upsertMsg: &msgstream.UpsertMsg{InsertMsg: &msgstream.InsertMsg{
			InsertRequest: &msgpb.InsertRequest{
				CollectionName: "test_autoid_partial_update",
				PartitionName:  paramtable.Get().CommonCfg.DefaultPartitionName.GetValue(),
				FieldsData:     fieldsData,
				NumRows:        1,
				Version:        msgpb.InsertDataVersion_ColumnBased,
			},
		}},
		result: &milvuspb.MutationResult{},
	}

	err := task.insertPreExecute(context.Background())
	require.NoError(t, err)
	require.Equal(t, []int64{10}, task.result.GetIDs().GetIntId().GetData())
	require.Equal(t, []int64{10}, task.oldIDs.GetIntId().GetData())
	primaryField, err := typeutil.GetPrimaryFieldData(task.upsertMsg.InsertMsg.GetFieldsData(), schema.Fields[0])
	require.NoError(t, err)
	require.Equal(t, []int64{10}, primaryField.GetScalars().GetLongData().GetData())
	require.Equal(t, []int64{1000}, task.upsertMsg.InsertMsg.GetRowIDs())
}

func TestUpsertTask_queryPreExecute_NullableFields(t *testing.T) {
	dim := int64(4)

	schema := mustNewSchemaInfo(&schemapb.CollectionSchema{
		Name: "test_nullable_vec",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
			{FieldID: 101, Name: "vector", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}}},
			{FieldID: 102, Name: "nullable_vec", DataType: schemapb.DataType_FloatVector, Nullable: true, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}}},
		},
	})

	// Generate vector data: [pk, pk, pk, pk]
	genVec := func(pk int64) []float32 {
		return []float32{float32(pk), float32(pk), float32(pk), float32(pk)}
	}

	// Create all_columns upsert data (includes nullable_vec)
	// nullable_vec = [pk+100, pk+100, pk+100, pk+100], ValidData = all true
	createAllCols := func(pks []int64) []*schemapb.FieldData {
		var ids []int64
		var vecData, nullableData []float32
		var validData []bool
		for _, pk := range pks {
			ids = append(ids, pk)
			vecData = append(vecData, genVec(pk)...)
			nullableData = append(nullableData, genVec(pk+100)...)
			validData = append(validData, true)
		}
		return []*schemapb.FieldData{
			{
				FieldName: "id", FieldId: 100, Type: schemapb.DataType_Int64,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: ids}}}},
			},
			{
				FieldName: "vector", FieldId: 101, Type: schemapb.DataType_FloatVector,
				Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{Dim: dim, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: vecData}}}},
			},
			{
				FieldName: "nullable_vec", FieldId: 102, Type: schemapb.DataType_FloatVector,
				Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{ValidData: validData, Dim: dim, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: nullableData}}}},
			},
		}
	}

	// Create partial_columns upsert data (excludes nullable_vec)
	createPartialCols := func(pks []int64) []*schemapb.FieldData {
		var ids []int64
		var vecData []float32
		for _, pk := range pks {
			ids = append(ids, pk)
			vecData = append(vecData, genVec(pk)...)
		}
		return []*schemapb.FieldData{
			{
				FieldName: "id", FieldId: 100, Type: schemapb.DataType_Int64,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: ids}}}},
			},
			{
				FieldName: "vector", FieldId: 101, Type: schemapb.DataType_FloatVector,
				Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{Dim: dim, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: vecData}}}},
			},
		}
	}

	// Create mock query result
	// existing nullable_vec = [pk+300, pk+300, pk+300, pk+300], ValidData = all true
	queryResult := func(pks []int64) *milvuspb.QueryResults {
		var ids []int64
		var vecData, nullableData []float32
		var validData []bool
		for _, pk := range pks {
			ids = append(ids, pk)
			vecData = append(vecData, genVec(pk+200)...)
			nullableData = append(nullableData, genVec(pk+300)...)
			validData = append(validData, true)
		}
		return &milvuspb.QueryResults{
			Status: merr.Success(),
			FieldsData: []*schemapb.FieldData{
				{
					FieldName: "id", FieldId: 100, Type: schemapb.DataType_Int64,
					Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: ids}}}},
				},
				{
					FieldName: "vector", FieldId: 101, Type: schemapb.DataType_FloatVector,
					Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{Dim: dim, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: vecData}}}},
				},
				{
					FieldName: "nullable_vec", FieldId: 102, Type: schemapb.DataType_FloatVector,
					Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{ValidData: validData, Dim: dim, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: nullableData}}}},
				},
			},
		}
	}

	runUpsert := func(upsertData []*schemapb.FieldData, mockResult *milvuspb.QueryResults) *UpsertTask {
		numRows := uint32(len(upsertData[0].GetScalars().GetLongData().GetData()))
		task := &UpsertTask{
			ctx:    context.Background(),
			schema: schema,
			req:    &milvuspb.UpsertRequest{FieldsData: upsertData, NumRows: numRows},
			upsertMsg: &msgstream.UpsertMsg{InsertMsg: &msgstream.InsertMsg{
				InsertRequest: &msgpb.InsertRequest{
					FieldsData: upsertData,
					NumRows:    uint64(numRows),
					Version:    msgpb.InsertDataVersion_ColumnBased, // Required, otherwise NRows() returns 0
				},
			}},
			node: &mockUpsertNode{},
		}
		mock := mockey.Mock(retrieveByPKs).Return(mockResult, segcore.StorageCost{}, nil).Build()
		defer mock.UnPatch()
		task.req.PartialUpdate = true
		_, err := task.queryPreExecute(context.Background())
		assert.NoError(t, err)
		return task
	}

	// Step 1a: Empty data, upsert pk1(partial) -> insert, nullable_vec=null
	task1a := runUpsert(createPartialCols([]int64{1}), queryResult(nil))
	assert.Empty(t, task1a.deletePKs.GetIntId().GetData())
	assert.Equal(t, []int64{1}, task1a.insertFieldData[0].GetScalars().GetLongData().GetData())
	assert.Equal(t, []float32{1, 1, 1, 1}, task1a.insertFieldData[1].GetVectors().GetFloatVector().GetData())
	assert.Equal(t, []bool{false}, typeutil.GetFieldDataValidData(task1a.insertFieldData[2]))
	assert.Empty(t, task1a.insertFieldData[2].GetVectors().GetFloatVector().GetData())

	// Step 1b: Empty data, upsert pk2(all) -> insert, nullable_vec=[102,...]
	task1b := runUpsert(createAllCols([]int64{2}), queryResult(nil))
	assert.Empty(t, task1b.deletePKs.GetIntId().GetData())
	assert.Equal(t, []int64{2}, task1b.insertFieldData[0].GetScalars().GetLongData().GetData())
	assert.Equal(t, []float32{2, 2, 2, 2}, task1b.insertFieldData[1].GetVectors().GetFloatVector().GetData())
	assert.Equal(t, []float32{102, 102, 102, 102}, task1b.insertFieldData[2].GetVectors().GetFloatVector().GetData())

	// Step 2a: pk1 exists, upsert pk1(all) -> update, nullable_vec=[101,...] (from upsert)
	task2a := runUpsert(createAllCols([]int64{1}), queryResult([]int64{1}))
	assert.Equal(t, []int64{1}, task2a.deletePKs.GetIntId().GetData())
	assert.Equal(t, []int64{1}, task2a.insertFieldData[0].GetScalars().GetLongData().GetData())
	assert.Equal(t, []float32{1, 1, 1, 1}, task2a.insertFieldData[1].GetVectors().GetFloatVector().GetData())
	assert.Equal(t, []float32{101, 101, 101, 101}, task2a.insertFieldData[2].GetVectors().GetFloatVector().GetData())

	// Step 2b: pk2 exists, upsert pk2(partial) -> update, nullable_vec=[302,...] (from existing)
	task2b := runUpsert(createPartialCols([]int64{2}), queryResult([]int64{2}))
	assert.Equal(t, []int64{2}, task2b.deletePKs.GetIntId().GetData())
	assert.Equal(t, []int64{2}, task2b.insertFieldData[0].GetScalars().GetLongData().GetData())
	assert.Equal(t, []float32{2, 2, 2, 2}, task2b.insertFieldData[1].GetVectors().GetFloatVector().GetData())
	assert.Equal(t, []float32{302, 302, 302, 302}, task2b.insertFieldData[2].GetVectors().GetFloatVector().GetData())

	// Step 3a: Empty data, upsert pk3(partial) -> insert, nullable_vec=null
	task3a := runUpsert(createPartialCols([]int64{3}), queryResult(nil))
	assert.Empty(t, task3a.deletePKs.GetIntId().GetData())
	assert.Equal(t, []int64{3}, task3a.insertFieldData[0].GetScalars().GetLongData().GetData())
	assert.Equal(t, []bool{false}, typeutil.GetFieldDataValidData(task3a.insertFieldData[2]))
	assert.Empty(t, task3a.insertFieldData[2].GetVectors().GetFloatVector().GetData())

	// Step 3b: Empty data, upsert pk4(all) -> insert, nullable_vec=[104,...]
	task3b := runUpsert(createAllCols([]int64{4}), queryResult(nil))
	assert.Empty(t, task3b.deletePKs.GetIntId().GetData())
	assert.Equal(t, []int64{4}, task3b.insertFieldData[0].GetScalars().GetLongData().GetData())
	assert.Equal(t, []float32{104, 104, 104, 104}, task3b.insertFieldData[2].GetVectors().GetFloatVector().GetData())

	// Step 4a: pk3,pk4 exist, upsert pk3,pk4,pk5,pk6(all) -> pk3,pk4 update, pk5,pk6 insert
	task4a := runUpsert(createAllCols([]int64{3, 4, 5, 6}), queryResult([]int64{3, 4}))
	assert.Equal(t, []int64{3, 4}, task4a.deletePKs.GetIntId().GetData())
	assert.Equal(t, []int64{3, 4, 5, 6}, task4a.insertFieldData[0].GetScalars().GetLongData().GetData())
	assert.Equal(t, []float32{3, 3, 3, 3, 4, 4, 4, 4, 5, 5, 5, 5, 6, 6, 6, 6}, task4a.insertFieldData[1].GetVectors().GetFloatVector().GetData())
	assert.Equal(t, []float32{103, 103, 103, 103, 104, 104, 104, 104, 105, 105, 105, 105, 106, 106, 106, 106}, task4a.insertFieldData[2].GetVectors().GetFloatVector().GetData())

	// Step 4b: pk3,pk4 exist, upsert pk3,pk4,pk5,pk6(partial) -> pk3,pk4 update (use existing), pk5,pk6 insert (null)
	task4b := runUpsert(createPartialCols([]int64{3, 4, 5, 6}), queryResult([]int64{3, 4}))
	assert.Equal(t, []int64{3, 4}, task4b.deletePKs.GetIntId().GetData())
	assert.Equal(t, []int64{3, 4, 5, 6}, task4b.insertFieldData[0].GetScalars().GetLongData().GetData())
	// Update rows pk3,pk4: nullable_vec from existing data (ValidData=true)
	// Insert rows pk5,pk6: nullable_vec generated by GenNullableFieldData (null, ValidData=false)
	// ValidData has 4 elements, FloatVector only contains data for ValidData=true rows
	assert.Equal(t, []bool{true, true, false, false}, typeutil.GetFieldDataValidData(task4b.insertFieldData[2]))
	assert.Equal(t, []float32{303, 303, 303, 303, 304, 304, 304, 304}, task4b.insertFieldData[2].GetVectors().GetFloatVector().GetData())
}

func TestUpsertTask_GenNullableFieldData(t *testing.T) {
	upsertIDSize := 5

	t.Run("scalar_types", func(t *testing.T) {
		testCases := []struct {
			name     string
			dataType schemapb.DataType
		}{
			{"Bool", schemapb.DataType_Bool},
			{"Int32", schemapb.DataType_Int32},
			{"Int64", schemapb.DataType_Int64},
			{"Float", schemapb.DataType_Float},
			{"Double", schemapb.DataType_Double},
			{"VarChar", schemapb.DataType_VarChar},
			{"JSON", schemapb.DataType_JSON},
			{"Array", schemapb.DataType_Array},
			{"Timestamptz", schemapb.DataType_Timestamptz},
			{"Geometry", schemapb.DataType_Geometry},
		}

		for _, tc := range testCases {
			t.Run(tc.name, func(t *testing.T) {
				field := &schemapb.FieldSchema{
					FieldID:  100,
					Name:     "test_field",
					DataType: tc.dataType,
					Nullable: true,
				}
				result, err := GenNullableFieldData(field, upsertIDSize)
				assert.NoError(t, err)
				assert.NotNil(t, result)
				assert.Equal(t, field.FieldID, result.FieldId)
				assert.Equal(t, field.Name, result.FieldName)
				assert.Equal(t, tc.dataType, result.Type)
				assert.Equal(t, upsertIDSize, len(typeutil.GetFieldDataValidData(result)))
				// All ValidData should be false (null)
				for _, v := range typeutil.GetFieldDataValidData(result) {
					assert.False(t, v)
				}
			})
		}
	})

	t.Run("vector_types", func(t *testing.T) {
		testCases := []struct {
			name     string
			dataType schemapb.DataType
		}{
			{"FloatVector", schemapb.DataType_FloatVector},
			{"Float16Vector", schemapb.DataType_Float16Vector},
			{"BFloat16Vector", schemapb.DataType_BFloat16Vector},
			{"BinaryVector", schemapb.DataType_BinaryVector},
			{"Int8Vector", schemapb.DataType_Int8Vector},
		}

		for _, tc := range testCases {
			t.Run(tc.name, func(t *testing.T) {
				field := &schemapb.FieldSchema{
					FieldID:    100,
					Name:       "test_vector",
					DataType:   tc.dataType,
					Nullable:   true,
					TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "128"}},
				}
				result, err := GenNullableFieldData(field, upsertIDSize)
				assert.NoError(t, err)
				assert.NotNil(t, result)
				assert.Equal(t, field.FieldID, result.FieldId)
				assert.Equal(t, field.Name, result.FieldName)
				assert.Equal(t, tc.dataType, result.Type)
				assert.Equal(t, upsertIDSize, len(typeutil.GetFieldDataValidData(result)))
				// All ValidData should be false (null)
				for _, v := range typeutil.GetFieldDataValidData(result) {
					assert.False(t, v)
				}
				assert.NotNil(t, result.GetVectors())
			})
		}
	})

	t.Run("sparse_float_vector", func(t *testing.T) {
		field := &schemapb.FieldSchema{
			FieldID:  100,
			Name:     "test_sparse",
			DataType: schemapb.DataType_SparseFloatVector,
			Nullable: true,
		}
		result, err := GenNullableFieldData(field, upsertIDSize)
		assert.NoError(t, err)
		assert.NotNil(t, result)
		assert.Equal(t, upsertIDSize, len(typeutil.GetFieldDataValidData(result)))
		assert.NotNil(t, result.GetVectors().GetSparseFloatVector())
	})

	t.Run("unsupported_type", func(t *testing.T) {
		field := &schemapb.FieldSchema{
			FieldID:  100,
			Name:     "test_unsupported",
			DataType: schemapb.DataType_None,
			Nullable: true,
		}
		result, err := GenNullableFieldData(field, upsertIDSize)
		assert.Error(t, err)
		assert.Nil(t, result)
	})
}

func TestUpsertTask_queryPreExecute_DefaultValueWithValidData(t *testing.T) {
	// Schema with a non-nullable field that has DefaultValue
	schema := mustNewSchemaInfo(&schemapb.CollectionSchema{
		Name: "test_default_value_upsert",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
			{FieldID: 101, Name: "value", DataType: schemapb.DataType_Int32},
			{
				FieldID: 102, Name: "default_col", DataType: schemapb.DataType_VarChar,
				DefaultValue: &schemapb.ValueField{
					Data: &schemapb.ValueField_StringData{StringData: "default_val"},
				},
			},
		},
	})

	// Upsert 3 rows; default_col in compressed format: 2 actual values, row 3 uses default
	upsertData := []*schemapb.FieldData{
		{
			FieldName: "id", FieldId: 100, Type: schemapb.DataType_Int64,
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{1, 2, 3}}}}},
		},
		{
			FieldName: "value", FieldId: 101, Type: schemapb.DataType_Int32,
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: []int32{100, 200, 300}}}}},
		},
		{
			FieldName: "default_col", FieldId: 102, Type: schemapb.DataType_VarChar,
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{ValidData: []bool{true, true, false}, Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: []string{"a", "b"}}}}},
		},
	}

	// Query result: existing records for PKs 1, 2
	mockQueryResult := &milvuspb.QueryResults{
		Status: merr.Success(),
		FieldsData: []*schemapb.FieldData{
			{
				FieldName: "id", FieldId: 100, Type: schemapb.DataType_Int64,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{1, 2}}}}},
			},
			{
				FieldName: "value", FieldId: 101, Type: schemapb.DataType_Int32,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: []int32{10, 20}}}}},
			},
			{
				FieldName: "default_col", FieldId: 102, Type: schemapb.DataType_VarChar,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: []string{"old1", "old2"}}}}},
			},
		},
	}

	task := &UpsertTask{
		ctx:    context.Background(),
		schema: schema,
		req: &milvuspb.UpsertRequest{
			FieldsData: upsertData,
			NumRows:    3,
		},
		upsertMsg: &msgstream.UpsertMsg{
			InsertMsg: &msgstream.InsertMsg{
				InsertRequest: &msgpb.InsertRequest{
					FieldsData: upsertData,
					NumRows:    3,
					Version:    msgpb.InsertDataVersion_ColumnBased,
				},
			},
		},
		node: &mockUpsertNode{},
	}

	mockRetrieve := mockey.Mock(retrieveByPKs).Return(mockQueryResult, segcore.StorageCost{}, nil).Build()
	defer mockRetrieve.UnPatch()

	task.req.PartialUpdate = true

	_, err := task.queryPreExecute(context.Background())
	assert.NoError(t, err)

	// Verify default_col was expanded: "a", "b", "default_val"
	var defaultColField *schemapb.FieldData
	for _, f := range task.insertFieldData {
		if f.GetFieldName() == "default_col" {
			defaultColField = f
			break
		}
	}
	require.NotNil(t, defaultColField)
	assert.Equal(t, []string{"a", "b", "default_val"}, defaultColField.GetScalars().GetStringData().GetData())
	require.Equal(t, []bool{true, true, true}, typeutil.GetFieldDataValidData(defaultColField))
	// Exercise the final insert validation; checking values alone misses a short mask.
	require.NoError(t, fieldvalidator.NewValidateUtil().Validate(task.insertFieldData, schema.SchemaHelper, 3))
	require.Empty(t, typeutil.GetFieldDataValidData(defaultColField))
	require.Equal(t, []string{"a", "b", "default_val"}, defaultColField.GetScalars().GetStringData().GetData())
}

func TestUpsertTask_queryPreExecute_DefaultValueError(t *testing.T) {
	// Schema with a non-nullable field that has DefaultValue
	schema := mustNewSchemaInfo(&schemapb.CollectionSchema{
		Name: "test_default_value_error",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
			{FieldID: 101, Name: "value", DataType: schemapb.DataType_Int32},
			{
				FieldID: 102, Name: "default_col", DataType: schemapb.DataType_VarChar,
				DefaultValue: &schemapb.ValueField{
					Data: &schemapb.ValueField_StringData{StringData: "default_val"},
				},
			},
		},
	})

	// Upsert 3 rows; default_col has ValidData with wrong length (2 instead of 3)
	upsertData := []*schemapb.FieldData{
		{
			FieldName: "id", FieldId: 100, Type: schemapb.DataType_Int64,
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{1, 2, 3}}}}},
		},
		{
			FieldName: "value", FieldId: 101, Type: schemapb.DataType_Int32,
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: []int32{100, 200, 300}}}}},
		},
		{
			// ValidData length (2) doesn't match numRows (3) → FillWithDefaultValue returns error
			FieldName: "default_col", FieldId: 102, Type: schemapb.DataType_VarChar,
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{ValidData: []bool{true, false}, Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: []string{"a"}}}}},
		},
	}

	// Query result: existing records for PKs 1, 2
	mockQueryResult := &milvuspb.QueryResults{
		Status: merr.Success(),
		FieldsData: []*schemapb.FieldData{
			{
				FieldName: "id", FieldId: 100, Type: schemapb.DataType_Int64,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{1, 2}}}}},
			},
			{
				FieldName: "value", FieldId: 101, Type: schemapb.DataType_Int32,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: []int32{10, 20}}}}},
			},
			{
				FieldName: "default_col", FieldId: 102, Type: schemapb.DataType_VarChar,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: []string{"old1", "old2"}}}}},
			},
		},
	}

	task := &UpsertTask{
		ctx:    context.Background(),
		schema: schema,
		req: &milvuspb.UpsertRequest{
			FieldsData: upsertData,
			NumRows:    3,
		},
		upsertMsg: &msgstream.UpsertMsg{
			InsertMsg: &msgstream.InsertMsg{
				InsertRequest: &msgpb.InsertRequest{
					FieldsData: upsertData,
					NumRows:    3,
					Version:    msgpb.InsertDataVersion_ColumnBased,
				},
			},
		},
		node: &mockUpsertNode{},
	}

	mockRetrieve := mockey.Mock(retrieveByPKs).Return(mockQueryResult, segcore.StorageCost{}, nil).Build()
	defer mockRetrieve.UnPatch()

	task.req.PartialUpdate = true

	_, err := task.queryPreExecute(context.Background())
	assert.Error(t, err)
	assert.ErrorIs(t, err, merr.ErrParameterInvalid)
}

func TestUpsertTask_queryPreExecute_DynamicFieldValidData(t *testing.T) {
	// Schema with dynamic field enabled, simulating a collection with id + value + $meta
	schema := mustNewSchemaInfo(&schemapb.CollectionSchema{
		Name:               "test_dynamic_validdata",
		EnableDynamicField: true,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
			{FieldID: 101, Name: "value", DataType: schemapb.DataType_Int32},
			{
				FieldID: 102, Name: common.MetaFieldName, DataType: schemapb.DataType_JSON,
				IsDynamic: true, Nullable: true,
				DefaultValue: &schemapb.ValueField{
					Data: &schemapb.ValueField_StringData{StringData: "{}"},
				},
			},
		},
	})

	t.Run("dynamic field with ValidData merges correctly", func(t *testing.T) {
		// Upsert 3 rows: IDs 1,2 (update), 3 (insert)
		// User provides dynamic field $meta WITHOUT ValidData
		// queryPreExecute will auto-fill ValidData with all-true before merge
		meta1, _ := json.Marshal(map[string]interface{}{"color": "gold"})
		meta2, _ := json.Marshal(map[string]interface{}{"color": "silver"})
		meta3, _ := json.Marshal(map[string]interface{}{"color": "bronze"})

		upsertData := []*schemapb.FieldData{
			{
				FieldName: "id", FieldId: 100, Type: schemapb.DataType_Int64,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{1, 2, 3}}}}},
			},
			{
				FieldName: "value", FieldId: 101, Type: schemapb.DataType_Int32,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: []int32{100, 200, 300}}}}},
			},
			{
				FieldName: common.MetaFieldName, FieldId: 102, Type: schemapb.DataType_JSON, IsDynamic: true,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_JsonData{
					JsonData: &schemapb.JSONArray{Data: [][]byte{meta1, meta2, meta3}},
				}}},
				// No ValidData — queryPreExecute auto-fills with all-true
			},
		}

		// Query result: existing PKs 1, 2
		existMeta1, _ := json.Marshal(map[string]interface{}{"color": "red"})
		existMeta2, _ := json.Marshal(map[string]interface{}{"color": "blue"})
		mockQueryResult := &milvuspb.QueryResults{
			Status: merr.Success(),
			FieldsData: []*schemapb.FieldData{
				{
					FieldName: "id", FieldId: 100, Type: schemapb.DataType_Int64,
					Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{1, 2}}}}},
				},
				{
					FieldName: "value", FieldId: 101, Type: schemapb.DataType_Int32,
					Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: []int32{10, 20}}}}},
				},
				{
					FieldName: common.MetaFieldName, FieldId: 102, Type: schemapb.DataType_JSON, IsDynamic: true,
					Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_JsonData{
						JsonData: &schemapb.JSONArray{Data: [][]byte{existMeta1, existMeta2}},
					}}},
				},
			},
		}

		task := &UpsertTask{
			ctx:    context.Background(),
			schema: schema,
			req: &milvuspb.UpsertRequest{
				FieldsData: upsertData,
				NumRows:    3,
			},
			upsertMsg: &msgstream.UpsertMsg{
				InsertMsg: &msgstream.InsertMsg{
					InsertRequest: &msgpb.InsertRequest{
						FieldsData: upsertData,
						NumRows:    3,
						Version:    msgpb.InsertDataVersion_ColumnBased,
					},
				},
			},
			node: &mockUpsertNode{},
		}

		mockRetrieve := mockey.Mock(retrieveByPKs).Return(mockQueryResult, segcore.StorageCost{}, nil).Build()
		defer mockRetrieve.UnPatch()

		task.req.PartialUpdate = true

		_, err := task.queryPreExecute(context.Background())
		assert.NoError(t, err)

		// Verify merged $meta has 3 entries with correct ValidData length
		var metaField *schemapb.FieldData
		for _, f := range task.insertFieldData {
			if f.GetFieldName() == common.MetaFieldName {
				metaField = f
				break
			}
		}
		assert.NotNil(t, metaField)
		metaData := metaField.GetScalars().GetJsonData().GetData()
		assert.Equal(t, 3, len(metaData), "merged $meta should have 3 rows")
		// ValidData should also have 3 entries (2 from update + 1 from insert)
		assert.Equal(t, 3, len(typeutil.GetFieldDataValidData(metaField)), "ValidData length should match row count")
	})

	t.Run("dynamic field without ValidData is auto-filled by queryPreExecute", func(t *testing.T) {
		// This test verifies the fix: when $meta has NO ValidData (SDK behavior),
		// queryPreExecute auto-fills it with all-true, so merge produces correct length
		meta1, _ := json.Marshal(map[string]interface{}{"color": "gold"})
		meta2, _ := json.Marshal(map[string]interface{}{"color": "silver"})
		meta3, _ := json.Marshal(map[string]interface{}{"color": "bronze"})

		upsertData := []*schemapb.FieldData{
			{
				FieldName: "id", FieldId: 100, Type: schemapb.DataType_Int64,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{1, 2, 3}}}}},
			},
			{
				FieldName: "value", FieldId: 101, Type: schemapb.DataType_Int32,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: []int32{100, 200, 300}}}}},
			},
			{
				FieldName: common.MetaFieldName, FieldId: 102, Type: schemapb.DataType_JSON, IsDynamic: true,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_JsonData{
					JsonData: &schemapb.JSONArray{Data: [][]byte{meta1, meta2, meta3}},
				}}},
				// NO ValidData — queryPreExecute will auto-fill
			},
		}

		existMeta1, _ := json.Marshal(map[string]interface{}{"color": "red"})
		existMeta2, _ := json.Marshal(map[string]interface{}{"color": "blue"})
		mockQueryResult := &milvuspb.QueryResults{
			Status: merr.Success(),
			FieldsData: []*schemapb.FieldData{
				{
					FieldName: "id", FieldId: 100, Type: schemapb.DataType_Int64,
					Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{1, 2}}}}},
				},
				{
					FieldName: "value", FieldId: 101, Type: schemapb.DataType_Int32,
					Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: []int32{10, 20}}}}},
				},
				{
					FieldName: common.MetaFieldName, FieldId: 102, Type: schemapb.DataType_JSON, IsDynamic: true,
					Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_JsonData{
						JsonData: &schemapb.JSONArray{Data: [][]byte{existMeta1, existMeta2}},
					}}},
				},
			},
		}

		task := &UpsertTask{
			ctx:    context.Background(),
			schema: schema,
			req: &milvuspb.UpsertRequest{
				FieldsData: upsertData,
				NumRows:    3,
			},
			upsertMsg: &msgstream.UpsertMsg{
				InsertMsg: &msgstream.InsertMsg{
					InsertRequest: &msgpb.InsertRequest{
						FieldsData: upsertData,
						NumRows:    3,
						Version:    msgpb.InsertDataVersion_ColumnBased,
					},
				},
			},
			node: &mockUpsertNode{},
		}

		mockRetrieve := mockey.Mock(retrieveByPKs).Return(mockQueryResult, segcore.StorageCost{}, nil).Build()
		defer mockRetrieve.UnPatch()

		task.req.PartialUpdate = true

		_, err := task.queryPreExecute(context.Background())
		assert.NoError(t, err)

		// queryPreExecute auto-fills ValidData on $meta, so merge produces correct length 3
		var metaField *schemapb.FieldData
		for _, f := range task.insertFieldData {
			if f.GetFieldName() == common.MetaFieldName {
				metaField = f
				break
			}
		}
		assert.NotNil(t, metaField)
		metaData := metaField.GetScalars().GetJsonData().GetData()
		assert.Equal(t, 3, len(metaData), "merged $meta should have 3 rows")
		validData := typeutil.GetFieldDataValidData(metaField)
		assert.Equal(t, 3, len(validData),
			"queryPreExecute auto-fills ValidData, merge produces correct length 3")
	})

	t.Run("v25 schema (non-nullable $meta) upsert should not fail", func(t *testing.T) {
		// 2.5-style schema: $meta is NOT nullable and has NO default value.
		// After upgrading to 2.6, existing collections retain this schema.
		// queryPreExecute must NOT unconditionally fill ValidData for $meta,
		// because CheckValidData expects len(ValidData)==0 for non-nullable fields.
		v25Schema := mustNewSchemaInfo(&schemapb.CollectionSchema{
			Name:               "test_v25_compat",
			EnableDynamicField: true,
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
				{FieldID: 101, Name: "value", DataType: schemapb.DataType_Int32},
				{
					FieldID: 102, Name: common.MetaFieldName, DataType: schemapb.DataType_JSON,
					IsDynamic: true,
					Nullable:  false, // 2.5 style: NOT nullable
					// No DefaultValue — 2.5 style
				},
			},
		})

		meta1, _ := json.Marshal(map[string]interface{}{"color": "gold"})
		meta2, _ := json.Marshal(map[string]interface{}{"color": "silver"})
		meta3, _ := json.Marshal(map[string]interface{}{"color": "bronze"})

		upsertData := []*schemapb.FieldData{
			{
				FieldName: "id", FieldId: 100, Type: schemapb.DataType_Int64,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{1, 2, 3}}}}},
			},
			{
				FieldName: "value", FieldId: 101, Type: schemapb.DataType_Int32,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: []int32{100, 200, 300}}}}},
			},
			{
				FieldName: common.MetaFieldName, FieldId: 102, Type: schemapb.DataType_JSON, IsDynamic: true,
				Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_JsonData{
					JsonData: &schemapb.JSONArray{Data: [][]byte{meta1, meta2, meta3}},
				}}},
				// No ValidData — SDK behavior
			},
		}

		existMeta1, _ := json.Marshal(map[string]interface{}{"color": "red"})
		existMeta2, _ := json.Marshal(map[string]interface{}{"color": "blue"})
		mockQueryResult := &milvuspb.QueryResults{
			Status: merr.Success(),
			FieldsData: []*schemapb.FieldData{
				{
					FieldName: "id", FieldId: 100, Type: schemapb.DataType_Int64,
					Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{1, 2}}}}},
				},
				{
					FieldName: "value", FieldId: 101, Type: schemapb.DataType_Int32,
					Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: []int32{10, 20}}}}},
				},
				{
					FieldName: common.MetaFieldName, FieldId: 102, Type: schemapb.DataType_JSON, IsDynamic: true,
					Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_JsonData{
						JsonData: &schemapb.JSONArray{Data: [][]byte{existMeta1, existMeta2}},
					}}},
				},
			},
		}

		task := &UpsertTask{
			ctx:    context.Background(),
			schema: v25Schema,
			req: &milvuspb.UpsertRequest{
				FieldsData: upsertData,
				NumRows:    3,
			},
			upsertMsg: &msgstream.UpsertMsg{
				InsertMsg: &msgstream.InsertMsg{
					InsertRequest: &msgpb.InsertRequest{
						FieldsData: upsertData,
						NumRows:    3,
						Version:    msgpb.InsertDataVersion_ColumnBased,
					},
				},
			},
			node: &mockUpsertNode{},
		}

		mockRetrieve := mockey.Mock(retrieveByPKs).Return(mockQueryResult, segcore.StorageCost{}, nil).Build()
		defer mockRetrieve.UnPatch()

		task.req.PartialUpdate = true

		_, err := task.queryPreExecute(context.Background())
		assert.NoError(t, err, "queryPreExecute should not fail for 2.5-style non-nullable $meta")

		var metaField *schemapb.FieldData
		for _, f := range task.insertFieldData {
			if f.GetFieldName() == common.MetaFieldName {
				metaField = f
				break
			}
		}
		assert.NotNil(t, metaField)
		metaData := metaField.GetScalars().GetJsonData().GetData()
		assert.Equal(t, 3, len(metaData), "merged $meta should have 3 rows")
		// For non-nullable $meta, ValidData should remain empty (not auto-filled)
		assert.Empty(t, typeutil.GetFieldDataValidData(metaField),
			"non-nullable $meta should NOT have ValidData auto-filled")
	})
}

func TestRetrieveByPKsStopsBeforeQueryOnPartitionError(t *testing.T) {
	readSchema := mockey.Mock((*UpsertTask).upsertReadSchema).To(func(task *UpsertTask, _ context.Context, _ []string) (*metacache.SchemaInfo, error) {
		return task.schema, nil
	}).Build()
	defer readSchema.UnPatch()
	for _, name := range []string{"invalid_name", "lookup_error"} {
		t.Run(name, func(t *testing.T) {
			task := createTestUpdateTask()
			task.req.PartialUpdate = true
			partName := "_default"
			if name == "invalid_name" {
				partName = "invalid/partition"
			}
			task.upsertMsg = &msgstream.UpsertMsg{DeleteMsg: &msgstream.DeleteMsg{DeleteRequest: &msgpb.DeleteRequest{PartitionName: partName}}}
			expected := merr.WrapErrServiceUnavailable("partition lookup failed")
			patch := mockey.Mock((*metacache.MetaCache).GetPartitionID).Return(int64(0), expected).Build()
			defer patch.UnPatch()
			called := false
			query := mockey.Mock((*mockUpsertNode).query).To(func(*mockUpsertNode, context.Context, *dql.QueryTask, trace.Span) (*milvuspb.QueryResults, segcore.StorageCost, error) {
				called = true
				return nil, segcore.StorageCost{}, expected
			}).Build()
			defer query.UnPatch()
			_, _, err := retrieveByPKs(context.Background(), task, partialUpdateCASIDs([]int64{1}), []string{"*"})
			require.Error(t, err)
			if name == "lookup_error" {
				require.ErrorIs(t, err, expected)
			}
			require.False(t, called)
		})
	}
}

func TestPartialUpdateRetryStrongReadRejectsMissingSnapshot(t *testing.T) {
	readSchema := mockey.Mock((*UpsertTask).upsertReadSchema).To(func(task *UpsertTask, _ context.Context, _ []string) (*metacache.SchemaInfo, error) {
		return task.schema, nil
	}).Build()
	defer readSchema.UnPatch()
	task, _, _ := partialUpdateCASTestTask(t, true, []int64{10}, []int64{10}, nil)
	task.partitionKeyMode = true
	fakeWAL := newPartialUpdateCASTestWAL(t, 9)
	oldWAL := streaming.WAL()
	streaming.SetWALForTest(fakeWAL)
	defer streaming.SetWALForTest(oldWAL)
	preparePartialUpdateCASTestGroups(t, task)
	fakeWAL.term = 10
	task.node.(*mockUpsertNode).tsoAllocator = nil
	query := mockey.Mock((*mockUpsertNode).query).To(func(_ *mockUpsertNode, _ context.Context, qt *dql.QueryTask, _ trace.Span) (*milvuspb.QueryResults, segcore.StorageCost, error) {
		require.Equal(t, commonpb.ConsistencyLevel_Strong, qt.Request().GetConsistencyLevel())
		require.Zero(t, qt.GetMvccTimestamp())
		require.True(t, qt.HasRecordedChannelMvcc())
		for _, meta := range task.partialUpdateCASGroups {
			require.Zero(t, meta.GetReadTs())
			require.EqualValues(t, 10, meta.GetObservedPchannelTerm())
		}
		return &milvuspb.QueryResults{Status: merr.Success()}, segcore.StorageCost{}, nil
	}).Build()
	defer query.UnPatch()
	err := task.preparePartialUpdateRetryAttempt(context.Background())
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	require.ErrorContains(t, err, "query succeeded but read timestamp is missing for candidate write channel")
	require.Zero(t, fakeWAL.appendCalls)
	for _, meta := range task.partialUpdateCASGroups {
		require.Zero(t, meta.GetReadTs())
	}
	for i, field := range task.partialUpdateOriginalFields {
		require.True(t, proto.Equal(field, task.req.FieldsData[i]))
	}
}

func TestPartialUpdateRetryPreparationErrorsDoNotAppend(t *testing.T) {
	for _, stage := range []string{"functions", "terms", "query", "insert", "delete"} {
		t.Run(stage, func(t *testing.T) {
			task, _, _ := partialUpdateCASTestTask(t, true, []int64{10}, []int64{10}, nil)
			task.node.(*mockUpsertNode).tsoAllocator = &mockTsoAllocator{}
			expected := merr.WrapErrServiceUnavailable("preparation unavailable")
			failure := func(name string) error {
				if stage == name {
					return expected
				}
				return nil
			}
			fakeWAL := newPartialUpdateCASTestWAL(t, 9)
			fakeWAL.resolveErr = failure("terms")
			oldWAL := streaming.WAL()
			streaming.SetWALForTest(fakeWAL)
			defer streaming.SetWALForTest(oldWAL)
			gen := mockey.Mock(genFunctionFields).Return(failure("functions")).Build()
			defer gen.UnPatch()
			query := mockey.Mock((*UpsertTask).queryPreExecute).To(func(task *UpsertTask, ctx context.Context) ([]int, error) {
				task.partialState.writeRows = []int{0}
				if err := failure("query"); err != nil {
					return nil, err
				}
				return nil, genFunctionFields(ctx, task.upsertMsg.InsertMsg, task.schema, true)
			}).Build()
			defer query.UnPatch()
			insert := mockey.Mock((*UpsertTask).insertPreExecute).Return(failure("insert")).Build()
			defer insert.UnPatch()
			deletePatch := mockey.Mock((*UpsertTask).deletePreExecute).Return(failure("delete")).Build()
			defer deletePatch.UnPatch()
			require.ErrorIs(t, task.preparePartialUpdateRetryAttempt(context.Background()), expected)
			require.Zero(t, fakeWAL.appendCalls)
			for i, field := range task.partialUpdateOriginalFields {
				require.True(t, proto.Equal(field, task.req.FieldsData[i]))
			}
		})
	}
}

// Rejected request preparation must not reach the new Strong read or publish DML.
func TestUpdateTaskPreExecuteStopsRejectedRequestsBeforeWriting(t *testing.T) {
	metacache.MockWriteSchemaForTest(t)
	for _, stage := range []string{"valid_data", "collection_info", "text_storage", "field_ops", "namespace", "partition_info", "primary_key", "pk_parse", "duplicate_pk", "insert", "delete", "implicit_partial_namespace"} {
		t.Run(stage, func(t *testing.T) {
			task := createTestUpdateTask()
			task.req.PartialUpdate = true
			setPartialUpdateCASTestChannels(task, partialUpdateCASTestVChannels)
			expected := merr.WrapErrServiceUnavailable("preparation dependency unavailable")
			failure := func(name string) error {
				if name == stage {
					return expected
				}
				return nil
			}

			patch := func(target any, values ...any) {
				m := mockey.Mock(target).Return(values...).Build()
				t.Cleanup(func() { m.UnPatch() })
			}
			patch(validateAndNormalizeFieldDataValidData, failure("valid_data"))
			patch((*metacache.MetaCache).GetCollectionID, int64(1001), nil)
			patch((*metacache.MetaCache).GetCollectionInfo, &collectionInfo{Schema: task.schema}, failure("collection_info"))
			patch((*metacache.MetaCache).GetCollectionSchema, task.schema, failure("schema"))
			patch(dql.ValidateTextStorageV3Enabled, failure("text_storage"))
			implicit := stage == "implicit_partial_namespace"
			if implicit {
				task.req.PartialUpdate = false
			}
			patch(resolveFieldPartialUpdateOps, map[string]*fieldPartialUpdatePlan(nil), implicit, failure("field_ops"))
			patch(resolveNamespacePartitionName, "namespace_partition", implicit, failure("namespace"))
			patch(dql.IsPartitionKeyMode, false, failure("partition_mode"))
			if stage == "partition_info" {
				task.req.PartitionName = ""
			}
			patch((*metacache.MetaCache).GetPartitionInfo, &partitionInfo{Name: "_default"}, failure("partition_info"))
			pk, err := typeutil.GetPrimaryFieldSchema(task.schema.CollectionSchema)
			require.NoError(t, err)
			patch(typeutil.GetPrimaryFieldSchema, pk, failure("primary_key"))
			patch(CheckDuplicatePkExist, stage == "duplicate_pk", failure("pk_parse"))
			patch(genFunctionFields, failure("functions"))
			fakeWAL := newPartialUpdateCASTestWAL(t, 9)
			oldWAL := streaming.WAL()
			streaming.SetWALForTest(fakeWAL)
			t.Cleanup(func() { streaming.SetWALForTest(oldWAL) })
			queryCalls := 0
			query := mockey.Mock((*UpsertTask).queryPreExecute).To(func(task *UpsertTask, _ context.Context) ([]int, error) {
				queryCalls++
				task.partialState.writeRows = append([]int(nil), task.partialState.rows...)
				task.insertFieldData = task.req.FieldsData
				return nil, nil
			}).Build()
			t.Cleanup(func() { query.UnPatch() })
			patch((*UpsertTask).insertPreExecute, failure("insert"))
			patch((*UpsertTask).deletePreExecute, failure("delete"))
			err = task.PreExecute(context.Background())
			if implicit {
				require.NoError(t, err)
				require.True(t, task.req.GetPartialUpdate())
				require.Equal(t, "namespace_partition", task.req.GetPartitionName())
			} else {
				require.Error(t, err)
			}
			if implicit || stage == "insert" || stage == "delete" {
				require.Equal(t, 1, queryCalls)
			} else {
				require.Zero(t, queryCalls)
			}
			require.Zero(t, fakeWAL.appendCalls)
		})
	}
}

func TestConditionalUpsertSelectAndReturnOriginalIndexes(t *testing.T) {
	for _, op := range []milvuspb.WriteCondition_Op{milvuspb.WriteCondition_GT, milvuspb.WriteCondition_GTE} {
		t.Run(op.String(), func(t *testing.T) {
			task := createTestUpdateTask()
			task.result = &milvuspb.MutationResult{}
			task.schema, _ = newSchemaInfo(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}, {FieldID: 101, Name: "version", DataType: schemapb.DataType_Int64}}})
			version := func(values []int64) *schemapb.FieldData {
				return &schemapb.FieldData{FieldId: 101, FieldName: "version", Type: schemapb.DataType_Int64, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: values}}}}}
			}
			task.req = &milvuspb.UpsertRequest{NumRows: 3, WriteCondition: &milvuspb.WriteCondition{Field: "version", Op: op}}
			task.initPartialState()
			task.upsertMsg = &msgstream.UpsertMsg{InsertMsg: &msgstream.InsertMsg{InsertRequest: &msgpb.InsertRequest{FieldsData: []*schemapb.FieldData{version([]int64{12, 20, 1})}}}}
			updates, inserts, err := task.selectConditionalRows(partialUpdateCASIDs([]int64{42, 43, 44}), partialUpdateCASIDs([]int64{43, 42}), []*schemapb.FieldData{version([]int64{25, 11})}, []int{0, 1}, []int{2})
			require.NoError(t, err)
			require.Equal(t, []int{0}, updates)
			require.Equal(t, []int{2}, inserts)
			require.Equal(t, []int{0, 2}, task.partialState.writeRows)
			require.Equal(t, []int64{42}, task.deletePKs.GetIntId().Data)
			task.partialState.written = map[int]any{2: int64(44), 0: int64(42)}
			task.partialState.insertCount = 2
			task.partialState.deleteCount = 1
			task.partialState.timestamp = 500
			task.publishPartialResult()
			require.Equal(t, []uint32{0, 2}, task.result.SuccIndex)
			require.Equal(t, []int64{42, 44}, task.result.IDs.GetIntId().Data)
			require.EqualValues(t, 2, task.result.UpsertCnt)
			require.EqualValues(t, 500, task.result.Timestamp)
		})
	}
}

func TestConditionalUpsertIntegerNullableAndExpanded(t *testing.T) {
	field := &schemapb.FieldData{Type: schemapb.DataType_Int64, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{-9223372036854775808, 0, 9223372036854775807}}}}}}
	typeutil.SetFieldDataValidData(field, []bool{true, false, true})
	value, valid, err := conditionInt(field, 0)
	require.NoError(t, err)
	require.True(t, valid)
	require.EqualValues(t, -9223372036854775808, value)
	_, valid, err = conditionInt(field, 1)
	require.NoError(t, err)
	require.False(t, valid)
	value, valid, err = conditionInt(field, 2)
	require.NoError(t, err)
	require.True(t, valid)
	require.EqualValues(t, 9223372036854775807, value)
	_, _, err = conditionInt(nil, 0)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	field.GetScalars().GetLongData().Data = []int64{1, 3}
	for _, row := range []int{0, 1, 2} {
		_, _, err := conditionInt(field, row)
		require.ErrorIs(t, err, merr.ErrServiceInternal)
	}
}

func TestConditionalUpsertMissingPolicy(t *testing.T) {
	for _, policy := range []milvuspb.WriteCondition_MissingRowPolicy{milvuspb.WriteCondition_SKIP_IF_MISSING, milvuspb.WriteCondition_ERROR_IF_MISSING} {
		task := createTestUpdateTask()
		task.req = &milvuspb.UpsertRequest{NumRows: 1, WriteCondition: &milvuspb.WriteCondition{Field: "version", Op: milvuspb.WriteCondition_GT, OnMissing: policy}}
		task.initPartialState()
		version := &schemapb.FieldData{FieldName: "version", Type: schemapb.DataType_Int64, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{1}}}}}}
		task.upsertMsg = &msgstream.UpsertMsg{InsertMsg: &msgstream.InsertMsg{InsertRequest: &msgpb.InsertRequest{FieldsData: []*schemapb.FieldData{version}}}}
		_, inserts, err := task.selectConditionalRows(partialUpdateCASIDs([]int64{42}), partialUpdateCASIDs(nil), nil, nil, []int{0})
		if policy == milvuspb.WriteCondition_ERROR_IF_MISSING {
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			require.Contains(t, err.Error(), "42")
		} else {
			require.NoError(t, err)
			require.Empty(t, inserts)
			require.Empty(t, task.partialState.writeRows)
		}
	}
}

func initPreparedPartialTestState(t *testing.T, task *UpsertTask) {
	t.Helper()
	if !task.req.GetPartialUpdate() {
		return
	}
	task.initPartialState()
	pk, _ := typeutil.GetPrimaryFieldSchema(task.schema.CollectionSchema)
	field, _ := typeutil.GetPrimaryFieldData(task.req.FieldsData, pk)
	originals, _ := parsePrimaryFieldData2IDs(field)
	for offset := 0; offset < typeutil.GetSizeOfIDs(task.result.IDs); offset++ {
		destination := typeutil.GetPK(task.result.IDs, int64(offset))
		sourceRow := offset
		for row := 0; row < typeutil.GetSizeOfIDs(originals); row++ {
			if typeutil.GetPK(originals, int64(row)) == destination {
				sourceRow = row
				break
			}
		}
		task.partialState.writeRows = append(task.partialState.writeRows, sourceRow)
		task.partialState.resultOrder = append(task.partialState.resultOrder, sourceRow)
	}
	task.partialState.retryRows = append([]int(nil), task.partialState.rows...)
	// Tests that mock packing must also supply its row-to-channel snapshot.
	channels, err := task.chMgr.GetVChannels(task.collectionID)
	require.NoError(t, err)
	indexes, err := task.partialUpdateCASChannelIndexes(task.result.IDs, channels)
	require.NoError(t, err)
	for _, index := range indexes {
		task.partialState.writeChannels = append(task.partialState.writeChannels, channels[index])
	}
}

func TestConditionalUpsertValidationDoesNotOverrideCASDisable(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	casKey := params.StreamingCfg.PartialUpdateEnableCAS.Key
	casOld := params.StreamingCfg.PartialUpdateEnableCAS.GetValue()
	require.NoError(t, params.Save(casKey, "false"))
	defer params.Save(casKey, casOld)
	task := createTestUpdateTask()
	task.schema, _ = newSchemaInfo(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}, {FieldID: 101, Name: "version", DataType: schemapb.DataType_Int64}}})
	task.req = &milvuspb.UpsertRequest{FieldsData: []*schemapb.FieldData{{FieldName: "version"}}, WriteCondition: &milvuspb.WriteCondition{Field: "version", Op: milvuspb.WriteCondition_GT}}
	require.NoError(t, task.validateWriteCondition())
	require.True(t, task.req.PartialUpdate)
	task.req.WriteCondition.Op = milvuspb.WriteCondition_OP_UNSPECIFIED
	require.ErrorIs(t, task.validateWriteCondition(), merr.ErrParameterInvalid)
	task.req.WriteCondition.Op = milvuspb.WriteCondition_GTE
	task.req.FieldOps = []*schemapb.FieldPartialUpdateOp{{FieldName: "tags", Op: schemapb.FieldPartialUpdateOp_ARRAY_APPEND}}
	require.ErrorIs(t, task.validateWriteCondition(), merr.ErrParameterInvalid)
}

func TestPartialUpsertFreezesSuccessfulChannels(t *testing.T) {
	var pks []int64
	var successful uint32
	for pk := int64(1); len(pks) < 2; pk++ {
		channels, err := typeutil.HashPK2Channels(partialUpdateCASIDs([]int64{pk}), partialUpdateCASTestVChannels)
		require.NoError(t, err)
		if len(pks) == 0 {
			pks = append(pks, pk)
			successful = channels[0]
		} else if channels[0] != successful {
			pks = append(pks, pk)
		}
	}
	task, _, _ := partialUpdateCASTestTask(t, true, pks, pks, pks)
	task.EnableWriteUsage()
	task.writeBytes = 26
	firstChannel := partialUpdateCASTestVChannels[successful]
	var secondChannel string
	channels, err := typeutil.HashPK2Channels(partialUpdateCASIDs(pks), partialUpdateCASTestVChannels)
	require.NoError(t, err)
	secondChannel = partialUpdateCASTestVChannels[channels[1]]
	var messages []streamingmessage.MutableMessage
	for _, channel := range []string{firstChannel, secondChannel} {
		msg, err := streamingmessage.NewInsertMessageBuilderV1().WithVChannel(channel).WithHeader(&messagespb.InsertMessageHeader{}).WithBody(&msgpb.InsertRequest{}).BuildMutable()
		require.NoError(t, err)
		messages = append(messages, msg)
	}
	resp := streaming.AppendResponses{Responses: []streaming.AppendResponse{{AppendResult: &streamingtypes.AppendResult{TimeTick: 100}}, {Error: streamingstatus.NewPartialUpdateRetryable("conflict")}}}
	require.NoError(t, task.recordPartialAppend(messages, resp))
	require.Equal(t, map[int]any{0: pks[0]}, task.partialState.written)
	require.Equal(t, []int{1}, task.partialState.retryRows)
	require.EqualValues(t, 1, task.partialState.insertCount)
	require.EqualValues(t, 26+8, task.WriteBytes())
	task.partialState.rows = []int{1}
	task.partialState.writeRows = []int{0}
	task.partialState.writeChannels = []string{secondChannel}
	task.result.IDs = partialUpdateCASIDs(pks[1:])
	require.NoError(t, task.recordPartialAppend(messages[1:], streaming.AppendResponses{Responses: []streaming.AppendResponse{{AppendResult: &streamingtypes.AppendResult{TimeTick: 200}}}}))
	task.publishPartialResult()
	require.Equal(t, pks, task.result.IDs.GetIntId().Data)
	require.EqualValues(t, 2, task.result.UpsertCnt)
	require.EqualValues(t, 200, task.result.Timestamp)
	require.EqualValues(t, 26+16, task.WriteBytes())
}

func TestConditionalUpsertAllMissingWithEmptyQueryColumns(t *testing.T) {
	task := partialUpdateAutoIDInsertTestTask(t, false)
	task.schema.Fields[0].AutoID = false
	task.req.WriteCondition = &milvuspb.WriteCondition{Field: task.schema.Fields[1].GetName(), Op: milvuspb.WriteCondition_GT}
	for _, field := range task.req.FieldsData {
		field.FieldId = 0
	}
	task.partialUpdateOriginalFields = cloneFieldDataList(task.req.FieldsData)
	wal := newPartialUpdateCASTestWAL(t, 9)
	old := streaming.WAL()
	streaming.SetWALForTest(wal)
	defer streaming.SetWALForTest(old)
	read := mockey.Mock(retrieveByPKs).To(func(_ context.Context, task *UpsertTask, _ *schemapb.IDs, _ []string) (*milvuspb.QueryResults, segcore.StorageCost, error) {
		for _, proof := range task.partialUpdateCASGroups {
			proof.ReadTs = 1000
		}
		result := &milvuspb.QueryResults{Status: merr.Success()}
		for _, field := range task.schema.Fields {
			emptyField, err := typeutil.GenEmptyFieldData(field)
			require.NoError(t, err)
			result.FieldsData = append(result.FieldsData, emptyField)
		}
		return result, segcore.StorageCost{}, nil
	}).Build()
	defer read.UnPatch()
	require.NoError(t, task.prepareUpsert(context.Background()))
	require.Len(t, task.insertFieldData, 2)
	for index, field := range task.insertFieldData {
		require.Equal(t, task.schema.Fields[index].GetFieldID(), field.GetFieldId())
	}
	require.EqualValues(t, 2, task.upsertMsg.InsertMsg.NumRows)
	require.Empty(t, task.deletePKs.GetIntId().GetData())
}

func TestPartialUpsertPublicErrorsDoNotRecoverCASRetry(t *testing.T) {
	cas := streamingstatus.NewPartialUpdateRetryable("conflict")
	require.True(t, isPartialUpdateCASRetry(cas))
	require.False(t, isPartialUpdateCASRetry(nil))
	for _, projected := range []error{merr.WrapErrCollectionPartialUpdateConflictErr(cas, "relative conflict"), conditionalExecutionError(cas)} {
		require.False(t, isPartialUpdateCASRetry(projected))
		require.Equal(t, projected, unwrapStreamingMutationError(streaming.AppendResponses{Responses: []streaming.AppendResponse{{Error: projected}}}, nil))
	}
}

func TestConditionalUpsertComparisonSnapshotCases(t *testing.T) {
	for _, tc := range []struct {
		name                               string
		op                                 milvuspb.WriteCondition_Op
		old, new                           int64
		oldNull, newNull, written, invalid bool
	}{
		{name: "strict equal skip", op: milvuspb.WriteCondition_GT, old: 12, new: 12},
		{name: "inclusive equal write", op: milvuspb.WriteCondition_GTE, old: 12, new: 12, written: true},
		{name: "older skip", op: milvuspb.WriteCondition_GT, old: 12, new: 11},
		{name: "newer write", op: milvuspb.WriteCondition_GT, old: 12, new: 13, written: true},
		{name: "old null accepts negative", op: milvuspb.WriteCondition_GT, new: -1, oldNull: true, written: true},
		{name: "new null rejected even if stale", op: milvuspb.WriteCondition_GT, old: 12, newNull: true, invalid: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			task := createTestUpdateTask()
			task.req = &milvuspb.UpsertRequest{NumRows: 1, WriteCondition: &milvuspb.WriteCondition{Field: "version", Op: tc.op}}
			task.initPartialState()
			makeVersion := func(value int64, valid bool) *schemapb.FieldData {
				field := &schemapb.FieldData{FieldName: "version", Type: schemapb.DataType_Int64, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{value}}}}}}
				typeutil.SetFieldDataValidData(field, []bool{valid})
				return field
			}
			task.upsertMsg = &msgstream.UpsertMsg{InsertMsg: &msgstream.InsertMsg{InsertRequest: &msgpb.InsertRequest{FieldsData: []*schemapb.FieldData{makeVersion(tc.new, !tc.newNull)}}}}
			task.partialUpdateCASGroups = map[string]*messagespb.PartialUpdateCAS{"a": {ReadTs: 500}, "b": {ReadTs: 600}}
			updates, _, err := task.selectConditionalRows(partialUpdateCASIDs([]int64{42}), partialUpdateCASIDs([]int64{42}), []*schemapb.FieldData{makeVersion(tc.old, !tc.oldNull)}, []int{0}, nil)
			if tc.invalid {
				require.ErrorIs(t, err, merr.ErrParameterInvalid)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.written, len(updates) == 1)
			require.EqualValues(t, 600, task.partialState.timestamp)
		})
	}
}

func TestPartialUpsertGatherPreservesNullableRepresentations(t *testing.T) {
	schema, err := newSchemaInfo(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "version", DataType: schemapb.DataType_Int64, Nullable: true},
		{FieldID: 102, Name: "vector", DataType: schemapb.DataType_FloatVector, Nullable: true},
	}})
	require.NoError(t, err)
	scalar := &schemapb.FieldData{FieldId: 101, FieldName: "version", Type: schemapb.DataType_Int64, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{5, 9}}}}}}
	vector := &schemapb.FieldData{FieldId: 102, FieldName: "vector", Type: schemapb.DataType_FloatVector, Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{Dim: 2, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: []float32{1, 2, 3, 4}}}}}}
	typeutil.SetFieldDataValidData(scalar, []bool{true, false, true})
	typeutil.SetFieldDataValidData(vector, []bool{true, false, true})
	fields := selectPartialFields([]*schemapb.FieldData{scalar, vector}, []int{1, 2})
	require.Equal(t, []int64{9}, fields[0].GetScalars().GetLongData().GetData())
	require.Equal(t, []bool{false, true}, typeutil.GetFieldDataValidData(fields[0]))
	require.Equal(t, []float32{3, 4}, fields[1].GetVectors().GetFloatVector().GetData())
	require.Equal(t, []bool{false, true}, typeutil.GetFieldDataValidData(fields[1]))
	require.NoError(t, fieldvalidator.FillWithNullValue(fields[0], schema.Fields[1], 2))
	require.Equal(t, []int64{0, 9}, fields[0].GetScalars().GetLongData().GetData())
	require.Equal(t, []int64{5, 9}, scalar.GetScalars().GetLongData().GetData(), "gather must not expand its source")
}

func TestConditionalUpsertValidationOptions(t *testing.T) {
	paramtable.Init()
	for _, tc := range []struct {
		name         string
		field        *schemapb.FieldSchema
		condition    *milvuspb.WriteCondition
		requestField string
		ops          []*schemapb.FieldPartialUpdateOp
		valid        bool
	}{
		{name: "absent condition", valid: true},
		{name: "unknown field", condition: &milvuspb.WriteCondition{Field: "unknown", Op: milvuspb.WriteCondition_GT}},
		{name: "missing input column", condition: &milvuspb.WriteCondition{Field: "version", Op: milvuspb.WriteCondition_GT}, requestField: "other"},
		{name: "unknown missing policy", condition: &milvuspb.WriteCondition{Field: "version", Op: milvuspb.WriteCondition_GT, OnMissing: 99}},
		{name: "float version", field: &schemapb.FieldSchema{FieldID: 101, Name: "version", DataType: schemapb.DataType_Float}, condition: &milvuspb.WriteCondition{Field: "version", Op: milvuspb.WriteCondition_GT}},
		{name: "primary key version", condition: &milvuspb.WriteCondition{Field: "id", Op: milvuspb.WriteCondition_GT}, requestField: "id"},
		{name: "partition version", field: &schemapb.FieldSchema{FieldID: 101, Name: "version", DataType: schemapb.DataType_Int64, IsPartitionKey: true}, condition: &milvuspb.WriteCondition{Field: "version", Op: milvuspb.WriteCondition_GT}},
		{name: "cluster version", field: &schemapb.FieldSchema{FieldID: 101, Name: "version", DataType: schemapb.DataType_Int64, IsClusteringKey: true}, condition: &milvuspb.WriteCondition{Field: "version", Op: milvuspb.WriteCondition_GT}},
		{name: "replace allowed", condition: &milvuspb.WriteCondition{Field: "version", Op: milvuspb.WriteCondition_GT}, ops: []*schemapb.FieldPartialUpdateOp{{FieldName: "version", Op: schemapb.FieldPartialUpdateOp_REPLACE}}, valid: true},
		{name: "version cannot be relative", condition: &milvuspb.WriteCondition{Field: "version", Op: milvuspb.WriteCondition_GT}, ops: []*schemapb.FieldPartialUpdateOp{{FieldName: "version", Op: schemapb.FieldPartialUpdateOp_ARRAY_APPEND}}},
		{name: "gt permits other relative field", condition: &milvuspb.WriteCondition{Field: "version", Op: milvuspb.WriteCondition_GT}, ops: []*schemapb.FieldPartialUpdateOp{{FieldName: "tags", Op: schemapb.FieldPartialUpdateOp_ARRAY_APPEND}}, valid: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			field := tc.field
			if field == nil {
				field = &schemapb.FieldSchema{FieldID: 101, Name: "version", DataType: schemapb.DataType_Int64}
			}
			task := createTestUpdateTask()
			task.schema, _ = newSchemaInfo(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}, field}})
			requestField := tc.requestField
			if requestField == "" {
				requestField = "version"
			}
			task.req = &milvuspb.UpsertRequest{WriteCondition: tc.condition, FieldOps: tc.ops, FieldsData: []*schemapb.FieldData{{FieldName: requestField}}}
			err := task.validateWriteCondition()
			if tc.valid {
				require.NoError(t, err)
				require.Equal(t, tc.condition != nil, task.req.GetPartialUpdate())
			} else {
				require.ErrorIs(t, err, merr.ErrParameterInvalid)
			}
		})
	}
}

func TestPartialUpsertWALErrorProjection(t *testing.T) {
	for _, conditional := range []bool{false, true} {
		for _, tc := range []struct {
			name      string
			cause     error
			code      int32
			retriable bool
		}{
			{"schema", streamingstatus.NewSchemaVersionMismatch("schema changed"), 109, false},
			{"timeout", context.DeadlineExceeded, merr.TimeoutCode, false},
			{"rate", merr.ErrServiceRateLimit, 8, true},
			{"unavailable", merr.ErrServiceUnavailable, 2, true},
		} {
			t.Run(fmt.Sprintf("conditional=%t/%s", conditional, tc.name), func(t *testing.T) {
				task, _, _ := partialUpdateCASTestTask(t, true, []int64{10}, []int64{10}, nil)
				task.req.FieldOps = nil
				if conditional {
					task.req.WriteCondition = &milvuspb.WriteCondition{Field: "version", Op: milvuspb.WriteCondition_GT}
				}
				wal := newPartialUpdateCASTestWAL(t, 9)
				old := streaming.WAL()
				streaming.SetWALForTest(wal)
				defer streaming.SetWALForTest(old)
				preparePartialUpdateCASTestGroups(t, task)
				inserts, _ := buildPartialUpdateCASTestMessages(t, task.collectionID, partialUpdateCASTestVChannels, []int64{10}, nil, task.partialUpdateCASGroups)
				pack := mockey.Mock((*UpsertTask).packInsertMessage).Return(inserts, nil).Build()
				defer pack.UnPatch()
				deletePack := mockey.Mock((*UpsertTask).packDeleteMessage).Return(nil, nil).Build()
				defer deletePack.UnPatch()
				invalidations := 0
				if tc.name == "schema" {
					invalidate := mockey.Mock((*metacache.MetaCache).RemoveCollectionsByID).To(func(_ *metacache.MetaCache, _ context.Context, collectionID int64) []string {
						require.Equal(t, task.collectionID, collectionID)
						invalidations++
						return nil
					}).Build()
					defer invalidate.UnPatch()
					channels := task.chMgr
					task.chMgr = channelmgr.NewChannelsMgr(func(collectionID typeutil.UniqueID) (channelmgr.ChannelInfo, error) {
						require.Zero(t, invalidations, "append accounting must precede cache invalidation")
						vchannels, err := channels.GetVChannels(collectionID)
						require.NoError(t, err)
						pchannels, err := channels.GetChannels(collectionID)
						require.NoError(t, err)
						return channelmgr.ChannelInfo{VChans: vchannels, PChans: pchannels}, nil
					})
				}
				wal.appendHook = func(_ context.Context, messages ...streamingmessage.MutableMessage) streaming.AppendResponses {
					require.True(t, task.partialState.appendAttempted, "mark the WAL attempt before calling AppendMessages")
					responses := streamingtypes.NewAppendResponseN(len(messages))
					responses.FillAllError(tc.cause)
					return responses
				}
				err := task.Execute(context.Background())
				require.Error(t, err)
				if tc.name == "schema" {
					require.Equal(t, 1, invalidations)
				}
				result := merr.Status(err)
				if conditional {
					require.ErrorIs(t, err, merr.ErrCollectionConditionalUpsertExecution)
					require.EqualValues(t, 112, result.GetCode())
					require.False(t, result.GetRetriable())
					require.Equal(t, commonpb.ErrorCode_UnexpectedError, result.GetErrorCode())
					require.Equal(t, merr.SystemError, merr.GetErrorType(err))
					require.NotEqual(t, "true", result.GetExtraInfo()[merr.InputErrorFlagKey])
				} else {
					require.Equal(t, tc.code, result.GetCode())
					require.Equal(t, tc.retriable, result.GetRetriable())
					if tc.name == "schema" {
						require.Equal(t, commonpb.ErrorCode_SchemaMismatch, result.GetErrorCode())
					}
					if tc.name == "rate" {
						require.Equal(t, commonpb.ErrorCode_RateLimit, result.GetErrorCode())
					}
				}
				require.False(t, isPartialUpdateCASRetry(err))
				require.Equal(t, 1, wal.appendCalls)
				require.Empty(t, task.partialState.written)
			})
		}
	}
}

func TestConditionalUpsertMalformedVersionSnapshots(t *testing.T) {
	version := func(kind schemapb.DataType, values []int32, valid []bool) *schemapb.FieldData {
		f := &schemapb.FieldData{FieldName: "version", Type: kind, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: values}}}}}
		typeutil.SetFieldDataValidData(f, valid)
		return f
	}
	for _, tc := range []struct {
		f   *schemapb.FieldData
		row int
	}{
		{version(schemapb.DataType_Int32, []int32{1}, []bool{true}), 1},
		{version(schemapb.DataType_Int64, nil, nil), 0},
		{version(schemapb.DataType_Int32, nil, nil), 0},
		{version(schemapb.DataType_Int32, []int32{1, 3}, []bool{true, false, true}), 0},
		{version(schemapb.DataType_Int32, []int32{1, 3}, []bool{true, false, true}), 1},
		{version(schemapb.DataType_Int32, []int32{1, 3}, []bool{true, false, true}), 2},
		{version(schemapb.DataType_Int32, []int32{1, 0, 3, 4}, []bool{true, false, true}), 0},
	} {
		_, _, err := conditionInt(tc.f, tc.row)
		require.ErrorIs(t, err, merr.ErrServiceInternal)
	}
	for _, kind := range []schemapb.DataType{schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32} {
		f := version(kind, []int32{-7, 0, 9}, []bool{true, false, true})
		v, valid, err := conditionInt(f, 2)
		require.NoError(t, err)
		require.True(t, valid)
		require.EqualValues(t, 9, v)
	}
	for _, kind := range []schemapb.DataType{
		schemapb.DataType_None, schemapb.DataType_Float, schemapb.DataType_Double,
		schemapb.DataType_VarChar, schemapb.DataType_Timestamptz, schemapb.DataType(9999),
	} {
		_, _, err := conditionInt(version(kind, []int32{1}, nil), 0)
		require.ErrorIs(t, err, merr.ErrServiceInternal)
		require.ErrorContains(t, err, "unsupported write_condition version field type")
	}
	for _, scenario := range []string{"incoming_missing", "duplicate_snapshot", "stored_missing"} {
		t.Run(scenario, func(t *testing.T) {
			task := createTestUpdateTask()
			task.req = &milvuspb.UpsertRequest{NumRows: 1, WriteCondition: &milvuspb.WriteCondition{Field: "version", Op: milvuspb.WriteCondition_GT}}
			task.initPartialState()
			fields := []*schemapb.FieldData{version(schemapb.DataType_Int32, []int32{2}, nil)}
			if scenario == "incoming_missing" {
				fields = nil
			}
			task.upsertMsg = &msgstream.UpsertMsg{InsertMsg: &msgstream.InsertMsg{InsertRequest: &msgpb.InsertRequest{FieldsData: fields}}}
			oldIDs := partialUpdateCASIDs([]int64{1})
			stored := []*schemapb.FieldData{version(schemapb.DataType_Int32, []int32{1}, nil)}
			if scenario == "duplicate_snapshot" {
				oldIDs = partialUpdateCASIDs([]int64{1, 1})
			}
			if scenario == "stored_missing" {
				stored = nil
			}
			_, _, err := task.selectConditionalRows(partialUpdateCASIDs([]int64{1}), oldIDs, stored, []int{0}, nil)
			require.ErrorIs(t, err, merr.ErrServiceInternal)
		})
	}
	err := conditionalExecutionError(merr.ErrServiceUnavailable)
	require.Equal(t, err, conditionalExecutionError(err))
	task := createTestUpdateTask()
	task.partialUpdateAllocatedIDs = map[int]int64{2: 100}
	require.Equal(t, task.partialUpdateAllocatedIDs, task.attemptAllocatedIDs())
}

func TestPartialUpsertAppendRejectsIncompleteEvidence(t *testing.T) {
	for _, scenario := range []string{"count", "commit_result", "ids", "channels", "missing_channel"} {
		t.Run(scenario, func(t *testing.T) {
			task, _, _ := partialUpdateCASTestTask(t, true, []int64{1}, []int64{1}, []int64{1})
			msg, err := streamingmessage.NewInsertMessageBuilderV1().WithVChannel("unrelated").WithHeader(&messagespb.InsertMessageHeader{}).WithBody(&msgpb.InsertRequest{}).BuildMutable()
			require.NoError(t, err)
			responses := streaming.AppendResponses{Responses: []streaming.AppendResponse{{AppendResult: &streamingtypes.AppendResult{TimeTick: 100}}}}
			switch scenario {
			case "count":
				responses.Responses = nil
			case "commit_result":
				responses.Responses[0].AppendResult = nil
			case "ids":
				task.result.IDs = &schemapb.IDs{}
			case "channels":
				task.partialState.writeChannels = nil
			}
			err = task.recordPartialAppend([]streamingmessage.MutableMessage{msg}, responses)
			require.ErrorIs(t, err, merr.ErrServiceInternal)
			status := merr.Status(err)
			require.EqualValues(t, 5, status.GetCode())
			require.False(t, status.GetRetriable())
			require.Equal(t, commonpb.ErrorCode_UnexpectedError, status.GetErrorCode())
			require.Equal(t, merr.SystemError, merr.GetErrorType(err))
			require.False(t, task.partialState.appendAttempted, "accounting must not own the submission phase")
			require.Empty(t, task.partialState.written)
		})
	}
}

func TestPartialUpsertPublishStringIDs(t *testing.T) {
	task := createTestUpdateTask()
	task.result = &milvuspb.MutationResult{}
	task.schema, _ = newSchemaInfo(&schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "id", DataType: schemapb.DataType_VarChar, IsPrimaryKey: true}}})
	task.req = &milvuspb.UpsertRequest{NumRows: 2, WriteCondition: &milvuspb.WriteCondition{Op: milvuspb.WriteCondition_GT}}
	task.initPartialState()
	task.partialState.written[1] = "accepted"
	task.publishPartialResult()
	require.Equal(t, []string{"accepted"}, task.result.IDs.GetStrId().GetData())
	require.Equal(t, []uint32{1}, task.result.SuccIndex)
}

func TestPartialUpsertGatherStructRetryRows(t *testing.T) {
	schema := mustNewSchemaInfo(&schemapb.CollectionSchema{
		Fields:            []*schemapb.FieldSchema{{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}},
		StructArrayFields: []*schemapb.StructArrayFieldSchema{{FieldID: 200, Name: "profile", Nullable: true, Fields: []*schemapb.FieldSchema{{FieldID: 201, Name: "profile[age]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int32, Nullable: true}}}},
	})
	makeField := func(name string) *schemapb.FieldData {
		sub := &schemapb.FieldData{FieldId: 201, FieldName: name, Type: schemapb.DataType_Array, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_ArrayData{ArrayData: &schemapb.ArrayArray{ElementType: schemapb.DataType_Int32, Data: []*schemapb.ScalarField{{Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: []int32{42}}}}}}}}}}
		typeutil.SetFieldDataValidData(sub, []bool{true, false})
		f := &schemapb.FieldData{FieldId: 200, FieldName: "profile", Type: schemapb.DataType_ArrayOfStruct, Field: &schemapb.FieldData_StructArrays{StructArrays: &schemapb.StructArrayField{Fields: []*schemapb.FieldData{sub}}}}
		typeutil.SetFieldDataValidData(f, []bool{true, false})
		return f
	}
	fields := selectPartialFields([]*schemapb.FieldData{makeField("age")}, []int{1, 0})
	require.Empty(t, typeutil.GetFieldDataValidData(fields[0]))
	require.Equal(t, []bool{false, true}, typeutil.GetFieldDataValidData(fields[0].GetStructArrays().Fields[0]))
	require.Len(t, fields[0].GetStructArrays().Fields[0].GetScalars().GetArrayData().Data, 1)
	require.NoError(t, validateWholeStructFieldDataForPartialUpdate(schema.SchemaHelper, schema.StructArrayFields[0], fields[0], 2))
}

// Exercise real rebuild, merge, validation and packing after one channel commits.
func TestPartialUpsertSubsetRetryPreservesNullablePayloads(t *testing.T) {
	for _, conditional := range []bool{false, true} {
		for _, kind := range []string{"nullable", "nullable_default", "default", "struct_scalar", "struct_vector"} {
			for _, allNull := range []bool{false, true} {
				t.Run(fmt.Sprintf("conditional=%t/%s/all_null=%t", conditional, kind, allNull), func(t *testing.T) {
					ctx := context.Background()
					task := partialUpdateAutoIDInsertTestTask(t, false)
					schema := proto.Clone(task.schema.CollectionSchema).(*schemapb.CollectionSchema)
					schema.AutoID, schema.Fields[0].AutoID = false, false
					extra := &schemapb.FieldSchema{FieldID: 102, Name: "extra", DataType: schemapb.DataType_Int32, Nullable: kind != "default"}
					if kind == "default" || kind == "nullable_default" {
						extra.DefaultValue = &schemapb.ValueField{Data: &schemapb.ValueField_IntData{IntData: 42}}
					}
					if kind == "struct_vector" || kind == "struct_scalar" {
						child := &schemapb.FieldSchema{FieldID: 201, Name: "profile[items]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int32, Nullable: true, TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "32"}}}
						if kind == "struct_vector" {
							child.DataType, child.ElementType = schemapb.DataType_ArrayOfVector, schemapb.DataType_FloatVector
							child.TypeParams = append(child.TypeParams, &commonpb.KeyValuePair{Key: "dim", Value: "2"})
						}
						schema.StructArrayFields = []*schemapb.StructArrayFieldSchema{{FieldID: 200, Name: "profile", Nullable: true, Fields: []*schemapb.FieldSchema{child}}}
					} else {
						schema.Fields = append(schema.Fields, extra)
					}
					task.schema = mustNewSchemaInfo(schema)
					makeExtra := func(valid []bool, values []int32) *schemapb.FieldData {
						field := &schemapb.FieldData{
							FieldId: 102, FieldName: "extra", Type: schemapb.DataType_Int32,
							Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: values}}}},
						}
						switch kind {
						case "struct_scalar":
							arrays := make([]*schemapb.ScalarField, len(values))
							for i, value := range values {
								arrays[i] = &schemapb.ScalarField{Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: []int32{value}}}}
							}
							field.Type = schemapb.DataType_Array
							field.Field = &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_ArrayData{ArrayData: &schemapb.ArrayArray{ElementType: schemapb.DataType_Int32, Data: arrays}}}}
						case "struct_vector":
							arrays := make([]*schemapb.VectorField, len(values))
							for i, value := range values {
								arrays[i] = &schemapb.VectorField{Dim: 2, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: []float32{float32(value), float32(value + 1)}}}}
							}
							field.Type = schemapb.DataType_ArrayOfVector
							field.Field = &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{Dim: 2, Data: &schemapb.VectorField_VectorArray{VectorArray: &schemapb.VectorArray{Dim: 2, ElementType: schemapb.DataType_FloatVector, Data: arrays}}}}
						}
						typeutil.SetFieldDataValidData(field, valid)
						if kind == "struct_vector" || kind == "struct_scalar" {
							field.FieldId, field.FieldName = 201, "items"
							return &schemapb.FieldData{FieldId: 200, FieldName: "profile", Type: schemapb.DataType_ArrayOfStruct, Field: &schemapb.FieldData_StructArrays{StructArrays: &schemapb.StructArrayField{Fields: []*schemapb.FieldData{field}}}}
						}
						return field
					}
					// Row zero commits; rows one and two share the other channel.
					pks := []int64{1}
					channelFor := func(pk int64) string {
						indexes, err := typeutil.HashPK2Channels(partialUpdateCASIDs([]int64{pk}), partialUpdateCASTestVChannels)
						require.NoError(t, err)
						return partialUpdateCASTestVChannels[indexes[0]]
					}
					committedChannel := channelFor(pks[0])
					for pk := int64(2); len(pks) < 3; pk++ {
						if channelFor(pk) != committedChannel {
							pks = append(pks, pk)
						}
					}
					valid, values := []bool{true, false, true}, []int32{7, 9}
					if allNull {
						valid, values = []bool{true, false, false}, []int32{7}
					}
					task.req.NumRows, task.upsertMsg.InsertMsg.NumRows = 3, 3
					task.req.FieldsData = []*schemapb.FieldData{partialUpdateCASPKFieldData(pks), proto.Clone(task.req.FieldsData[1]).(*schemapb.FieldData), makeExtra(valid, values)}
					task.req.FieldsData[1].GetScalars().GetIntData().Data = []int32{100, 200, 300}
					if conditional {
						task.req.WriteCondition = &milvuspb.WriteCondition{Field: "value", Op: milvuspb.WriteCondition_GT}
					}
					task.upsertMsg.InsertMsg.FieldsData = task.req.FieldsData
					task.partialUpdateOriginalFields = cloneFieldDataList(task.req.FieldsData)
					original := cloneFieldDataList(task.partialUpdateOriginalFields)
					partition := mockey.Mock((*metacache.MetaCache).GetPartitionID).Return(UniqueID(100), nil).Build()
					defer partition.UnPatch()
					collection := mockey.Mock((*metacache.MetaCache).GetCollectionID).Return(task.collectionID, nil).Build()
					defer collection.UnPatch()
					nextID := int64(1000)
					alloc := mockey.Mock((*allocator.IDAllocator).Alloc).To(func(_ *allocator.IDAllocator, count uint32) (int64, int64, error) {
						begin := nextID
						nextID += int64(count)
						return begin, nextID, nil
					}).Build()
					defer alloc.UnPatch()
					wal := newPartialUpdateCASTestWAL(t, 9)
					oldWAL := streaming.WAL()
					streaming.SetWALForTest(wal)
					defer streaming.SetWALForTest(oldWAL)
					reads := 0
					read := mockey.Mock(retrieveByPKs).To(func(_ context.Context, task *UpsertTask, ids *schemapb.IDs, _ []string) (*milvuspb.QueryResults, segcore.StorageCost, error) {
						reads++
						if reads > 1 {
							require.Equal(t, pks[1:], ids.GetIntId().GetData(), "committed rows must not be reread")
						}
						n := typeutil.GetSizeOfIDs(ids)
						version := proto.Clone(task.req.FieldsData[1]).(*schemapb.FieldData)
						version.GetScalars().GetIntData().Data = make([]int32, n)
						present := make([]bool, n)
						for i := range present {
							present[i] = true
						}
						for _, proof := range task.partialUpdateCASGroups {
							proof.ReadTs = uint64(1000 + reads)
						}
						return &milvuspb.QueryResults{Status: merr.Success(), FieldsData: []*schemapb.FieldData{partialUpdateCASPKFieldData(ids.GetIntId().GetData()), version, makeExtra(present, make([]int32, n))}}, segcore.StorageCost{}, nil
					}).Build()
					defer read.UnPatch()
					insertAttempts, deleteAttempts, commits := map[int64]int{}, map[int64]int{}, map[int64]int{}
					wal.appendHook = func(_ context.Context, msgs ...streamingmessage.MutableMessage) streaming.AppendResponses {
						require.EqualValues(t, 3, task.req.NumRows, "retry must not change the shared request row count")
						require.Len(t, task.partialState.writeChannels, typeutil.GetSizeOfIDs(task.result.GetIDs()))
						responses := streamingtypes.NewAppendResponseN(len(msgs))
						for i, msg := range msgs {
							if wal.appendCalls > 1 {
								require.NotEqual(t, committedChannel, msg.VChannel(), "successful channel must never be replayed")
							}
							rejected := wal.appendCalls == 1 && msg.VChannel() != committedChannel
							if msg.MessageType() == streamingmessage.MessageTypeInsert {
								body := streamingmessage.MustAsMutableInsertMessageV1(msg).MustBody()
								var ids, extraField *schemapb.FieldData
								for _, f := range body.FieldsData {
									if f.FieldId == 100 {
										ids = f
									}
									if f.FieldId == 102 || f.FieldId == 201 {
										extraField = f
									}
								}
								require.NotNil(t, ids)
								require.NotNil(t, extraField)
								bitmap := typeutil.GetFieldDataValidData(extraField)
								physical := 0
								for row, pk := range ids.GetScalars().GetLongData().GetData() {
									offset := slices.Index(task.result.GetIDs().GetIntId().GetData(), pk)
									require.NotEqual(t, -1, offset)
									require.Equal(t, msg.VChannel(), task.partialState.writeChannels[offset])
									insertAttempts[pk]++
									if !rejected {
										commits[pk]++
									}
									originalRow := 0
									for pks[originalRow] != pk {
										originalRow++
									}
									present := valid[originalRow] || extra.GetDefaultValue() != nil
									if len(bitmap) > 0 {
										require.Equal(t, present, bitmap[row])
									} else {
										require.True(t, present)
									}
									if !present {
										continue
									}
									value := int32(9)
									if originalRow == 0 {
										value = 7
									} else if !valid[originalRow] {
										value = 42
									}
									payloadRow := physical
									payloadRows := len(extraField.GetScalars().GetIntData().GetData())
									if kind == "struct_vector" {
										payloadRows = len(extraField.GetVectors().GetVectorArray().GetData())
									}
									if kind == "struct_scalar" {
										payloadRows = len(extraField.GetScalars().GetArrayData().GetData())
									}
									if payloadRows == len(bitmap) {
										payloadRow = row
									}
									switch kind {
									case "struct_vector":
										require.Equal(t, []float32{float32(value), float32(value + 1)}, extraField.GetVectors().GetVectorArray().Data[payloadRow].GetFloatVector().GetData())
									case "struct_scalar":
										require.Equal(t, []int32{value}, extraField.GetScalars().GetArrayData().Data[payloadRow].GetIntData().GetData())
									default:
										require.Equal(t, value, extraField.GetScalars().GetIntData().Data[payloadRow])
									}
									physical++
								}
							} else if msg.MessageType() == streamingmessage.MessageTypeDelete {
								body := streamingmessage.MustAsMutableDeleteMessageV1(msg).MustBody()
								for _, pk := range body.GetPrimaryKeys().GetIntId().GetData() {
									deleteAttempts[pk]++
								}
							}
							if rejected {
								responses.FillResponseAtIdx(streaming.AppendResponse{Error: streamingstatus.NewPartialUpdateRetryable("injected CAS conflict")}, i)
							} else {
								responses.FillResponseAtIdx(streaming.AppendResponse{AppendResult: &streamingtypes.AppendResult{TimeTick: uint64(2000 + wal.appendCalls)}}, i)
							}
						}
						return responses
					}
					require.NoError(t, task.prepareUpsert(ctx))
					require.NoError(t, task.insertPreExecute(ctx))
					require.NoError(t, task.deletePreExecute(ctx))
					requestSize := proto.Size(task.req)
					mutationSize := task.upsertMsg.InsertMsg.Size() + task.upsertMsg.DeleteMsg.Size()
					readerCtx, stopReader := context.WithCancel(ctx)
					defer stopReader()
					rowsUnchanged := make(chan bool, 1)
					go func() {
						unchanged := true
						for {
							select {
							case <-readerCtx.Done():
								rowsUnchanged <- unchanged
								return
							default:
								unchanged = unchanged && task.req.GetNumRows() == 3
							}
						}
					}()
					require.NoError(t, task.Execute(ctx))
					stopReader()
					require.True(t, <-rowsUnchanged)
					require.NoError(t, task.PostExecute(ctx))
					gotRequestSize, gotMutationSize := task.AccountingSizes()
					require.Equal(t, requestSize, gotRequestSize)
					require.Equal(t, mutationSize, gotMutationSize)
					require.Less(t, proto.Size(task.req), gotRequestSize, "the final subset must not determine request accounting")
					require.Less(t, task.upsertMsg.InsertMsg.Size()+task.upsertMsg.DeleteMsg.Size(), gotMutationSize, "earlier successful rows must remain accounted for")
					require.Equal(t, 2, wal.appendCalls)
					require.Equal(t, 2, reads)
					require.Equal(t, map[int64]int{pks[0]: 1, pks[1]: 2, pks[2]: 2}, insertAttempts)
					require.Equal(t, insertAttempts, deleteAttempts)
					require.Equal(t, map[int64]int{pks[0]: 1, pks[1]: 1, pks[2]: 1}, commits)
					require.Equal(t, pks, task.result.IDs.GetIntId().GetData())
					require.Equal(t, []uint32{0, 1, 2}, task.result.SuccIndex)
					require.EqualValues(t, 3, task.result.UpsertCnt)
					for i := range original {
						require.True(t, proto.Equal(original[i], task.partialUpdateOriginalFields[i]), "original payload must stay immutable")
					}
				})
			}
		}
	}
}

func TestConditionalUpsertWaitToFinishProjection(t *testing.T) {
	for _, conditional := range []bool{false, true} {
		for _, submitted := range []bool{false, true} {
			for _, deadline := range []bool{false, true} {
				t.Run(fmt.Sprintf("conditional=%t/submitted=%t/deadline=%t", conditional, submitted, deadline), func(t *testing.T) {
					task := createTestUpdateTask()
					base := context.Background()
					state := task.conditionalWriteState()
					if submitted {
						require.True(t, state.TryAppend())
					}
					ctx, cancel := context.WithCancel(base)
					cause := context.Canceled
					if deadline {
						cancel()
						ctx, cancel = context.WithDeadline(base, time.Now().Add(-time.Second))
						cause = context.DeadlineExceeded
					}
					cancel()
					task.ctx, task.Condition = ctx, NewTaskCondition(ctx)
					require.Nil(t, requestutil.ConditionalWriteStateFromContext(ctx))
					if conditional {
						task.req.WriteCondition = &milvuspb.WriteCondition{Field: "version", Op: milvuspb.WriteCondition_GT}
					}
					err := task.WaitToFinish()
					require.ErrorIs(t, err, cause)
					want := merr.Code(cause)
					if conditional && submitted {
						want = 112
					}
					require.Equal(t, want, merr.Code(err))
					if conditional && !submitted {
						require.False(t, state.TryAppend())
					}
				})
			}
		}
	}
	for _, result := range []error{nil, merr.ErrParameterInvalid, merr.ErrServiceInternal} {
		for range 64 {
			ctx, cancel := context.WithCancel(context.Background())
			task := createTestUpdateTask()
			task.ctx, task.Condition = ctx, NewTaskCondition(ctx)
			task.req.WriteCondition = &milvuspb.WriteCondition{Op: milvuspb.WriteCondition_GT}
			require.True(t, task.conditionalWriteState().TryAppend())
			task.Notify(result)
			cancel()

			require.Equal(t, result, task.WaitToFinish())
		}
	}
}

func TestConditionalUpsertCanceledWaitPreventsLateAppend(t *testing.T) {
	for _, waitFirst := range []bool{false, true} {
		t.Run(fmt.Sprintf("wait_first=%t", waitFirst), func(t *testing.T) {
			task, _, _ := partialUpdateCASTestTask(t, true, []int64{10}, []int64{10}, nil)
			ctx, cancel := context.WithCancel(context.Background())
			task.ctx, task.Condition = ctx, NewTaskCondition(ctx)
			task.req.WriteCondition = &milvuspb.WriteCondition{Field: "version", Op: milvuspb.WriteCondition_GT}
			task.req.FieldOps = nil
			cancel()
			if waitFirst {
				require.ErrorIs(t, task.WaitToFinish(), context.Canceled)
			}
			wal := newPartialUpdateCASTestWAL(t, 9)
			old := streaming.WAL()
			streaming.SetWALForTest(wal)
			defer streaming.SetWALForTest(old)
			preparePartialUpdateCASTestGroups(t, task)
			inserts, _ := buildPartialUpdateCASTestMessages(t, task.collectionID, partialUpdateCASTestVChannels, []int64{10}, nil, task.partialUpdateCASGroups)
			pack := mockey.Mock((*UpsertTask).packInsertMessage).Return(inserts, nil).Build()
			defer pack.UnPatch()
			deletePack := mockey.Mock((*UpsertTask).packDeleteMessage).Return(nil, nil).Build()
			defer deletePack.UnPatch()
			executeCtx := ctx
			if waitFirst {
				executeCtx = context.Background()
			}
			err := task.Execute(executeCtx)
			require.Equal(t, merr.CanceledCode, merr.Code(err))
			require.Zero(t, wal.appendCalls)
			require.False(t, task.partialState.appendAttempted)
		})
	}
}

func TestPartialUpsertPackingRejectsMisalignedRouting(t *testing.T) {
	for _, scenario := range []string{"rows", "ids", "channel_index"} {
		t.Run(scenario, func(t *testing.T) {
			task := partialUpdateCASRealPackTestTask(t, []int64{10}, []int64{10}, nil)
			task.upsertMsg.InsertMsg.HashValues = []uint32{0}
			switch scenario {
			case "rows":
				task.upsertMsg.InsertMsg.HashValues = nil
			case "ids":
				task.result.IDs = &schemapb.IDs{}
			case "channel_index":
				task.upsertMsg.InsertMsg.HashValues[0] = 1
			}
			repack := mockey.Mock(repackInsertDataForStreamingService).Return(nil, nil).Build()
			defer repack.UnPatch()
			wal := newPartialUpdateCASTestWAL(t, 9)
			old := streaming.WAL()
			streaming.SetWALForTest(wal)
			defer streaming.SetWALForTest(old)

			err := task.Execute(context.Background())
			require.ErrorIs(t, err, merr.ErrServiceInternal)
			require.False(t, merr.Status(err).GetRetriable())
			require.False(t, task.partialState.appendAttempted)
			require.Zero(t, wal.appendCalls, "malformed routing must fail before WAL submission")
		})
	}
}

func TestPartialUpsertAppendResultUsesPackedChannels(t *testing.T) {
	for _, conditional := range []bool{false, true} {
		for _, tc := range []struct {
			name  string
			cause error
		}{
			{"unavailable", merr.ErrServiceUnavailable},
			{"schema", merr.ErrCollectionSchemaMismatch},
			{"rate", merr.ErrServiceRateLimit},
			{"cas", streamingstatus.NewPartialUpdateRetryable("CAS diagnostic cause")},
			{"redirect", merr.Wrap(merr.ErrServiceUnavailable, "STREAMING_CODE_REPLICATE_VIOLATION")},
		} {
			t.Run(fmt.Sprintf("conditional=%t/%s", conditional, tc.name), func(t *testing.T) {
				task := partialUpdateCASRealPackTestTask(t, []int64{10, 20, 30}, []int64{20, 10, 30}, []int64{20})
				setPartialUpdateCASTestChannels(task, partialUpdateCASTestVChannels)
				task.partialState.writeChannels = nil
				task.req.FieldOps = nil
				if conditional {
					task.req.WriteCondition = &milvuspb.WriteCondition{Field: "version", Op: milvuspb.WriteCondition_GT}
				}
				wal := newPartialUpdateCASTestWAL(t, 9)
				old := streaming.WAL()
				streaming.SetWALForTest(wal)
				defer streaming.SetWALForTest(old)
				preparePartialUpdateCASTestGroups(t, task)
				partition := mockey.Mock((*metacache.MetaCache).GetPartitionID).Return(UniqueID(100), nil).Build()
				defer partition.UnPatch()
				alloc := mockey.Mock((*allocator.IDAllocator).Alloc).Return(UniqueID(1000), UniqueID(1001), nil).Build()
				defer alloc.UnPatch()
				original := task.chMgr
				postAppendLookups := 0
				task.chMgr = channelmgr.NewChannelsMgr(func(collectionID typeutil.UniqueID) (channelmgr.ChannelInfo, error) {
					if wal.appendCalls > 0 {
						postAppendLookups++
						return channelmgr.ChannelInfo{}, tc.cause
					}
					vchans, err := original.GetVChannels(collectionID)
					if err != nil {
						return channelmgr.ChannelInfo{}, err
					}
					pchans, err := original.GetChannels(collectionID)
					return channelmgr.ChannelInfo{VChans: vchans, PChans: pchans}, err
				})
				wal.appendHook = func(_ context.Context, msgs ...streamingmessage.MutableMessage) streaming.AppendResponses {
					require.True(t, task.partialState.appendAttempted)
					ids := task.result.GetIDs().GetIntId().GetData()
					for _, msg := range msgs {
						if msg.MessageType() != streamingmessage.MessageTypeInsert {
							continue
						}
						body := streamingmessage.MustAsMutableInsertMessageV1(msg).MustBody()
						for _, pk := range body.GetFieldsData()[0].GetScalars().GetLongData().GetData() {
							offset := slices.Index(ids, pk)
							require.NotEqual(t, -1, offset)
							require.Equal(t, msg.VChannel(), task.partialState.writeChannels[offset])
						}
					}
					responses := make([]streaming.AppendResponse, len(msgs))
					for i := range responses {
						responses[i].AppendResult = &streamingtypes.AppendResult{TimeTick: 2000}
					}
					return streaming.AppendResponses{Responses: responses}
				}
				err := task.Execute(context.Background())
				require.NoError(t, err)
				require.Zero(t, postAppendLookups, "committed results must not depend on collection metadata")
				require.Equal(t, 1, wal.appendCalls)
				require.Equal(t, map[int]any{0: int64(10), 1: int64(20), 2: int64(30)}, task.partialState.written)
				require.NoError(t, task.PostExecute(context.Background()))
				expectedIDs := []int64{20, 10, 30}
				if conditional {
					expectedIDs = []int64{10, 20, 30}
				}
				require.Equal(t, expectedIDs, task.result.GetIDs().GetIntId().GetData())
				require.EqualValues(t, 3, task.result.GetUpsertCnt())
				require.EqualValues(t, 1, task.result.GetDeleteCnt())
				require.EqualValues(t, 2000, task.result.GetTimestamp())
			})
		}
	}
}

func TestPartialUpsertExecutionErrorUsesAppendBoundary(t *testing.T) {
	for _, conditional := range []bool{false, true} {
		for _, afterAppend := range []bool{false, true} {
			for _, cause := range []error{merr.ErrCollectionSchemaMismatch, merr.ErrServiceRateLimit} {
				t.Run(fmt.Sprintf("conditional=%t/after_append=%t/cause=%d", conditional, afterAppend, merr.Code(cause)), func(t *testing.T) {
					task, _, _ := partialUpdateCASTestTask(t, true, []int64{10}, []int64{10}, nil)
					task.req.FieldOps = nil
					if conditional {
						task.req.WriteCondition = &milvuspb.WriteCondition{Field: "version", Op: milvuspb.WriteCondition_GT}
					}
					wal := newPartialUpdateCASTestWAL(t, 9)
					old := streaming.WAL()
					streaming.SetWALForTest(wal)
					defer streaming.SetWALForTest(old)
					preparePartialUpdateCASTestGroups(t, task)
					inserts, _ := buildPartialUpdateCASTestMessages(t, task.collectionID, partialUpdateCASTestVChannels, []int64{10}, nil, task.partialUpdateCASGroups)
					var packErr error
					if !afterAppend {
						packErr = cause
					}
					pack := mockey.Mock((*UpsertTask).packInsertMessage).Return(inserts, packErr).Build()
					defer pack.UnPatch()
					deletePack := mockey.Mock((*UpsertTask).packDeleteMessage).Return(nil, nil).Build()
					defer deletePack.UnPatch()
					read := mockey.Mock(retrieveByPKs).Return((*milvuspb.QueryResults)(nil), segcore.StorageCost{}, cause).Build()
					defer read.UnPatch()
					wal.appendHook = func(_ context.Context, msgs ...streamingmessage.MutableMessage) streaming.AppendResponses {
						responses := streamingtypes.NewAppendResponseN(len(msgs))
						responses.FillAllError(streamingstatus.NewPartialUpdateRetryable("injected rejection"))
						return responses
					}
					err := task.Execute(context.Background())
					require.ErrorIs(t, err, cause)
					expectedCode := merr.Code(cause)
					if conditional && afterAppend {
						expectedCode = 112
					}
					require.Equal(t, expectedCode, merr.Code(err))
					require.Equal(t, afterAppend, task.partialState.appendAttempted)
					if afterAppend {
						require.Equal(t, 1, wal.appendCalls)
					} else {
						require.Zero(t, wal.appendCalls)
					}
				})
			}
		}
	}
}

func TestPartialUpsertCASRetryWaitInterrupted(t *testing.T) {
	for _, conditional := range []bool{false, true} {
		for _, timeout := range []bool{false, true} {
			t.Run(fmt.Sprintf("conditional=%t/timeout=%t", conditional, timeout), func(t *testing.T) {
				pks := []int64{1, 2}
				channelsFor := func() []uint32 {
					channels, err := typeutil.HashPK2Channels(partialUpdateCASIDs(pks), partialUpdateCASTestVChannels)
					require.NoError(t, err)
					return channels
				}
				for channelsFor()[0] == channelsFor()[1] {
					pks[1]++
				}
				committedChannel := partialUpdateCASTestVChannels[channelsFor()[0]]
				task, _, _ := partialUpdateCASTestTask(t, true, pks, pks, nil)
				task.req.FieldOps = nil
				if conditional {
					task.req.WriteCondition = &milvuspb.WriteCondition{Field: "version", Op: milvuspb.WriteCondition_GT}
				}
				wal := newPartialUpdateCASTestWAL(t, 9)
				old := streaming.WAL()
				streaming.SetWALForTest(wal)
				defer streaming.SetWALForTest(old)
				preparePartialUpdateCASTestGroups(t, task)
				inserts, _ := buildPartialUpdateCASTestMessages(t, task.collectionID, partialUpdateCASTestVChannels, pks, nil, task.partialUpdateCASGroups)
				pack := mockey.Mock((*UpsertTask).packInsertMessage).Return(inserts, nil).Build()
				defer pack.UnPatch()
				deletePack := mockey.Mock((*UpsertTask).packDeleteMessage).Return(nil, nil).Build()
				defer deletePack.UnPatch()
				read := mockey.Mock(retrieveByPKs).Return((*milvuspb.QueryResults)(nil), segcore.StorageCost{}, merr.ErrServiceUnavailable).Build()
				defer read.UnPatch()
				wal.appendHook = func(_ context.Context, msgs ...streamingmessage.MutableMessage) streaming.AppendResponses {
					responses := streamingtypes.NewAppendResponseN(len(msgs))
					for i, msg := range msgs {
						if msg.VChannel() == committedChannel {
							responses.Responses[i].AppendResult = &streamingtypes.AppendResult{TimeTick: 2000}
						} else {
							responses.Responses[i].Error = streamingstatus.NewPartialUpdateRetryable("injected conflict")
						}
					}
					return responses
				}

				// Keep the backoff timer pending so cancellation is the only ready
				// branch, even when the test process is descheduled for a while.
				timer := time.NewTimer(time.Hour)
				defer timer.Stop()
				waiting := make(chan struct{})
				backoff := mockey.Mock(time.NewTimer).To(func(delay time.Duration) *time.Timer {
					require.Equal(t, partialUpdateCASRetryBackoff, delay)
					close(waiting)
					return timer
				}).Build()
				defer backoff.UnPatch()
				ctx, cancel := context.WithCancel(context.Background())
				cause := context.Canceled
				if timeout {
					cancel()
					ctx, cancel = context.WithTimeout(context.Background(), time.Second)
					cause = context.DeadlineExceeded
				} else {
					go func() {
						select {
						case <-waiting:
							cancel()
						case <-ctx.Done():
						}
					}()
				}
				defer cancel()
				err := task.Execute(ctx)
				require.ErrorIs(t, err, cause)
				require.Contains(t, err.Error(), "while waiting to retry CAS conflict")
				expectedCode := merr.Code(cause)
				if conditional {
					expectedCode = 112
				}
				status := merr.Status(err)
				require.Equal(t, expectedCode, status.GetCode())
				expectedStatus := merr.Status(cause)
				if conditional {
					expectedStatus = merr.Status(merr.ErrCollectionConditionalUpsertExecution)
				}
				require.Equal(t, expectedStatus.GetErrorCode(), status.GetErrorCode())
				require.False(t, status.GetRetriable())
				require.False(t, isPartialUpdateCASRetry(err))
				require.Equal(t, 1, backoff.Times())
				require.Equal(t, 1, wal.appendCalls)
				require.Equal(t, 1, pack.Times())
				require.Equal(t, 1, deletePack.Times())
				require.Zero(t, read.Times(), "cancellation must stop request rebuilding")
				require.Equal(t, map[int]any{0: pks[0]}, task.partialState.written)
				require.Equal(t, []int{1}, task.partialState.retryRows)
				require.EqualValues(t, len(pks), task.req.GetNumRows())
			})
		}
	}
}

// Read counts in condition_not_met, missing_skipped, written order. Each test
// owns distinct collection labels so failures and retries cannot pollute peers.
func conditionalUpsertMetricReader(t *testing.T, task *UpsertTask) func() [3]float64 {
	t.Helper()
	task.req.CollectionName = strings.ReplaceAll(t.Name(), "/", "_")
	labels := []string{paramtable.GetStringNodeID(), task.req.GetDbName(), task.req.GetCollectionName()}
	outcomes := []string{"condition_not_met", "missing_skipped", "written"}
	t.Cleanup(func() {
		for _, outcome := range outcomes {
			metrics.ProxyUpsertWriteConditionRows.DeleteLabelValues(labels[0], labels[1], labels[2], outcome)
		}
	})
	return func() [3]float64 {
		var counts [3]float64
		for i, outcome := range outcomes {
			counts[i] = promtest.ToFloat64(metrics.ProxyUpsertWriteConditionRows.WithLabelValues(labels[0], labels[1], labels[2], outcome))
		}
		return counts
	}
}

func TestConditionalUpsertMetricsSelectionErrorIsAtomic(t *testing.T) {
	task := partialUpdateAutoIDInsertTestTask(t, false)
	task.req.WriteCondition = &milvuspb.WriteCondition{Field: "value", Op: milvuspb.WriteCondition_GT}
	task.initPartialState()
	counts := conditionalUpsertMetricReader(t, task)
	task.upsertMsg.InsertMsg.FieldsData[1].GetScalars().GetIntData().Data = []int32{1, 2}
	// The first row would skip, but the second row's stored version is absent.
	stored := proto.Clone(task.req.FieldsData[1]).(*schemapb.FieldData)
	stored.GetScalars().GetIntData().Data = []int32{10}
	_, _, err := task.selectConditionalRows(partialUpdateCASIDs([]int64{1, 2}), partialUpdateCASIDs([]int64{1, 2}), []*schemapb.FieldData{stored}, []int{0, 1}, nil)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	require.Equal(t, [3]float64{}, counts(), "an incomplete selection must not publish provisional skips")
}

func TestConditionalUpsertMetricsAllSkippedAndSeparateRPCs(t *testing.T) {
	wal := newPartialUpdateCASTestWAL(t, 9)
	old := streaming.WAL()
	streaming.SetWALForTest(wal)
	defer streaming.SetWALForTest(old)
	for rpc := 1; rpc <= 2; rpc++ {
		task := partialUpdateAutoIDInsertTestTask(t, false)
		task.req.NumRows, task.upsertMsg.InsertMsg.NumRows = 4, 4
		task.req.WriteCondition = &milvuspb.WriteCondition{Field: "value", Op: milvuspb.WriteCondition_GT, OnMissing: milvuspb.WriteCondition_SKIP_IF_MISSING}
		task.req.FieldsData[0] = partialUpdateCASPKFieldData([]int64{1, 2, 3, 4})
		task.req.FieldsData[1].GetScalars().GetIntData().Data = []int32{1, 1, 1, 1}
		task.upsertMsg.InsertMsg.FieldsData = task.req.FieldsData
		task.partialUpdateOriginalFields = cloneFieldDataList(task.req.FieldsData)
		task.initPartialState()
		counts := conditionalUpsertMetricReader(t, task)
		stored := proto.Clone(task.req.FieldsData[1]).(*schemapb.FieldData)
		stored.GetScalars().GetIntData().Data = []int32{10, 10}
		updates, inserts, err := task.selectConditionalRows(partialUpdateCASIDs([]int64{1, 2, 3, 4}), partialUpdateCASIDs([]int64{1, 2}), []*schemapb.FieldData{stored}, []int{0, 1}, []int{2, 3})
		require.NoError(t, err)
		require.Empty(t, updates)
		require.Empty(t, inserts)
		require.Equal(t, [3]float64{float64(2 * rpc), float64(2 * rpc), 0}, counts(), "separate RPCs count their own decisions")
		require.NoError(t, task.Execute(context.Background()))
		require.NoError(t, task.PostExecute(context.Background()))
		require.Zero(t, task.result.UpsertCnt)
		require.False(t, task.partialState.appendAttempted)
		require.Zero(t, wal.appendCalls)
	}
}

func TestConditionalUpsertMetricsSurviveLaterPreparationFailure(t *testing.T) {
	task := partialUpdateAutoIDInsertTestTask(t, false)
	schema := proto.Clone(task.schema.CollectionSchema).(*schemapb.CollectionSchema)
	schema.AutoID, schema.Fields[0].AutoID = false, false
	task.schema = mustNewSchemaInfo(schema)
	task.req.NumRows, task.upsertMsg.InsertMsg.NumRows = 3, 3
	task.req.WriteCondition = &milvuspb.WriteCondition{Field: "value", Op: milvuspb.WriteCondition_GT, OnMissing: milvuspb.WriteCondition_SKIP_IF_MISSING}
	task.req.FieldsData[0] = partialUpdateCASPKFieldData([]int64{1, 2, 3})
	task.req.FieldsData[1].GetScalars().GetIntData().Data = []int32{100, 200, 300}
	task.upsertMsg.InsertMsg.FieldsData = task.req.FieldsData
	task.partialUpdateOriginalFields = cloneFieldDataList(task.req.FieldsData)
	counts := conditionalUpsertMetricReader(t, task)
	wal := newPartialUpdateCASTestWAL(t, 9)
	old := streaming.WAL()
	streaming.SetWALForTest(wal)
	defer streaming.SetWALForTest(old)
	read := mockey.Mock(retrieveByPKs).To(func(_ context.Context, task *UpsertTask, _ *schemapb.IDs, _ []string) (*milvuspb.QueryResults, segcore.StorageCost, error) {
		for _, proof := range task.partialUpdateCASGroups {
			proof.ReadTs = 1000
		}
		stored := proto.Clone(task.req.FieldsData[1]).(*schemapb.FieldData)
		stored.GetScalars().GetIntData().Data = []int32{1000, 0}
		return &milvuspb.QueryResults{Status: merr.Success(), FieldsData: []*schemapb.FieldData{partialUpdateCASPKFieldData([]int64{1, 2}), stored}}, segcore.StorageCost{}, nil
	}).Build()
	defer read.UnPatch()
	alloc := mockey.Mock((*allocator.IDAllocator).Alloc).Return(int64(0), int64(0), merr.ErrServiceUnavailable).Build()
	defer alloc.UnPatch()
	require.NoError(t, task.prepareUpsert(context.Background()))
	require.Equal(t, [3]float64{1, 1, 0}, counts())
	require.ErrorIs(t, task.insertPreExecute(context.Background()), merr.ErrServiceUnavailable)
	require.Equal(t, [3]float64{1, 1, 0}, counts(), "later preparation failure does not revoke completed row decisions")
	require.Zero(t, wal.appendCalls)
	require.False(t, task.partialState.appendAttempted)
}

func TestConditionalUpsertMetricsMixedCommitAndRetry(t *testing.T) {
	for _, scenario := range []string{"cas_then_skip", "unknown_commit"} {
		t.Run(scenario, func(t *testing.T) {
			task := partialUpdateAutoIDInsertTestTask(t, false)
			schema := proto.Clone(task.schema.CollectionSchema).(*schemapb.CollectionSchema)
			schema.AutoID, schema.Fields[0].AutoID = false, false
			task.schema = mustNewSchemaInfo(schema)
			channelFor := func(pk int64) string {
				indexes, err := typeutil.HashPK2Channels(partialUpdateCASIDs([]int64{pk}), partialUpdateCASTestVChannels)
				require.NoError(t, err)
				return partialUpdateCASTestVChannels[indexes[0]]
			}
			committedPK, retryPK := int64(1), int64(2)
			for channelFor(retryPK) == channelFor(committedPK) {
				retryPK++
			}
			skippedPK := retryPK + 1
			pks := []int64{skippedPK, committedPK, retryPK}
			committedChannel := channelFor(committedPK)
			task.req.NumRows, task.upsertMsg.InsertMsg.NumRows = 3, 3
			task.req.WriteCondition = &milvuspb.WriteCondition{Field: "value", Op: milvuspb.WriteCondition_GT}
			task.req.FieldsData[0] = partialUpdateCASPKFieldData(pks)
			task.req.FieldsData[1].GetScalars().GetIntData().Data = []int32{100, 200, 300}
			task.upsertMsg.InsertMsg.FieldsData = task.req.FieldsData
			task.partialUpdateOriginalFields = cloneFieldDataList(task.req.FieldsData)
			counts := conditionalUpsertMetricReader(t, task)
			partition := mockey.Mock((*metacache.MetaCache).GetPartitionID).Return(UniqueID(100), nil).Build()
			defer partition.UnPatch()
			collection := mockey.Mock((*metacache.MetaCache).GetCollectionID).Return(task.collectionID, nil).Build()
			defer collection.UnPatch()
			nextID := int64(1000)
			alloc := mockey.Mock((*allocator.IDAllocator).Alloc).To(func(_ *allocator.IDAllocator, count uint32) (int64, int64, error) {
				begin := nextID
				nextID += int64(count)
				return begin, nextID, nil
			}).Build()
			defer alloc.UnPatch()
			wal := newPartialUpdateCASTestWAL(t, 9)
			old := streaming.WAL()
			streaming.SetWALForTest(wal)
			defer streaming.SetWALForTest(old)
			reads := 0
			read := mockey.Mock(retrieveByPKs).To(func(_ context.Context, task *UpsertTask, ids *schemapb.IDs, _ []string) (*milvuspb.QueryResults, segcore.StorageCost, error) {
				reads++
				if reads > 1 {
					require.Equal(t, []int64{retryPK}, ids.GetIntId().GetData(), "terminal rows must not be reread")
				}
				values := make([]int32, typeutil.GetSizeOfIDs(ids))
				for row, pk := range ids.GetIntId().GetData() {
					if pk == skippedPK || reads == 3 {
						values[row] = 1000
					}
				}
				stored := proto.Clone(task.req.FieldsData[1]).(*schemapb.FieldData)
				stored.GetScalars().GetIntData().Data = values
				for _, proof := range task.partialUpdateCASGroups {
					proof.ReadTs = uint64(1000 + reads)
				}
				return &milvuspb.QueryResults{Status: merr.Success(), FieldsData: []*schemapb.FieldData{partialUpdateCASPKFieldData(ids.GetIntId().GetData()), stored}}, segcore.StorageCost{}, nil
			}).Build()
			defer read.UnPatch()
			attempts := map[int64]int{}
			wal.appendHook = func(_ context.Context, msgs ...streamingmessage.MutableMessage) streaming.AppendResponses {
				expectedWritten := float64(0)
				if wal.appendCalls > 1 {
					expectedWritten = 1
				}
				require.Equal(t, [3]float64{1, 0, expectedWritten}, counts(), "pending CAS attempts are not confirmed writes")
				responses := make([]streaming.AppendResponse, len(msgs))
				for i, msg := range msgs {
					if wal.appendCalls > 1 {
						require.NotEqual(t, committedChannel, msg.VChannel(), "successful channel must not be replayed")
					}
					if msg.MessageType() == streamingmessage.MessageTypeInsert {
						for _, field := range streamingmessage.MustAsMutableInsertMessageV1(msg).MustBody().FieldsData {
							if field.FieldId == 100 {
								for _, pk := range field.GetScalars().GetLongData().GetData() {
									require.NotEqual(t, skippedPK, pk)
									attempts[pk]++
								}
							}
						}
					}
					if msg.VChannel() == committedChannel {
						responses[i].AppendResult = &streamingtypes.AppendResult{TimeTick: 2000}
					} else if scenario == "cas_then_skip" {
						responses[i].Error = streamingstatus.NewPartialUpdateRetryable("injected conflict")
					} else {
						responses[i].Error = context.DeadlineExceeded
					}
				}
				return streaming.AppendResponses{Responses: responses}
			}
			require.NoError(t, task.prepareUpsert(context.Background()))
			require.NoError(t, task.insertPreExecute(context.Background()))
			require.NoError(t, task.deletePreExecute(context.Background()))
			err := task.Execute(context.Background())
			if scenario == "cas_then_skip" {
				require.NoError(t, err)
				require.NoError(t, task.PostExecute(context.Background()))
				require.Equal(t, [3]float64{2, 0, 1}, counts())
				require.Equal(t, 3, reads)
				require.Equal(t, 2, wal.appendCalls)
				require.Equal(t, map[int64]int{committedPK: 1, retryPK: 2}, attempts)
				require.Equal(t, []uint32{1}, task.result.SuccIndex)
				require.Equal(t, []int64{committedPK}, task.result.IDs.GetIntId().GetData())
			} else {
				require.ErrorIs(t, err, merr.ErrCollectionConditionalUpsertExecution)
				// Scheduler never calls PostExecute on an Execute error. Already
				// confirmed commits must remain visible in the metric regardless.
				require.Equal(t, [3]float64{1, 0, 1}, counts())
				require.Equal(t, 1, reads)
				require.Equal(t, 1, wal.appendCalls)
				require.Equal(t, map[int64]int{committedPK: 1, retryPK: 1}, attempts)
			}
		})
	}
}

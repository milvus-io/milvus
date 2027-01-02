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
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"math/rand"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/json"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/proxy/channelmgr"
	"github.com/milvus-io/milvus/internal/proxy/metacache"
	"github.com/milvus-io/milvus/internal/querycoordv2/meta"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/internal/util/function/embedding"
	"github.com/milvus-io/milvus/internal/util/indexparamcheck"
	"github.com/milvus-io/milvus/internal/util/schemautil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/rootcoordpb"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/commonpbutil"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
	"github.com/milvus-io/milvus/pkg/v3/util/uniquegenerator"
)

// TODO(dragondriver): add more test cases

// newTestChannelsMgr builds a channels manager backed by the coordinator's
// DescribeCollection (test-only; production wiring reads the meta cache).
func newTestChannelsMgr(ctx context.Context, mixCoord types.MixCoordClient) channelmgr.ChannelsMgr {
	return channelmgr.NewChannelsMgr(
		func(collectionID typeutil.UniqueID) (channelmgr.ChannelInfo, error) {
			req := &milvuspb.DescribeCollectionRequest{
				Base:         commonpbutil.NewMsgBase(commonpbutil.WithMsgType(commonpb.MsgType_DescribeCollection)),
				CollectionID: collectionID,
			}
			resp, err := mixCoord.DescribeCollection(ctx, req)
			if err != nil {
				return channelmgr.ChannelInfo{}, err
			}
			if resp.GetStatus().GetErrorCode() != commonpb.ErrorCode_Success {
				return channelmgr.ChannelInfo{}, merr.Error(resp.GetStatus())
			}
			return channelmgr.ChannelInfo{VChans: resp.GetVirtualChannelNames(), PChans: resp.GetPhysicalChannelNames()}, nil
		},
	)
}

const (
	maxTestStringLen     = 100
	testBoolField        = "bool"
	testInt32Field       = "int32"
	testInt64Field       = "int64"
	testFloatField       = "float"
	testDoubleField      = "double"
	testVarCharField     = "varChar"
	testFloatVecField    = "fvec"
	testBinaryVecField   = "bvec"
	testFloat16VecField  = "f16vec"
	testBFloat16VecField = "bf16vec"
	testStructArrayField = "structArray"
	testTTLField         = "ttl"
	testGeometryField    = "geometry"
	testVecDim           = 128
	testMaxVarCharLength = 100
)

func genCollectionSchema(collectionName string) *schemapb.CollectionSchema {
	return constructCollectionSchemaWithAllType(
		testBoolField,
		testInt32Field,
		testInt64Field,
		testFloatField,
		testDoubleField,
		testFloatVecField,
		testBinaryVecField,
		testFloat16VecField,
		testBFloat16VecField,
		testStructArrayField,
		testGeometryField,
		testVecDim,
		collectionName)
}

func constructCollectionSchema(
	int64Field, floatVecField string,
	dim int,
	collectionName string,
) *schemapb.CollectionSchema {
	pk := &schemapb.FieldSchema{
		FieldID:      100,
		Name:         int64Field,
		IsPrimaryKey: true,
		Description:  "",
		DataType:     schemapb.DataType_Int64,
		TypeParams:   nil,
		IndexParams:  nil,
		AutoID:       true,
	}
	fVec := &schemapb.FieldSchema{
		FieldID:      101,
		Name:         floatVecField,
		IsPrimaryKey: false,
		Description:  "",
		DataType:     schemapb.DataType_FloatVector,
		TypeParams: []*commonpb.KeyValuePair{
			{
				Key:   common.DimKey,
				Value: strconv.Itoa(dim),
			},
		},
		IndexParams: nil,
		AutoID:      false,
	}
	return &schemapb.CollectionSchema{
		Name:        collectionName,
		Description: "",
		AutoID:      false,
		Fields: []*schemapb.FieldSchema{
			pk,
			fVec,
		},
		Properties: []*commonpb.KeyValuePair{
			{
				Key:   common.CollectionTTLConfigKey,
				Value: "15",
			},
		},
	}
}

func constructCollectionSchemaEnableDynamicSchema(
	int64Field, floatVecField string,
	dim int,
	collectionName string,
) *schemapb.CollectionSchema {
	pk := &schemapb.FieldSchema{
		FieldID:      0,
		Name:         int64Field,
		IsPrimaryKey: true,
		Description:  "",
		DataType:     schemapb.DataType_Int64,
		TypeParams:   nil,
		IndexParams:  nil,
		AutoID:       true,
	}
	fVec := &schemapb.FieldSchema{
		FieldID:      0,
		Name:         floatVecField,
		IsPrimaryKey: false,
		Description:  "",
		DataType:     schemapb.DataType_FloatVector,
		TypeParams: []*commonpb.KeyValuePair{
			{
				Key:   common.DimKey,
				Value: strconv.Itoa(dim),
			},
		},
		IndexParams: nil,
		AutoID:      false,
	}
	return &schemapb.CollectionSchema{
		Name:               collectionName,
		Description:        "",
		AutoID:             false,
		EnableDynamicField: true,
		Fields: []*schemapb.FieldSchema{
			pk,
			fVec,
		},
	}
}

func ConstructCollectionSchemaWithPartitionKey(collectionName string, fieldName2DataType map[string]schemapb.DataType, primaryFieldName string, partitionKeyFieldName string, autoID bool) *schemapb.CollectionSchema {
	schema := constructCollectionSchemaByDataType(collectionName, fieldName2DataType, primaryFieldName, autoID)
	for _, field := range schema.Fields {
		if field.Name == partitionKeyFieldName {
			field.IsPartitionKey = true
		}
	}

	return schema
}

func constructCollectionSchemaByDataType(collectionName string, fieldName2DataType map[string]schemapb.DataType, primaryFieldName string, autoID bool) *schemapb.CollectionSchema {
	fieldsSchema := make([]*schemapb.FieldSchema, 0)

	idx := int64(100)
	for fieldName, dataType := range fieldName2DataType {
		fieldSchema := &schemapb.FieldSchema{
			FieldID:  idx,
			Name:     fieldName,
			DataType: dataType,
		}
		idx++
		if typeutil.IsVectorType(dataType) {
			fieldSchema.TypeParams = []*commonpb.KeyValuePair{
				{
					Key:   common.DimKey,
					Value: strconv.Itoa(testVecDim),
				},
			}
		}
		if dataType == schemapb.DataType_VarChar {
			fieldSchema.TypeParams = []*commonpb.KeyValuePair{
				{
					Key:   common.MaxLengthKey,
					Value: strconv.Itoa(testMaxVarCharLength),
				},
			}
		}
		if fieldName == primaryFieldName {
			fieldSchema.IsPrimaryKey = true
			fieldSchema.AutoID = autoID
		}

		fieldsSchema = append(fieldsSchema, fieldSchema)
	}

	return &schemapb.CollectionSchema{
		Name:   collectionName,
		Fields: fieldsSchema,
	}
}

func newTextSchemaForStorageV3Test(collectionName string) *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{
		Name: collectionName,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: testInt64Field, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "text", DataType: schemapb.DataType_Text},
			{
				FieldID:  102,
				Name:     testFloatVecField,
				DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.DimKey, Value: strconv.Itoa(testVecDim)},
				},
			},
		},
	}
}

func constructCollectionSchemaWithTTLField(collectionName string, ttlField string) *schemapb.CollectionSchema {
	pk := &schemapb.FieldSchema{
		FieldID:      100,
		Name:         int64Field,
		IsPrimaryKey: true,
		Description:  "",
		DataType:     schemapb.DataType_Int64,
		TypeParams:   nil,
		IndexParams:  nil,
		AutoID:       true,
	}
	tz := &schemapb.FieldSchema{
		FieldID:      101,
		Name:         ttlField,
		IsPrimaryKey: false,
		Description:  "",
		DataType:     schemapb.DataType_Timestamptz,
		TypeParams:   nil,
		IndexParams:  nil,
		AutoID:       false,
	}
	fVec := &schemapb.FieldSchema{
		FieldID:      102,
		Name:         floatVecField,
		IsPrimaryKey: false,
		Description:  "",
		DataType:     schemapb.DataType_FloatVector,
		TypeParams: []*commonpb.KeyValuePair{
			{
				Key:   common.DimKey,
				Value: strconv.Itoa(dim),
			},
		},
		IndexParams: nil,
		AutoID:      false,
	}
	return &schemapb.CollectionSchema{
		Name:        collectionName,
		Description: "",
		AutoID:      false,
		Fields: []*schemapb.FieldSchema{
			pk,
			tz,
			fVec,
		},
		Properties: []*commonpb.KeyValuePair{},
	}
}

func constructCollectionSchemaWithAllType(
	boolField, int32Field, int64Field, floatField, doubleField string,
	floatVecField, binaryVecField, float16VecField, bfloat16VecField, structArrayField string,
	geometryField string,
	dim int,
	collectionName string,
) *schemapb.CollectionSchema {
	b := &schemapb.FieldSchema{
		FieldID:      0,
		Name:         boolField,
		IsPrimaryKey: false,
		Description:  "",
		DataType:     schemapb.DataType_Bool,
		TypeParams:   nil,
		IndexParams:  nil,
		AutoID:       false,
	}
	i32 := &schemapb.FieldSchema{
		FieldID:      0,
		Name:         int32Field,
		IsPrimaryKey: false,
		Description:  "",
		DataType:     schemapb.DataType_Int32,
		TypeParams:   nil,
		IndexParams:  nil,
		AutoID:       false,
	}
	i64 := &schemapb.FieldSchema{
		FieldID:      0,
		Name:         int64Field,
		IsPrimaryKey: true,
		Description:  "",
		DataType:     schemapb.DataType_Int64,
		TypeParams:   nil,
		IndexParams:  nil,
		AutoID:       false,
	}
	f := &schemapb.FieldSchema{
		FieldID:      0,
		Name:         floatField,
		IsPrimaryKey: false,
		Description:  "",
		DataType:     schemapb.DataType_Float,
		TypeParams:   nil,
		IndexParams:  nil,
		AutoID:       false,
	}
	d := &schemapb.FieldSchema{
		FieldID:      0,
		Name:         doubleField,
		IsPrimaryKey: false,
		Description:  "",
		DataType:     schemapb.DataType_Double,
		TypeParams:   nil,
		IndexParams:  nil,
		AutoID:       false,
	}
	fVec := &schemapb.FieldSchema{
		FieldID:      0,
		Name:         floatVecField,
		IsPrimaryKey: false,
		Description:  "",
		DataType:     schemapb.DataType_FloatVector,
		TypeParams: []*commonpb.KeyValuePair{
			{
				Key:   common.DimKey,
				Value: strconv.Itoa(dim),
			},
		},
		IndexParams: nil,
		AutoID:      false,
	}
	bVec := &schemapb.FieldSchema{
		FieldID:      0,
		Name:         binaryVecField,
		IsPrimaryKey: false,
		Description:  "",
		DataType:     schemapb.DataType_BinaryVector,
		TypeParams: []*commonpb.KeyValuePair{
			{
				Key:   common.DimKey,
				Value: strconv.Itoa(dim),
			},
		},
		IndexParams: nil,
		AutoID:      false,
	}
	f16Vec := &schemapb.FieldSchema{
		FieldID:      0,
		Name:         float16VecField,
		IsPrimaryKey: false,
		Description:  "",
		DataType:     schemapb.DataType_Float16Vector,
		TypeParams: []*commonpb.KeyValuePair{
			{
				Key:   common.DimKey,
				Value: strconv.Itoa(dim),
			},
		},
		IndexParams: nil,
		AutoID:      false,
	}
	bf16Vec := &schemapb.FieldSchema{
		FieldID:      0,
		Name:         bfloat16VecField,
		IsPrimaryKey: false,
		Description:  "",
		DataType:     schemapb.DataType_BFloat16Vector,
		TypeParams: []*commonpb.KeyValuePair{
			{
				Key:   common.DimKey,
				Value: strconv.Itoa(dim),
			},
		},
		IndexParams: nil,
		AutoID:      false,
	}
	g := &schemapb.FieldSchema{
		FieldID:      0,
		Name:         geometryField,
		IsPrimaryKey: false,
		Description:  "",
		DataType:     schemapb.DataType_Geometry,
		TypeParams:   nil,
		IndexParams:  nil,
		AutoID:       false,
	}

	// StructArrayField schema for testing
	structArrayFields := []*schemapb.StructArrayFieldSchema{
		{
			FieldID:     0,
			Name:        structArrayField,
			Description: "test struct array field",
			Fields: []*schemapb.FieldSchema{
				{
					FieldID:     0,
					Name:        "sub_varchar_array",
					DataType:    schemapb.DataType_Array,
					ElementType: schemapb.DataType_VarChar,
					TypeParams: []*commonpb.KeyValuePair{
						{
							Key:   common.MaxLengthKey,
							Value: strconv.Itoa(testMaxVarCharLength),
						},
						{
							Key:   common.MaxCapacityKey,
							Value: "100",
						},
					},
				},
				{
					FieldID:     0,
					Name:        "sub_vector_array",
					DataType:    schemapb.DataType_ArrayOfVector,
					ElementType: schemapb.DataType_FloatVector,
					TypeParams: []*commonpb.KeyValuePair{
						{
							Key:   common.DimKey,
							Value: strconv.Itoa(dim),
						},
						{
							Key:   common.MaxCapacityKey,
							Value: "10",
						},
					},
				},
			},
		},
	}

	schema := &schemapb.CollectionSchema{
		Name:              collectionName,
		Description:       "",
		AutoID:            false,
		StructArrayFields: structArrayFields,
	}

	if enableMultipleVectorFields {
		schema.Fields = []*schemapb.FieldSchema{
			b,
			i32,
			i64,
			f,
			d,
			fVec,
			bVec,
			f16Vec,
			bf16Vec,
			g,
		}
	} else {
		schema.Fields = []*schemapb.FieldSchema{
			b,
			i32,
			i64,
			f,
			d,
			fVec,
			// bVec,
			g,
		}
	}

	return schema
}

func TestAlterCollection_AllowInsertAutoID_Validation(t *testing.T) {
	metacache.MockPublishedSchemaForTest(t)
	ctx := context.Background()

	buildRoot := func(autoID bool) *mocks.MockMixCoordClient {
		root := mocks.NewMockMixCoordClient(t)
		// initMetaCache requires ListPolicy
		root.EXPECT().ListPolicy(mock.Anything, mock.Anything, mock.Anything).Return(&internalpb.ListPolicyResponse{Status: merr.Success()}, nil).Once()
		// Meta cache update path fetches partitions info
		root.EXPECT().ShowPartitions(mock.Anything, mock.Anything, mock.Anything).Return(&milvuspb.ShowPartitionsResponse{Status: merr.Success()}, nil).Maybe()
		// DescribeCollection returns a schema with PK autoID configurable
		root.EXPECT().DescribeCollection(mock.Anything, mock.Anything, mock.Anything).Return(&milvuspb.DescribeCollectionResponse{
			Status:       merr.Success(),
			CollectionID: 1,
			DbName:       dbName,
			Schema: &schemapb.CollectionSchema{
				Name:   "allow_autoid_test",
				AutoID: false,
				Fields: []*schemapb.FieldSchema{
					{FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_Int64, AutoID: autoID},
					{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "8"}}},
				},
			},
		}, nil).Maybe()
		return root
	}

	t.Run("success when PK autoID=true and allow_insert_autoid=true", func(t *testing.T) {
		root := buildRoot(true)
		cache, err := initMetaCache(ctx, root)
		assert.NoError(t, err)

		task := &AlterCollectionTask{
			baseTask: baseTask{MetaCache: cache},
			AlterCollectionRequest: &milvuspb.AlterCollectionRequest{
				Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_AlterCollectionField},
				DbName:         dbName,
				CollectionName: "allow_autoid_test",
				Properties: []*commonpb.KeyValuePair{
					{Key: common.AllowInsertAutoIDKey, Value: "true"},
				},
			},
		}
		err = task.PreExecute(ctx)
		assert.NoError(t, err)
	})

	t.Run("error when PK autoID=false and allow_insert_autoid=true", func(t *testing.T) {
		root := buildRoot(false)
		cache, err := initMetaCache(ctx, root)
		assert.NoError(t, err)

		task := &AlterCollectionTask{
			baseTask: baseTask{MetaCache: cache},
			AlterCollectionRequest: &milvuspb.AlterCollectionRequest{
				Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_AlterCollectionField},
				DbName:         dbName,
				CollectionName: "allow_autoid_test",
				Properties: []*commonpb.KeyValuePair{
					{Key: common.AllowInsertAutoIDKey, Value: "true"},
				},
			},
		}
		err = task.PreExecute(ctx)
		assert.Error(t, err)
	})
}

func constructPlaceholderGroup(
	nq, dim int,
) *commonpb.PlaceholderGroup {
	values := make([][]byte, 0, nq)
	for i := 0; i < nq; i++ {
		bs := make([]byte, 0, dim*4)
		for j := 0; j < dim; j++ {
			var buffer bytes.Buffer
			f := rand.Float32()
			err := binary.Write(&buffer, common.Endian, f)
			if err != nil {
				panic(err)
			}
			bs = append(bs, buffer.Bytes()...)
		}
		values = append(values, bs)
	}

	return &commonpb.PlaceholderGroup{
		Placeholders: []*commonpb.PlaceholderValue{
			{
				Tag:    "$0",
				Type:   commonpb.PlaceholderType_FloatVector,
				Values: values,
			},
		},
	}
}

func constructSearchRequest(
	dbName, collectionName string,
	expr string,
	floatVecField string,
	nq, dim, nprobe, topk, roundDecimal int,
) *milvuspb.SearchRequest {
	params := make(map[string]string)
	params["nprobe"] = strconv.Itoa(nprobe)
	b, err := json.Marshal(params)
	if err != nil {
		panic(err)
	}
	plg := constructPlaceholderGroup(nq, dim)
	plgBs, err := proto.Marshal(plg)
	if err != nil {
		panic(err)
	}

	return &milvuspb.SearchRequest{
		Base:           nil,
		DbName:         dbName,
		CollectionName: collectionName,
		PartitionNames: nil,
		Dsl:            expr,
		SearchInput: &milvuspb.SearchRequest_PlaceholderGroup{
			PlaceholderGroup: plgBs,
		},
		DslType:      commonpb.DslType_BoolExprV1,
		OutputFields: nil,
		SearchParams: []*commonpb.KeyValuePair{
			{
				Key:   common.MetricTypeKey,
				Value: metric.L2,
			},
			{
				Key:   common.ParamsKey,
				Value: string(b),
			},
			{
				Key:   "anns_field",
				Value: floatVecField,
			},
			{
				Key:   common.TopKKey,
				Value: strconv.Itoa(topk),
			},
			{
				Key:   "round_decimal",
				Value: strconv.Itoa(roundDecimal),
			},
		},
		TravelTimestamp:    0,
		GuaranteeTimestamp: 0,
	}
}

func TestAddFieldTask(t *testing.T) {
	rc := NewMixCoordMock()
	ctx := context.Background()
	prefix := "TestAddFieldTask"
	dbName := ""
	collectionName := prefix + funcutil.GenRandomStr()
	collectionID := int64(1)
	int64Field := "int64"
	floatVecField := "fvec"
	varCharField := "varChar"

	rc.collName2ID[collectionName] = collectionID
	rc.collID2Meta[collectionID] = collectionMeta{
		name: collectionName,
		id:   collectionID,
		schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, DataType: schemapb.DataType_Int64, AutoID: true, Name: "ID"},
				{
					FieldID: 101, DataType: schemapb.DataType_FloatVector, Name: "vector",
					TypeParams: []*commonpb.KeyValuePair{
						{Key: "dim", Value: "128"},
					},
				},
			},
		},
	}
	fieldName2Type := make(map[string]schemapb.DataType)
	fieldName2Type[int64Field] = schemapb.DataType_Int64
	fieldName2Type[varCharField] = schemapb.DataType_VarChar
	fieldName2Type[floatVecField] = schemapb.DataType_FloatVector
	schema := constructCollectionSchemaByDataType(collectionName, fieldName2Type, int64Field, false)

	fSchema := &schemapb.FieldSchema{
		Name:     "add",
		DataType: schemapb.DataType_Bool,
		Nullable: true,
	}
	bytes, err := proto.Marshal(fSchema)
	assert.NoError(t, err)
	task := &AddCollectionFieldTask{
		Condition: NewTaskCondition(ctx),
		AddCollectionFieldRequest: &milvuspb.AddCollectionFieldRequest{
			Base:           nil,
			DbName:         dbName,
			CollectionName: collectionName,
			Schema:         bytes,
		},
		ctx:       ctx,
		mixCoord:  rc,
		result:    nil,
		oldSchema: schema,
	}

	t.Run("on enqueue", func(t *testing.T) {
		err := task.OnEnqueue()
		assert.NoError(t, err)
		assert.Equal(t, commonpb.MsgType_AddCollectionField, task.Type())
	})

	t.Run("ctx", func(t *testing.T) {
		traceCtx := task.TraceCtx()
		assert.NotNil(t, traceCtx)
	})

	t.Run("id", func(t *testing.T) {
		id := UniqueID(uniquegenerator.GetUniqueIntGeneratorIns().GetInt())
		task.SetID(id)
		assert.Equal(t, id, task.ID())
	})

	t.Run("name", func(t *testing.T) {
		assert.Equal(t, AddFieldTaskName, task.Name())
	})

	t.Run("ts", func(t *testing.T) {
		ts := Timestamp(time.Now().UnixNano())
		task.SetTs(ts)
		assert.Equal(t, ts, task.BeginTs())
		assert.Equal(t, ts, task.EndTs())
	})

	t.Run("process task", func(t *testing.T) {
		var err error
		// nil collection schema
		task.oldSchema = nil
		err = task.PreExecute(ctx)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)

		bytes, err := proto.Marshal(fSchema)
		assert.NoError(t, err)
		task.Schema = bytes

		task.oldSchema = schema

		err = task.PreExecute(ctx)
		assert.NoError(t, err)

		err = task.Execute(ctx)
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, task.result.ErrorCode)

		err = task.PostExecute(ctx)
		assert.NoError(t, err)
	})

	t.Run("PreExecute", func(t *testing.T) {
		var err error

		err = task.PreExecute(ctx)
		assert.NoError(t, err)

		// nil schema
		task.Schema = nil
		err = task.PreExecute(ctx)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)

		// too many fields
		paramtable.Get().Save(paramtable.Get().ProxyCfg.MaxFieldNum.Key, fmt.Sprint(task.oldSchema.Fields))
		fSchema := &schemapb.FieldSchema{
			Name: "add_field",
		}
		bytes, err := proto.Marshal(fSchema)
		assert.NoError(t, err)
		task.Schema = bytes
		err = task.PreExecute(ctx)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		paramtable.Get().Reset(paramtable.Get().ProxyCfg.MaxFieldNum.Key)

		// invalid field type
		fSchema = &schemapb.FieldSchema{
			DataType: schemapb.DataType_None,
		}
		bytes, err = proto.Marshal(fSchema)
		assert.NoError(t, err)
		task.Schema = bytes
		err = task.PreExecute(ctx)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)

		fSchema = &schemapb.FieldSchema{
			Name:     "vec_field",
			DataType: schemapb.DataType_FloatVector,
			Nullable: true,
			TypeParams: []*commonpb.KeyValuePair{
				{Key: "dim", Value: "128"},
			},
		}
		bytes, err = proto.Marshal(fSchema)
		assert.NoError(t, err)
		task.Schema = bytes
		err = task.PreExecute(ctx)
		assert.NoError(t, err)

		paramtable.Get().Save(paramtable.Get().CommonCfg.UseLoonFFI.Key, "true")
		t.Cleanup(func() {
			paramtable.Get().Reset(paramtable.Get().CommonCfg.UseLoonFFI.Key)
		})
		fSchema = &schemapb.FieldSchema{
			Name:     "text_field",
			DataType: schemapb.DataType_Text,
			Nullable: true,
		}
		bytes, err = proto.Marshal(fSchema)
		assert.NoError(t, err)
		task.Schema = bytes
		err = task.PreExecute(ctx)
		assert.NoError(t, err)

		fSchema = &schemapb.FieldSchema{
			Name:     "text_not_nullable",
			DataType: schemapb.DataType_Text,
			Nullable: false,
		}
		bytes, err = proto.Marshal(fSchema)
		assert.NoError(t, err)
		task.Schema = bytes
		err = task.PreExecute(ctx)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "added field must be nullable")

		fSchema = &schemapb.FieldSchema{
			Name:     "text_default",
			DataType: schemapb.DataType_Text,
			Nullable: true,
			DefaultValue: &schemapb.ValueField{
				Data: &schemapb.ValueField_StringData{StringData: "default text"},
			},
		}
		bytes, err = proto.Marshal(fSchema)
		assert.NoError(t, err)
		task.Schema = bytes
		err = task.PreExecute(ctx)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "default value is not supported when adding TEXT field")

		fSchema = &schemapb.FieldSchema{
			Name:     "sparse_vec",
			DataType: schemapb.DataType_SparseFloatVector,
			Nullable: true,
		}
		bytes, err = proto.Marshal(fSchema)
		assert.NoError(t, err)
		task.Schema = bytes
		err = task.PreExecute(ctx)
		assert.NoError(t, err)

		fSchema = &schemapb.FieldSchema{
			Name:        "array_struct",
			DataType:    schemapb.DataType_Array,
			ElementType: schemapb.DataType_Struct,
			Nullable:    true,
			TypeParams: []*commonpb.KeyValuePair{
				{Key: common.MaxCapacityKey, Value: "4"},
			},
		}
		bytes, err = proto.Marshal(fSchema)
		assert.NoError(t, err)
		task.Schema = bytes
		err = task.PreExecute(ctx)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "element type Struct is not supported")

		// not support system field
		fSchema = &schemapb.FieldSchema{
			Name: common.TimeStampFieldName,
		}
		bytes, err = proto.Marshal(fSchema)
		assert.NoError(t, err)
		task.Schema = bytes
		err = task.PreExecute(ctx)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)

		// must be nullable
		fSchema = &schemapb.FieldSchema{
			Nullable: false,
		}
		bytes, err = proto.Marshal(fSchema)
		assert.NoError(t, err)
		task.Schema = bytes
		err = task.PreExecute(ctx)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)

		// not support pk field
		fSchema = &schemapb.FieldSchema{
			IsPrimaryKey: true,
		}
		bytes, err = proto.Marshal(fSchema)
		assert.NoError(t, err)
		task.Schema = bytes
		err = task.PreExecute(ctx)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)

		// not support add partition key
		fSchema = &schemapb.FieldSchema{
			IsPartitionKey: true,
			DataType:       schemapb.DataType_Bool,
			Nullable:       true,
			Name:           "new field",
		}
		bytes, err = proto.Marshal(fSchema)
		assert.NoError(t, err)
		task.Schema = bytes
		err = task.PreExecute(ctx)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)

		paramtable.Get().Save(paramtable.Get().ProxyCfg.MustUsePartitionKey.Key, "true")
		err = task.PreExecute(ctx)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		paramtable.Get().Reset(paramtable.Get().ProxyCfg.MustUsePartitionKey.Key)

		// not support autoID
		fSchema = &schemapb.FieldSchema{
			AutoID: true,
		}
		bytes, err = proto.Marshal(fSchema)
		assert.NoError(t, err)
		task.Schema = bytes
		err = task.PreExecute(ctx)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)

		// more ClusteringKey field — use a valid type so the duplicate-key check is the gate
		fSchema = &schemapb.FieldSchema{
			Name:            "ck_field",
			DataType:        schemapb.DataType_Int64,
			Nullable:        true,
			IsClusteringKey: true,
		}
		bytes, err = proto.Marshal(fSchema)
		assert.NoError(t, err)
		task.Schema = bytes
		task.oldSchema = schema
		task.oldSchema.Fields = append(task.oldSchema.Fields, &schemapb.FieldSchema{
			IsClusteringKey: true,
		})
		err = task.PreExecute(ctx)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)

		// unsupported clustering key type (JSON, Bool, Array)
		// Use a fresh schema (no existing clustering key) so the type check is the only gate
		freshSchema := constructCollectionSchemaByDataType(collectionName, fieldName2Type, int64Field, false)
		task.oldSchema = freshSchema
		for _, unsupportedType := range []schemapb.DataType{
			schemapb.DataType_JSON,
			schemapb.DataType_Bool,
			schemapb.DataType_Array,
		} {
			fSchema = &schemapb.FieldSchema{
				Name:            "ck_field",
				DataType:        unsupportedType,
				Nullable:        true,
				IsClusteringKey: true,
			}
			if unsupportedType == schemapb.DataType_Array {
				fSchema.ElementType = schemapb.DataType_Int64
			}
			bytes, err = proto.Marshal(fSchema)
			assert.NoError(t, err)
			task.Schema = bytes
			err = task.PreExecute(ctx)
			assert.Error(t, err, "expected error for unsupported clustering key type %v", unsupportedType)
			assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		}

		// valid clustering key type (Int64) should be accepted
		fSchema = &schemapb.FieldSchema{
			Name:            "valid_ck",
			DataType:        schemapb.DataType_Int64,
			Nullable:        true,
			IsClusteringKey: true,
		}
		bytes, err = proto.Marshal(fSchema)
		assert.NoError(t, err)
		task.Schema = bytes
		task.oldSchema = freshSchema // no existing clustering key
		err = task.PreExecute(ctx)
		assert.NoError(t, err)

		// fieldName invalid
		fSchema = &schemapb.FieldSchema{
			Name: "",
		}
		bytes, err = proto.Marshal(fSchema)
		assert.NoError(t, err)
		task.Schema = bytes
		err = task.PreExecute(ctx)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)

		// duplicated FieldName
		fSchema = &schemapb.FieldSchema{
			Name: varCharField,
		}
		bytes, err = proto.Marshal(fSchema)
		assert.NoError(t, err)
		task.Schema = bytes
		err = task.PreExecute(ctx)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)

		oldSchemaWithVectors := constructCollectionSchemaByDataType(collectionName, fieldName2Type, int64Field, false)
		for i := 0; i < paramtable.Get().ProxyCfg.MaxVectorFieldNum.GetAsInt(); i++ {
			oldSchemaWithVectors.Fields = append(oldSchemaWithVectors.Fields, &schemapb.FieldSchema{
				Name:     fmt.Sprintf("vec_%d", i),
				DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: "dim", Value: "128"},
				},
			})
		}
		task.oldSchema = oldSchemaWithVectors
		fSchema = &schemapb.FieldSchema{
			Name:     "new_vec_field",
			DataType: schemapb.DataType_FloatVector,
			Nullable: true,
			TypeParams: []*commonpb.KeyValuePair{
				{Key: "dim", Value: "128"},
			},
		}
		bytes, err = proto.Marshal(fSchema)
		assert.NoError(t, err)
		task.Schema = bytes
		err = task.PreExecute(ctx)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "maximum vector field's number should be limited to")
	})
}

func TestAddCollectionStructFieldTaskPreExecute(t *testing.T) {
	ctx := context.Background()
	oldSchema := &schemapb.CollectionSchema{
		Name: "test_collection",
		Fields: []*schemapb.FieldSchema{
			{
				FieldID:      100,
				Name:         "pk",
				DataType:     schemapb.DataType_Int64,
				IsPrimaryKey: true,
			},
			{
				FieldID:    101,
				Name:       "vec",
				DataType:   schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "8"}},
			},
		},
	}
	structField := newAddStructFieldSchema("profile")

	task := &AddCollectionStructFieldTask{
		Condition: NewTaskCondition(ctx),
		AddCollectionStructFieldRequest: &milvuspb.AddCollectionStructFieldRequest{
			DbName:                 "",
			CollectionName:         oldSchema.GetName(),
			StructArrayFieldSchema: structField,
		},
		ctx:       ctx,
		mixCoord:  NewMixCoordMock(),
		oldSchema: oldSchema,
	}

	require.NoError(t, task.OnEnqueue())
	assert.Equal(t, commonpb.MsgType_AddCollectionField, task.Type())

	require.NoError(t, task.PreExecute(ctx))

	got := task.GetStructArrayFieldSchema()
	require.NotSame(t, structField, got)
	require.Len(t, got.GetFields(), 2)
	assert.Equal(t, "profile[ints]", got.GetFields()[0].GetName())
	assert.Equal(t, "profile[vectors]", got.GetFields()[1].GetName())
	assert.True(t, got.GetFields()[0].GetNullable())
	assert.True(t, got.GetFields()[1].GetNullable())

	// PreExecute works on a cloned schema, so callers do not observe partial mutation on failure.
	assert.Equal(t, "ints", structField.GetFields()[0].GetName())
	assert.Equal(t, "vectors", structField.GetFields()[1].GetName())
}

func TestValidateAddStructFieldRequest(t *testing.T) {
	baseSchema := &schemapb.CollectionSchema{
		Name: "test_collection",
		Fields: []*schemapb.FieldSchema{
			{
				Name:     "pk",
				DataType: schemapb.DataType_Int64,
			},
			{
				FieldID:    101,
				Name:       "vec",
				DataType:   schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "8"}},
			},
		},
	}

	t.Run("valid", func(t *testing.T) {
		err := validateAddStructFieldRequest(proto.Clone(baseSchema).(*schemapb.CollectionSchema), newAddStructFieldSchema("profile"))
		require.NoError(t, err)
	})

	t.Run("vector sub-field on a collection without vector field", func(t *testing.T) {
		schema := proto.Clone(baseSchema).(*schemapb.CollectionSchema)
		schema.Fields = schema.Fields[:1]
		// A collection without a vector field may gain one through a struct sub-field.
		require.NoError(t, validateAddStructFieldRequest(schema, newAddStructFieldSchema("profile")))
	})

	t.Run("invalid struct evictable value", func(t *testing.T) {
		structField := newAddStructFieldSchema("profile")
		structField.TypeParams = append(structField.TypeParams, &commonpb.KeyValuePair{Key: common.EvictableKey, Value: "not-bool"})

		err := validateAddStructFieldRequest(proto.Clone(baseSchema).(*schemapb.CollectionSchema), structField)
		require.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "invalid evictable value for struct field profile")
	})

	t.Run("invalid nested evictable value", func(t *testing.T) {
		structField := newAddStructFieldSchema("profile")
		structField.Fields[0].TypeParams = append(structField.Fields[0].TypeParams, &commonpb.KeyValuePair{Key: common.EvictableKey, Value: "t"})

		err := validateAddStructFieldRequest(proto.Clone(baseSchema).(*schemapb.CollectionSchema), structField)
		require.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "invalid evictable value for field ints")
	})

	t.Run("struct must be nullable", func(t *testing.T) {
		structField := newAddStructFieldSchema("profile")
		structField.Nullable = false

		err := validateAddStructFieldRequest(proto.Clone(baseSchema).(*schemapb.CollectionSchema), structField)
		require.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "added struct field must be nullable")
	})

	t.Run("duplicate parent name", func(t *testing.T) {
		err := validateAddStructFieldRequest(proto.Clone(baseSchema).(*schemapb.CollectionSchema), newAddStructFieldSchema("pk"))
		require.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "duplicated field name pk")
	})

	t.Run("duplicate transformed sub field name", func(t *testing.T) {
		schema := proto.Clone(baseSchema).(*schemapb.CollectionSchema)
		schema.Fields = append(schema.Fields, &schemapb.FieldSchema{
			Name:     "profile[ints]",
			DataType: schemapb.DataType_Int64,
		})

		err := validateAddStructFieldRequest(schema, newAddStructFieldSchema("profile"))
		require.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "duplicated field name profile[ints]")
	})

	t.Run("max field count includes struct parent", func(t *testing.T) {
		paramtable.Get().Save(paramtable.Get().ProxyCfg.MaxFieldNum.Key, "3")
		defer paramtable.Get().Reset(paramtable.Get().ProxyCfg.MaxFieldNum.Key)

		err := validateAddStructFieldRequest(proto.Clone(baseSchema).(*schemapb.CollectionSchema), newAddStructFieldSchema("profile"))
		require.Error(t, err)
		assert.Contains(t, err.Error(), "maximum field's number should be limited to 3")
	})

	t.Run("vector count includes array of vector sub field", func(t *testing.T) {
		paramtable.Get().Save(paramtable.Get().ProxyCfg.MaxVectorFieldNum.Key, "0")
		defer paramtable.Get().Reset(paramtable.Get().ProxyCfg.MaxVectorFieldNum.Key)

		err := validateAddStructFieldRequest(proto.Clone(baseSchema).(*schemapb.CollectionSchema), newAddStructFieldSchema("profile"))
		require.Error(t, err)
		assert.Contains(t, err.Error(), "maximum vector field's number should be limited to 0")
	})
}

func newAddStructFieldSchema(name string) *schemapb.StructArrayFieldSchema {
	return &schemapb.StructArrayFieldSchema{
		Name:     name,
		Nullable: true,
		Fields: []*schemapb.FieldSchema{
			{
				Name:        "ints",
				DataType:    schemapb.DataType_Array,
				ElementType: schemapb.DataType_Int64,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.MaxCapacityKey, Value: "16"},
				},
			},
			{
				Name:        "vectors",
				DataType:    schemapb.DataType_ArrayOfVector,
				ElementType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.DimKey, Value: "8"},
					{Key: common.MaxCapacityKey, Value: "16"},
				},
			},
		},
	}
}

func TestDDLTaskMalformedSchema(t *testing.T) {
	ctx := context.Background()
	createTask := &CreateCollectionTask{
		CreateCollectionRequest: &milvuspb.CreateCollectionRequest{
			Base:           &commonpb.MsgBase{},
			CollectionName: "invalid_schema",
			Schema:         []byte{0xff},
		},
	}
	addFieldTask := &AddCollectionFieldTask{
		AddCollectionFieldRequest: &milvuspb.AddCollectionFieldRequest{
			CollectionName: "invalid_schema",
			Schema:         []byte{0xff},
		},
		oldSchema: &schemapb.CollectionSchema{},
	}
	for _, tc := range []struct {
		name       string
		preExecute func(context.Context) error
	}{
		{name: "create collection", preExecute: createTask.PreExecute},
		{name: "add field", preExecute: addFieldTask.PreExecute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.preExecute(ctx)
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			assert.ErrorIs(t, err, proto.Error)
			status := merr.Status(err)
			assert.Equal(t, int32(1100), status.GetCode())
			assert.Equal(t, "true", status.GetExtraInfo()[merr.InputErrorFlagKey])
			assert.False(t, status.GetRetriable())
			assert.Contains(t, status.GetReason(), "schema")
			assert.Contains(t, status.GetReason(), "invalid_schema")
			assert.Contains(t, status.GetReason(), "proto:")
		})
	}
}

func TestCreateCollectionTask(t *testing.T) {
	mix := NewMixCoordMock()
	ctx := context.Background()
	shardsNum := common.DefaultShardsNum
	prefix := "TestCreateCollectionTask"
	dbName := ""
	collectionName := prefix + funcutil.GenRandomStr()
	int64Field := "int64"
	floatVecField := "fvec"
	varCharField := "varChar"

	fieldName2Type := make(map[string]schemapb.DataType)
	fieldName2Type[int64Field] = schemapb.DataType_Int64
	fieldName2Type[varCharField] = schemapb.DataType_VarChar
	fieldName2Type[floatVecField] = schemapb.DataType_FloatVector
	schema := constructCollectionSchemaByDataType(collectionName, fieldName2Type, int64Field, false)
	var marshaledSchema []byte
	marshaledSchema, err := proto.Marshal(schema)
	assert.NoError(t, err)

	task := &CreateCollectionTask{
		Condition: NewTaskCondition(ctx),
		CreateCollectionRequest: &milvuspb.CreateCollectionRequest{
			Base:           nil,
			DbName:         dbName,
			CollectionName: collectionName,
			Schema:         marshaledSchema,
			ShardsNum:      shardsNum,
		},
		ctx:      ctx,
		mixCoord: mix,
		result:   nil,
		schema:   nil,
	}

	t.Run("on enqueue", func(t *testing.T) {
		err := task.OnEnqueue()
		assert.NoError(t, err)
		assert.Equal(t, commonpb.MsgType_CreateCollection, task.Type())
	})

	t.Run("ctx", func(t *testing.T) {
		traceCtx := task.TraceCtx()
		assert.NotNil(t, traceCtx)
	})

	t.Run("id", func(t *testing.T) {
		id := UniqueID(uniquegenerator.GetUniqueIntGeneratorIns().GetInt())
		task.SetID(id)
		assert.Equal(t, id, task.ID())
	})

	t.Run("name", func(t *testing.T) {
		assert.Equal(t, CreateCollectionTaskName, task.Name())
	})

	t.Run("ts", func(t *testing.T) {
		ts := Timestamp(time.Now().UnixNano())
		task.SetTs(ts)
		assert.Equal(t, ts, task.BeginTs())
		assert.Equal(t, ts, task.EndTs())
	})

	t.Run("process task", func(t *testing.T) {
		var err error

		err = task.PreExecute(ctx)
		assert.NoError(t, err)

		err = task.Execute(ctx)
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, task.result.ErrorCode)

		// recreate -> fail
		err = task.Execute(ctx)
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, task.result.ErrorCode)

		err = task.PostExecute(ctx)
		assert.NoError(t, err)
	})

	t.Run("PreExecute", func(t *testing.T) {
		var err error

		err = task.PreExecute(ctx)
		assert.NoError(t, err)

		paramtable.Get().Save(paramtable.Get().ProxyCfg.MustUsePartitionKey.Key, "true")
		err = task.PreExecute(ctx)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterMissing)
		paramtable.Get().Reset(paramtable.Get().ProxyCfg.MustUsePartitionKey.Key)

		task.Schema = []byte{0x1, 0x2, 0x3, 0x4}
		err = task.PreExecute(ctx)
		assert.Error(t, err)
		task.Schema = marshaledSchema

		task.ShardsNum = paramtable.Get().ProxyCfg.MaxShardNum.GetAsInt32() + 1
		err = task.PreExecute(ctx)
		assert.Error(t, err)
		task.ShardsNum = shardsNum

		reqBackup := proto.Clone(task.CreateCollectionRequest).(*milvuspb.CreateCollectionRequest)
		schemaBackup := proto.Clone(schema).(*schemapb.CollectionSchema)

		schemaWithTooManyFields := &schemapb.CollectionSchema{
			Name:        collectionName,
			Description: "",
			AutoID:      false,
			Fields:      make([]*schemapb.FieldSchema, paramtable.Get().ProxyCfg.MaxFieldNum.GetAsInt32()+1),
		}
		marshaledSchemaWithTooManyFields, err := proto.Marshal(schemaWithTooManyFields)
		assert.NoError(t, err)
		task.Schema = marshaledSchemaWithTooManyFields
		err = task.PreExecute(ctx)
		assert.Error(t, err)

		// too many vector fields
		schema = proto.Clone(schemaBackup).(*schemapb.CollectionSchema)
		schema.Fields = append(schema.Fields, schema.Fields[0])
		for i := 0; i < paramtable.Get().ProxyCfg.MaxVectorFieldNum.GetAsInt(); i++ {
			schema.Fields = append(schema.Fields, &schemapb.FieldSchema{
				FieldID:      101,
				Name:         floatVecField + "_" + strconv.Itoa(i),
				IsPrimaryKey: false,
				Description:  "",
				DataType:     schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{
						Key:   common.DimKey,
						Value: strconv.Itoa(testVecDim),
					},
				},
				IndexParams: nil,
				AutoID:      false,
			})
		}
		tooManyVectorFieldsSchema, err := proto.Marshal(schema)
		assert.NoError(t, err)
		task.Schema = tooManyVectorFieldsSchema
		err = task.PreExecute(ctx)
		assert.Error(t, err)

		// without vector field
		schema = &schemapb.CollectionSchema{
			Name:        collectionName,
			Description: "",
			AutoID:      false,
			Fields: []*schemapb.FieldSchema{
				{
					Name:         "id",
					DataType:     schemapb.DataType_Int64,
					IsPrimaryKey: true,
				},
			},
		}
		noVectorSchema, err := proto.Marshal(schema)
		assert.NoError(t, err)
		task.Schema = noVectorSchema
		paramtable.Get().Save(paramtable.Get().CommonCfg.EnableCollectionWithoutVector.Key, "false")
		err = task.PreExecute(ctx)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "schema does not contain vector field")
		paramtable.Get().Reset(paramtable.Get().CommonCfg.EnableCollectionWithoutVector.Key)
		err = task.PreExecute(ctx)
		assert.NoError(t, err)

		task.CreateCollectionRequest = reqBackup

		// validateCollectionName
		schema = proto.Clone(schemaBackup).(*schemapb.CollectionSchema)
		schema.Name = " " // empty
		emptyNameSchema, err := proto.Marshal(schema)
		assert.NoError(t, err)
		task.Schema = emptyNameSchema
		err = task.PreExecute(ctx)
		assert.Error(t, err)

		schema.Name = prefix
		for i := 0; i < paramtable.Get().ProxyCfg.MaxNameLength.GetAsInt(); i++ {
			schema.Name += strconv.Itoa(i % 10)
		}
		tooLongNameSchema, err := proto.Marshal(schema)
		assert.NoError(t, err)
		task.Schema = tooLongNameSchema
		err = task.PreExecute(ctx)
		assert.Error(t, err)

		schema = proto.Clone(schemaBackup).(*schemapb.CollectionSchema)
		schema.Description = strings.Repeat("a", paramtable.Get().ProxyCfg.MaxCollectionDescriptionLength.GetAsInt()+1)
		tooLongDescriptionSchema, err := proto.Marshal(schema)
		assert.NoError(t, err)
		task.Schema = tooLongDescriptionSchema
		err = task.PreExecute(ctx)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)

		schema.Name = "$" // invalid first char
		invalidFirstCharSchema, err := proto.Marshal(schema)
		assert.NoError(t, err)
		task.Schema = invalidFirstCharSchema
		err = task.PreExecute(ctx)
		assert.Error(t, err)

		// validateDuplicatedFieldName
		schema = proto.Clone(schemaBackup).(*schemapb.CollectionSchema)
		schema.Fields = append(schema.Fields, schema.Fields[0])
		duplicatedFieldsSchema, err := proto.Marshal(schema)
		assert.NoError(t, err)
		task.Schema = duplicatedFieldsSchema
		err = task.PreExecute(ctx)
		assert.Error(t, err)

		// validatePrimaryKey
		schema = proto.Clone(schemaBackup).(*schemapb.CollectionSchema)
		for idx := range schema.Fields {
			schema.Fields[idx].IsPrimaryKey = false
		}
		noPrimaryFieldsSchema, err := proto.Marshal(schema)
		assert.NoError(t, err)
		task.Schema = noPrimaryFieldsSchema
		err = task.PreExecute(ctx)
		assert.Error(t, err)

		// validateFieldName
		schema = proto.Clone(schemaBackup).(*schemapb.CollectionSchema)
		for idx := range schema.Fields {
			schema.Fields[idx].Name = "$"
		}
		invalidFieldNameSchema, err := proto.Marshal(schema)
		assert.NoError(t, err)
		task.Schema = invalidFieldNameSchema
		err = task.PreExecute(ctx)
		assert.Error(t, err)

		// validateMaxLengthPerRow
		schema = proto.Clone(schemaBackup).(*schemapb.CollectionSchema)
		for idx := range schema.Fields {
			if schema.Fields[idx].DataType == schemapb.DataType_VarChar {
				schema.Fields[idx].TypeParams = nil
			}
		}
		noTypeParamsSchema, err := proto.Marshal(schema)
		assert.NoError(t, err)
		task.Schema = noTypeParamsSchema
		err = task.PreExecute(ctx)
		assert.Error(t, err)

		// ValidateVectorField
		schema = proto.Clone(schemaBackup).(*schemapb.CollectionSchema)
		for idx := range schema.Fields {
			if schema.Fields[idx].DataType == schemapb.DataType_FloatVector ||
				schema.Fields[idx].DataType == schemapb.DataType_BinaryVector {
				schema.Fields[idx].TypeParams = nil
			}
		}
		noDimSchema, err := proto.Marshal(schema)
		assert.NoError(t, err)
		task.Schema = noDimSchema
		err = task.PreExecute(ctx)
		assert.Error(t, err)

		// ValidateVectorField
		schema = proto.Clone(schemaBackup).(*schemapb.CollectionSchema)
		for _, field := range schema.Fields {
			field.TypeParams = append(field.TypeParams, &commonpb.KeyValuePair{
				Key:   common.FieldSkipLoadKey,
				Value: "true",
			})
		}

		// Validate default load list
		skipLoadSchema, err := proto.Marshal(schema)
		assert.NoError(t, err)
		task.Schema = skipLoadSchema
		err = task.PreExecute(ctx)
		assert.Error(t, err)

		schema = proto.Clone(schemaBackup).(*schemapb.CollectionSchema)
		for idx := range schema.Fields {
			if schema.Fields[idx].DataType == schemapb.DataType_FloatVector ||
				schema.Fields[idx].DataType == schemapb.DataType_BinaryVector {
				schema.Fields[idx].TypeParams = []*commonpb.KeyValuePair{
					{
						Key:   common.DimKey,
						Value: "not int",
					},
				}
			}
		}
		dimNotIntSchema, err := proto.Marshal(schema)
		assert.NoError(t, err)
		task.Schema = dimNotIntSchema
		err = task.PreExecute(ctx)
		assert.Error(t, err)

		schema = proto.Clone(schemaBackup).(*schemapb.CollectionSchema)
		for idx := range schema.Fields {
			if schema.Fields[idx].DataType == schemapb.DataType_FloatVector ||
				schema.Fields[idx].DataType == schemapb.DataType_BinaryVector {
				schema.Fields[idx].TypeParams = []*commonpb.KeyValuePair{
					{
						Key:   common.DimKey,
						Value: strconv.Itoa(paramtable.Get().ProxyCfg.MaxDimension.GetAsInt() + 1),
					},
				}
			}
		}
		tooLargeDimSchema, err := proto.Marshal(schema)
		assert.NoError(t, err)
		task.Schema = tooLargeDimSchema
		err = task.PreExecute(ctx)
		assert.Error(t, err)

		schema = proto.Clone(schemaBackup).(*schemapb.CollectionSchema)
		schema.Fields[1].DataType = schemapb.DataType_BinaryVector
		schema.Fields[1].TypeParams = []*commonpb.KeyValuePair{
			{
				Key:   common.DimKey,
				Value: strconv.Itoa(paramtable.Get().ProxyCfg.MaxDimension.GetAsInt() + 1),
			},
		}
		binaryTooLargeDimSchema, err := proto.Marshal(schema)
		assert.NoError(t, err)
		task.Schema = binaryTooLargeDimSchema
		err = task.PreExecute(ctx)
		assert.Error(t, err)

		schema = proto.Clone(schemaBackup).(*schemapb.CollectionSchema)
		lastFieldID := schema.Fields[len(schema.Fields)-1].FieldID
		schema.Fields = append(schema.Fields, &schemapb.FieldSchema{
			FieldID:      lastFieldID + 1,
			Name:         "second_vector",
			IsPrimaryKey: false,
			Description:  "",
			DataType:     schemapb.DataType_FloatVector,
			TypeParams: []*commonpb.KeyValuePair{
				{
					Key:   common.DimKey,
					Value: strconv.Itoa(128),
				},
			},
			IndexParams: nil,
			AutoID:      false,
		})
		twoVecFieldsSchema, err := proto.Marshal(schema)
		assert.NoError(t, err)
		task.Schema = twoVecFieldsSchema
		err = task.PreExecute(ctx)
		if enableMultipleVectorFields {
			assert.NoError(t, err)
		} else {
			assert.Error(t, err)
		}

		task.CreateCollectionRequest = reqBackup

		// Test StructArrayField validation
		structArrayFieldSchema := constructCollectionSchemaWithStructArrayField(collectionName+"_struct", testStructArrayField, false)

		// Test valid StructArrayField
		validStructSchema, err := proto.Marshal(structArrayFieldSchema)
		assert.NoError(t, err)
		task.Schema = validStructSchema
		err = task.PreExecute(ctx)
		assert.NoError(t, err)

		// Test invalid StructArrayField - empty fields
		invalidStructSchema := proto.Clone(structArrayFieldSchema).(*schemapb.CollectionSchema)
		invalidStructSchema.StructArrayFields[0].Fields = []*schemapb.FieldSchema{} // Empty fields
		invalidStructSchemaBytes, err := proto.Marshal(invalidStructSchema)
		assert.NoError(t, err)
		task.Schema = invalidStructSchemaBytes
		err = task.PreExecute(ctx)
		assert.Error(t, err)

		// Test invalid StructArrayField - invalid field name
		invalidStructSchema2 := proto.Clone(structArrayFieldSchema).(*schemapb.CollectionSchema)
		invalidStructSchema2.StructArrayFields[0].Fields[0].Name = "$invalid" // Invalid field name
		invalidStructSchema2Bytes, err := proto.Marshal(invalidStructSchema2)
		assert.NoError(t, err)
		task.Schema = invalidStructSchema2Bytes
		err = task.PreExecute(ctx)
		assert.Error(t, err)

		// Test invalid StructArrayField - non-array/non-vector-array sub-field
		invalidStructSchema3 := proto.Clone(structArrayFieldSchema).(*schemapb.CollectionSchema)
		invalidStructSchema3.StructArrayFields[0].Fields[0].DataType = schemapb.DataType_Int64 // Should be Array or ArrayOfVector
		invalidStructSchema3Bytes, err := proto.Marshal(invalidStructSchema3)
		assert.NoError(t, err)
		task.Schema = invalidStructSchema3Bytes
		err = task.PreExecute(ctx)
		assert.Error(t, err)

		ttlFieldSchema := constructCollectionSchemaWithTTLField(collectionName+"_ttl", testTTLField)

		// Test invalid ttl field - ttl field not found
		ttlFieldSchemaBytes, err := proto.Marshal(ttlFieldSchema)
		assert.NoError(t, err)
		task.Properties = make([]*commonpb.KeyValuePair, 0)
		task.Schema = ttlFieldSchemaBytes
		task.Properties = append(task.Properties, &commonpb.KeyValuePair{
			Key:   common.CollectionTTLFieldKey,
			Value: "invalid",
		})
		err = task.PreExecute(ctx)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)

		// Test invalid ttl field - exist with collection ttl
		task.Properties = make([]*commonpb.KeyValuePair, 0)
		task.Properties = append(task.Properties, &commonpb.KeyValuePair{
			Key:   common.CollectionTTLFieldKey,
			Value: testTTLField,
		})
		task.Properties = append(task.Properties, &commonpb.KeyValuePair{
			Key:   common.CollectionTTLConfigKey,
			Value: "100",
		})
		err = task.PreExecute(ctx)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)

		// Test invalid ttl field - ttl field is not timestamptz
		task.Properties = make([]*commonpb.KeyValuePair, 0)
		task.Properties = append(task.Properties, &commonpb.KeyValuePair{
			Key:   common.CollectionTTLFieldKey,
			Value: "pk",
		})
		err = task.PreExecute(ctx)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)

		// Restore original schema for remaining tests
		task.CreateCollectionRequest = reqBackup
	})

	t.Run("specify dynamic field", func(t *testing.T) {
		dynamicField := &schemapb.FieldSchema{
			Name:      "json",
			IsDynamic: true,
		}
		var marshaledSchema []byte
		schema2 := &schemapb.CollectionSchema{
			Name:   collectionName,
			Fields: append(schema.Fields, dynamicField),
		}
		marshaledSchema, err := proto.Marshal(schema2)
		assert.NoError(t, err)

		task2 := &CreateCollectionTask{
			Condition: NewTaskCondition(ctx),
			CreateCollectionRequest: &milvuspb.CreateCollectionRequest{
				Base:           nil,
				DbName:         dbName,
				CollectionName: collectionName,
				Schema:         marshaledSchema,
				ShardsNum:      shardsNum,
			},
			ctx:      ctx,
			mixCoord: mix,
			result:   nil,
			schema:   nil,
		}

		err = task2.OnEnqueue()
		assert.NoError(t, err)

		err = task2.PreExecute(ctx)
		assert.Error(t, err)
	})

	t.Run("collection with embedding function ", func(t *testing.T) {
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
		schema.Functions = []*schemapb.FunctionSchema{
			{
				Name:             "test",
				Type:             schemapb.FunctionType_TextEmbedding,
				InputFieldNames:  []string{varCharField},
				OutputFieldNames: []string{floatVecField},
				Params: []*commonpb.KeyValuePair{
					{Key: "provider", Value: "openai"},
					{Key: "model_name", Value: "text-embedding-ada-002"},
					{Key: "credential", Value: "mock"},
					{Key: "dim", Value: "128"},
				},
			},
		}

		marshaledSchema, err := proto.Marshal(schema)
		assert.NoError(t, err)

		task2 := &CreateCollectionTask{
			Condition: NewTaskCondition(ctx),
			CreateCollectionRequest: &milvuspb.CreateCollectionRequest{
				Base:           nil,
				DbName:         dbName,
				CollectionName: collectionName,
				Schema:         marshaledSchema,
				ShardsNum:      shardsNum,
			},
			ctx:      ctx,
			mixCoord: mix,
			result:   nil,
			schema:   nil,
		}

		err = task2.OnEnqueue()
		assert.NoError(t, err)

		err = task2.PreExecute(ctx)
		assert.NoError(t, err)
	})
}

func TestCreateCollectionTaskMilvusTableStruct(t *testing.T) {
	ctx := context.Background()
	for _, dataType := range []schemapb.DataType{schemapb.DataType_Array, schemapb.DataType_ArrayOfVector} {
		for _, elementNullable := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/element_nullable=%t", dataType, elementNullable), func(t *testing.T) {
				elementType := schemapb.DataType_Int64
				params := []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "16"}}
				if dataType == schemapb.DataType_ArrayOfVector {
					elementType = schemapb.DataType_FloatVector
					params = append(params, &commonpb.KeyValuePair{Key: common.DimKey, Value: "8"})
				}
				schema := &schemapb.CollectionSchema{
					Name: "milvus_table_struct", ExternalSource: "s3://bucket/snapshot.json",
					ExternalSpec: `{"format":"milvus-table","extfs":{"cloud_provider":"aws","region":"us-east-1","anonymous":"true"}}`,
					Fields: []*schemapb.FieldSchema{
						{Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true, ExternalField: "pk"},
						{Name: "vec", DataType: schemapb.DataType_FloatVector, ExternalField: "vec", TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "8"}}},
					},
					StructArrayFields: []*schemapb.StructArrayFieldSchema{{
						Name: "items", ExternalField: "items", Nullable: true,
						Fields: []*schemapb.FieldSchema{{
							Name: "value", DataType: dataType, ElementType: elementType,
							ElementNullable: elementNullable, TypeParams: params,
						}},
					}},
				}
				encoded, err := proto.Marshal(schema)
				require.NoError(t, err)
				task := &CreateCollectionTask{
					ctx: ctx, Condition: NewTaskCondition(ctx),
					CreateCollectionRequest: &milvuspb.CreateCollectionRequest{CollectionName: schema.Name, Schema: encoded, ShardsNum: 1},
				}
				require.NoError(t, task.OnEnqueue())
				require.NoError(t, task.PreExecute(ctx))
				resolved := &schemapb.CollectionSchema{}
				require.NoError(t, proto.Unmarshal(task.Schema, resolved))
				child := resolved.StructArrayFields[0].Fields[0]
				require.Equal(t, "items[value]", child.Name)
				require.Equal(t, "items[value]", child.ExternalField)
				require.Equal(t, elementNullable, child.ElementNullable)
				require.True(t, child.Nullable)
			})
		}
	}
}

func TestCreateCollectionEvictableValidation(t *testing.T) {
	ctx := context.Background()
	baseSchema := &schemapb.CollectionSchema{
		Name: "test_create_collection_evictable",
		Fields: []*schemapb.FieldSchema{
			{Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{
				Name:       "vector",
				DataType:   schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "8"}},
			},
		},
	}

	newTask := func(t *testing.T, schema *schemapb.CollectionSchema, properties []*commonpb.KeyValuePair) *CreateCollectionTask {
		t.Helper()
		marshaledSchema, err := proto.Marshal(schema)
		require.NoError(t, err)
		return &CreateCollectionTask{
			Condition: NewTaskCondition(ctx),
			CreateCollectionRequest: &milvuspb.CreateCollectionRequest{
				Base:           commonpbutil.NewMsgBase(),
				CollectionName: schema.GetName(),
				Schema:         marshaledSchema,
				ShardsNum:      common.DefaultShardsNum,
				Properties:     properties,
			},
			ctx:      ctx,
			mixCoord: NewMixCoordMock(),
		}
	}

	t.Run("collection rejects field-only key", func(t *testing.T) {
		task := newTask(t, proto.Clone(baseSchema).(*schemapb.CollectionSchema), []*commonpb.KeyValuePair{
			{Key: common.EvictableKey, Value: "false"},
		})
		err := task.PreExecute(ctx)
		require.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "only allowed at field level")
	})

	t.Run("collection rejects invalid default", func(t *testing.T) {
		task := newTask(t, proto.Clone(baseSchema).(*schemapb.CollectionSchema), []*commonpb.KeyValuePair{
			{Key: common.EvictableScalarFieldKey, Value: "not-bool"},
		})
		err := task.PreExecute(ctx)
		require.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "invalid evictable value")
	})

	t.Run("ordinary field rejects invalid value", func(t *testing.T) {
		schema := proto.Clone(baseSchema).(*schemapb.CollectionSchema)
		schema.Fields[0].TypeParams = []*commonpb.KeyValuePair{{Key: common.EvictableKey, Value: "t"}}
		task := newTask(t, schema, nil)
		err := task.PreExecute(ctx)
		require.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "invalid evictable value for field id")
	})

	t.Run("struct and nested fields reject invalid values", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			mutate func(*schemapb.StructArrayFieldSchema)
			want   string
		}{
			{
				name: "struct field",
				mutate: func(field *schemapb.StructArrayFieldSchema) {
					field.TypeParams = append(field.TypeParams, &commonpb.KeyValuePair{Key: common.EvictableKey, Value: "yes"})
				},
				want: "invalid evictable value for struct field profile",
			},
			{
				name: "nested field",
				mutate: func(field *schemapb.StructArrayFieldSchema) {
					field.Fields[0].TypeParams = append(field.Fields[0].TypeParams, &commonpb.KeyValuePair{Key: common.EvictableKey, Value: "0"})
				},
				want: "invalid evictable value for field ints",
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				schema := proto.Clone(baseSchema).(*schemapb.CollectionSchema)
				structField := newAddStructFieldSchema("profile")
				structField.Nullable = false
				tc.mutate(structField)
				schema.StructArrayFields = []*schemapb.StructArrayFieldSchema{structField}
				task := newTask(t, schema, nil)
				err := task.PreExecute(ctx)
				require.Error(t, err)
				assert.ErrorIs(t, err, merr.ErrParameterInvalid)
				assert.Contains(t, err.Error(), tc.want)
			})
		}
	})
}

func TestCreateCollectionTaskExternalCollection(t *testing.T) {
	mix := NewMixCoordMock()
	ctx := context.Background()
	collectionName := "external_collection_" + funcutil.GenRandomStr()

	buildExternalSchema := func() *schemapb.CollectionSchema {
		return &schemapb.CollectionSchema{
			Name:           collectionName,
			ExternalSource: "s3://bucket/prefix",
			ExternalSpec:   `{"format":"parquet","extfs":{"cloud_provider":"aws","region":"us-east-1","anonymous":"true"}}`,
			Fields: []*schemapb.FieldSchema{
				{
					FieldID:       1,
					Name:          "text_field",
					DataType:      schemapb.DataType_VarChar,
					ExternalField: "text_col",
					TypeParams: []*commonpb.KeyValuePair{
						{Key: common.MaxLengthKey, Value: "64"},
					},
				},
				{
					FieldID:       2,
					Name:          "vec_field",
					DataType:      schemapb.DataType_FloatVector,
					ExternalField: "vec_col",
					TypeParams: []*commonpb.KeyValuePair{
						{Key: common.DimKey, Value: "16"},
					},
				},
			},
		}
	}

	marshal := func(schema *schemapb.CollectionSchema) []byte {
		bytes, err := proto.Marshal(schema)
		require.NoError(t, err)
		return bytes
	}

	task := &CreateCollectionTask{
		Condition: NewTaskCondition(ctx),
		CreateCollectionRequest: &milvuspb.CreateCollectionRequest{
			CollectionName: collectionName,
			Schema:         marshal(buildExternalSchema()),
			ShardsNum:      common.DefaultShardsNum,
		},
		ctx:      ctx,
		mixCoord: mix,
	}

	t.Run("valid external schema", func(t *testing.T) {
		err := task.OnEnqueue()
		require.NoError(t, err)
		err = task.PreExecute(ctx)
		require.NoError(t, err)
	})

	for _, tc := range []struct {
		name string
		want string
	}{
		{"external_source", "both set or both empty"},
		{"external_spec", "both set or both empty"},
		{"cloud_provider", "extfs.cloud_provider is required"},
	} {
		t.Run("missing "+tc.name, func(t *testing.T) {
			schema := buildExternalSchema()
			switch tc.name {
			case "external_source":
				schema.ExternalSource = ""
			case "external_spec":
				schema.ExternalSpec = ""
			case "cloud_provider":
				schema.ExternalSpec = `{"format":"parquet"}`
			}
			freshTask := &CreateCollectionTask{
				Condition: NewTaskCondition(ctx),
				CreateCollectionRequest: &milvuspb.CreateCollectionRequest{
					CollectionName: collectionName,
					Schema:         marshal(schema),
					ShardsNum:      common.DefaultShardsNum,
				},
				ctx:      ctx,
				mixCoord: mix,
			}
			require.NoError(t, freshTask.OnEnqueue())
			err := freshTask.PreExecute(ctx)
			if tc.name == "cloud_provider" {
				require.ErrorIs(t, err, merr.ErrParameterMissing)
			} else {
				require.ErrorIs(t, err, merr.ErrParameterInvalid)
			}
			require.Contains(t, err.Error(), tc.want)
		})
	}

	t.Run("source spec without external field rejected", func(t *testing.T) {
		schema := buildExternalSchema()
		for _, field := range schema.GetFields() {
			field.ExternalField = ""
		}
		freshTask := &CreateCollectionTask{
			Condition: NewTaskCondition(ctx),
			CreateCollectionRequest: &milvuspb.CreateCollectionRequest{
				CollectionName: collectionName,
				Schema:         marshal(schema),
				ShardsNum:      common.DefaultShardsNum,
			},
			ctx:      ctx,
			mixCoord: mix,
		}
		err := freshTask.OnEnqueue()
		require.NoError(t, err)
		err = freshTask.PreExecute(ctx)
		require.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "external_field mappings")
	})

	t.Run("virtual PK injected after PreExecute", func(t *testing.T) {
		schema := buildExternalSchema()
		freshTask := &CreateCollectionTask{
			Condition: NewTaskCondition(ctx),
			CreateCollectionRequest: &milvuspb.CreateCollectionRequest{
				CollectionName: collectionName,
				Schema:         marshal(schema),
				ShardsNum:      common.DefaultShardsNum,
			},
			ctx:      ctx,
			mixCoord: mix,
		}
		err := freshTask.OnEnqueue()
		require.NoError(t, err)
		err = freshTask.PreExecute(ctx)
		require.NoError(t, err)

		// After PreExecute, schema should have virtual PK prepended
		assert.Equal(t, common.VirtualPKFieldName, freshTask.schema.Fields[0].Name)
		assert.True(t, freshTask.schema.Fields[0].IsPrimaryKey)
		assert.True(t, freshTask.schema.Fields[0].AutoID)
		assert.Equal(t, schemapb.DataType_Int64, freshTask.schema.Fields[0].DataType)
		// Original fields should follow
		assert.Equal(t, "text_field", freshTask.schema.Fields[1].Name)
		assert.Equal(t, "vec_field", freshTask.schema.Fields[2].Name)
	})

	t.Run("dynamic field forbidden", func(t *testing.T) {
		schema := buildExternalSchema()
		schema.EnableDynamicField = true
		task.Schema = marshal(schema)
		err := task.PreExecute(ctx)
		assert.Error(t, err)
	})

	t.Run("partition key forbidden", func(t *testing.T) {
		schema := buildExternalSchema()
		schema.Fields[0].IsPartitionKey = true
		task.Schema = marshal(schema)
		err := task.PreExecute(ctx)
		assert.Error(t, err)
	})

	t.Run("clustering key forbidden", func(t *testing.T) {
		schema := buildExternalSchema()
		schema.Fields[0].IsClusteringKey = true
		task.Schema = marshal(schema)
		err := task.PreExecute(ctx)
		assert.Error(t, err)
	})

	t.Run("auto id forbidden", func(t *testing.T) {
		schema := buildExternalSchema()
		schema.Fields[0].AutoID = true
		task.Schema = marshal(schema)
		err := task.PreExecute(ctx)
		assert.Error(t, err)
	})

	t.Run("text match allowed", func(t *testing.T) {
		schema := buildExternalSchema()
		schema.Fields[0].TypeParams = append(schema.Fields[0].TypeParams,
			&commonpb.KeyValuePair{
				Key:   "enable_match",
				Value: "true",
			},
			&commonpb.KeyValuePair{
				Key:   common.EnableAnalyzerKey,
				Value: "true",
			})
		task.Schema = marshal(schema)
		err := task.PreExecute(ctx)
		assert.NoError(t, err)
	})

	t.Run("struct field supported", func(t *testing.T) {
		schema := buildExternalSchema()
		schema.StructArrayFields = []*schemapb.StructArrayFieldSchema{
			{
				FieldID:       3,
				Name:          "struct_array_field",
				ExternalField: "struct_array_field",
				Fields: []*schemapb.FieldSchema{
					{
						FieldID:     4,
						Name:        "nested_array",
						DataType:    schemapb.DataType_Array,
						ElementType: schemapb.DataType_Int64,
						TypeParams: []*commonpb.KeyValuePair{
							{Key: common.MaxCapacityKey, Value: "10"},
						},
					},
				},
			},
		}
		task.Schema = marshal(schema)
		err := task.PreExecute(ctx)
		require.NoError(t, err)
		resolved := &schemapb.CollectionSchema{}
		require.NoError(t, proto.Unmarshal(task.Schema, resolved))
		require.Equal(t, "struct_array_field[nested_array]", resolved.GetStructArrayFields()[0].GetFields()[0].GetExternalField())
	})
}

func TestHasCollectionTask(t *testing.T) {
	metacache.MockPublishedSchemaForTest(t)
	mixc := NewMixCoordMock()
	defer mixc.Close()
	ctx := context.Background()
	cache, err := initMetaCache(ctx, mixc)
	assert.NoError(t, err)
	prefix := "TestHasCollectionTask"
	dbName := ""
	collectionName := prefix + funcutil.GenRandomStr()

	shardsNum := int32(2)
	int64Field := "int64"
	floatVecField := "fvec"
	dim := 128

	schema := constructCollectionSchema(int64Field, floatVecField, dim, collectionName)
	marshaledSchema, err := proto.Marshal(schema)
	assert.NoError(t, err)

	createColReq := &milvuspb.CreateCollectionRequest{
		Base: &commonpb.MsgBase{
			MsgType:   commonpb.MsgType_DropCollection,
			MsgID:     100,
			Timestamp: 100,
		},
		DbName:         dbName,
		CollectionName: collectionName,
		Schema:         marshaledSchema,
		ShardsNum:      shardsNum,
	}

	// CreateCollection
	task := &HasCollectionTask{
		baseTask:  baseTask{MetaCache: cache},
		Condition: NewTaskCondition(ctx),
		HasCollectionRequest: &milvuspb.HasCollectionRequest{
			Base: &commonpb.MsgBase{
				MsgType:   commonpb.MsgType_HasCollection,
				MsgID:     100,
				Timestamp: 100,
			},
			DbName:         dbName,
			CollectionName: collectionName,
		},
		ctx:      ctx,
		mixCoord: mixc,
		result:   nil,
	}
	task.OnEnqueue()
	task.PreExecute(ctx)

	assert.Equal(t, commonpb.MsgType_HasCollection, task.Type())
	assert.Equal(t, UniqueID(100), task.ID())
	assert.Equal(t, Timestamp(100), task.BeginTs())
	assert.Equal(t, Timestamp(100), task.EndTs())
	assert.Equal(t, paramtable.GetNodeID(), task.GetBase().GetSourceID())
	// missing collectionID in meta cache
	err = task.Execute(ctx)
	assert.NoError(t, err)
	assert.Equal(t, false, task.result.Value)
	// createIsoCollection in RootCood and fill meta cache
	mixc.CreateCollection(ctx, createColReq)
	_, err = cache.GetCollectionID(ctx, GetCurDBNameFromContextOrDefault(ctx), collectionName)
	assert.NoError(t, err)

	// success to drop collection
	err = task.Execute(ctx)
	assert.NoError(t, err)
	assert.Equal(t, true, task.result.Value)

	// illegal name
	task.CollectionName = "#0xc0de"
	err = task.PreExecute(ctx)
	assert.Error(t, err)

	task.CollectionName = collectionName

	// invalidate collection cache, trigger rootcoord rpc
	cache.RemoveCollection(ctx, dbName, collectionName)

	// rc return collection not found error
	mixc.describeCollectionFunc = func(ctx context.Context, request *milvuspb.DescribeCollectionRequest) (*milvuspb.DescribeCollectionResponse, error) {
		return nil, merr.WrapErrCollectionNotFoundWithDB(dbName, collectionName)
	}
	err = task.PreExecute(ctx)
	assert.NoError(t, err)
	err = task.Execute(ctx)
	assert.NoError(t, err)
	assert.False(t, task.result.GetValue())
	assert.NotNil(t, task.result.GetStatus())

	// rootcoord failed to get response
	mixc.updateState(commonpb.StateCode_Abnormal)
	err = task.PreExecute(ctx)
	assert.NoError(t, err)
	err = task.Execute(ctx)
	assert.Error(t, err)
}

func TestDescribeCollectionTask(t *testing.T) {
	metacache.MockPublishedSchemaForTest(t)
	mixc := NewMixCoordMock()
	defer mixc.Close()
	ctx := context.Background()
	_, err := initMetaCache(ctx, mixc)
	assert.NoError(t, err)
	prefix := "TestDescribeCollectionTask"
	dbName := ""
	collectionName := prefix + funcutil.GenRandomStr()

	// CreateCollection
	task := &DescribeCollectionTask{
		Condition: NewTaskCondition(ctx),
		DescribeCollectionRequest: &milvuspb.DescribeCollectionRequest{
			Base: &commonpb.MsgBase{
				MsgType:   commonpb.MsgType_DescribeCollection,
				MsgID:     100,
				Timestamp: 100,
			},
			DbName:         dbName,
			CollectionName: collectionName,
		},
		ctx:      ctx,
		mixCoord: mixc,
		result:   nil,
	}
	task.OnEnqueue()
	task.PreExecute(ctx)

	assert.Equal(t, commonpb.MsgType_DescribeCollection, task.Type())
	assert.Equal(t, UniqueID(100), task.ID())
	assert.Equal(t, Timestamp(100), task.BeginTs())
	assert.Equal(t, Timestamp(100), task.EndTs())
	assert.Equal(t, paramtable.GetNodeID(), task.GetBase().GetSourceID())
	// missing collectionID in meta cache
	err = task.Execute(ctx)
	assert.NoError(t, err)

	// illegal name
	task.CollectionName = "#0xc0de"
	err = task.PreExecute(ctx)
	assert.Error(t, err)

	// describe collection with id
	task.CollectionID = 1
	task.CollectionName = ""
	err = task.PreExecute(ctx)
	assert.NoError(t, err)

	task.CollectionID = 0
	task.CollectionName = collectionName
	err = task.PreExecute(ctx)
	assert.NoError(t, err)
	err = task.Execute(ctx)
	assert.NoError(t, err)
	assert.Equal(t, commonpb.ErrorCode_CollectionNotExists, task.result.GetStatus().GetErrorCode())
	assert.Equal(t, merr.Code(merr.ErrCollectionNotFound), task.result.GetStatus().GetCode())
	assert.Equal(t, "true", task.result.GetStatus().GetExtraInfo()[merr.InputErrorFlagKey])
}

func TestDescribeCollectionTask_ShardsNum1(t *testing.T) {
	metacache.MockPublishedSchemaForTest(t)
	mix := NewMixCoordMock()

	ctx := context.Background()
	cache, err := initMetaCache(ctx, mix)
	assert.NoError(t, err)
	prefix := "TestDescribeCollectionTask"
	dbName := ""
	collectionName := prefix + funcutil.GenRandomStr()

	shardsNum := common.DefaultShardsNum
	int64Field := "int64"
	floatVecField := "fvec"
	dim := 128

	schema := constructCollectionSchema(int64Field, floatVecField, dim, collectionName)
	marshaledSchema, err := proto.Marshal(schema)
	assert.NoError(t, err)

	createColReq := &milvuspb.CreateCollectionRequest{
		Base: &commonpb.MsgBase{
			MsgType:   commonpb.MsgType_DropCollection,
			MsgID:     100,
			Timestamp: 100,
		},
		DbName:         dbName,
		CollectionName: collectionName,
		Schema:         marshaledSchema,
		ShardsNum:      shardsNum,
	}

	mix.CreateCollection(ctx, createColReq)
	_, err = cache.GetCollectionID(ctx, GetCurDBNameFromContextOrDefault(ctx), collectionName)
	assert.NoError(t, err)

	// CreateCollection
	task := &DescribeCollectionTask{
		Condition: NewTaskCondition(ctx),
		DescribeCollectionRequest: &milvuspb.DescribeCollectionRequest{
			Base: &commonpb.MsgBase{
				MsgType:   commonpb.MsgType_DescribeCollection,
				MsgID:     100,
				Timestamp: 100,
			},
			DbName:         dbName,
			CollectionName: collectionName,
		},
		ctx:      ctx,
		mixCoord: mix,
		result:   nil,
	}
	err = task.PreExecute(ctx)
	assert.NoError(t, err)

	err = task.Execute(ctx)
	assert.NoError(t, err)
	assert.Equal(t, commonpb.ErrorCode_Success, task.result.GetStatus().GetErrorCode())
	assert.Equal(t, shardsNum, task.result.ShardsNum)
	assert.Equal(t, collectionName, task.result.GetCollectionName())
}

func TestDescribeCollectionTask_EnableDynamicSchema(t *testing.T) {
	metacache.MockPublishedSchemaForTest(t)
	mix := NewMixCoordMock()
	ctx := context.Background()
	cache, err := initMetaCache(ctx, mix)
	assert.NoError(t, err)
	prefix := "TestDescribeCollectionTask"
	dbName := ""
	collectionName := prefix + funcutil.GenRandomStr()

	shardsNum := common.DefaultShardsNum
	int64Field := "int64"
	floatVecField := "fvec"
	dim := 128

	schema := constructCollectionSchemaEnableDynamicSchema(int64Field, floatVecField, dim, collectionName)
	marshaledSchema, err := proto.Marshal(schema)
	assert.NoError(t, err)

	createColReq := &milvuspb.CreateCollectionRequest{
		Base: &commonpb.MsgBase{
			MsgType:   commonpb.MsgType_DropCollection,
			MsgID:     100,
			Timestamp: 100,
		},
		DbName:         dbName,
		CollectionName: collectionName,
		Schema:         marshaledSchema,
		ShardsNum:      shardsNum,
	}

	mix.CreateCollection(ctx, createColReq)
	_, err = cache.GetCollectionID(ctx, dbName, collectionName)
	assert.NoError(t, err)

	// CreateCollection
	task := &DescribeCollectionTask{
		Condition: NewTaskCondition(ctx),
		DescribeCollectionRequest: &milvuspb.DescribeCollectionRequest{
			Base: &commonpb.MsgBase{
				MsgType:   commonpb.MsgType_DescribeCollection,
				MsgID:     100,
				Timestamp: 100,
			},
			DbName:         dbName,
			CollectionName: collectionName,
		},
		ctx:      ctx,
		mixCoord: mix,
		result:   nil,
	}
	err = task.PreExecute(ctx)
	assert.NoError(t, err)

	err = task.Execute(ctx)
	assert.NoError(t, err)
	assert.Equal(t, commonpb.ErrorCode_Success, task.result.GetStatus().GetErrorCode())
	assert.Equal(t, shardsNum, task.result.ShardsNum)
	assert.Equal(t, collectionName, task.result.GetCollectionName())
	assert.Equal(t, 2, len(task.result.Schema.Fields))
}

func TestDescribeCollectionTask_FillsNameFromResultWhenQueriedByID(t *testing.T) {
	ctx := context.Background()
	mix := NewMixCoordMock()

	const (
		collectionName = "collection_from_result"
		collectionID   = int64(449574)
		dbName         = "db_from_result"
		dbID           = int64(3)
	)
	mix.SetDescribeCollectionFunc(func(context.Context, *milvuspb.DescribeCollectionRequest) (*milvuspb.DescribeCollectionResponse, error) {
		return &milvuspb.DescribeCollectionResponse{
			Status:         merr.Success(),
			CollectionName: collectionName,
			CollectionID:   collectionID,
			DbName:         dbName,
			DbId:           dbID,
			Schema: &schemapb.CollectionSchema{
				Name: collectionName,
			},
		}, nil
	})

	task := &DescribeCollectionTask{
		Condition: NewTaskCondition(ctx),
		DescribeCollectionRequest: &milvuspb.DescribeCollectionRequest{
			Base:         &commonpb.MsgBase{MsgType: commonpb.MsgType_DescribeCollection},
			CollectionID: collectionID,
		},
		ctx:      ctx,
		mixCoord: mix,
	}

	assert.NoError(t, task.PreExecute(ctx))
	assert.NoError(t, task.Execute(ctx))
	assert.Equal(t, collectionName, task.result.GetCollectionName())
	assert.Equal(t, collectionID, task.result.GetCollectionID())
	assert.Equal(t, dbName, task.result.GetDbName())
	assert.Equal(t, dbID, task.result.GetDbId())
}

// Security regression: DescribeCollection must redact credentials embedded in
// ExternalSpec.extfs (access_key_id / access_key_value / ssl_ca_cert) before
// returning to the client. Any caller with Describe privilege would otherwise
// be able to read another tenant's object-storage credentials out of the
// persisted collection metadata.
func TestDescribeCollectionTask_RedactsExternalSpecCredentials(t *testing.T) {
	metacache.MockPublishedSchemaForTest(t)
	mix := NewMixCoordMock()
	ctx := context.Background()
	cache, err := initMetaCache(ctx, mix)
	assert.NoError(t, err)
	_ = cache

	collectionName := "TestDescribeCollectionTask_RedactsExternalSpecCredentials"

	rawSpec := `{"format":"parquet","extfs":{"access_key_id":"AKIAEXAMPLE","access_key_value":"SUPERSECRET","region":"us-east-1"}}`

	schema := &schemapb.CollectionSchema{
		Name:           collectionName,
		ExternalSource: "s3://my-bucket/data/",
		ExternalSpec:   rawSpec,
		Fields: []*schemapb.FieldSchema{
			{
				FieldID:      common.StartOfUserFieldID,
				Name:         "id",
				IsPrimaryKey: true,
				DataType:     schemapb.DataType_Int64,
			},
		},
	}

	mix.SetDescribeCollectionFunc(func(ctx context.Context, request *milvuspb.DescribeCollectionRequest) (*milvuspb.DescribeCollectionResponse, error) {
		return &milvuspb.DescribeCollectionResponse{
			Status:       merr.Success(),
			Schema:       schema,
			CollectionID: 1,
		}, nil
	})

	task := &DescribeCollectionTask{
		Condition: NewTaskCondition(ctx),
		DescribeCollectionRequest: &milvuspb.DescribeCollectionRequest{
			Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_DescribeCollection},
			CollectionName: collectionName,
		},
		ctx:      ctx,
		mixCoord: mix,
	}

	assert.NoError(t, task.PreExecute(ctx))
	assert.NoError(t, task.Execute(ctx))

	// DescribeCollectionTask passes ExternalSpec through unredacted — the
	// DescribeCollection interceptor response hook sanitizes both cached and
	// remote provider results before metrics and API return.
	// The task-level result must still carry raw creds so that the
	// post-task wrapper can choose to redact (user-facing) or not
	// (internal callers, if added later, that need raw spec for FFI).
	out := task.result.Schema.ExternalSpec
	assert.Contains(t, out, "AKIAEXAMPLE",
		"task-level result must carry raw spec; redaction is applied at proxy edge")
	assert.Contains(t, out, "SUPERSECRET",
		"task-level result must carry raw spec; redaction is applied at proxy edge")
}

func TestDescribeCollectionTask_ShardsNum2(t *testing.T) {
	metacache.MockPublishedSchemaForTest(t)
	mix := NewMixCoordMock()
	ctx := context.Background()
	cache, err := initMetaCache(ctx, mix)
	assert.NoError(t, err)
	prefix := "TestDescribeCollectionTask"
	dbName := ""
	collectionName := prefix + funcutil.GenRandomStr()

	int64Field := "int64"
	floatVecField := "fvec"
	dim := 128

	schema := constructCollectionSchema(int64Field, floatVecField, dim, collectionName)
	marshaledSchema, err := proto.Marshal(schema)
	assert.NoError(t, err)

	createColReq := &milvuspb.CreateCollectionRequest{
		Base: &commonpb.MsgBase{
			MsgType:   commonpb.MsgType_DropCollection,
			MsgID:     100,
			Timestamp: 100,
		},
		DbName:         dbName,
		CollectionName: collectionName,
		Schema:         marshaledSchema,
	}

	mix.CreateCollection(ctx, createColReq)
	_, err = cache.GetCollectionID(ctx, GetCurDBNameFromContextOrDefault(ctx), collectionName)
	assert.NoError(t, err)

	// CreateCollection
	task := &DescribeCollectionTask{
		Condition: NewTaskCondition(ctx),
		DescribeCollectionRequest: &milvuspb.DescribeCollectionRequest{
			Base: &commonpb.MsgBase{
				MsgType:   commonpb.MsgType_DescribeCollection,
				MsgID:     100,
				Timestamp: 100,
			},
			DbName:         dbName,
			CollectionName: collectionName,
		},
		ctx:      ctx,
		mixCoord: mix,
		result:   nil,
	}
	task.PreExecute(ctx)

	// missing collectionID in meta cache
	err = task.Execute(ctx)
	assert.NoError(t, err)

	err = task.Execute(ctx)
	assert.NoError(t, err)
	assert.Equal(t, commonpb.ErrorCode_Success, task.result.GetStatus().GetErrorCode())
	assert.Equal(t, common.DefaultShardsNum, task.result.ShardsNum)
	assert.Equal(t, collectionName, task.result.GetCollectionName())
}

func TestCreatePartitionTask(t *testing.T) {
	rc := mocks.NewMockMixCoordClient(t)

	mockCache := NewMockCache(t)
	mockCache.EXPECT().GetCollectionSchema(mock.Anything, mock.Anything, mock.Anything).Return(mustNewSchemaInfo(&schemapb.CollectionSchema{
		EnableDynamicField: false,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "ID", DataType: schemapb.DataType_Int64},
			{FieldID: 101, Name: "Vector", DataType: schemapb.DataType_FloatVector},
		},
	}), nil)
	ctx := context.Background()
	prefix := "TestCreatePartitionTask"
	dbName := ""
	collectionName := prefix + funcutil.GenRandomStr()
	partitionName := prefix + funcutil.GenRandomStr()

	task := &CreatePartitionTask{
		Condition: NewTaskCondition(ctx),
		CreatePartitionRequest: &milvuspb.CreatePartitionRequest{
			Base: &commonpb.MsgBase{
				MsgType:   commonpb.MsgType_CreatePartition,
				MsgID:     100,
				Timestamp: 100,
			},
			DbName:         dbName,
			CollectionName: collectionName,
			PartitionName:  partitionName,
		},
		ctx:      ctx,
		mixCoord: rc,
		result:   nil,
	}
	task.MetaCache = mockCache
	task.OnEnqueue()
	task.PreExecute(ctx)

	assert.Equal(t, commonpb.MsgType_CreatePartition, task.Type())
	assert.Equal(t, UniqueID(100), task.ID())
	assert.Equal(t, Timestamp(100), task.BeginTs())
	assert.Equal(t, Timestamp(100), task.EndTs())
	assert.Equal(t, paramtable.GetNodeID(), task.GetBase().GetSourceID())

	// setup global meta cache
	mockCache.EXPECT().GetCollectionID(mock.Anything, mock.Anything, mock.Anything).Return(100, nil).Once()
	rc.EXPECT().CreatePartitionV2(mock.Anything, mock.Anything).Return(&rootcoordpb.CreatePartitionResponse{
		Status:      merr.Success(),
		PartitionID: 1000,
	}, nil).Once()
	rc.EXPECT().SyncNewCreatedPartition(mock.Anything, mock.Anything).Return(merr.Success(), nil).Once()
	err := task.Execute(ctx)
	assert.NoError(t, err)

	task.CollectionName = "#0xc0de"
	err = task.PreExecute(ctx)
	assert.Error(t, err)

	task.CollectionName = collectionName
	task.PartitionName = "#0xc0de"
	err = task.PreExecute(ctx)
	assert.Error(t, err)
}

func TestDropPartitionTask(t *testing.T) {
	ctx := context.Background()
	prefix := "TestDropPartitionTask"
	dbName := ""
	collectionName := prefix + funcutil.GenRandomStr()
	partitionName := prefix + funcutil.GenRandomStr()
	mixc := NewMixCoordMock()
	mockCache := NewMockCache(t)
	mockCache.On("GetCollectionID",
		mock.Anything, // context.Context
		mock.AnythingOfType("string"),
		mock.AnythingOfType("string"),
	).Return(UniqueID(1), nil)
	mockCache.On("GetPartitionID",
		mock.Anything, // context.Context
		mock.AnythingOfType("string"),
		mock.AnythingOfType("string"),
		mock.AnythingOfType("string"),
	).Return(UniqueID(1), nil)
	mockCache.On("GetCollectionSchema",
		mock.Anything, // context.Context
		mock.AnythingOfType("string"),
		mock.AnythingOfType("string"),
		mock.AnythingOfType("string"),
	).Return(mustNewSchemaInfo(&schemapb.CollectionSchema{}), nil)

	task := &DropPartitionTask{
		Condition: NewTaskCondition(ctx),
		DropPartitionRequest: &milvuspb.DropPartitionRequest{
			Base: &commonpb.MsgBase{
				MsgType:   commonpb.MsgType_DropPartition,
				MsgID:     100,
				Timestamp: 100,
			},
			DbName:         dbName,
			CollectionName: collectionName,
			PartitionName:  partitionName,
		},
		ctx:      ctx,
		mixCoord: mixc,
		result:   nil,
	}
	task.MetaCache = mockCache
	task.OnEnqueue()
	task.PreExecute(ctx)

	assert.Equal(t, commonpb.MsgType_DropPartition, task.Type())
	assert.Equal(t, UniqueID(100), task.ID())
	assert.Equal(t, Timestamp(100), task.BeginTs())
	assert.Equal(t, Timestamp(100), task.EndTs())
	assert.Equal(t, paramtable.GetNodeID(), task.GetBase().GetSourceID())
	err := task.Execute(ctx)
	assert.Error(t, err)

	task.CollectionName = "#0xc0de"
	err = task.PreExecute(ctx)
	assert.Error(t, err)

	task.CollectionName = collectionName
	task.PartitionName = "#0xc0de"
	err = task.PreExecute(ctx)
	assert.Error(t, err)

	t.Run("get collectionID error", func(t *testing.T) {
		mockCache := NewMockCache(t)
		mockCache.On("GetCollectionID",
			mock.Anything, // context.Context
			mock.AnythingOfType("string"),
			mock.AnythingOfType("string"),
		).Return(UniqueID(1), errors.New("error"))
		mockCache.On("GetCollectionSchema",
			mock.Anything, // context.Context
			mock.AnythingOfType("string"),
			mock.AnythingOfType("string"),
			mock.AnythingOfType("string"),
		).Return(mustNewSchemaInfo(&schemapb.CollectionSchema{}), nil)
		task.MetaCache = mockCache
		task.PartitionName = "partition1"
		err = task.PreExecute(ctx)
		assert.Error(t, err)
	})

	t.Run("partition not exist", func(t *testing.T) {
		task.PartitionName = "partition2"

		mockCache := NewMockCache(t)
		mockCache.On("GetPartitionID",
			mock.Anything, // context.Context
			mock.AnythingOfType("string"),
			mock.AnythingOfType("string"),
			mock.AnythingOfType("string"),
		).Return(UniqueID(0), merr.WrapErrPartitionNotFound(partitionName))
		mockCache.On("GetCollectionID",
			mock.Anything, // context.Context
			mock.AnythingOfType("string"),
			mock.AnythingOfType("string"),
		).Return(UniqueID(1), nil)
		mockCache.On("GetCollectionSchema",
			mock.Anything, // context.Context
			mock.AnythingOfType("string"),
			mock.AnythingOfType("string"),
			mock.AnythingOfType("string"),
		).Return(mustNewSchemaInfo(&schemapb.CollectionSchema{}), nil)
		task.MetaCache = mockCache
		err = task.PreExecute(ctx)
		assert.NoError(t, err)
	})

	t.Run("get partition error", func(t *testing.T) {
		task.PartitionName = "partition3"

		mockCache := NewMockCache(t)
		mockCache.On("GetPartitionID",
			mock.Anything, // context.Context
			mock.AnythingOfType("string"),
			mock.AnythingOfType("string"),
			mock.AnythingOfType("string"),
		).Return(UniqueID(0), errors.New("error"))
		mockCache.On("GetCollectionID",
			mock.Anything, // context.Context
			mock.AnythingOfType("string"),
			mock.AnythingOfType("string"),
		).Return(UniqueID(1), nil)
		mockCache.On("GetCollectionSchema",
			mock.Anything, // context.Context
			mock.AnythingOfType("string"),
			mock.AnythingOfType("string"),
			mock.AnythingOfType("string"),
		).Return(mustNewSchemaInfo(&schemapb.CollectionSchema{}), nil)
		task.MetaCache = mockCache
		err = task.PreExecute(ctx)
		assert.Error(t, err)
	})
}

func TestHasPartitionTask(t *testing.T) {
	rc := NewMixCoordMock()

	defer rc.Close()
	ctx := context.Background()
	prefix := "TestHasPartitionTask"
	dbName := ""
	collectionName := prefix + funcutil.GenRandomStr()
	partitionName := prefix + funcutil.GenRandomStr()

	task := &HasPartitionTask{
		Condition: NewTaskCondition(ctx),
		HasPartitionRequest: &milvuspb.HasPartitionRequest{
			Base: &commonpb.MsgBase{
				MsgType:   commonpb.MsgType_HasPartition,
				MsgID:     100,
				Timestamp: 100,
			},
			DbName:         dbName,
			CollectionName: collectionName,
			PartitionName:  partitionName,
		},
		ctx:      ctx,
		mixCoord: rc,
		result:   nil,
	}
	task.OnEnqueue()
	task.PreExecute(ctx)

	assert.Equal(t, commonpb.MsgType_HasPartition, task.Type())
	assert.Equal(t, UniqueID(100), task.ID())
	assert.Equal(t, Timestamp(100), task.BeginTs())
	assert.Equal(t, Timestamp(100), task.EndTs())
	assert.Equal(t, paramtable.GetNodeID(), task.GetBase().GetSourceID())
	err := task.Execute(ctx)
	assert.Error(t, err)

	task.CollectionName = "#0xc0de"
	err = task.PreExecute(ctx)
	assert.Error(t, err)

	task.CollectionName = collectionName
	task.PartitionName = "#0xc0de"
	err = task.PreExecute(ctx)
	assert.Error(t, err)
}

func TestShowPartitionsTask(t *testing.T) {
	mixc := NewMixCoordMock()

	defer mixc.Close()
	ctx := context.Background()
	prefix := "TestShowPartitionsTask"
	dbName := ""
	collectionName := prefix + funcutil.GenRandomStr()
	partitionName := prefix + funcutil.GenRandomStr()

	task := &ShowPartitionsTask{
		Condition: NewTaskCondition(ctx),
		ShowPartitionsRequest: &milvuspb.ShowPartitionsRequest{
			Base: &commonpb.MsgBase{
				MsgType:   commonpb.MsgType_ShowPartitions,
				MsgID:     100,
				Timestamp: 100,
			},
			DbName:         dbName,
			CollectionName: collectionName,
			PartitionNames: []string{partitionName},
			Type:           milvuspb.ShowType_All,
		},
		ctx:      ctx,
		mixCoord: mixc,
		result:   nil,
	}
	task.OnEnqueue()
	task.PreExecute(ctx)

	assert.Equal(t, commonpb.MsgType_ShowPartitions, task.Type())
	assert.Equal(t, UniqueID(100), task.ID())
	assert.Equal(t, Timestamp(100), task.BeginTs())
	assert.Equal(t, Timestamp(100), task.EndTs())
	assert.Equal(t, paramtable.GetNodeID(), task.GetBase().GetSourceID())
	err := task.Execute(ctx)
	assert.Error(t, err)

	task.CollectionName = "#0xc0de"
	err = task.PreExecute(ctx)
	assert.Error(t, err)

	task.CollectionName = collectionName
	task.ShowPartitionsRequest.Type = milvuspb.ShowType_InMemory
	task.PartitionNames = []string{"#0xc0de"}
	err = task.PreExecute(ctx)
	assert.Error(t, err)

	task.CollectionName = collectionName
	task.PartitionNames = []string{partitionName}
	task.ShowPartitionsRequest.Type = milvuspb.ShowType_InMemory
	err = task.Execute(ctx)
	assert.Error(t, err)
}

func TestIndexType(t *testing.T) {
	rc := NewMixCoordMock()
	defer rc.Close()

	ctx := context.Background()
	shardsNum := int32(2)
	prefix := "TestTask_all"
	dbName := ""
	collectionName := prefix + funcutil.GenRandomStr()

	fieldName2Types := map[string]schemapb.DataType{
		testBoolField:     schemapb.DataType_Bool,
		testInt32Field:    schemapb.DataType_Int32,
		testInt64Field:    schemapb.DataType_Int64,
		testFloatField:    schemapb.DataType_Float,
		testDoubleField:   schemapb.DataType_Double,
		testFloatVecField: schemapb.DataType_FloatVector,
	}

	t.Run("invalid type param", func(t *testing.T) {
		paramtable.Init()
		paramtable.Get().Save(paramtable.Get().AutoIndexConfig.Enable.Key, "true")
		defer paramtable.Get().Reset(paramtable.Get().AutoIndexConfig.Enable.Key)

		schema := constructCollectionSchemaByDataType(collectionName, fieldName2Types, testInt64Field, false)
		for _, field := range schema.Fields {
			dataType := field.GetDataType()
			if typeutil.IsVectorType(dataType) {
				field.IndexParams = append(field.IndexParams, &commonpb.KeyValuePair{
					Key:   common.MmapEnabledKey,
					Value: "true",
				})
				break
			}
		}
		marshaledSchema, err := proto.Marshal(schema)
		assert.NoError(t, err)

		createColT := &CreateCollectionTask{
			Condition: NewTaskCondition(ctx),
			CreateCollectionRequest: &milvuspb.CreateCollectionRequest{
				Base:           nil,
				DbName:         dbName,
				CollectionName: collectionName,
				Schema:         marshaledSchema,
				ShardsNum:      shardsNum,
			},
			ctx:      ctx,
			mixCoord: rc,
		}
		assert.NoError(t, createColT.OnEnqueue())
		assert.Error(t, createColT.PreExecute(ctx))
	})
}

func Test_createIndexTask_getIndexedFieldAndFunction(t *testing.T) {
	collectionName := "test"
	fieldName := "test"

	cit := &CreateIndexTask{
		req: &milvuspb.CreateIndexRequest{
			CollectionName: collectionName,
			FieldName:      fieldName,
		},
	}

	idField := &schemapb.FieldSchema{
		FieldID:      100,
		Name:         "id",
		IsPrimaryKey: false,
		DataType:     schemapb.DataType_FloatVector,
		TypeParams:   nil,
		IndexParams: []*commonpb.KeyValuePair{
			{
				Key:   "dim",
				Value: "128",
			},
		},
		AutoID: false,
	}
	vectorField := &schemapb.FieldSchema{
		FieldID:      101,
		Name:         fieldName,
		IsPrimaryKey: false,
		DataType:     schemapb.DataType_FloatVector,
		TypeParams:   nil,
		IndexParams: []*commonpb.KeyValuePair{
			{
				Key:   "dim",
				Value: "128",
			},
		},
		AutoID: false,
	}

	t.Run("normal", func(t *testing.T) {
		cache := NewMockCache(t)
		cache.On("GetCollectionSchema",
			mock.Anything, // context.Context
			mock.AnythingOfType("string"),
			mock.AnythingOfType("string"),
		).Return(mustNewSchemaInfo(&schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				idField,
				vectorField,
			},
		}), nil)

		cit.MetaCache = cache
		err := cit.getIndexedFieldAndFunction(context.Background())
		assert.NoError(t, err)
		assert.Equal(t, fieldName, cit.fieldSchema.GetName())
	})

	t.Run("schema not found", func(t *testing.T) {
		cache := NewMockCache(t)
		cache.On("GetCollectionSchema",
			mock.Anything, // context.Context
			mock.AnythingOfType("string"),
			mock.AnythingOfType("string"),
		).Return(nil, errors.New("mock"))
		cit.MetaCache = cache
		err := cit.getIndexedFieldAndFunction(context.Background())
		assert.Error(t, err)
	})

	t.Run("field not found", func(t *testing.T) {
		otherField := typeutil.Clone(vectorField)
		otherField.Name = otherField.Name + "_other"
		cache := NewMockCache(t)
		cache.On("GetCollectionSchema",
			mock.Anything, // context.Context
			mock.AnythingOfType("string"),
			mock.AnythingOfType("string"),
		).Return(mustNewSchemaInfo(&schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				idField,
				otherField,
			},
		}), nil)
		cit.MetaCache = cache
		err := cit.getIndexedFieldAndFunction(context.Background())
		assert.Error(t, err)
	})
}

func Test_fillDimension(t *testing.T) {
	// fillDimension moved to indexparamcheck.FillDimension (shared with the
	// add-function-field bound-index path); coverage kept here for the proxy flow.
	t.Run("scalar", func(t *testing.T) {
		f := &schemapb.FieldSchema{
			DataType: schemapb.DataType_Int64,
		}
		assert.NoError(t, indexparamcheck.FillDimension(f, nil))
	})

	t.Run("no dim in schema", func(t *testing.T) {
		f := &schemapb.FieldSchema{
			DataType: schemapb.DataType_FloatVector,
		}
		assert.Error(t, indexparamcheck.FillDimension(f, nil))
	})

	t.Run("dimension mismatch", func(t *testing.T) {
		f := &schemapb.FieldSchema{
			DataType: schemapb.DataType_FloatVector,
			IndexParams: []*commonpb.KeyValuePair{
				{
					Key:   common.DimKey,
					Value: "128",
				},
			},
		}
		assert.Error(t, indexparamcheck.FillDimension(f, map[string]string{common.DimKey: "8"}))
	})

	t.Run("normal", func(t *testing.T) {
		f := &schemapb.FieldSchema{
			DataType: schemapb.DataType_FloatVector,
			IndexParams: []*commonpb.KeyValuePair{
				{
					Key:   common.DimKey,
					Value: "128",
				},
			},
		}
		m := map[string]string{}
		assert.NoError(t, indexparamcheck.FillDimension(f, m))
		assert.Equal(t, "128", m[common.DimKey])
	})
}

func Test_checkTrain(t *testing.T) {
	t.Run("normal", func(t *testing.T) {
		f := &schemapb.FieldSchema{
			DataType: schemapb.DataType_FloatVector,
			IndexParams: []*commonpb.KeyValuePair{
				{
					Key:   common.DimKey,
					Value: "128",
				},
			},
		}
		m := map[string]string{
			common.IndexTypeKey:  "IVF_FLAT",
			"nlist":              "1024",
			common.MetricTypeKey: "L2",
		}
		assert.NoError(t, checkTrain(context.TODO(), f, m, testVecIndexDataTypeCheck))
	})

	t.Run("scalar", func(t *testing.T) {
		f := &schemapb.FieldSchema{
			DataType: schemapb.DataType_Int64,
		}
		m := map[string]string{
			common.IndexTypeKey: "scalar",
		}
		assert.Error(t, checkTrain(context.TODO(), f, m, testVecIndexDataTypeCheck))
	})

	t.Run("dimension mismatch", func(t *testing.T) {
		f := &schemapb.FieldSchema{
			DataType: schemapb.DataType_FloatVector,
			IndexParams: []*commonpb.KeyValuePair{
				{
					Key:   common.DimKey,
					Value: "128",
				},
			},
		}
		m := map[string]string{
			common.IndexTypeKey:  "IVF_FLAT",
			"nlist":              "1024",
			common.MetricTypeKey: "L2",
			common.DimKey:        "8",
		}
		assert.Error(t, checkTrain(context.TODO(), f, m, testVecIndexDataTypeCheck))
	})

	t.Run("nlist test", func(t *testing.T) {
		f := &schemapb.FieldSchema{
			DataType: schemapb.DataType_FloatVector,
			IndexParams: []*commonpb.KeyValuePair{
				{
					Key:   common.DimKey,
					Value: "128",
				},
			},
		}
		m := map[string]string{
			common.IndexTypeKey:  "IVF_FLAT",
			common.MetricTypeKey: "L2",
		}
		assert.NoError(t, checkTrain(context.TODO(), f, m, testVecIndexDataTypeCheck))
	})
}

func Test_createIndexTask_PreExecute(t *testing.T) {
	collectionName := "test"
	fieldName := "test"

	cit := &CreateIndexTask{
		req: &milvuspb.CreateIndexRequest{
			Base: &commonpb.MsgBase{
				MsgType: commonpb.MsgType_CreateIndex,
			},
			CollectionName: collectionName,
			FieldName:      fieldName,
		},
	}

	t.Run("normal", func(t *testing.T) {
		cache := NewMockCache(t)
		cache.On("GetCollectionID",
			mock.Anything, // context.Context
			mock.AnythingOfType("string"),
			mock.AnythingOfType("string"),
		).Return(UniqueID(100), nil)
		cache.On("GetCollectionSchema",
			mock.Anything, // context.Context
			mock.AnythingOfType("string"),
			mock.AnythingOfType("string"),
		).Return(mustNewSchemaInfo(&schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{
					FieldID:      100,
					Name:         fieldName,
					IsPrimaryKey: false,
					DataType:     schemapb.DataType_FloatVector,
					TypeParams:   nil,
					IndexParams: []*commonpb.KeyValuePair{
						{
							Key:   "dim",
							Value: "128",
						},
					},
					AutoID: false,
				},
			},
		}), nil)
		cache.On("GetCollectionInfo",
			mock.Anything, // context.Context
			mock.AnythingOfType("string"),
			mock.AnythingOfType("string"),
			mock.AnythingOfType("int64"),
		).Return(&collectionInfo{}, nil)
		cit.MetaCache = cache
		cit.req.ExtraParams = []*commonpb.KeyValuePair{
			{
				Key:   common.IndexTypeKey,
				Value: "IVF_FLAT",
			},
			{
				Key:   "nlist",
				Value: "1024",
			},
			{
				Key:   common.MetricTypeKey,
				Value: "L2",
			},
		}
		assert.NoError(t, cit.PreExecute(context.Background()))
	})

	t.Run("collection not found", func(t *testing.T) {
		cache := NewMockCache(t)
		cache.On("GetCollectionID",
			mock.Anything, // context.Context
			mock.AnythingOfType("string"),
			mock.AnythingOfType("string"),
		).Return(UniqueID(0), errors.New("mock"))
		cit.MetaCache = cache
		assert.Error(t, cit.PreExecute(context.Background()))
	})

	t.Run("index name length exceed 255", func(t *testing.T) {
		cache := NewMockCache(t)
		cache.On("GetCollectionID",
			mock.Anything, // context.Context
			mock.AnythingOfType("string"),
			mock.AnythingOfType("string"),
		).Return(UniqueID(100), nil)
		cache.On("GetCollectionInfo",
			mock.Anything, // context.Context
			mock.AnythingOfType("string"),
			mock.AnythingOfType("string"),
			mock.AnythingOfType("int64"),
		).Return(&collectionInfo{}, nil)
		cit.MetaCache = cache

		for i := 0; i < 256; i++ {
			cit.req.IndexName += "a"
		}
		err := cit.PreExecute(context.Background())

		assert.Error(t, err)
	})

	t.Run("index name start with number", func(t *testing.T) {
		cit.req.IndexName = "12a"
		err := cit.PreExecute(context.Background())

		assert.Error(t, err)
	})

	t.Run("index name include special characters", func(t *testing.T) {
		cit.req.IndexName = "ac#1"
		err := cit.PreExecute(context.Background())

		assert.Error(t, err)
	})
}

func Test_dropCollectionTask_PreExecute(t *testing.T) {
	dct := &DropCollectionTask{DropCollectionRequest: &milvuspb.DropCollectionRequest{
		Base:           &commonpb.MsgBase{},
		CollectionName: "valid", // invalid

	}}
	dct.MetaCache = &MetaCache{}
	mockGetCollectionID := mockey.Mock((*MetaCache).GetCollectionID).To(func(ctx context.Context, dbName, collectionName string) (UniqueID, error) {
		return 1, nil
	}).Build()
	defer mockGetCollectionID.UnPatch()

	mockRC := mocks.NewMockMixCoordClient(t)
	dct.mixCoord = mockRC
	ctx := context.Background()
	err := dct.PreExecute(ctx)
	assert.NoError(t, err)
}

func TestDropCollectionForwardsCacheMiss(t *testing.T) {
	mockey.PatchConvey("unavailable restore targets are still droppable", t, func() {
		get := mockey.Mock((*MetaCache).GetCollectionID).Return(int64(0), merr.ErrCollectionNotFound).Build()
		type mixCoordTarget struct{ types.MixCoordClient }
		forward := mockey.Mock((*mixCoordTarget).DropCollection).Return(merr.Success(), nil).Build()
		task := &DropCollectionTask{mixCoord: &mixCoordTarget{}, DropCollectionRequest: &milvuspb.DropCollectionRequest{CollectionName: "hidden"}}
		task.MetaCache = &MetaCache{}
		for _, err := range []error{merr.ErrCollectionNotFound, merr.ErrDatabaseNotFound, nil} {
			get.Return(int64(0), err)
			require.NoError(t, task.PreExecute(t.Context()))
			require.NoError(t, task.Execute(t.Context()))
		}
		get.Return(int64(0), merr.ErrServiceUnavailable)
		require.ErrorIs(t, task.PreExecute(t.Context()), merr.ErrServiceUnavailable)
		require.Equal(t, 3, forward.Times())
	})
}

func Test_dropCollectionTask_Execute(t *testing.T) {
	mockRC := mocks.NewMockMixCoordClient(t)
	mockRC.On("DropCollection",
		mock.Anything, // context.Context
		mock.Anything, // *milvuspb.DropCollectionRequest
		mock.Anything,
	).Return(&commonpb.Status{}, func(ctx context.Context, request *milvuspb.DropCollectionRequest, opts ...grpc.CallOption) error {
		switch request.GetCollectionName() {
		case "c1":
			return errors.New("error mock DropCollection")
		case "c2":
			return merr.WrapErrCollectionNotFound("mock")
		default:
			return nil
		}
	})

	ctx := context.Background()

	dct := &DropCollectionTask{mixCoord: mockRC, DropCollectionRequest: &milvuspb.DropCollectionRequest{CollectionName: "normal"}}
	err := dct.Execute(ctx)
	assert.NoError(t, err)

	dct.CollectionName = "c1"
	err = dct.Execute(ctx)
	assert.Error(t, err)

	dct.CollectionName = "c2"
	err = dct.Execute(ctx)
	assert.Error(t, err)
	assert.Equal(t, commonpb.ErrorCode_Success, dct.result.GetErrorCode())
}

func Test_dropCollectionTask_PostExecute(t *testing.T) {
	dct := &DropCollectionTask{}
	assert.NoError(t, dct.PostExecute(context.Background()))
}

func Test_truncateCollectionTask_PreExecute(t *testing.T) {
	metacache.MockPublishedSchemaForTest(t)
	mix := NewMixCoordMock()
	ctx := context.Background()
	cache, err := initMetaCache(ctx, mix)
	require.NoError(t, err)

	dbName := ""
	regularName := "regular_truncate_" + funcutil.GenRandomStr()
	externalName := "ext_truncate_" + funcutil.GenRandomStr()

	regularSchema := constructCollectionSchema("pk", "fvec", 4, regularName)
	regBytes, err := proto.Marshal(regularSchema)
	require.NoError(t, err)
	_, err = mix.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{
		Base:   &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
		DbName: dbName, CollectionName: regularName, Schema: regBytes, ShardsNum: 1,
	})
	require.NoError(t, err)

	extSchema := &schemapb.CollectionSchema{
		Name:           externalName,
		ExternalSource: "s3://bucket/path/",
		ExternalSpec:   `{"format":"parquet"}`,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true, ExternalField: "id"},
			{
				FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, ExternalField: "vec",
				TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "4"}},
			},
		},
	}
	extBytes, err := proto.Marshal(extSchema)
	require.NoError(t, err)
	_, err = mix.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{
		Base:   &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
		DbName: dbName, CollectionName: externalName, Schema: extBytes, ShardsNum: 1,
	})
	require.NoError(t, err)

	t.Run("regular collection passes", func(t *testing.T) {
		tct := &TruncateCollectionTask{TruncateCollectionRequest: &milvuspb.TruncateCollectionRequest{
			Base: &commonpb.MsgBase{}, DbName: dbName, CollectionName: regularName,
		}}
		tct.MetaCache = cache
		assert.NoError(t, tct.PreExecute(ctx))
	})

	t.Run("invalid collection name rejected", func(t *testing.T) {
		tct := &TruncateCollectionTask{TruncateCollectionRequest: &milvuspb.TruncateCollectionRequest{
			Base: &commonpb.MsgBase{}, CollectionName: "#0xc0de",
		}}
		assert.Error(t, tct.PreExecute(ctx))
	})

	// Truncate is destructive on internal segments and meaningless for
	// external collections (data lives in user object store). Reject up
	// front to prevent silent no-op or inconsistent meta state.
	t.Run("external collection rejected", func(t *testing.T) {
		tct := &TruncateCollectionTask{TruncateCollectionRequest: &milvuspb.TruncateCollectionRequest{
			Base: &commonpb.MsgBase{}, DbName: dbName, CollectionName: externalName,
		}}
		tct.MetaCache = cache
		err := tct.PreExecute(ctx)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "external collection")
		assert.Contains(t, err.Error(), "RefreshExternalCollection")
	})
}

func Test_truncateCollectionTask_Execute(t *testing.T) {
	mockRC := mocks.NewMockMixCoordClient(t)
	mockRC.On("TruncateCollection",
		mock.Anything, // context.Context
		mock.Anything, // *milvuspb.TruncateCollectionRequest
		mock.Anything,
	).Return(&milvuspb.TruncateCollectionResponse{
		Status: merr.Success(),
	}, func(ctx context.Context, request *milvuspb.TruncateCollectionRequest, opts ...grpc.CallOption) error {
		switch request.GetCollectionName() {
		case "c1":
			return errors.New("error mock TruncateCollection")
		case "c2":
			return merr.WrapErrCollectionNotFound("mock")
		default:
			return nil
		}
	})

	ctx := context.Background()

	tct := &TruncateCollectionTask{mixCoord: mockRC, TruncateCollectionRequest: &milvuspb.TruncateCollectionRequest{CollectionName: "normal"}}
	err := tct.Execute(ctx)
	assert.NoError(t, err)

	tct.CollectionName = "c1"
	err = tct.Execute(ctx)
	assert.Error(t, err)

	tct.CollectionName = "c2"
	err = tct.Execute(ctx)
	assert.Error(t, err)
	assert.Equal(t, commonpb.ErrorCode_Success, tct.result.GetStatus().GetErrorCode())
}

func Test_truncateCollectionTask_PostExecute(t *testing.T) {
	tct := &TruncateCollectionTask{}
	assert.NoError(t, tct.PostExecute(context.Background()))
}

func TestLoadCollectionDefaultPriority(t *testing.T) {
	params := paramtable.Get()
	key := params.ProxyCfg.DefaultLoadPriority.Key
	t.Cleanup(func() { require.NoError(t, params.Reset(key)) })
	require.Equal(t, "proxy.defaultLoadPriority", key)
	require.NoError(t, params.Save(key, " low "))
	require.Equal(t, "LOW", params.ProxyCfg.DefaultLoadPriority.GetValue())
	require.NoError(t, params.Save(key, "LWO"))
	require.Equal(t, "HIGH", params.ProxyCfg.DefaultLoadPriority.GetValue())

	check := func(value string, want commonpb.LoadPriority) {
		t.Helper()
		got, err := resolveLoadPriority(value)
		require.NoError(t, err)
		assert.Equal(t, want, got)
	}
	check("", commonpb.LoadPriority_HIGH)
	check("low", commonpb.LoadPriority_LOW)
	check("LOW", commonpb.LoadPriority_LOW)
	check(" Low ", commonpb.LoadPriority_LOW)

	require.NoError(t, params.Save(key, "LOW"))
	check("", commonpb.LoadPriority_LOW)
	check("  ", commonpb.LoadPriority_LOW)
	check("high", commonpb.LoadPriority_HIGH)
	check(" HiGh ", commonpb.LoadPriority_HIGH)

	invalid := strings.Repeat("x", 4096)
	loadParams := map[string]string{LoadPriorityName: invalid}
	collection := &LoadCollectionTask{LoadCollectionRequest: &milvuspb.LoadCollectionRequest{LoadParams: loadParams}}
	err := collection.Execute(context.Background())
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	assert.NotContains(t, err.Error(), invalid)
	partition := &LoadPartitionsTask{LoadPartitionsRequest: &milvuspb.LoadPartitionsRequest{LoadParams: loadParams}}
	require.ErrorIs(t, partition.Execute(context.Background()), merr.ErrParameterInvalid)
}

func Test_loadCollectionTask_Execute(t *testing.T) {
	metacache.MockPublishedSchemaForTest(t)
	rc := NewMixCoordMock()

	dbName := funcutil.GenRandomStr()
	collectionName := funcutil.GenRandomStr()
	collectionID := UniqueID(1)
	// fieldName := funcutil.GenRandomStr()
	indexName := funcutil.GenRandomStr()
	ctx := context.Background()
	indexID := int64(1000)

	// failed to get collection id.
	cache, err := initMetaCache(ctx, rc)
	assert.NoError(t, err)

	rc.DescribeCollectionFunc = func(ctx context.Context, request *milvuspb.DescribeCollectionRequest, opts ...grpc.CallOption) (*milvuspb.DescribeCollectionResponse, error) {
		return &milvuspb.DescribeCollectionResponse{
			Status:         merr.Success(),
			Schema:         newTestSchema(),
			CollectionID:   collectionID,
			CollectionName: request.CollectionName,
		}, nil
	}

	lct := &LoadCollectionTask{
		LoadCollectionRequest: &milvuspb.LoadCollectionRequest{
			Base: &commonpb.MsgBase{
				MsgType:   commonpb.MsgType_LoadCollection,
				MsgID:     1,
				Timestamp: 1,
				SourceID:  1,
				TargetID:  1,
			},
			DbName:         dbName,
			CollectionName: collectionName,
			ReplicaNumber:  1,
		},
		ctx:          ctx,
		mixCoord:     rc,
		result:       nil,
		collectionID: 0,
	}
	lct.MetaCache = cache

	t.Run("indexcoord describe index error", func(t *testing.T) {
		err := lct.Execute(ctx)
		assert.Error(t, err)
	})

	t.Run("indexcoord describe index not success", func(t *testing.T) {
		rc.DescribeIndexFunc = func(ctx context.Context, request *indexpb.DescribeIndexRequest, opts ...grpc.CallOption) (*indexpb.DescribeIndexResponse, error) {
			return &indexpb.DescribeIndexResponse{
				Status: &commonpb.Status{
					ErrorCode: commonpb.ErrorCode_UnexpectedError,
					Reason:    "fail reason",
				},
			}, nil
		}

		err := lct.Execute(ctx)
		assert.Error(t, err)
	})

	t.Run("no vector index", func(t *testing.T) {
		rc.DescribeIndexFunc = func(ctx context.Context, request *indexpb.DescribeIndexRequest, opts ...grpc.CallOption) (*indexpb.DescribeIndexResponse, error) {
			return &indexpb.DescribeIndexResponse{
				Status: merr.Success(),
				IndexInfos: []*indexpb.IndexInfo{
					{
						CollectionID:         collectionID,
						FieldID:              100,
						IndexName:            indexName,
						IndexID:              indexID,
						TypeParams:           nil,
						IndexParams:          nil,
						IndexedRows:          1025,
						TotalRows:            1025,
						State:                commonpb.IndexState_Finished,
						IndexStateFailReason: "",
						IsAutoIndex:          false,
						UserIndexParams:      nil,
					},
				},
			}, nil
		}

		err := lct.Execute(ctx)
		assert.Error(t, err)
	})

	t.Run("not all vector fields with index", func(t *testing.T) {
		vecFields := make([]*schemapb.FieldSchema, 0)
		for _, field := range newTestSchema().GetFields() {
			if typeutil.IsVectorType(field.GetDataType()) {
				vecFields = append(vecFields, field)
			}
		}

		assert.GreaterOrEqual(t, len(vecFields), 2)

		rc.DescribeIndexFunc = func(ctx context.Context, request *indexpb.DescribeIndexRequest, opts ...grpc.CallOption) (*indexpb.DescribeIndexResponse, error) {
			return &indexpb.DescribeIndexResponse{
				Status: merr.Success(),
				IndexInfos: []*indexpb.IndexInfo{
					{
						CollectionID:         collectionID,
						FieldID:              vecFields[0].FieldID,
						IndexName:            indexName,
						IndexID:              indexID,
						TypeParams:           nil,
						IndexParams:          nil,
						IndexedRows:          1025,
						TotalRows:            1025,
						State:                commonpb.IndexState_Finished,
						IndexStateFailReason: "",
						IsAutoIndex:          false,
						UserIndexParams:      nil,
					},
				},
			}, nil
		}

		err := lct.Execute(ctx)
		assert.Error(t, err)
	})
}

// A collection with no vector field has nothing that needs an index, so
// DescribeIndex reporting no index must not fail the load. A collection with a
// vector field keeps failing in that case.
func Test_loadCollectionTask_NoVectorField(t *testing.T) {
	metacache.MockPublishedSchemaForTest(t)
	ctx := context.Background()
	rc := NewMixCoordMock()
	cache, err := initMetaCache(ctx, rc)
	assert.NoError(t, err)

	schemaWithoutVector := &schemapb.CollectionSchema{
		Name: "no_vector",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "age", DataType: schemapb.DataType_Int32},
		},
	}
	schemaWithVector := &schemapb.CollectionSchema{
		Name: "with_vector",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "8"}}},
		},
	}
	schemas := map[string]*schemapb.CollectionSchema{"no_vector": schemaWithoutVector, "with_vector": schemaWithVector}
	rc.SetDescribeCollectionFunc(func(ctx context.Context, request *milvuspb.DescribeCollectionRequest) (*milvuspb.DescribeCollectionResponse, error) {
		return &milvuspb.DescribeCollectionResponse{
			Status:         merr.Success(),
			Schema:         schemas[request.GetCollectionName()],
			CollectionID:   UniqueID(len(request.GetCollectionName())),
			CollectionName: request.GetCollectionName(),
		}, nil
	})
	rc.DescribeIndexFunc = func(ctx context.Context, request *indexpb.DescribeIndexRequest, opts ...grpc.CallOption) (*indexpb.DescribeIndexResponse, error) {
		return &indexpb.DescribeIndexResponse{Status: merr.Status(merr.WrapErrIndexNotFound("none"))}, nil
	}
	rc.showPartitionsFunc = func(ctx context.Context, request *milvuspb.ShowPartitionsRequest) (*milvuspb.ShowPartitionsResponse, error) {
		return &milvuspb.ShowPartitionsResponse{
			Status:               merr.Success(),
			PartitionNames:       []string{"_default"},
			PartitionIDs:         []int64{1},
			CreatedTimestamps:    []uint64{1},
			CreatedUtcTimestamps: []uint64{1},
		}, nil
	}

	newLoadTask := func(collectionName string) *LoadCollectionTask {
		return &LoadCollectionTask{
			LoadCollectionRequest: &milvuspb.LoadCollectionRequest{
				Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_LoadCollection},
				CollectionName: collectionName,
				ReplicaNumber:  1,
			},
			ctx:      ctx,
			mixCoord: rc,
			baseTask: baseTask{MetaCache: cache},
		}
	}
	newLoadPartitionsTask := func(collectionName string) *LoadPartitionsTask {
		return &LoadPartitionsTask{
			LoadPartitionsRequest: &milvuspb.LoadPartitionsRequest{
				Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_LoadPartitions},
				CollectionName: collectionName,
				PartitionNames: []string{"_default"},
				ReplicaNumber:  1,
			},
			ctx:      ctx,
			mixCoord: rc,
			baseTask: baseTask{MetaCache: cache},
		}
	}

	t.Run("load collection without vector needs no index", func(t *testing.T) {
		assert.NoError(t, newLoadTask("no_vector").Execute(ctx))
	})
	t.Run("load collection with vector still needs an index", func(t *testing.T) {
		err := newLoadTask("with_vector").Execute(ctx)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrIndexNotFound)
	})
	t.Run("load partitions without vector needs no index", func(t *testing.T) {
		assert.NoError(t, newLoadPartitionsTask("no_vector").Execute(ctx))
	})
	t.Run("load partitions with vector still needs an index", func(t *testing.T) {
		err := newLoadPartitionsTask("with_vector").Execute(ctx)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrIndexNotFound)
	})
}

// Test_loadCollectionTask_Execute_SmallestIndexIDPerField pins the load-config
// rule: a field may now carry several indexes but the load config still carries a
// single indexID per field, so it must always be the SMALLEST one (the earliest
// created) and must stay put across repeated Load calls: DescribeIndex returns the
// indexes in map order, and a flapping fieldIndexID would re-broadcast the load
// config and reset an already-loaded collection back to Loading.
func Test_loadCollectionTask_Execute_SmallestIndexIDPerField(t *testing.T) {
	const (
		dbName         = "db"
		collectionName = "multi_index_collection"
		collectionID   = UniqueID(100)
		fieldID        = UniqueID(10)
		vecFieldID     = UniqueID(11)
		vecIndexID     = UniqueID(1000)
		firstIndexID   = UniqueID(1100)
		secondIndexID  = UniqueID(1200)
	)

	cache := NewMockCache(t)
	cache.EXPECT().GetCollectionID(mock.Anything, dbName, collectionName).Return(collectionID, nil)
	cache.EXPECT().GetCollectionSchema(mock.Anything, dbName, collectionName).Return(
		mustNewSchemaInfo(&schemapb.CollectionSchema{
			Name: collectionName,
			Fields: []*schemapb.FieldSchema{
				{FieldID: fieldID, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: vecFieldID, Name: "vec", DataType: schemapb.DataType_FloatVector},
			},
		}), nil)

	indexInfo := func(fieldID, indexID UniqueID) *indexpb.IndexInfo {
		return &indexpb.IndexInfo{
			CollectionID: collectionID,
			FieldID:      fieldID,
			IndexID:      indexID,
			IndexName:    funcutil.GenRandomStr(),
			State:        commonpb.IndexState_Finished,
		}
	}

	// The first field carries two indexes (the second one was created later). The
	// response is ascending by indexID -- DescribeIndex sorts the infos it returns,
	// and the load config relies on that order to pick "the field's index" -- so the
	// same index has to be chosen on every Load call. A choice that changed between
	// calls would re-broadcast a different load config and reset the collection to
	// Loading.
	mixCoord := mocks.NewMockMixCoordClient(t)
	mixCoord.EXPECT().DescribeIndex(mock.Anything, mock.Anything).RunAndReturn(
		func(_ context.Context, _ *indexpb.DescribeIndexRequest, _ ...grpc.CallOption) (*indexpb.DescribeIndexResponse, error) {
			return &indexpb.DescribeIndexResponse{Status: merr.Success(), IndexInfos: []*indexpb.IndexInfo{
				indexInfo(vecFieldID, vecIndexID),
				indexInfo(fieldID, firstIndexID),
				indexInfo(fieldID, secondIndexID),
			}}, nil
		}).Times(2)

	loaded := make([]map[int64]int64, 0, 2)
	mixCoord.EXPECT().LoadCollection(mock.Anything, mock.Anything).RunAndReturn(
		func(_ context.Context, req *querypb.LoadCollectionRequest, _ ...grpc.CallOption) (*commonpb.Status, error) {
			loaded = append(loaded, req.GetFieldIndexID())
			return merr.Success(), nil
		}).Times(2)

	ctx := context.Background()
	task := &LoadCollectionTask{
		baseTask: baseTask{MetaCache: cache},
		LoadCollectionRequest: &milvuspb.LoadCollectionRequest{
			Base:           commonpbutil.NewMsgBase(),
			DbName:         dbName,
			CollectionName: collectionName,
		},
		ctx:      ctx,
		mixCoord: mixCoord,
	}

	for i := 0; i < 2; i++ {
		require.NoError(t, task.Execute(ctx))
	}

	require.Len(t, loaded, 2)
	assert.Equal(t, vecIndexID, loaded[0][vecFieldID])
	for i, fieldIndexIDs := range loaded {
		assert.Equal(t, firstIndexID, fieldIndexIDs[fieldID],
			"call %d must take the smallest indexID of the field", i)
	}
	assert.Equal(t, loaded[0], loaded[1])
}

func Test_describeIndexTask_Execute_DynamicFieldFiltering(t *testing.T) {
	const (
		dbName         = "db"
		collectionName = "dyn_collection"
		collectionID   = UniqueID(200)
		pkFieldID      = UniqueID(100)
		vecFieldID     = UniqueID(101)
		dynFieldID     = UniqueID(102)
	)

	cache := NewMockCache(t)
	cache.EXPECT().GetCollectionID(mock.Anything, dbName, collectionName).Return(collectionID, nil).Maybe()
	cache.EXPECT().GetCollectionSchema(mock.Anything, dbName, collectionName).Return(
		mustNewSchemaInfo(&schemapb.CollectionSchema{
			Name:               collectionName,
			EnableDynamicField: true,
			Fields: []*schemapb.FieldSchema{
				{FieldID: pkFieldID, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: vecFieldID, Name: "vec", DataType: schemapb.DataType_FloatVector},
				{FieldID: dynFieldID, Name: "$meta", DataType: schemapb.DataType_JSON, IsDynamic: true},
			},
		}), nil).Maybe()

	allIndexes := []*indexpb.IndexInfo{
		{
			CollectionID: collectionID,
			FieldID:      dynFieldID,
			IndexID:      2001,
			IndexName:    "idx_dyn_a",
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: "INVERTED"},
				{Key: common.JSONPathKey, Value: "/dyn_a"},
				{Key: common.JSONCastTypeKey, Value: "VARCHAR"},
			},
			State: commonpb.IndexState_Finished,
		},
		{
			CollectionID: collectionID,
			FieldID:      dynFieldID,
			IndexID:      2002,
			IndexName:    "idx_dyn_b",
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: "INVERTED"},
				{Key: common.JSONPathKey, Value: "/dyn_b/nested"},
				{Key: common.JSONCastTypeKey, Value: "VARCHAR"},
			},
			State: commonpb.IndexState_Finished,
		},
	}

	runDescribe := func(fieldName string) (*milvuspb.DescribeIndexResponse, error) {
		mixCoord := mocks.NewMockMixCoordClient(t)
		mixCoord.EXPECT().DescribeIndex(mock.Anything, mock.Anything).Return(&indexpb.DescribeIndexResponse{
			Status:     merr.Success(),
			IndexInfos: append([]*indexpb.IndexInfo(nil), allIndexes...),
		}, nil).Once()
		ctx := context.Background()
		task := &DescribeIndexTask{
			baseTask: baseTask{MetaCache: cache},
			DescribeIndexRequest: &milvuspb.DescribeIndexRequest{
				Base:           commonpbutil.NewMsgBase(),
				DbName:         dbName,
				CollectionName: collectionName,
				FieldName:      fieldName,
			},
			ctx:      ctx,
			mixCoord: mixCoord,
		}
		err := task.Execute(ctx)
		return task.result, err
	}

	t.Run("dynamic key filters out sibling dynamic keys", func(t *testing.T) {
		res, err := runDescribe("dyn_a")
		require.NoError(t, err)
		require.NoError(t, merr.Error(res.GetStatus()))
		require.Len(t, res.GetIndexDescriptions(), 1)
		assert.Equal(t, "idx_dyn_a", res.GetIndexDescriptions()[0].GetIndexName())
		assert.Equal(t, "dyn_a", res.GetIndexDescriptions()[0].GetFieldName())
	})

	t.Run("nested dynamic path matches top-level dynamic key", func(t *testing.T) {
		res, err := runDescribe("dyn_b")
		require.NoError(t, err)
		require.NoError(t, merr.Error(res.GetStatus()))
		require.Len(t, res.GetIndexDescriptions(), 1)
		assert.Equal(t, "idx_dyn_b", res.GetIndexDescriptions()[0].GetIndexName())
		assert.Equal(t, "dyn_b", res.GetIndexDescriptions()[0].GetFieldName())
	})

	t.Run("nested dynamic bracket path matches exact nested index", func(t *testing.T) {
		res, err := runDescribe("dyn_b['nested']")
		require.NoError(t, err)
		require.NoError(t, merr.Error(res.GetStatus()))
		require.Len(t, res.GetIndexDescriptions(), 1)
		assert.Equal(t, "idx_dyn_b", res.GetIndexDescriptions()[0].GetIndexName())
	})

	t.Run("non-existent dynamic key returns empty list", func(t *testing.T) {
		res, err := runDescribe("non_existent")
		require.NoError(t, err)
		require.NoError(t, merr.Error(res.GetStatus()))
		assert.Empty(t, res.GetIndexDescriptions())
	})

	t.Run("unindexed scalar field returns empty list when only other fields have indexes", func(t *testing.T) {
		nonDynCache := NewMockCache(t)
		nonDynCache.EXPECT().GetCollectionSchema(mock.Anything, dbName, "other_field_indexed").Return(
			mustNewSchemaInfo(&schemapb.CollectionSchema{
				Name: "other_field_indexed",
				Fields: []*schemapb.FieldSchema{
					{FieldID: pkFieldID, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
					{FieldID: vecFieldID, Name: "vec", DataType: schemapb.DataType_FloatVector},
					{FieldID: 105, Name: "age", DataType: schemapb.DataType_Int64},
				},
			}), nil).Times(2)

		vecOnly := []*indexpb.IndexInfo{{
			CollectionID: collectionID,
			FieldID:      vecFieldID,
			IndexID:      501,
			IndexName:    "vec",
			IndexParams:  []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "HNSW"}},
			State:        commonpb.IndexState_Finished,
		}}

		// FieldName only (no IndexName): returns success with empty descriptions.
		mixCoord := mocks.NewMockMixCoordClient(t)
		mixCoord.EXPECT().DescribeIndex(mock.Anything, mock.Anything).Return(&indexpb.DescribeIndexResponse{
			Status:     merr.Success(),
			IndexInfos: vecOnly,
		}, nil).Once()
		ctx := context.Background()
		task := &DescribeIndexTask{
			baseTask: baseTask{MetaCache: nonDynCache},
			DescribeIndexRequest: &milvuspb.DescribeIndexRequest{
				Base:           commonpbutil.NewMsgBase(),
				DbName:         dbName,
				CollectionName: "other_field_indexed",
				FieldName:      "age",
			},
			ctx:      ctx,
			mixCoord: mixCoord,
		}
		require.NoError(t, task.Execute(ctx))
		require.NoError(t, merr.Error(task.result.GetStatus()))
		assert.Empty(t, task.result.GetIndexDescriptions())

		// Explicit IndexName that does not belong to the requested field still returns ErrIndexNotFound.
		mixCoordNamed := mocks.NewMockMixCoordClient(t)
		mixCoordNamed.EXPECT().DescribeIndex(mock.Anything, mock.Anything).Return(&indexpb.DescribeIndexResponse{
			Status:     merr.Success(),
			IndexInfos: vecOnly,
		}, nil).Once()
		namedTask := &DescribeIndexTask{
			baseTask: baseTask{MetaCache: nonDynCache},
			DescribeIndexRequest: &milvuspb.DescribeIndexRequest{
				Base:           commonpbutil.NewMsgBase(),
				DbName:         dbName,
				CollectionName: "other_field_indexed",
				FieldName:      "age",
				IndexName:      "vec",
			},
			ctx:      ctx,
			mixCoord: mixCoordNamed,
		}
		err := namedTask.Execute(ctx)
		assert.ErrorIs(t, err, merr.ErrIndexNotFound)
		assert.ErrorIs(t, merr.Error(namedTask.result.GetStatus()), merr.ErrIndexNotFound)
	})

	t.Run("non-existent field on non-dynamic collection fails before DescribeIndex RPC", func(t *testing.T) {
		nonDynCache := NewMockCache(t)
		nonDynCache.EXPECT().GetCollectionSchema(mock.Anything, dbName, "static_coll").Return(
			mustNewSchemaInfo(&schemapb.CollectionSchema{
				Name: "static_coll",
				Fields: []*schemapb.FieldSchema{
					{FieldID: pkFieldID, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
					{FieldID: vecFieldID, Name: "vec", DataType: schemapb.DataType_FloatVector},
				},
			}), nil).Once()
		mixCoord := mocks.NewMockMixCoordClient(t)
		ctx := context.Background()
		task := &DescribeIndexTask{
			baseTask: baseTask{MetaCache: nonDynCache},
			DescribeIndexRequest: &milvuspb.DescribeIndexRequest{
				Base:           commonpbutil.NewMsgBase(),
				DbName:         dbName,
				CollectionName: "static_coll",
				FieldName:      "no_such_field",
			},
			ctx:      ctx,
			mixCoord: mixCoord,
		}
		err := task.Execute(ctx)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.ErrorIs(t, merr.Error(task.result.GetStatus()), merr.ErrParameterInvalid)
	})

	t.Run("CreateIndexTask propagates Status.ExtraInfo index_name from MixCoord", func(t *testing.T) {
		ctx := context.Background()
		mixCoord := mocks.NewMockMixCoordClient(t)
		statusWithName := merr.Success()
		statusWithName.ExtraInfo = map[string]string{common.IndexNameKey: "scalar_resolved_idx"}
		mixCoord.EXPECT().CreateIndex(mock.Anything, mock.Anything).Return(statusWithName, nil).Once()

		cit := &CreateIndexTask{
			ctx:          ctx,
			collectionID: collectionID,
			fieldSchema:  &schemapb.FieldSchema{FieldID: pkFieldID, Name: "pk", DataType: schemapb.DataType_Int64},
			mixCoord:     mixCoord,
			req: &milvuspb.CreateIndexRequest{
				Base:           commonpbutil.NewMsgBase(),
				CollectionName: "coll",
				FieldName:      "pk",
			},
		}
		require.NoError(t, cit.Execute(ctx))
		require.NoError(t, merr.Error(cit.result))
		assert.Equal(t, "scalar_resolved_idx", cit.result.GetExtraInfo()[common.IndexNameKey])
	})
}

func Test_AlterIndexTask_VisibleOnLoadedCollectionAndUnambiguousEmptyIndexName(t *testing.T) {
	const (
		dbName         = "db"
		collectionName = "products"
		collectionID   = UniqueID(300)
	)
	cache := NewMockCache(t)
	cache.EXPECT().GetCollectionID(mock.Anything, dbName, collectionName).Return(collectionID, nil).Maybe()
	cache.EXPECT().GetCollectionSchema(mock.Anything, dbName, collectionName).Return(
		mustNewSchemaInfo(&schemapb.CollectionSchema{
			Name:               collectionName,
			EnableDynamicField: true,
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector},
				{FieldID: 102, Name: "age", DataType: schemapb.DataType_Int64},
				{FieldID: 103, Name: "$meta", DataType: schemapb.DataType_JSON, IsDynamic: true},
				{FieldID: 104, Name: "meta", DataType: schemapb.DataType_JSON},
			},
		}), nil).Maybe()

	t.Run("alter visible=false allowed on loaded collection with explicit index_name; empty index_name rejected", func(t *testing.T) {
		mixCoord := mocks.NewMockMixCoordClient(t)
		okTask := &AlterIndexTask{
			baseTask: baseTask{MetaCache: cache},
			req: &milvuspb.AlterIndexRequest{
				DbName:         dbName,
				CollectionName: collectionName,
				IndexName:      "title_ngram",
				ExtraParams:    []*commonpb.KeyValuePair{{Key: common.IndexVisibleKey, Value: "false"}},
			},
			ctx:      context.Background(),
			mixCoord: mixCoord,
		}
		require.NoError(t, okTask.PreExecute(context.Background()))

		emptyTask := &AlterIndexTask{
			baseTask: baseTask{MetaCache: cache},
			req: &milvuspb.AlterIndexRequest{
				DbName:         dbName,
				CollectionName: collectionName,
				IndexName:      "",
				ExtraParams:    []*commonpb.KeyValuePair{{Key: common.IndexVisibleKey, Value: "false"}},
			},
			ctx:      context.Background(),
			mixCoord: mixCoord,
		}
		err := emptyTask.PreExecute(context.Background())
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "index name is empty")
	})

	t.Run("alter mmap.enabled still rejected on loaded collection", func(t *testing.T) {
		mixCoord := mocks.NewMockMixCoordClient(t)
		mixCoord.EXPECT().ShowLoadCollections(mock.Anything, mock.Anything).Return(&querypb.ShowCollectionsResponse{
			Status:              merr.Success(),
			CollectionIDs:       []int64{collectionID},
			InMemoryPercentages: []int64{100},
		}, nil).Once()
		task := &AlterIndexTask{
			baseTask: baseTask{MetaCache: cache},
			req: &milvuspb.AlterIndexRequest{
				DbName:         dbName,
				CollectionName: collectionName,
				IndexName:      "title_ngram",
				ExtraParams:    []*commonpb.KeyValuePair{{Key: common.MmapEnabledKey, Value: "true"}},
			},
			ctx:      context.Background(),
			mixCoord: mixCoord,
		}
		err := task.PreExecute(context.Background())
		assert.ErrorIs(t, err, merr.ErrCollectionLoaded)
	})

	t.Run("alter visible with invalid boolean rejected", func(t *testing.T) {
		mixCoord := mocks.NewMockMixCoordClient(t)
		task := &AlterIndexTask{
			baseTask: baseTask{MetaCache: cache},
			req: &milvuspb.AlterIndexRequest{
				DbName:         dbName,
				CollectionName: collectionName,
				IndexName:      "title_ngram",
				ExtraParams:    []*commonpb.KeyValuePair{{Key: common.IndexVisibleKey, Value: "not_a_bool"}},
			},
			ctx:      context.Background(),
			mixCoord: mixCoord,
		}
		err := task.PreExecute(context.Background())
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	})

	t.Run("fieldIndexIDByField skips visible=false indexes and picks smallest indexID", func(t *testing.T) {
		got := fieldIndexIDByField([]*indexpb.IndexInfo{
			{
				FieldID:     10,
				IndexID:     1001,
				IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexVisibleKey, Value: "false"}},
			},
			{
				FieldID: 10,
				IndexID: 1005,
			},
			{
				FieldID: 10,
				IndexID: 1002,
			},
			{
				FieldID:     11,
				IndexID:     2001,
				IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexVisibleKey, Value: "false"}},
			},
		})
		assert.Equal(t, map[int64]int64{10: 1002}, got)
	})

	t.Run("DropIndexTask with field_name and empty index_name resolves unambiguous index via DescribeIndex and uses exact nested path", func(t *testing.T) {
		allIndexes := []*indexpb.IndexInfo{
			{CollectionID: collectionID, FieldID: 101, IndexID: 1, IndexName: "vec_idx"},
			{CollectionID: collectionID, FieldID: 102, IndexID: 2, IndexName: "age_stl"},
			{
				CollectionID: collectionID,
				FieldID:      103,
				IndexID:      3,
				IndexName:    "dyn_a_idx",
				IndexParams:  []*commonpb.KeyValuePair{{Key: common.JSONPathKey, Value: "/dyn_a"}},
			},
			{
				CollectionID: collectionID,
				FieldID:      103,
				IndexID:      5,
				IndexName:    "dyn_a_sub_idx",
				IndexParams:  []*commonpb.KeyValuePair{{Key: common.JSONPathKey, Value: "/dyn_a/sub"}},
			},
		}

		// 1. Field "age" has 1 index (even though collection has 4 indexes total) -> drops "age_stl".
		mixCoord := mocks.NewMockMixCoordClient(t)
		mixCoord.EXPECT().DescribeIndex(mock.Anything, &indexpb.DescribeIndexRequest{CollectionID: collectionID}).Return(&indexpb.DescribeIndexResponse{
			Status:     merr.Success(),
			IndexInfos: allIndexes,
		}, nil).Once()
		mixCoord.EXPECT().DropIndex(mock.Anything, &indexpb.DropIndexRequest{
			CollectionID: collectionID,
			IndexName:    "age_stl",
		}).Return(merr.Success(), nil).Once()
		dropAge := &DropIndexTask{
			baseTask:     baseTask{MetaCache: cache},
			ctx:          context.Background(),
			collectionID: collectionID,
			mixCoord:     mixCoord,
			DropIndexRequest: &milvuspb.DropIndexRequest{
				DbName:         dbName,
				CollectionName: collectionName,
				FieldName:      "age",
			},
		}
		require.NoError(t, dropAge.Execute(context.Background()))

		// 2. Dynamic key "dyn_a" matches exact "/dyn_a" only, NOT child "/dyn_a/sub" -> drops "dyn_a_idx".
		mixCoordDyn := mocks.NewMockMixCoordClient(t)
		mixCoordDyn.EXPECT().DescribeIndex(mock.Anything, &indexpb.DescribeIndexRequest{CollectionID: collectionID}).Return(&indexpb.DescribeIndexResponse{
			Status:     merr.Success(),
			IndexInfos: allIndexes,
		}, nil).Once()
		mixCoordDyn.EXPECT().DropIndex(mock.Anything, &indexpb.DropIndexRequest{
			CollectionID: collectionID,
			IndexName:    "dyn_a_idx",
		}).Return(merr.Success(), nil).Once()
		dropDyn := &DropIndexTask{
			baseTask:     baseTask{MetaCache: cache},
			ctx:          context.Background(),
			collectionID: collectionID,
			mixCoord:     mixCoordDyn,
			DropIndexRequest: &milvuspb.DropIndexRequest{
				DbName:         dbName,
				CollectionName: collectionName,
				FieldName:      "dyn_a",
			},
		}
		require.NoError(t, dropDyn.Execute(context.Background()))

		// 2b. Unindexed parent dynamic key "dyn_parent" does NOT match child "/dyn_parent/leaf" on DropIndex,
		// whereas filterIndexInfosByField with allowSubPaths=true (DescribeIndex) DOES list child sub-paths.
		childOnly := []*indexpb.IndexInfo{
			{
				CollectionID: collectionID,
				FieldID:      103,
				IndexID:      6,
				IndexName:    "dyn_parent_leaf_idx",
				IndexParams:  []*commonpb.KeyValuePair{{Key: common.JSONPathKey, Value: "/dyn_parent/leaf"}},
			},
		}
		dynField := &schemapb.FieldSchema{FieldID: 103, Name: "$meta", DataType: schemapb.DataType_JSON, IsDynamic: true}
		listedSub := filterIndexInfosByField(childOnly, dynField, "/dyn_parent", true)
		assert.Len(t, listedSub, 1)
		exactSub := filterIndexInfosByField(childOnly, dynField, "/dyn_parent", false)
		assert.Empty(t, exactSub)

		mixCoordParent := mocks.NewMockMixCoordClient(t)
		mixCoordParent.EXPECT().DescribeIndex(mock.Anything, &indexpb.DescribeIndexRequest{CollectionID: collectionID}).Return(&indexpb.DescribeIndexResponse{
			Status:     merr.Success(),
			IndexInfos: childOnly,
		}, nil).Once()
		dropParent := &DropIndexTask{
			baseTask:     baseTask{MetaCache: cache},
			ctx:          context.Background(),
			collectionID: collectionID,
			mixCoord:     mixCoordParent,
			DropIndexRequest: &milvuspb.DropIndexRequest{
				DbName:         dbName,
				CollectionName: collectionName,
				FieldName:      "dyn_parent",
			},
		}
		require.NoError(t, dropParent.Execute(context.Background()))
		assert.NoError(t, merr.Error(dropParent.result))

		// 3. Field "pk" has 0 indexes -> idempotent no-op without calling mixCoord.DropIndex.
		mixCoordNoop := mocks.NewMockMixCoordClient(t)
		mixCoordNoop.EXPECT().DescribeIndex(mock.Anything, &indexpb.DescribeIndexRequest{CollectionID: collectionID}).Return(&indexpb.DescribeIndexResponse{
			Status:     merr.Success(),
			IndexInfos: allIndexes,
		}, nil).Once()
		dropNoop := &DropIndexTask{
			baseTask:     baseTask{MetaCache: cache},
			ctx:          context.Background(),
			collectionID: collectionID,
			mixCoord:     mixCoordNoop,
			DropIndexRequest: &milvuspb.DropIndexRequest{
				DbName:         dbName,
				CollectionName: collectionName,
				FieldName:      "pk",
			},
		}
		require.NoError(t, dropNoop.Execute(context.Background()))
		assert.NoError(t, merr.Error(dropNoop.result))

		// 3b. Collection with zero indexes (DescribeIndex returns ErrIndexNotFound) -> idempotent no-op.
		mixCoordEmpty := mocks.NewMockMixCoordClient(t)
		mixCoordEmpty.EXPECT().DescribeIndex(mock.Anything, &indexpb.DescribeIndexRequest{CollectionID: collectionID}).Return(&indexpb.DescribeIndexResponse{
			Status: merr.Status(merr.WrapErrIndexNotFound("")),
		}, nil).Once()
		dropEmpty := &DropIndexTask{
			baseTask:     baseTask{MetaCache: cache},
			ctx:          context.Background(),
			collectionID: collectionID,
			mixCoord:     mixCoordEmpty,
			DropIndexRequest: &milvuspb.DropIndexRequest{
				DbName:         dbName,
				CollectionName: collectionName,
				FieldName:      "age",
			},
		}
		require.NoError(t, dropEmpty.Execute(context.Background()))
		assert.NoError(t, merr.Error(dropEmpty.result))

		// 4. Field "age" with 2 indexes -> ErrIndexDuplicate.
		mixCoordDup := mocks.NewMockMixCoordClient(t)
		mixCoordDup.EXPECT().DescribeIndex(mock.Anything, &indexpb.DescribeIndexRequest{CollectionID: collectionID}).Return(&indexpb.DescribeIndexResponse{
			Status: merr.Success(),
			IndexInfos: append(append([]*indexpb.IndexInfo(nil), allIndexes...),
				&indexpb.IndexInfo{CollectionID: collectionID, FieldID: 102, IndexID: 4, IndexName: "age_bitmap"}),
		}, nil).Once()
		dropDup := &DropIndexTask{
			baseTask:     baseTask{MetaCache: cache},
			ctx:          context.Background(),
			collectionID: collectionID,
			mixCoord:     mixCoordDup,
			DropIndexRequest: &milvuspb.DropIndexRequest{
				DbName:         dbName,
				CollectionName: collectionName,
				FieldName:      "age",
			},
		}
		err := dropDup.Execute(context.Background())
		assert.ErrorIs(t, err, merr.ErrIndexDuplicate)
		assert.ErrorIs(t, merr.Error(dropDup.result), merr.ErrIndexDuplicate)

		// 5a. Root JSON DropIndex(field_name="meta", index_name="") when only meta["a"] exists
		// must NOT drop meta["a"] (idempotent no-op), while allowSubPaths=true (DescribeIndex) still lists it.
		metaSubOnly := []*indexpb.IndexInfo{
			{
				CollectionID: collectionID,
				FieldID:      104,
				IndexID:      10,
				IndexName:    "meta_a_idx",
				IndexParams:  []*commonpb.KeyValuePair{{Key: common.JSONPathKey, Value: "/a"}},
			},
		}
		metaField := &schemapb.FieldSchema{FieldID: 104, Name: "meta", DataType: schemapb.DataType_JSON}
		assert.Len(t, filterIndexInfosByField(metaSubOnly, metaField, "", true), 1)
		assert.Empty(t, filterIndexInfosByField(metaSubOnly, metaField, "", false))

		mixCoordMetaSubOnly := mocks.NewMockMixCoordClient(t)
		mixCoordMetaSubOnly.EXPECT().DescribeIndex(mock.Anything, &indexpb.DescribeIndexRequest{CollectionID: collectionID}).Return(&indexpb.DescribeIndexResponse{
			Status:     merr.Success(),
			IndexInfos: metaSubOnly,
		}, nil).Once()
		dropMetaSubOnly := &DropIndexTask{
			baseTask:     baseTask{MetaCache: cache},
			ctx:          context.Background(),
			collectionID: collectionID,
			mixCoord:     mixCoordMetaSubOnly,
			DropIndexRequest: &milvuspb.DropIndexRequest{
				DbName:         dbName,
				CollectionName: collectionName,
				FieldName:      "meta",
			},
		}
		require.NoError(t, dropMetaSubOnly.Execute(context.Background()))
		assert.NoError(t, merr.Error(dropMetaSubOnly.result))

		// 5b. Root JSON DropIndex(field_name="meta", index_name="") when both root meta and meta["a"] exist
		// must unambiguously match root meta (not ErrIndexDuplicate).
		metaRootAndSub := []*indexpb.IndexInfo{
			{
				CollectionID: collectionID,
				FieldID:      104,
				IndexID:      10,
				IndexName:    "meta_a_idx",
				IndexParams:  []*commonpb.KeyValuePair{{Key: common.JSONPathKey, Value: "/a"}},
			},
			{
				CollectionID: collectionID,
				FieldID:      104,
				IndexID:      11,
				IndexName:    "meta_root_idx",
				IndexParams:  []*commonpb.KeyValuePair{{Key: common.JSONPathKey, Value: ""}},
			},
		}
		assert.Len(t, filterIndexInfosByField(metaRootAndSub, metaField, "", true), 2)
		mixCoordMetaBoth := mocks.NewMockMixCoordClient(t)
		mixCoordMetaBoth.EXPECT().DescribeIndex(mock.Anything, &indexpb.DescribeIndexRequest{CollectionID: collectionID}).Return(&indexpb.DescribeIndexResponse{
			Status:     merr.Success(),
			IndexInfos: metaRootAndSub,
		}, nil).Once()
		mixCoordMetaBoth.EXPECT().DropIndex(mock.Anything, &indexpb.DropIndexRequest{
			CollectionID: collectionID,
			IndexName:    "meta_root_idx",
		}).Return(merr.Success(), nil).Once()
		dropMetaBoth := &DropIndexTask{
			baseTask:     baseTask{MetaCache: cache},
			ctx:          context.Background(),
			collectionID: collectionID,
			mixCoord:     mixCoordMetaBoth,
			DropIndexRequest: &milvuspb.DropIndexRequest{
				DbName:         dbName,
				CollectionName: collectionName,
				FieldName:      "meta",
			},
		}
		require.NoError(t, dropMetaBoth.Execute(context.Background()))
		assert.NoError(t, merr.Error(dropMetaBoth.result))

		// 5c. Logical JSON flat index alone on meta["price"] resolves via DescribeIndex and is dropped.
		logicalFlatOnly := []*indexpb.IndexInfo{
			{
				CollectionID: collectionID,
				FieldID:      104,
				IndexID:      13,
				IndexName:    "meta_price_flat",
				IndexParams: []*commonpb.KeyValuePair{
					{Key: common.IndexTypeKey, Value: "INVERTED"},
					{Key: common.JSONPathKey, Value: "/price"},
					{Key: common.JSONCastTypeKey, Value: "JSON"},
				},
			},
		}
		mixCoordFlatOnly := mocks.NewMockMixCoordClient(t)
		mixCoordFlatOnly.EXPECT().DescribeIndex(mock.Anything, &indexpb.DescribeIndexRequest{CollectionID: collectionID}).Return(&indexpb.DescribeIndexResponse{
			Status:     merr.Success(),
			IndexInfos: logicalFlatOnly,
		}, nil).Once()
		mixCoordFlatOnly.EXPECT().DropIndex(mock.Anything, &indexpb.DropIndexRequest{
			CollectionID: collectionID,
			IndexName:    "meta_price_flat",
		}).Return(merr.Success(), nil).Once()
		dropFlatOnly := &DropIndexTask{
			baseTask:     baseTask{MetaCache: cache},
			ctx:          context.Background(),
			collectionID: collectionID,
			mixCoord:     mixCoordFlatOnly,
			DropIndexRequest: &milvuspb.DropIndexRequest{
				DbName:         dbName,
				CollectionName: collectionName,
				FieldName:      `meta["price"]`,
			},
		}
		require.NoError(t, dropFlatOnly.Execute(context.Background()))
		assert.NoError(t, merr.Error(dropFlatOnly.result))

		// 5d. Ambiguous logical JSON flat + physical DOUBLE index on meta["price"] returns ErrIndexDuplicate
		// without dropping either index.
		logicalAndTyped := append(append([]*indexpb.IndexInfo(nil), logicalFlatOnly...), &indexpb.IndexInfo{
			CollectionID: collectionID,
			FieldID:      104,
			IndexID:      14,
			IndexName:    "meta_price_double",
			IndexParams: []*commonpb.KeyValuePair{
				{Key: common.IndexTypeKey, Value: "INVERTED"},
				{Key: common.JSONPathKey, Value: "/price"},
				{Key: common.JSONCastTypeKey, Value: "DOUBLE"},
			},
		})
		mixCoordFlatDup := mocks.NewMockMixCoordClient(t)
		mixCoordFlatDup.EXPECT().DescribeIndex(mock.Anything, &indexpb.DescribeIndexRequest{CollectionID: collectionID}).Return(&indexpb.DescribeIndexResponse{
			Status:     merr.Success(),
			IndexInfos: logicalAndTyped,
		}, nil).Once()
		dropFlatDup := &DropIndexTask{
			baseTask:     baseTask{MetaCache: cache},
			ctx:          context.Background(),
			collectionID: collectionID,
			mixCoord:     mixCoordFlatDup,
			DropIndexRequest: &milvuspb.DropIndexRequest{
				DbName:         dbName,
				CollectionName: collectionName,
				FieldName:      `meta["price"]`,
			},
		}
		err = dropFlatDup.Execute(context.Background())
		assert.ErrorIs(t, err, merr.ErrIndexDuplicate)
		assert.ErrorIs(t, merr.Error(dropFlatDup.result), merr.ErrIndexDuplicate)

		// 6. Non-JSON scalar field with a stray json_path param must still match by FieldID
		// and invoke DataCoord DropIndex (not be silently skipped as a no-op).
		strayJSONPathOnScalar := []*indexpb.IndexInfo{
			{
				CollectionID: collectionID,
				FieldID:      102,
				IndexID:      12,
				IndexName:    "age_stray_json_path",
				IndexParams: []*commonpb.KeyValuePair{
					{Key: common.IndexTypeKey, Value: "INVERTED"},
					{Key: common.JSONPathKey, Value: "/x"},
				},
			},
		}
		mixCoordStray := mocks.NewMockMixCoordClient(t)
		mixCoordStray.EXPECT().DescribeIndex(mock.Anything, &indexpb.DescribeIndexRequest{CollectionID: collectionID}).Return(&indexpb.DescribeIndexResponse{
			Status:     merr.Success(),
			IndexInfos: strayJSONPathOnScalar,
		}, nil).Once()
		mixCoordStray.EXPECT().DropIndex(mock.Anything, &indexpb.DropIndexRequest{
			CollectionID: collectionID,
			IndexName:    "age_stray_json_path",
		}).Return(merr.Success(), nil).Once()
		dropStray := &DropIndexTask{
			baseTask:     baseTask{MetaCache: cache},
			ctx:          context.Background(),
			collectionID: collectionID,
			mixCoord:     mixCoordStray,
			DropIndexRequest: &milvuspb.DropIndexRequest{
				DbName:         dbName,
				CollectionName: collectionName,
				FieldName:      "age",
			},
		}
		require.NoError(t, dropStray.Execute(context.Background()))
		assert.NoError(t, merr.Error(dropStray.result))
	})

	t.Run("GetIndexStateTask and GetIndexBuildProgressTask resolve unambiguous field_name via DescribeIndex", func(t *testing.T) {
		allIndexes := []*indexpb.IndexInfo{
			{CollectionID: collectionID, FieldID: 101, IndexID: 1, IndexName: "vec_idx"},
			{CollectionID: collectionID, FieldID: 102, IndexID: 2, IndexName: "age_stl"},
			{
				CollectionID: collectionID,
				FieldID:      104,
				IndexID:      13,
				IndexName:    "meta_price_flat",
				IndexParams: []*commonpb.KeyValuePair{
					{Key: common.IndexTypeKey, Value: "INVERTED"},
					{Key: common.JSONPathKey, Value: "/price"},
					{Key: common.JSONCastTypeKey, Value: "JSON"},
				},
			},
		}
		mixCoord := mocks.NewMockMixCoordClient(t)
		mixCoord.EXPECT().DescribeIndex(mock.Anything, &indexpb.DescribeIndexRequest{CollectionID: collectionID}).Return(&indexpb.DescribeIndexResponse{
			Status:     merr.Success(),
			IndexInfos: allIndexes,
		}, nil).Times(4)
		mixCoord.EXPECT().GetIndexState(mock.Anything, &indexpb.GetIndexStateRequest{
			CollectionID: collectionID,
			IndexName:    "age_stl",
		}).Return(&indexpb.GetIndexStateResponse{
			Status: merr.Success(),
			State:  commonpb.IndexState_Finished,
		}, nil).Once()
		mixCoord.EXPECT().GetIndexBuildProgress(mock.Anything, &indexpb.GetIndexBuildProgressRequest{
			CollectionID: collectionID,
			IndexName:    "age_stl",
		}).Return(&indexpb.GetIndexBuildProgressResponse{
			Status:      merr.Success(),
			TotalRows:   100,
			IndexedRows: 100,
		}, nil).Once()
		mixCoord.EXPECT().GetIndexState(mock.Anything, &indexpb.GetIndexStateRequest{
			CollectionID: collectionID,
			IndexName:    "meta_price_flat",
		}).Return(&indexpb.GetIndexStateResponse{
			Status: merr.Success(),
			State:  commonpb.IndexState_Finished,
		}, nil).Once()
		mixCoord.EXPECT().GetIndexBuildProgress(mock.Anything, &indexpb.GetIndexBuildProgressRequest{
			CollectionID: collectionID,
			IndexName:    "meta_price_flat",
		}).Return(&indexpb.GetIndexBuildProgressResponse{
			Status:      merr.Success(),
			TotalRows:   100,
			IndexedRows: 100,
		}, nil).Once()

		stateTask := &GetIndexStateTask{
			baseTask: baseTask{MetaCache: cache},
			ctx:      context.Background(),
			mixCoord: mixCoord,
			GetIndexStateRequest: &milvuspb.GetIndexStateRequest{
				DbName:         dbName,
				CollectionName: collectionName,
				FieldName:      "age",
			},
		}
		require.NoError(t, stateTask.Execute(context.Background()))
		assert.Equal(t, commonpb.IndexState_Finished, stateTask.result.GetState())

		progTask := &GetIndexBuildProgressTask{
			baseTask: baseTask{MetaCache: cache},
			ctx:      context.Background(),
			mixCoord: mixCoord,
			GetIndexBuildProgressRequest: &milvuspb.GetIndexBuildProgressRequest{
				DbName:         dbName,
				CollectionName: collectionName,
				FieldName:      "age",
			},
		}
		require.NoError(t, progTask.Execute(context.Background()))
		assert.EqualValues(t, 100, progTask.result.GetIndexedRows())

		// Logical JSON flat index resolves cleanly for GetIndexState and GetIndexBuildProgress.
		flatStateTask := &GetIndexStateTask{
			baseTask: baseTask{MetaCache: cache},
			ctx:      context.Background(),
			mixCoord: mixCoord,
			GetIndexStateRequest: &milvuspb.GetIndexStateRequest{
				DbName:         dbName,
				CollectionName: collectionName,
				FieldName:      `meta["price"]`,
			},
		}
		require.NoError(t, flatStateTask.Execute(context.Background()))
		assert.Equal(t, commonpb.IndexState_Finished, flatStateTask.result.GetState())

		flatProgTask := &GetIndexBuildProgressTask{
			baseTask: baseTask{MetaCache: cache},
			ctx:      context.Background(),
			mixCoord: mixCoord,
			GetIndexBuildProgressRequest: &milvuspb.GetIndexBuildProgressRequest{
				DbName:         dbName,
				CollectionName: collectionName,
				FieldName:      `meta["price"]`,
			},
		}
		require.NoError(t, flatProgTask.Execute(context.Background()))
		assert.EqualValues(t, 100, flatProgTask.result.GetIndexedRows())

		// Collection with zero indexes (DescribeIndex returns ErrIndexNotFound) surfaces ErrIndexNotFound.
		mixCoordEmpty := mocks.NewMockMixCoordClient(t)
		mixCoordEmpty.EXPECT().DescribeIndex(mock.Anything, &indexpb.DescribeIndexRequest{CollectionID: collectionID}).Return(&indexpb.DescribeIndexResponse{
			Status: merr.Status(merr.WrapErrIndexNotFound("")),
		}, nil).Twice()
		emptyState := &GetIndexStateTask{
			baseTask: baseTask{MetaCache: cache},
			ctx:      context.Background(),
			mixCoord: mixCoordEmpty,
			GetIndexStateRequest: &milvuspb.GetIndexStateRequest{
				DbName:         dbName,
				CollectionName: collectionName,
				FieldName:      "age",
			},
		}
		err := emptyState.Execute(context.Background())
		assert.ErrorIs(t, err, merr.ErrIndexNotFound)
		assert.ErrorIs(t, merr.Error(emptyState.result.GetStatus()), merr.ErrIndexNotFound)

		emptyProg := &GetIndexBuildProgressTask{
			baseTask: baseTask{MetaCache: cache},
			ctx:      context.Background(),
			mixCoord: mixCoordEmpty,
			GetIndexBuildProgressRequest: &milvuspb.GetIndexBuildProgressRequest{
				DbName:         dbName,
				CollectionName: collectionName,
				FieldName:      "age",
			},
		}
		err = emptyProg.Execute(context.Background())
		assert.ErrorIs(t, err, merr.ErrIndexNotFound)
		assert.ErrorIs(t, merr.Error(emptyProg.result.GetStatus()), merr.ErrIndexNotFound)
	})

	t.Run("ARRAY element path tags[0] is rejected across DropIndex, DescribeIndex, GetIndexState, and GetIndexBuildProgress", func(t *testing.T) {
		arrCollName := "array_element_path_coll"
		tagsField := &schemapb.FieldSchema{
			FieldID:     106,
			Name:        "tags",
			DataType:    schemapb.DataType_Array,
			ElementType: schemapb.DataType_VarChar,
		}
		structSubField := &schemapb.FieldSchema{
			FieldID:     108,
			Name:        "s[k]",
			DataType:    schemapb.DataType_Array,
			ElementType: schemapb.DataType_Int64,
		}
		arrSchema := mustNewSchemaInfo(&schemapb.CollectionSchema{
			Name:               arrCollName,
			EnableDynamicField: true,
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				tagsField,
				{FieldID: 109, Name: common.MetaFieldName, DataType: schemapb.DataType_JSON, IsDynamic: true},
			},
			StructArrayFields: []*schemapb.StructArrayFieldSchema{
				{
					FieldID: 107,
					Name:    "s",
					Fields:  []*schemapb.FieldSchema{structSubField},
				},
			},
		})

		// Direct guard: filterIndexInfosByField never matches a non-JSON field when targetNestedPath is non-empty.
		tagsIndexes := []*indexpb.IndexInfo{
			{CollectionID: collectionID, FieldID: tagsField.FieldID, IndexID: 21, IndexName: "tags_inv"},
		}
		assert.Empty(t, filterIndexInfosByField(tagsIndexes, tagsField, "/0", true))
		assert.Empty(t, filterIndexInfosByField(tagsIndexes, tagsField, "/0", false))

		// Sanity: whole ARRAY field and StructArray sub-field still resolve cleanly with empty nestedPath.
		resolvedTags, tagsPath, err := resolveTargetField(arrSchema.SchemaHelper, arrCollName, "tags")
		require.NoError(t, err)
		assert.Equal(t, tagsField.FieldID, resolvedTags.GetFieldID())
		assert.Empty(t, tagsPath)

		resolvedSub, subPath, err := resolveTargetField(arrSchema.SchemaHelper, arrCollName, "s[k]")
		require.NoError(t, err)
		assert.Equal(t, structSubField.FieldID, resolvedSub.GetFieldID())
		assert.Empty(t, subPath)

		arrCache := NewMockCache(t)
		arrCache.EXPECT().GetCollectionID(mock.Anything, dbName, arrCollName).Return(collectionID, nil).Maybe()
		arrCache.EXPECT().GetCollectionSchema(mock.Anything, dbName, arrCollName).Return(arrSchema, nil).Times(4)

		// Strict mock: none of DropIndex / DescribeIndex / GetIndexState / GetIndexBuildProgress
		// may invoke MixCoord for an ARRAY element path.
		mixCoord := mocks.NewMockMixCoordClient(t)

		dropTask := &DropIndexTask{
			baseTask:     baseTask{MetaCache: arrCache},
			ctx:          context.Background(),
			collectionID: collectionID,
			mixCoord:     mixCoord,
			DropIndexRequest: &milvuspb.DropIndexRequest{
				DbName:         dbName,
				CollectionName: arrCollName,
				FieldName:      "tags[0]",
			},
		}
		err = dropTask.Execute(context.Background())
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "nested path tags[0] is only supported on JSON fields")

		describeTask := &DescribeIndexTask{
			baseTask:     baseTask{MetaCache: arrCache},
			ctx:          context.Background(),
			collectionID: collectionID,
			mixCoord:     mixCoord,
			DescribeIndexRequest: &milvuspb.DescribeIndexRequest{
				DbName:         dbName,
				CollectionName: arrCollName,
				FieldName:      "tags[0]",
			},
		}
		err = describeTask.Execute(context.Background())
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "nested path tags[0] is only supported on JSON fields")

		stateTask := &GetIndexStateTask{
			baseTask: baseTask{MetaCache: arrCache},
			ctx:      context.Background(),
			mixCoord: mixCoord,
			GetIndexStateRequest: &milvuspb.GetIndexStateRequest{
				DbName:         dbName,
				CollectionName: arrCollName,
				FieldName:      "tags[0]",
			},
		}
		err = stateTask.Execute(context.Background())
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "nested path tags[0] is only supported on JSON fields")

		progTask := &GetIndexBuildProgressTask{
			baseTask: baseTask{MetaCache: arrCache},
			ctx:      context.Background(),
			mixCoord: mixCoord,
			GetIndexBuildProgressRequest: &milvuspb.GetIndexBuildProgressRequest{
				DbName:         dbName,
				CollectionName: arrCollName,
				FieldName:      "tags[0]",
			},
		}
		err = progTask.Execute(context.Background())
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "nested path tags[0] is only supported on JSON fields")
	})

	t.Run("parenthesized and padded dynamic keys do not resolve to declared fields", func(t *testing.T) {
		const (
			dynCollName    = "paren_dyn_coll"
			nonDynCollName = "paren_nondyn_coll"
			dynCollID      = int64(201)
		)
		priceField := &schemapb.FieldSchema{FieldID: 101, Name: "price", DataType: schemapb.DataType_Int64}
		metaField := &schemapb.FieldSchema{FieldID: 102, Name: "meta", DataType: schemapb.DataType_JSON}
		dynField := &schemapb.FieldSchema{FieldID: 103, Name: common.MetaFieldName, DataType: schemapb.DataType_JSON, IsDynamic: true}

		dynSchema := mustNewSchemaInfo(&schemapb.CollectionSchema{
			Name:               dynCollName,
			EnableDynamicField: true,
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				priceField,
				metaField,
				dynField,
			},
		})
		nonDynSchema := mustNewSchemaInfo(&schemapb.CollectionSchema{
			Name:               nonDynCollName,
			EnableDynamicField: false,
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				priceField,
				metaField,
			},
		})

		for _, tc := range []struct {
			name     string
			wantPath string
		}{
			{name: "(price)", wantPath: "/(price)"},
			{name: "((price))", wantPath: "/((price))"},
			{name: " price ", wantPath: "/ price "},
			{name: "(meta['a'])", wantPath: "/(meta['a'])"},
			{name: `+meta["price"]`, wantPath: `/+meta["price"]`},
			{name: ` meta["price"]`, wantPath: `/ meta["price"]`},
			{name: `meta["price"] `, wantPath: `/meta["price"] `},
		} {
			gotField, gotPath, err := resolveTargetField(dynSchema.SchemaHelper, dynCollName, tc.name)
			require.NoError(t, err, tc.name)
			assert.Equal(t, dynField.FieldID, gotField.GetFieldID(), tc.name)
			assert.Equal(t, tc.wantPath, gotPath, tc.name)

			_, _, err = resolveTargetField(nonDynSchema.SchemaHelper, nonDynCollName, tc.name)
			assert.ErrorIs(t, err, merr.ErrParameterInvalid, tc.name)
			assert.Contains(t, err.Error(), "not found", tc.name)
		}

		// End-to-end: DescribeIndex and DropIndex with field_name="(price)" target only /(price), never declared price.
		indexes := []*indexpb.IndexInfo{
			{
				CollectionID: dynCollID,
				FieldID:      priceField.FieldID,
				IndexID:      31,
				IndexName:    "inv_price",
				IndexParams:  []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "INVERTED"}},
			},
			{
				CollectionID: dynCollID,
				FieldID:      dynField.FieldID,
				IndexID:      32,
				IndexName:    "idx_paren_price",
				IndexParams: []*commonpb.KeyValuePair{
					{Key: common.IndexTypeKey, Value: "INVERTED"},
					{Key: common.JSONPathKey, Value: "/(price)"},
					{Key: common.JSONCastTypeKey, Value: "VARCHAR"},
				},
			},
		}

		dynCache := NewMockCache(t)
		dynCache.EXPECT().GetCollectionID(mock.Anything, dbName, dynCollName).Return(dynCollID, nil).Maybe()
		dynCache.EXPECT().GetCollectionSchema(mock.Anything, dbName, dynCollName).Return(dynSchema, nil).Times(2)

		mixCoord := mocks.NewMockMixCoordClient(t)
		mixCoord.EXPECT().DescribeIndex(mock.Anything, &indexpb.DescribeIndexRequest{CollectionID: dynCollID}).Return(&indexpb.DescribeIndexResponse{
			Status:     merr.Success(),
			IndexInfos: indexes,
		}, nil).Times(2)
		mixCoord.EXPECT().DropIndex(mock.Anything, &indexpb.DropIndexRequest{
			CollectionID: dynCollID,
			IndexName:    "idx_paren_price",
			DropAll:      false,
		}).Return(merr.Success(), nil).Once()

		describeTask := &DescribeIndexTask{
			baseTask:     baseTask{MetaCache: dynCache},
			ctx:          context.Background(),
			collectionID: dynCollID,
			mixCoord:     mixCoord,
			DescribeIndexRequest: &milvuspb.DescribeIndexRequest{
				DbName:         dbName,
				CollectionName: dynCollName,
				FieldName:      "(price)",
			},
		}
		require.NoError(t, describeTask.Execute(context.Background()))
		require.Len(t, describeTask.result.GetIndexDescriptions(), 1)
		assert.Equal(t, "idx_paren_price", describeTask.result.GetIndexDescriptions()[0].GetIndexName())
		assert.Equal(t, "(price)", describeTask.result.GetIndexDescriptions()[0].GetFieldName())

		dropTask := &DropIndexTask{
			baseTask:     baseTask{MetaCache: dynCache},
			ctx:          context.Background(),
			collectionID: dynCollID,
			mixCoord:     mixCoord,
			DropIndexRequest: &milvuspb.DropIndexRequest{
				DbName:         dbName,
				CollectionName: dynCollName,
				FieldName:      "(price)",
			},
		}
		require.NoError(t, dropTask.Execute(context.Background()))
		assert.NoError(t, merr.Error(dropTask.result))
	})
}

func TestLoadCollectionTaskExecuteTextRequiresStorageV3(t *testing.T) {
	paramtable.Get().Save(paramtable.Get().CommonCfg.UseLoonFFI.Key, "false")
	t.Cleanup(func() {
		paramtable.Get().Reset(paramtable.Get().CommonCfg.UseLoonFFI.Key)
	})

	const (
		dbName         = "db"
		collectionName = "text_collection"
		collectionID   = int64(100)
	)
	schema := mustNewSchemaInfo(newTextSchemaForStorageV3Test(collectionName))
	cache := NewMockCache(t)
	cache.EXPECT().GetCollectionID(mock.Anything, dbName, collectionName).Return(collectionID, nil)
	cache.EXPECT().GetCollectionSchema(mock.Anything, dbName, collectionName).Return(schema, nil)

	task := &LoadCollectionTask{
		LoadCollectionRequest: &milvuspb.LoadCollectionRequest{
			Base:           commonpbutil.NewMsgBase(),
			DbName:         dbName,
			CollectionName: collectionName,
		},
		ctx: context.Background(),
	}
	task.MetaCache = cache

	err := task.Execute(context.Background())
	assert.Error(t, err)
	assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	assert.Contains(t, err.Error(), "TEXT field requires StorageV3")
}

func TestLoadCollectionTaskRequiresIndexOnElementNullableVectorArray(t *testing.T) {
	const (
		dbName         = "db"
		collectionName = "element_nullable_vector_array"
		collectionID   = int64(100)
	)
	schema := newTextSchemaForStorageV3Test(collectionName)
	schema.Fields = schema.Fields[:1]
	schema.Fields = append(schema.Fields, &schemapb.FieldSchema{
		FieldID: 102, Name: testFloatVecField, DataType: schemapb.DataType_FloatVector,
		TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: strconv.Itoa(testVecDim)}},
	})
	schema.StructArrayFields = []*schemapb.StructArrayFieldSchema{{
		FieldID: 103, Name: "s",
		Fields: []*schemapb.FieldSchema{{
			FieldID: 104, Name: "s[vec]", DataType: schemapb.DataType_ArrayOfVector,
			ElementType: schemapb.DataType_FloatVector, Nullable: true, ElementNullable: true,
			TypeParams: []*commonpb.KeyValuePair{
				{Key: common.DimKey, Value: strconv.Itoa(testVecDim)},
				{Key: common.MaxCapacityKey, Value: "8"},
			},
		}},
	}}
	cache := NewMockCache(t)
	cache.EXPECT().GetCollectionID(mock.Anything, dbName, collectionName).Return(collectionID, nil)
	cache.EXPECT().GetCollectionSchema(mock.Anything, dbName, collectionName).Return(mustNewSchemaInfo(schema), nil)
	mixCoord := mocks.NewMockMixCoordClient(t)
	mixCoord.EXPECT().DescribeIndex(mock.Anything, mock.Anything).Return(&indexpb.DescribeIndexResponse{
		Status:     merr.Success(),
		IndexInfos: []*indexpb.IndexInfo{{FieldID: 102, IndexID: 1}},
	}, nil)

	task := &LoadCollectionTask{
		LoadCollectionRequest: &milvuspb.LoadCollectionRequest{
			Base:           commonpbutil.NewMsgBase(),
			DbName:         dbName,
			CollectionName: collectionName,
		},
		ctx:      context.Background(),
		mixCoord: mixCoord,
	}
	task.MetaCache = cache

	err := task.Execute(context.Background())
	assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	assert.Contains(t, err.Error(), "there is no vector index on field: [s[vec]]")
}

func TestLoadCollectionTaskPostExecuteSkipsFailedStatus(t *testing.T) {
	task := &LoadCollectionTask{
		LoadCollectionRequest: &milvuspb.LoadCollectionRequest{
			DbName:         "db",
			CollectionName: "collection",
		},
		result: &commonpb.Status{
			Code:   merr.Code(merr.ErrServiceResourceInsufficient),
			Reason: "insufficient resource",
			ExtraInfo: map[string]string{
				"suggested_expand_percent": "10",
			},
		},
	}

	assert.NoError(t, task.PostExecute(context.Background()))
}

func TestLoadPartitionsDefaultPriority(t *testing.T) {
	metacache.MockPublishedSchemaForTest(t)
	ctx := context.Background()
	params := paramtable.Get()
	key := params.ProxyCfg.DefaultLoadPriority.Key
	require.NoError(t, params.Save(key, "LOW"))
	t.Cleanup(func() { require.NoError(t, params.Reset(key)) })

	cache := NewMockCache(t)
	cache.EXPECT().GetCollectionID(ctx, "db", "items").Return(1, nil)
	cache.EXPECT().GetPartitionID(ctx, "db", "items", "p").Return(2, nil)
	cache.EXPECT().GetCollectionSchema(ctx, "db", "items").Return(mustNewSchemaInfo(&schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "vector", DataType: schemapb.DataType_FloatVector},
		},
	}), nil)
	coord := mocks.NewMockMixCoordClient(t)
	coord.EXPECT().DescribeIndex(mock.Anything, mock.Anything).Return(&indexpb.DescribeIndexResponse{
		Status:     merr.Success(),
		IndexInfos: []*indexpb.IndexInfo{{FieldID: 101, IndexID: 1}},
	}, nil)
	coord.EXPECT().LoadCollection(mock.Anything, mock.MatchedBy(func(req *querypb.LoadCollectionRequest) bool {
		return req.GetRefresh() && req.GetPriority() == commonpb.LoadPriority_LOW
	})).Return(merr.Success(), nil).Once()
	refresh := &LoadCollectionTask{
		LoadCollectionRequest: &milvuspb.LoadCollectionRequest{
			Base:           &commonpb.MsgBase{},
			DbName:         "db",
			CollectionName: "items",
			Refresh:        true,
			ReplicaNumber:  1,
		},
		ctx:      ctx,
		mixCoord: coord,
		baseTask: baseTask{MetaCache: cache},
	}
	require.NoError(t, refresh.Execute(ctx))

	check := func(raw string, want commonpb.LoadPriority) {
		t.Helper()
		task := &LoadPartitionsTask{
			LoadPartitionsRequest: &milvuspb.LoadPartitionsRequest{
				Base:           &commonpb.MsgBase{},
				DbName:         "db",
				CollectionName: "items",
				PartitionNames: []string{"p"},
				ReplicaNumber:  1,
			},
			ctx:      ctx,
			mixCoord: coord,
			baseTask: baseTask{MetaCache: cache},
		}
		if raw != "" {
			task.LoadParams = map[string]string{LoadPriorityName: raw}
		}
		coord.EXPECT().LoadPartitions(mock.Anything, mock.MatchedBy(func(req *querypb.LoadPartitionsRequest) bool {
			return req.GetPriority() == want
		})).Return(merr.Success(), nil).Once()
		require.NoError(t, task.Execute(ctx))
	}
	check("", commonpb.LoadPriority_LOW)
	check(" HIGH ", commonpb.LoadPriority_HIGH)

	require.NoError(t, params.Save(key, "HIGH"))
	check("", commonpb.LoadPriority_HIGH)
	check(" LoW ", commonpb.LoadPriority_LOW)
}

func Test_loadPartitionTask_Execute(t *testing.T) {
	metacache.MockPublishedSchemaForTest(t)
	qc := NewMixCoordMock()

	dbName := funcutil.GenRandomStr()
	collectionName := funcutil.GenRandomStr()
	collectionID := UniqueID(1)
	// fieldName := funcutil.GenRandomStr()
	indexName := funcutil.GenRandomStr()
	ctx := context.Background()
	indexID := int64(1000)

	// failed to get collection id.
	cache, err := initMetaCache(ctx, qc)
	assert.NoError(t, err)

	qc.DescribeCollectionFunc = func(ctx context.Context, request *milvuspb.DescribeCollectionRequest, opts ...grpc.CallOption) (*milvuspb.DescribeCollectionResponse, error) {
		return &milvuspb.DescribeCollectionResponse{
			Status:         merr.Success(),
			Schema:         newTestSchema(),
			CollectionID:   collectionID,
			CollectionName: request.CollectionName,
		}, nil
	}

	lpt := &LoadPartitionsTask{
		LoadPartitionsRequest: &milvuspb.LoadPartitionsRequest{
			Base: &commonpb.MsgBase{
				MsgType:   commonpb.MsgType_LoadCollection,
				MsgID:     1,
				Timestamp: 1,
				SourceID:  1,
				TargetID:  1,
			},
			DbName:         dbName,
			CollectionName: collectionName,
			ReplicaNumber:  1,
		},
		ctx:          ctx,
		mixCoord:     qc,
		result:       nil,
		collectionID: 0,
	}
	lpt.MetaCache = cache

	t.Run("indexcoord describe index error", func(t *testing.T) {
		err := lpt.Execute(ctx)
		assert.Error(t, err)
	})

	t.Run("indexcoord describe index not success", func(t *testing.T) {
		qc.DescribeIndexFunc = func(ctx context.Context, request *indexpb.DescribeIndexRequest, opts ...grpc.CallOption) (*indexpb.DescribeIndexResponse, error) {
			return &indexpb.DescribeIndexResponse{
				Status: &commonpb.Status{
					ErrorCode: commonpb.ErrorCode_UnexpectedError,
					Reason:    "fail reason",
				},
			}, nil
		}

		err := lpt.Execute(ctx)
		assert.Error(t, err)
	})

	t.Run("no vector index", func(t *testing.T) {
		qc.DescribeIndexFunc = func(ctx context.Context, request *indexpb.DescribeIndexRequest, opts ...grpc.CallOption) (*indexpb.DescribeIndexResponse, error) {
			return &indexpb.DescribeIndexResponse{
				Status: merr.Success(),
				IndexInfos: []*indexpb.IndexInfo{
					{
						CollectionID:         collectionID,
						FieldID:              100,
						IndexName:            indexName,
						IndexID:              indexID,
						TypeParams:           nil,
						IndexParams:          nil,
						IndexedRows:          1025,
						TotalRows:            1025,
						State:                commonpb.IndexState_Finished,
						IndexStateFailReason: "",
						IsAutoIndex:          false,
						UserIndexParams:      nil,
					},
				},
			}, nil
		}

		err := lpt.Execute(ctx)
		assert.Error(t, err)
	})
}

func TestCreateResourceGroupTask(t *testing.T) {
	metacache.MockPublishedSchemaForTest(t)
	mixc := NewMixCoordMock()

	defer mixc.Close()

	ctx := context.Background()
	_, err := initMetaCache(ctx, mixc)
	assert.NoError(t, err)

	createRGReq := &milvuspb.CreateResourceGroupRequest{
		Base: &commonpb.MsgBase{
			MsgID:     1,
			Timestamp: 2,
			TargetID:  3,
		},
		ResourceGroup: "rg",
	}

	task := &CreateResourceGroupTask{
		CreateResourceGroupRequest: createRGReq,
		ctx:                        ctx,
		mixCoord:                   mixc,
	}
	task.OnEnqueue()
	task.PreExecute(ctx)

	assert.Equal(t, commonpb.MsgType_CreateResourceGroup, task.Type())
	assert.Equal(t, UniqueID(1), task.ID())
	assert.Equal(t, Timestamp(2), task.BeginTs())
	assert.Equal(t, Timestamp(2), task.EndTs())
	assert.Equal(t, paramtable.GetNodeID(), task.Base.GetSourceID())
	assert.Equal(t, UniqueID(3), task.Base.GetTargetID())

	err = task.Execute(ctx)
	assert.NoError(t, err)
	assert.Equal(t, commonpb.ErrorCode_Success, task.result.ErrorCode)
}

func TestDropResourceGroupTask(t *testing.T) {
	metacache.MockPublishedSchemaForTest(t)
	mixc := NewMixCoordMock()

	defer mixc.Close()

	ctx := context.Background()
	_, err := initMetaCache(ctx, mixc)
	assert.NoError(t, err)

	dropRGReq := &milvuspb.DropResourceGroupRequest{
		Base: &commonpb.MsgBase{
			MsgID:     1,
			Timestamp: 2,
			TargetID:  3,
		},
		ResourceGroup: "rg",
	}

	task := &DropResourceGroupTask{
		DropResourceGroupRequest: dropRGReq,
		ctx:                      ctx,
		mixCoord:                 mixc,
	}
	task.OnEnqueue()
	task.PreExecute(ctx)

	assert.Equal(t, commonpb.MsgType_DropResourceGroup, task.Type())
	assert.Equal(t, UniqueID(1), task.ID())
	assert.Equal(t, Timestamp(2), task.BeginTs())
	assert.Equal(t, Timestamp(2), task.EndTs())
	assert.Equal(t, paramtable.GetNodeID(), task.Base.GetSourceID())
	assert.Equal(t, UniqueID(3), task.Base.GetTargetID())

	err = task.Execute(ctx)
	assert.NoError(t, err)
	assert.Equal(t, commonpb.ErrorCode_Success, task.result.ErrorCode)
}

func TestTransferNodeTask(t *testing.T) {
	metacache.MockPublishedSchemaForTest(t)
	mixc := NewMixCoordMock()

	defer mixc.Close()
	ctx := context.Background()
	_, err := initMetaCache(ctx, mixc)
	assert.NoError(t, err)

	req := &milvuspb.TransferNodeRequest{
		Base: &commonpb.MsgBase{
			MsgID:     1,
			Timestamp: 2,
			TargetID:  3,
		},
		SourceResourceGroup: "rg1",
		TargetResourceGroup: "rg2",
		NumNode:             1,
	}

	task := &TransferNodeTask{
		TransferNodeRequest: req,
		ctx:                 ctx,
		mixCoord:            mixc,
	}
	task.OnEnqueue()
	task.PreExecute(ctx)

	assert.Equal(t, commonpb.MsgType_TransferNode, task.Type())
	assert.Equal(t, UniqueID(1), task.ID())
	assert.Equal(t, Timestamp(2), task.BeginTs())
	assert.Equal(t, Timestamp(2), task.EndTs())
	assert.Equal(t, paramtable.GetNodeID(), task.Base.GetSourceID())
	assert.Equal(t, UniqueID(3), task.Base.GetTargetID())

	err = task.Execute(ctx)
	assert.NoError(t, err)
	assert.Equal(t, commonpb.ErrorCode_Success, task.result.ErrorCode)
}

func TestTransferReplicaTask(t *testing.T) {
	metacache.MockPublishedSchemaForTest(t)
	rc := &MockMixCoordClientInterface{}

	ctx := context.Background()
	cache, err := initMetaCache(ctx, rc)
	assert.NoError(t, err)
	// make it avoid remote call on rc
	_, err = cache.GetCollectionSchema(context.Background(), GetCurDBNameFromContextOrDefault(ctx), "collection1")
	assert.NoError(t, err)

	req := &milvuspb.TransferReplicaRequest{
		Base: &commonpb.MsgBase{
			MsgID:     1,
			Timestamp: 2,
			TargetID:  3,
		},
		CollectionName:      "collection1",
		SourceResourceGroup: "rg1",
		TargetResourceGroup: "rg2",
		NumReplica:          1,
	}

	task := &TransferReplicaTask{
		TransferReplicaRequest: req,
		ctx:                    ctx,
		mixCoord:               rc,
	}
	task.MetaCache = cache
	task.OnEnqueue()
	task.PreExecute(ctx)

	assert.Equal(t, commonpb.MsgType_TransferReplica, task.Type())
	assert.Equal(t, UniqueID(1), task.ID())
	assert.Equal(t, Timestamp(2), task.BeginTs())
	assert.Equal(t, Timestamp(2), task.EndTs())
	assert.Equal(t, paramtable.GetNodeID(), task.Base.GetSourceID())
	assert.Equal(t, UniqueID(3), task.Base.GetTargetID())

	err = task.Execute(ctx)
	assert.NoError(t, err)
	assert.Equal(t, commonpb.ErrorCode_Success, task.result.ErrorCode)
}

func TestListResourceGroupsTask(t *testing.T) {
	metacache.MockPublishedSchemaForTest(t)
	rc := &MockMixCoordClientInterface{}

	rc.listResourceGroups = func(ctx context.Context, request *milvuspb.ListResourceGroupsRequest) (*milvuspb.ListResourceGroupsResponse, error) {
		return &milvuspb.ListResourceGroupsResponse{
			Status:         merr.Success(),
			ResourceGroups: []string{meta.DefaultResourceGroupName, "rg"},
		}, nil
	}

	ctx := context.Background()
	_, err := initMetaCache(ctx, rc)
	assert.NoError(t, err)

	req := &milvuspb.ListResourceGroupsRequest{
		Base: &commonpb.MsgBase{
			MsgID:     1,
			Timestamp: 2,
			TargetID:  3,
		},
	}

	task := &ListResourceGroupsTask{
		ListResourceGroupsRequest: req,
		ctx:                       ctx,
		mixCoord:                  rc,
	}
	task.OnEnqueue()
	task.PreExecute(ctx)

	assert.Equal(t, commonpb.MsgType_ListResourceGroups, task.Type())
	assert.Equal(t, UniqueID(1), task.ID())
	assert.Equal(t, Timestamp(2), task.BeginTs())
	assert.Equal(t, Timestamp(2), task.EndTs())
	assert.Equal(t, paramtable.GetNodeID(), task.Base.GetSourceID())
	assert.Equal(t, UniqueID(3), task.Base.GetTargetID())

	err = task.Execute(ctx)
	assert.NoError(t, err)
	assert.Equal(t, commonpb.ErrorCode_Success, task.result.GetStatus().GetErrorCode())
	groups := task.result.GetResourceGroups()
	assert.Contains(t, groups, meta.DefaultResourceGroupName)
	assert.Contains(t, groups, "rg")
}

func TestDescribeResourceGroupTask(t *testing.T) {
	metacache.MockPublishedSchemaForTest(t)
	rc := &MockMixCoordClientInterface{}
	rc.describeResourceGroup = func(ctx context.Context, request *querypb.DescribeResourceGroupRequest) (*querypb.DescribeResourceGroupResponse, error) {
		return &querypb.DescribeResourceGroupResponse{
			Status: merr.Success(),
			ResourceGroup: &querypb.ResourceGroupInfo{
				Name:             "rg",
				Capacity:         2,
				NumAvailableNode: 1,
				NumOutgoingNode:  map[int64]int32{1: 1},
				NumIncomingNode:  map[int64]int32{2: 2},
			},
		}, nil
	}

	ctx := context.Background()
	cache, err := initMetaCache(ctx, rc)
	assert.NoError(t, err)
	// make it avoid remote call on rc
	_, err = cache.GetCollectionSchema(context.Background(), GetCurDBNameFromContextOrDefault(ctx), "collection1")
	assert.NoError(t, err)
	_, err = cache.GetCollectionSchema(context.Background(), GetCurDBNameFromContextOrDefault(ctx), "collection2")
	assert.NoError(t, err)

	req := &milvuspb.DescribeResourceGroupRequest{
		Base: &commonpb.MsgBase{
			MsgID:     1,
			Timestamp: 2,
			TargetID:  3,
		},
		ResourceGroup: "rg",
	}

	task := &DescribeResourceGroupTask{
		DescribeResourceGroupRequest: req,
		ctx:                          ctx,
		mixCoord:                     rc,
	}
	task.MetaCache = cache
	task.OnEnqueue()
	task.PreExecute(ctx)

	assert.Equal(t, commonpb.MsgType_DescribeResourceGroup, task.Type())
	assert.Equal(t, UniqueID(1), task.ID())
	assert.Equal(t, Timestamp(2), task.BeginTs())
	assert.Equal(t, Timestamp(2), task.EndTs())
	assert.Equal(t, paramtable.GetNodeID(), task.Base.GetSourceID())
	assert.Equal(t, UniqueID(3), task.Base.GetTargetID())

	err = task.Execute(ctx)
	assert.NoError(t, err)
	assert.Equal(t, commonpb.ErrorCode_Success, task.result.GetStatus().GetErrorCode())
	groupInfo := task.result.GetResourceGroup()
	outgoingNodeNum := groupInfo.GetNumOutgoingNode()
	incomingNodeNum := groupInfo.GetNumIncomingNode()
	assert.NotNil(t, outgoingNodeNum["collection1"])
	assert.NotNil(t, incomingNodeNum["collection2"])
}

func TestDescribeResourceGroupTaskFailed(t *testing.T) {
	metacache.MockPublishedSchemaForTest(t)
	rc := &MockMixCoordClientInterface{}

	rc.describeResourceGroup = func(ctx context.Context, request *querypb.DescribeResourceGroupRequest) (*querypb.DescribeResourceGroupResponse, error) {
		return &querypb.DescribeResourceGroupResponse{
			Status: &commonpb.Status{ErrorCode: commonpb.ErrorCode_UnexpectedError},
		}, nil
	}

	ctx := context.Background()
	cache, err := initMetaCache(ctx, rc)
	assert.NoError(t, err)
	// make it avoid remote call on rc
	_, err = cache.GetCollectionSchema(context.Background(), GetCurDBNameFromContextOrDefault(ctx), "collection1")
	assert.NoError(t, err)
	_, err = cache.GetCollectionSchema(context.Background(), GetCurDBNameFromContextOrDefault(ctx), "collection2")
	assert.NoError(t, err)

	req := &milvuspb.DescribeResourceGroupRequest{
		Base: &commonpb.MsgBase{
			MsgID:     1,
			Timestamp: 2,
			TargetID:  3,
		},
		ResourceGroup: "rgggg",
	}

	task := &DescribeResourceGroupTask{
		DescribeResourceGroupRequest: req,
		ctx:                          ctx,
		mixCoord:                     rc,
	}
	task.MetaCache = cache
	task.OnEnqueue()
	task.PreExecute(ctx)

	assert.Equal(t, commonpb.MsgType_DescribeResourceGroup, task.Type())
	assert.Equal(t, UniqueID(1), task.ID())
	assert.Equal(t, Timestamp(2), task.BeginTs())
	assert.Equal(t, Timestamp(2), task.EndTs())
	assert.Equal(t, paramtable.GetNodeID(), task.Base.GetSourceID())
	assert.Equal(t, UniqueID(3), task.Base.GetTargetID())

	err = task.Execute(ctx)
	assert.NoError(t, err)
	assert.Equal(t, commonpb.ErrorCode_UnexpectedError, task.result.GetStatus().GetErrorCode())

	rc.describeResourceGroup = func(ctx context.Context, request *querypb.DescribeResourceGroupRequest) (*querypb.DescribeResourceGroupResponse, error) {
		return &querypb.DescribeResourceGroupResponse{
			Status: merr.Success(),
			ResourceGroup: &querypb.ResourceGroupInfo{
				Name:             "rg",
				Capacity:         2,
				NumAvailableNode: 1,
				NumOutgoingNode:  map[int64]int32{3: 1},
				NumIncomingNode:  map[int64]int32{4: 2},
			},
		}, nil
	}

	err = task.Execute(ctx)
	assert.NoError(t, err)
	assert.Len(t, task.result.ResourceGroup.NumOutgoingNode, 0)
	assert.Len(t, task.result.ResourceGroup.NumIncomingNode, 0)
}

func TestCreateCollectionTaskWithPartitionKey(t *testing.T) {
	metacache.MockPublishedSchemaForTest(t)
	rc := NewMixCoordMock()
	paramtable.Init()

	defer rc.Close()
	mockCache := NewMockCache(t)
	mockCache.EXPECT().GetDatabaseInfo(mock.Anything, mock.Anything).Return(&databaseInfo{}, nil).Maybe()
	ctx := context.Background()
	shardsNum := common.DefaultShardsNum
	prefix := "TestCreateCollectionTaskWithPartitionKey"
	dbName := ""
	collectionName := prefix + funcutil.GenRandomStr()

	int64Field := &schemapb.FieldSchema{
		Name:         "int64",
		DataType:     schemapb.DataType_Int64,
		IsPrimaryKey: true,
	}
	varCharField := &schemapb.FieldSchema{
		Name:     "varChar",
		DataType: schemapb.DataType_VarChar,
		TypeParams: []*commonpb.KeyValuePair{
			{
				Key:   "max_length",
				Value: strconv.Itoa(testMaxVarCharLength),
			},
			{
				Key:   "enable_analyzer",
				Value: "true",
			},
		},
	}
	floatVecField := &schemapb.FieldSchema{
		Name:     "fvec",
		DataType: schemapb.DataType_FloatVector,
		TypeParams: []*commonpb.KeyValuePair{
			{
				Key:   "dim",
				Value: strconv.Itoa(testVecDim),
			},
		},
	}
	sparseVecField := &schemapb.FieldSchema{
		Name:     "sparse",
		DataType: schemapb.DataType_SparseFloatVector,
	}
	partitionKeyField := &schemapb.FieldSchema{
		Name:           "partition_key",
		DataType:       schemapb.DataType_Int64,
		IsPartitionKey: true,
	}
	schema := &schemapb.CollectionSchema{
		Name:   collectionName,
		Fields: []*schemapb.FieldSchema{int64Field, varCharField, partitionKeyField, floatVecField},
	}

	marshaledSchema, err := proto.Marshal(schema)
	assert.NoError(t, err)

	task := &CreateCollectionTask{
		Condition: NewTaskCondition(ctx),
		CreateCollectionRequest: &milvuspb.CreateCollectionRequest{
			Base: &commonpb.MsgBase{
				MsgID:     UniqueID(uniquegenerator.GetUniqueIntGeneratorIns().GetInt()),
				Timestamp: Timestamp(time.Now().UnixNano()),
			},
			DbName:         dbName,
			CollectionName: collectionName,
			Schema:         marshaledSchema,
			ShardsNum:      shardsNum,
		},
		ctx:      ctx,
		mixCoord: rc,
		result:   nil,
		schema:   nil,
	}
	task.MetaCache = mockCache

	t.Run("PreExecute", func(t *testing.T) {
		defer paramtable.Get().Reset(paramtable.Get().RootCoordCfg.MaxPartitionNum.Key)
		var err error

		// test default num partitions
		err = task.PreExecute(ctx)
		assert.NoError(t, err)
		assert.Equal(t, common.DefaultPartitionsWithPartitionKey, task.GetNumPartitions())

		paramtable.Get().Save(paramtable.Get().RootCoordCfg.MaxPartitionNum.Key, "16")
		task.NumPartitions = 0
		err = task.PreExecute(ctx)
		assert.NoError(t, err)
		assert.Equal(t, int64(16), task.GetNumPartitions())
		paramtable.Get().Reset(paramtable.Get().RootCoordCfg.MaxPartitionNum.Key)

		// test specify num partition without partition key field
		partitionKeyField.IsPartitionKey = false
		task.NumPartitions = common.DefaultPartitionsWithPartitionKey * 2
		marshaledSchema, err = proto.Marshal(schema)
		assert.NoError(t, err)
		task.Schema = marshaledSchema
		err = task.PreExecute(ctx)
		assert.Error(t, err)
		partitionKeyField.IsPartitionKey = true

		// test multi partition key field
		varCharField.IsPartitionKey = true
		marshaledSchema, err = proto.Marshal(schema)
		assert.NoError(t, err)
		task.Schema = marshaledSchema
		err = task.PreExecute(ctx)
		assert.Error(t, err)
		varCharField.IsPartitionKey = false

		// test partitions < 0
		task.NumPartitions = -2
		marshaledSchema, err = proto.Marshal(schema)
		assert.NoError(t, err)
		task.Schema = marshaledSchema
		err = task.PreExecute(ctx)
		assert.Error(t, err)
		task.NumPartitions = 1000

		// test partition key type not in [int64, varChar]
		partitionKeyField.DataType = schemapb.DataType_FloatVector
		marshaledSchema, err = proto.Marshal(schema)
		assert.NoError(t, err)
		task.Schema = marshaledSchema
		err = task.PreExecute(ctx)
		assert.Error(t, err)
		partitionKeyField.DataType = schemapb.DataType_Int64

		// test partition key set nullable == true
		partitionKeyField.Nullable = true
		marshaledSchema, err = proto.Marshal(schema)
		assert.NoError(t, err)
		task.Schema = marshaledSchema
		err = task.PreExecute(ctx)
		assert.Error(t, err)
		partitionKeyField.DataType = schemapb.DataType_Int64
		partitionKeyField.Nullable = false

		// test partition key field not primary key field
		primaryField, _ := typeutil.GetPrimaryFieldSchema(schema)
		primaryField.IsPartitionKey = true
		marshaledSchema, err = proto.Marshal(schema)
		assert.NoError(t, err)
		task.Schema = marshaledSchema
		err = task.PreExecute(ctx)
		assert.Error(t, err)
		primaryField.IsPartitionKey = false

		// test partition num too large
		paramtable.Get().Save(paramtable.Get().RootCoordCfg.MaxPartitionNum.Key, "16")
		marshaledSchema, err = proto.Marshal(schema)
		assert.NoError(t, err)
		task.Schema = marshaledSchema
		err = task.PreExecute(ctx)
		assert.Error(t, err)
		paramtable.Get().Reset(paramtable.Get().RootCoordCfg.MaxPartitionNum.Key)

		marshaledSchema, err = proto.Marshal(schema)
		assert.NoError(t, err)
		task.Schema = marshaledSchema
		err = task.PreExecute(ctx)
		assert.NoError(t, err)

		// test schema with function
		//	 invalid function
		schema.Functions = []*schemapb.FunctionSchema{
			{Name: "test", Type: schemapb.FunctionType_BM25, InputFieldNames: []string{"invalid name"}},
		}
		marshaledSchema, err = proto.Marshal(schema)
		assert.NoError(t, err)
		task.Schema = marshaledSchema
		err = task.PreExecute(ctx)
		assert.Error(t, err)

		//   normal case
		schema.Fields = append(schema.Fields, sparseVecField)
		schema.Functions = []*schemapb.FunctionSchema{
			{Name: "test", Type: schemapb.FunctionType_BM25, InputFieldNames: []string{varCharField.Name}, OutputFieldNames: []string{sparseVecField.Name}},
		}
		marshaledSchema, err = proto.Marshal(schema)
		assert.NoError(t, err)
		task.Schema = marshaledSchema
		err = task.PreExecute(ctx)
		assert.NoError(t, err)
	})

	t.Run("Execute", func(t *testing.T) {
		err = task.Execute(ctx)
		assert.NoError(t, err)

		// check default partitions
		cache, err := initMetaCache(ctx, rc)
		assert.NoError(t, err)
		partitionNames, err := getDefaultPartitionsInPartitionKeyMode(ctx, cache, "", task.CollectionName)
		assert.NoError(t, err)
		assert.Equal(t, task.GetNumPartitions(), int64(len(partitionNames)))

		CreatePartitionTask := &CreatePartitionTask{
			baseTask:  baseTask{MetaCache: cache},
			Condition: NewTaskCondition(ctx),
			CreatePartitionRequest: &milvuspb.CreatePartitionRequest{
				Base: &commonpb.MsgBase{
					MsgID:     UniqueID(uniquegenerator.GetUniqueIntGeneratorIns().GetInt()),
					Timestamp: Timestamp(time.Now().UnixNano()),
				},
				DbName:         dbName,
				CollectionName: collectionName,
				PartitionName:  "new_partition",
			},
			ctx:      ctx,
			mixCoord: rc,
		}
		err = CreatePartitionTask.PreExecute(ctx)
		assert.Error(t, err)

		DropPartitionTask := &DropPartitionTask{
			baseTask:  baseTask{MetaCache: cache},
			Condition: NewTaskCondition(ctx),
			DropPartitionRequest: &milvuspb.DropPartitionRequest{
				Base: &commonpb.MsgBase{
					MsgID:     UniqueID(uniquegenerator.GetUniqueIntGeneratorIns().GetInt()),
					Timestamp: Timestamp(time.Now().UnixNano()),
				},
				DbName:         dbName,
				CollectionName: collectionName,
				PartitionName:  "new_partition",
			},
			ctx:      ctx,
			mixCoord: rc,
		}
		err = DropPartitionTask.PreExecute(ctx)
		assert.Error(t, err)

		loadPartitionTask := &LoadPartitionsTask{
			baseTask:  baseTask{MetaCache: cache},
			Condition: NewTaskCondition(ctx),
			LoadPartitionsRequest: &milvuspb.LoadPartitionsRequest{
				Base: &commonpb.MsgBase{
					MsgID:     UniqueID(uniquegenerator.GetUniqueIntGeneratorIns().GetInt()),
					Timestamp: Timestamp(time.Now().UnixNano()),
				},
				DbName:         dbName,
				CollectionName: collectionName,
				PartitionNames: []string{"_default_0"},
			},
			ctx: ctx,
		}
		err = loadPartitionTask.PreExecute(ctx)
		assert.Error(t, err)

		ReleasePartitionsTask := &ReleasePartitionsTask{
			baseTask:  baseTask{MetaCache: cache},
			Condition: NewTaskCondition(ctx),
			ReleasePartitionsRequest: &milvuspb.ReleasePartitionsRequest{
				Base: &commonpb.MsgBase{
					MsgID:     UniqueID(uniquegenerator.GetUniqueIntGeneratorIns().GetInt()),
					Timestamp: Timestamp(time.Now().UnixNano()),
				},
				DbName:         dbName,
				CollectionName: collectionName,
				PartitionNames: []string{"_default_0"},
			},
			ctx: ctx,
		}
		err = ReleasePartitionsTask.PreExecute(ctx)
		assert.Error(t, err)
	})
}

func TestClusteringKey(t *testing.T) {
	metacache.MockPublishedSchemaForTest(t)
	qc := NewMixCoordMock()

	ctx := context.Background()

	_, err := initMetaCache(ctx, qc)
	assert.NoError(t, err)

	shardsNum := common.DefaultShardsNum
	prefix := "TestClusteringKey"
	collectionName := prefix + funcutil.GenRandomStr()

	t.Run("create collection normal", func(t *testing.T) {
		fieldName2Type := make(map[string]schemapb.DataType)
		fieldName2Type["int64_field"] = schemapb.DataType_Int64
		fieldName2Type["varChar_field"] = schemapb.DataType_VarChar
		schema := constructCollectionSchemaByDataType(collectionName, fieldName2Type, "int64_field", false)
		fieldName2Type["cluster_key_field"] = schemapb.DataType_Int64
		clusterKeyField := &schemapb.FieldSchema{
			Name:            "cluster_key_field",
			DataType:        schemapb.DataType_Int64,
			IsClusteringKey: true,
		}
		schema.Fields = append(schema.Fields, clusterKeyField)
		vecField := &schemapb.FieldSchema{
			Name:     "fvec_field",
			DataType: schemapb.DataType_FloatVector,
			TypeParams: []*commonpb.KeyValuePair{
				{
					Key:   common.DimKey,
					Value: strconv.Itoa(testVecDim),
				},
			},
		}
		schema.Fields = append(schema.Fields, vecField)
		marshaledSchema, err := proto.Marshal(schema)
		assert.NoError(t, err)

		CreateCollectionTask := &CreateCollectionTask{
			Condition: NewTaskCondition(ctx),
			CreateCollectionRequest: &milvuspb.CreateCollectionRequest{
				Base: &commonpb.MsgBase{
					MsgID:     UniqueID(uniquegenerator.GetUniqueIntGeneratorIns().GetInt()),
					Timestamp: Timestamp(time.Now().UnixNano()),
				},
				DbName:         "",
				CollectionName: collectionName,
				Schema:         marshaledSchema,
				ShardsNum:      shardsNum,
			},
			ctx:      ctx,
			mixCoord: qc,
			result:   nil,
			schema:   nil,
		}
		err = CreateCollectionTask.PreExecute(ctx)
		assert.NoError(t, err)
		err = CreateCollectionTask.Execute(ctx)
		assert.NoError(t, err)
	})

	t.Run("create collection with timestamptz clustering key", func(t *testing.T) {
		fieldName2Type := make(map[string]schemapb.DataType)
		fieldName2Type["int64_field"] = schemapb.DataType_Int64
		schema := constructCollectionSchemaByDataType(collectionName, fieldName2Type, "int64_field", false)
		schema.Fields = append(schema.Fields,
			&schemapb.FieldSchema{
				Name:            "event_time",
				DataType:        schemapb.DataType_Timestamptz,
				IsClusteringKey: true,
			},
			&schemapb.FieldSchema{
				Name:     "fvec_field",
				DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{
						Key:   common.DimKey,
						Value: strconv.Itoa(testVecDim),
					},
				},
			})
		marshaledSchema, err := proto.Marshal(schema)
		assert.NoError(t, err)

		CreateCollectionTask := &CreateCollectionTask{
			Condition: NewTaskCondition(ctx),
			CreateCollectionRequest: &milvuspb.CreateCollectionRequest{
				Base: &commonpb.MsgBase{
					MsgID:     UniqueID(uniquegenerator.GetUniqueIntGeneratorIns().GetInt()),
					Timestamp: Timestamp(time.Now().UnixNano()),
				},
				DbName:         "",
				CollectionName: collectionName,
				Schema:         marshaledSchema,
				ShardsNum:      shardsNum,
			},
			ctx:      ctx,
			mixCoord: qc,
			result:   nil,
			schema:   nil,
		}
		err = CreateCollectionTask.PreExecute(ctx)
		assert.NoError(t, err)
	})

	t.Run("create collection timestamptz does not allow a second clustering key", func(t *testing.T) {
		fieldName2Type := make(map[string]schemapb.DataType)
		fieldName2Type["int64_field"] = schemapb.DataType_Int64
		schema := constructCollectionSchemaByDataType(collectionName, fieldName2Type, "int64_field", false)
		schema.Fields = append(schema.Fields,
			&schemapb.FieldSchema{
				Name:            "event_time",
				DataType:        schemapb.DataType_Timestamptz,
				IsClusteringKey: true,
			},
			&schemapb.FieldSchema{
				Name:            "cluster_key_field",
				DataType:        schemapb.DataType_Int64,
				IsClusteringKey: true,
			},
			&schemapb.FieldSchema{
				Name:     "fvec_field",
				DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{
						Key:   common.DimKey,
						Value: strconv.Itoa(testVecDim),
					},
				},
			})
		marshaledSchema, err := proto.Marshal(schema)
		assert.NoError(t, err)

		CreateCollectionTask := &CreateCollectionTask{
			Condition: NewTaskCondition(ctx),
			CreateCollectionRequest: &milvuspb.CreateCollectionRequest{
				Base: &commonpb.MsgBase{
					MsgID:     UniqueID(uniquegenerator.GetUniqueIntGeneratorIns().GetInt()),
					Timestamp: Timestamp(time.Now().UnixNano()),
				},
				DbName:         "",
				CollectionName: collectionName,
				Schema:         marshaledSchema,
				ShardsNum:      shardsNum,
			},
			ctx:      ctx,
			mixCoord: qc,
			result:   nil,
			schema:   nil,
		}
		err = CreateCollectionTask.PreExecute(ctx)
		// Rejected for the second key, not for the type.
		assert.ErrorContains(t, err, "more than one clustering key")
	})

	t.Run("create collection not support more than one clustering key", func(t *testing.T) {
		fieldName2Type := make(map[string]schemapb.DataType)
		fieldName2Type["int64_field"] = schemapb.DataType_Int64
		fieldName2Type["varChar_field"] = schemapb.DataType_VarChar
		schema := constructCollectionSchemaByDataType(collectionName, fieldName2Type, "int64_field", false)
		fieldName2Type["cluster_key_field"] = schemapb.DataType_Int64
		clusterKeyField := &schemapb.FieldSchema{
			Name:            "cluster_key_field",
			DataType:        schemapb.DataType_Int64,
			IsClusteringKey: true,
		}
		schema.Fields = append(schema.Fields, clusterKeyField)
		clusterKeyField2 := &schemapb.FieldSchema{
			Name:            "cluster_key_field2",
			DataType:        schemapb.DataType_Int64,
			IsClusteringKey: true,
		}
		schema.Fields = append(schema.Fields, clusterKeyField2)
		// Without a vector field PreExecute fails before reaching the clustering key check.
		schema.Fields = append(schema.Fields, &schemapb.FieldSchema{
			Name:     "fvec_field",
			DataType: schemapb.DataType_FloatVector,
			TypeParams: []*commonpb.KeyValuePair{
				{
					Key:   common.DimKey,
					Value: strconv.Itoa(testVecDim),
				},
			},
		})
		marshaledSchema, err := proto.Marshal(schema)
		assert.NoError(t, err)

		CreateCollectionTask := &CreateCollectionTask{
			Condition: NewTaskCondition(ctx),
			CreateCollectionRequest: &milvuspb.CreateCollectionRequest{
				Base: &commonpb.MsgBase{
					MsgID:     UniqueID(uniquegenerator.GetUniqueIntGeneratorIns().GetInt()),
					Timestamp: Timestamp(time.Now().UnixNano()),
				},
				DbName:         "",
				CollectionName: collectionName,
				Schema:         marshaledSchema,
				ShardsNum:      shardsNum,
			},
			ctx:      ctx,
			mixCoord: qc,
			result:   nil,
			schema:   nil,
		}
		err = CreateCollectionTask.PreExecute(ctx)
		assert.ErrorContains(t, err, "more than one clustering key")
	})

	t.Run("create collection with vector clustering key", func(t *testing.T) {
		fieldName2Type := make(map[string]schemapb.DataType)
		fieldName2Type["int64_field"] = schemapb.DataType_Int64
		fieldName2Type["varChar_field"] = schemapb.DataType_VarChar
		schema := constructCollectionSchemaByDataType(collectionName, fieldName2Type, "int64_field", false)
		clusterKeyField := &schemapb.FieldSchema{
			Name:            "vec_field",
			DataType:        schemapb.DataType_FloatVector,
			IsClusteringKey: true,
		}
		schema.Fields = append(schema.Fields, clusterKeyField)
		marshaledSchema, err := proto.Marshal(schema)
		assert.NoError(t, err)

		CreateCollectionTask := &CreateCollectionTask{
			Condition: NewTaskCondition(ctx),
			CreateCollectionRequest: &milvuspb.CreateCollectionRequest{
				Base: &commonpb.MsgBase{
					MsgID:     UniqueID(uniquegenerator.GetUniqueIntGeneratorIns().GetInt()),
					Timestamp: Timestamp(time.Now().UnixNano()),
				},
				DbName:         "",
				CollectionName: collectionName,
				Schema:         marshaledSchema,
				ShardsNum:      shardsNum,
			},
			ctx:      ctx,
			mixCoord: qc,
			result:   nil,
			schema:   nil,
		}
		err = CreateCollectionTask.PreExecute(ctx)
		assert.Error(t, err)
	})

	t.Run("create collection with json clustering key not supported", func(t *testing.T) {
		fieldName2Type := make(map[string]schemapb.DataType)
		fieldName2Type["int64_field"] = schemapb.DataType_Int64
		fieldName2Type["varChar_field"] = schemapb.DataType_VarChar
		schema := constructCollectionSchemaByDataType(collectionName, fieldName2Type, "int64_field", false)
		jsonField := &schemapb.FieldSchema{
			Name:            "json_field",
			DataType:        schemapb.DataType_JSON,
			IsClusteringKey: true,
		}
		schema.Fields = append(schema.Fields, jsonField)
		vecField := &schemapb.FieldSchema{
			Name:     "fvec_field",
			DataType: schemapb.DataType_FloatVector,
			TypeParams: []*commonpb.KeyValuePair{
				{
					Key:   common.DimKey,
					Value: strconv.Itoa(testVecDim),
				},
			},
		}
		schema.Fields = append(schema.Fields, vecField)
		marshaledSchema, err := proto.Marshal(schema)
		assert.NoError(t, err)

		CreateCollectionTask := &CreateCollectionTask{
			Condition: NewTaskCondition(ctx),
			CreateCollectionRequest: &milvuspb.CreateCollectionRequest{
				Base: &commonpb.MsgBase{
					MsgID:     UniqueID(uniquegenerator.GetUniqueIntGeneratorIns().GetInt()),
					Timestamp: Timestamp(time.Now().UnixNano()),
				},
				DbName:         "",
				CollectionName: collectionName,
				Schema:         marshaledSchema,
				ShardsNum:      shardsNum,
			},
			ctx:      ctx,
			mixCoord: qc,
			result:   nil,
			schema:   nil,
		}
		err = CreateCollectionTask.PreExecute(ctx)
		assert.Error(t, err)
	})

	t.Run("create collection with bool clustering key not supported", func(t *testing.T) {
		fieldName2Type := make(map[string]schemapb.DataType)
		fieldName2Type["int64_field"] = schemapb.DataType_Int64
		fieldName2Type["varChar_field"] = schemapb.DataType_VarChar
		schema := constructCollectionSchemaByDataType(collectionName, fieldName2Type, "int64_field", false)
		boolField := &schemapb.FieldSchema{
			Name:            "bool_field",
			DataType:        schemapb.DataType_Bool,
			IsClusteringKey: true,
		}
		schema.Fields = append(schema.Fields, boolField)
		vecField := &schemapb.FieldSchema{
			Name:     "fvec_field",
			DataType: schemapb.DataType_FloatVector,
			TypeParams: []*commonpb.KeyValuePair{
				{
					Key:   common.DimKey,
					Value: strconv.Itoa(testVecDim),
				},
			},
		}
		schema.Fields = append(schema.Fields, vecField)
		marshaledSchema, err := proto.Marshal(schema)
		assert.NoError(t, err)

		CreateCollectionTask := &CreateCollectionTask{
			Condition: NewTaskCondition(ctx),
			CreateCollectionRequest: &milvuspb.CreateCollectionRequest{
				Base: &commonpb.MsgBase{
					MsgID:     UniqueID(uniquegenerator.GetUniqueIntGeneratorIns().GetInt()),
					Timestamp: Timestamp(time.Now().UnixNano()),
				},
				DbName:         "",
				CollectionName: collectionName,
				Schema:         marshaledSchema,
				ShardsNum:      shardsNum,
			},
			ctx:      ctx,
			mixCoord: qc,
			result:   nil,
			schema:   nil,
		}
		err = CreateCollectionTask.PreExecute(ctx)
		assert.Error(t, err)
	})

	t.Run("create collection with array clustering key not supported", func(t *testing.T) {
		fieldName2Type := make(map[string]schemapb.DataType)
		fieldName2Type["int64_field"] = schemapb.DataType_Int64
		fieldName2Type["varChar_field"] = schemapb.DataType_VarChar
		schema := constructCollectionSchemaByDataType(collectionName, fieldName2Type, "int64_field", false)
		arrayField := &schemapb.FieldSchema{
			Name:            "array_field",
			DataType:        schemapb.DataType_Array,
			IsClusteringKey: true,
			ElementType:     schemapb.DataType_Int64,
		}
		schema.Fields = append(schema.Fields, arrayField)
		vecField := &schemapb.FieldSchema{
			Name:     "fvec_field",
			DataType: schemapb.DataType_FloatVector,
			TypeParams: []*commonpb.KeyValuePair{
				{
					Key:   common.DimKey,
					Value: strconv.Itoa(testVecDim),
				},
			},
		}
		schema.Fields = append(schema.Fields, vecField)
		marshaledSchema, err := proto.Marshal(schema)
		assert.NoError(t, err)

		CreateCollectionTask := &CreateCollectionTask{
			Condition: NewTaskCondition(ctx),
			CreateCollectionRequest: &milvuspb.CreateCollectionRequest{
				Base: &commonpb.MsgBase{
					MsgID:     UniqueID(uniquegenerator.GetUniqueIntGeneratorIns().GetInt()),
					Timestamp: Timestamp(time.Now().UnixNano()),
				},
				DbName:         "",
				CollectionName: collectionName,
				Schema:         marshaledSchema,
				ShardsNum:      shardsNum,
			},
			ctx:      ctx,
			mixCoord: qc,
			result:   nil,
			schema:   nil,
		}
		err = CreateCollectionTask.PreExecute(ctx)
		assert.Error(t, err)
	})
}

func TestAlterCollectionCheckLoaded(t *testing.T) {
	metacache.MockPublishedSchemaForTest(t)
	qc := NewMixCoordMock()
	cache, err := initMetaCache(context.Background(), qc)
	assert.NoError(t, err)
	collectionName := "test_alter_collection_check_loaded"
	marshaledSchema, err := proto.Marshal(&schemapb.CollectionSchema{Name: collectionName})
	require.NoError(t, err)
	createColReq := &milvuspb.CreateCollectionRequest{
		Base: &commonpb.MsgBase{
			MsgType:   commonpb.MsgType_DropCollection,
			MsgID:     100,
			Timestamp: 100,
		},
		DbName:         dbName,
		CollectionName: collectionName,
		Schema:         marshaledSchema,
		ShardsNum:      1,
	}
	qc.CreateCollection(context.Background(), createColReq)
	resp, err := qc.DescribeCollection(context.Background(), &milvuspb.DescribeCollectionRequest{CollectionName: collectionName})
	assert.NoError(t, err)

	qc.ShowLoadCollectionsFunc = func(ctx context.Context, req *querypb.ShowCollectionsRequest, opts ...grpc.CallOption) (*querypb.ShowCollectionsResponse, error) {
		return &querypb.ShowCollectionsResponse{
			Status: &commonpb.Status{
				ErrorCode: commonpb.ErrorCode_Success,
			},
			CollectionIDs:       []int64{resp.CollectionID},
			InMemoryPercentages: []int64{100},
		}, nil
	}

	task := &AlterCollectionTask{
		baseTask: baseTask{MetaCache: cache},
		AlterCollectionRequest: &milvuspb.AlterCollectionRequest{
			Base:           &commonpb.MsgBase{},
			CollectionName: collectionName,
			Properties:     []*commonpb.KeyValuePair{{Key: common.MmapEnabledKey, Value: "true"}},
		},
		mixCoord: qc,
	}
	err = task.PreExecute(context.Background())
	assert.Equal(t, merr.Code(merr.ErrCollectionLoaded), merr.Code(err))
}

func TestAlterCollectionEvictable(t *testing.T) {
	metacache.MockPublishedSchemaForTest(t)
	qc := NewMixCoordMock()
	ctx := context.Background()
	cache, err := initMetaCache(ctx, qc)
	require.NoError(t, err)

	createCollection := func(t *testing.T, name string) int64 {
		t.Helper()
		schema := &schemapb.CollectionSchema{
			Name: name,
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
				{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "8"}}},
			},
		}
		schemaBytes, err := proto.Marshal(schema)
		assert.NoError(t, err)
		_, err = qc.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{
			Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
			DbName:         dbName,
			CollectionName: name,
			Schema:         schemaBytes,
			ShardsNum:      1,
		})
		assert.NoError(t, err)
		resp, err := qc.DescribeCollection(ctx, &milvuspb.DescribeCollectionRequest{DbName: dbName, CollectionName: name})
		assert.NoError(t, err)
		return resp.GetCollectionID()
	}

	runAlter := func(name string, props []*commonpb.KeyValuePair, deleteKeys []string) error {
		task := &AlterCollectionTask{
			baseTask: baseTask{MetaCache: cache},
			AlterCollectionRequest: &milvuspb.AlterCollectionRequest{
				Base:           &commonpb.MsgBase{},
				CollectionName: name,
				Properties:     props,
				DeleteKeys:     deleteKeys,
			},
			ctx:      ctx,
			mixCoord: qc,
		}
		return task.PreExecute(ctx)
	}

	t.Run("accepts collection evictable keys", func(t *testing.T) {
		collectionName := "test_alter_collection_evictable_" + funcutil.GenRandomStr()
		createCollection(t, collectionName)
		props := []*commonpb.KeyValuePair{
			{Key: common.EvictableScalarFieldKey, Value: "false"},
			{Key: common.EvictableScalarIndexKey, Value: "true"},
			{Key: common.EvictableVectorFieldKey, Value: "false"},
			{Key: common.EvictableVectorIndexKey, Value: "true"},
		}
		assert.NoError(t, runAlter(collectionName, props, nil))
	})

	t.Run("rejects field-level evictable key at collection level", func(t *testing.T) {
		collectionName := "test_alter_collection_field_evictable_" + funcutil.GenRandomStr()
		createCollection(t, collectionName)
		err := runAlter(collectionName, []*commonpb.KeyValuePair{{Key: common.EvictableKey, Value: "false"}}, nil)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "field level")
	})

	t.Run("rejects invalid evictable value", func(t *testing.T) {
		collectionName := "test_alter_collection_invalid_evictable_" + funcutil.GenRandomStr()
		createCollection(t, collectionName)
		err := runAlter(collectionName, []*commonpb.KeyValuePair{{Key: common.EvictableScalarFieldKey, Value: "not-bool"}}, nil)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	})

	t.Run("rejects modifying loaded collection", func(t *testing.T) {
		collectionName := "test_alter_collection_loaded_evictable_" + funcutil.GenRandomStr()
		collectionID := createCollection(t, collectionName)
		qc.ShowLoadCollectionsFunc = func(ctx context.Context, req *querypb.ShowCollectionsRequest, opts ...grpc.CallOption) (*querypb.ShowCollectionsResponse, error) {
			return &querypb.ShowCollectionsResponse{
				Status:              merr.Success(),
				CollectionIDs:       []int64{collectionID},
				InMemoryPercentages: []int64{100},
			}, nil
		}
		t.Cleanup(func() { qc.ShowLoadCollectionsFunc = nil })

		err := runAlter(collectionName, []*commonpb.KeyValuePair{{Key: common.EvictableScalarFieldKey, Value: "false"}}, nil)
		assert.Equal(t, merr.Code(merr.ErrCollectionLoaded), merr.Code(err))

		err = runAlter(collectionName, nil, []string{common.EvictableScalarFieldKey})
		assert.Equal(t, merr.Code(merr.ErrCollectionLoaded), merr.Code(err))
	})
}

func TestAlterCollectionTaskValidateTTLAndTTLField(t *testing.T) {
	metacache.MockPublishedSchemaForTest(t)
	qc := NewMixCoordMock()
	ctx := context.Background()
	cache, err := initMetaCache(ctx, qc)
	assert.NoError(t, err)

	createCollectionWithProps := func(colName string, props []*commonpb.KeyValuePair) {
		schema := &schemapb.CollectionSchema{
			Name:        colName,
			Description: "ttl alter test",
			AutoID:      false,
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
				{FieldID: 101, Name: "ttl", DataType: schemapb.DataType_Timestamptz, Nullable: true},
				{FieldID: 102, Name: "vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "8"}}},
			},
			Properties: props,
		}
		bs, err := proto.Marshal(schema)
		assert.NoError(t, err)
		_, err = qc.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{
			Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
			DbName:         "",
			CollectionName: colName,
			Schema:         bs,
			ShardsNum:      1,
			Properties:     props,
		})
		assert.NoError(t, err)
	}

	t.Run("mutual exclusion: existing ttl.seconds, alter ttl.field should fail", func(t *testing.T) {
		col := "alter_ttl_seconds_then_field_" + funcutil.GenRandomStr()
		createCollectionWithProps(col, []*commonpb.KeyValuePair{{Key: common.CollectionTTLConfigKey, Value: "3600"}})
		task := &AlterCollectionTask{
			baseTask: baseTask{MetaCache: cache},
			AlterCollectionRequest: &milvuspb.AlterCollectionRequest{
				Base:           &commonpb.MsgBase{},
				CollectionName: col,
				Properties:     []*commonpb.KeyValuePair{{Key: common.CollectionTTLFieldKey, Value: "ttl"}},
			},
			ctx:      ctx,
			mixCoord: qc,
		}
		err := task.PreExecute(ctx)
		assert.Error(t, err)
	})

	t.Run("mutual exclusion: existing ttl.field, alter ttl.seconds should fail", func(t *testing.T) {
		col := "alter_ttl_field_then_seconds_" + funcutil.GenRandomStr()
		createCollectionWithProps(col, []*commonpb.KeyValuePair{{Key: common.CollectionTTLFieldKey, Value: "ttl"}})
		task := &AlterCollectionTask{
			baseTask: baseTask{MetaCache: cache},
			AlterCollectionRequest: &milvuspb.AlterCollectionRequest{
				Base:           &commonpb.MsgBase{},
				CollectionName: col,
				Properties:     []*commonpb.KeyValuePair{{Key: common.CollectionTTLConfigKey, Value: "10"}},
			},
			ctx:      ctx,
			mixCoord: qc,
		}
		err := task.PreExecute(ctx)
		assert.Error(t, err)
	})

	t.Run("ttl.field must exist in schema", func(t *testing.T) {
		col := "alter_ttl_field_invalid_" + funcutil.GenRandomStr()
		createCollectionWithProps(col, nil)
		task := &AlterCollectionTask{
			baseTask: baseTask{MetaCache: cache},
			AlterCollectionRequest: &milvuspb.AlterCollectionRequest{
				Base:           &commonpb.MsgBase{},
				CollectionName: col,
				Properties:     []*commonpb.KeyValuePair{{Key: common.CollectionTTLFieldKey, Value: "not_exist"}},
			},
			ctx:      ctx,
			mixCoord: qc,
		}
		assert.Error(t, task.PreExecute(ctx))
	})

	t.Run("ttl.field must be timestamptz", func(t *testing.T) {
		col := "alter_ttl_field_invalid_type_" + funcutil.GenRandomStr()
		createCollectionWithProps(col, nil)
		task := &AlterCollectionTask{
			baseTask: baseTask{MetaCache: cache},
			AlterCollectionRequest: &milvuspb.AlterCollectionRequest{
				Base:           &commonpb.MsgBase{},
				CollectionName: col,
				Properties:     []*commonpb.KeyValuePair{{Key: common.CollectionTTLFieldKey, Value: "pk"}},
			},
			ctx:      ctx,
			mixCoord: qc,
		}
		assert.Error(t, task.PreExecute(ctx))
	})

	t.Run("delete ttl.seconds should pass", func(t *testing.T) {
		col := "alter_delete_ttl_seconds_" + funcutil.GenRandomStr()
		createCollectionWithProps(col, []*commonpb.KeyValuePair{{Key: common.CollectionTTLConfigKey, Value: "3600"}})
		task := &AlterCollectionTask{
			baseTask: baseTask{MetaCache: cache},
			AlterCollectionRequest: &milvuspb.AlterCollectionRequest{
				Base:           &commonpb.MsgBase{},
				CollectionName: col,
				DeleteKeys:     []string{common.CollectionTTLConfigKey},
			},
			ctx:      ctx,
			mixCoord: qc,
		}
		assert.NoError(t, task.PreExecute(ctx))
	})

	t.Run("delete ttl.field should pass", func(t *testing.T) {
		col := "alter_delete_ttl_field_" + funcutil.GenRandomStr()
		createCollectionWithProps(col, []*commonpb.KeyValuePair{{Key: common.CollectionTTLFieldKey, Value: "ttl"}})
		task := &AlterCollectionTask{
			baseTask: baseTask{MetaCache: cache},
			AlterCollectionRequest: &milvuspb.AlterCollectionRequest{
				Base:           &commonpb.MsgBase{},
				CollectionName: col,
				DeleteKeys:     []string{common.CollectionTTLFieldKey},
			},
			ctx:      ctx,
			mixCoord: qc,
		}
		assert.NoError(t, task.PreExecute(ctx))
	})
}

func TestAlterCollectionTaskValidateDescription(t *testing.T) {
	metacache.MockPublishedSchemaForTest(t)
	qc := NewMixCoordMock()
	ctx := context.Background()
	cache, err := initMetaCache(ctx, qc)
	assert.NoError(t, err)

	maxLen := paramtable.Get().ProxyCfg.MaxCollectionDescriptionLength.GetAsInt()
	oversized := strings.Repeat("a", maxLen+1)
	differentOversized := strings.Repeat("b", maxLen+1)

	// Create a collection through the mock coordinator directly so we can seed a
	// pre-existing oversized description, which the proxy CreateCollection guard
	// would normally reject. This simulates a collection created before the
	// description length limit existed.
	createCollection := func(description string) string {
		collectionName := "alter_description_" + funcutil.GenRandomStr()
		schema := &schemapb.CollectionSchema{
			Name:        collectionName,
			Description: description,
			AutoID:      false,
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
				{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "8"}}},
			},
		}
		bs, err := proto.Marshal(schema)
		assert.NoError(t, err)
		status, err := qc.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{
			Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection},
			DbName:         dbName,
			CollectionName: collectionName,
			Schema:         bs,
			ShardsNum:      1,
		})
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, status.GetErrorCode())
		return collectionName
	}

	runAlter := func(collectionName string, properties []*commonpb.KeyValuePair) error {
		task := &AlterCollectionTask{
			baseTask: baseTask{MetaCache: cache},
			AlterCollectionRequest: &milvuspb.AlterCollectionRequest{
				Base:           &commonpb.MsgBase{},
				CollectionName: collectionName,
				Properties:     properties,
			},
			ctx:      ctx,
			mixCoord: qc,
		}
		return task.PreExecute(ctx)
	}

	// A collection whose stored description is within the limit.
	validCollection := createCollection("short description")
	// A collection whose stored description already exceeds the current limit.
	legacyCollection := createCollection(oversized)

	t.Run("changing a valid description to an oversized one is rejected", func(t *testing.T) {
		err := runAlter(validCollection, []*commonpb.KeyValuePair{
			{Key: common.CollectionDescription, Value: oversized},
		})
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	})

	t.Run("resending an unchanged oversized description while altering TTL is accepted", func(t *testing.T) {
		err := runAlter(legacyCollection, []*commonpb.KeyValuePair{
			{Key: common.CollectionDescription, Value: oversized},
			{Key: common.CollectionTTLConfigKey, Value: "10"},
		})
		assert.NoError(t, err)
	})

	t.Run("changing an oversized description to a different oversized value is rejected", func(t *testing.T) {
		err := runAlter(legacyCollection, []*commonpb.KeyValuePair{
			{Key: common.CollectionDescription, Value: differentOversized},
		})
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	})

	t.Run("shrinking an oversized description to a valid value is accepted", func(t *testing.T) {
		err := runAlter(legacyCollection, []*commonpb.KeyValuePair{
			{Key: common.CollectionDescription, Value: "now within the limit"},
		})
		assert.NoError(t, err)
	})

	t.Run("with duplicate description keys, a changed oversized value is still rejected", func(t *testing.T) {
		// The unchanged value is skipped, but the other (changed) oversized value
		// is still validated per-property, so the alter is rejected.
		err := runAlter(legacyCollection, []*commonpb.KeyValuePair{
			{Key: common.CollectionDescription, Value: oversized},
			{Key: common.CollectionDescription, Value: differentOversized},
		})
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	})
}

func mockVectorIndexForCollection(t *testing.T, ctx context.Context, qc *MixCoordMock, colName string) {
	t.Helper()

	resp, err := qc.DescribeCollection(ctx, &milvuspb.DescribeCollectionRequest{DbName: dbName, CollectionName: colName})
	assert.NoError(t, err)

	var vecFieldID int64
	for _, field := range resp.Schema.Fields {
		if field.DataType == schemapb.DataType_FloatVector {
			vecFieldID = field.FieldID
			break
		}
	}
	assert.NotEqual(t, int64(0), vecFieldID)

	qc.DescribeIndexFunc = func(ctx context.Context, request *indexpb.DescribeIndexRequest, opts ...grpc.CallOption) (*indexpb.DescribeIndexResponse, error) {
		return &indexpb.DescribeIndexResponse{
			Status: merr.Success(),
			IndexInfos: []*indexpb.IndexInfo{
				{FieldID: vecFieldID},
			},
		}, nil
	}
	t.Cleanup(func() {
		qc.DescribeIndexFunc = nil
	})
}

func TestTaskPartitionKeyIsolation(t *testing.T) {
	metacache.MockPublishedSchemaForTest(t)
	qc := NewMixCoordMock()
	ctx := context.Background()
	cache, err := initMetaCache(ctx, qc)
	assert.NoError(t, err)
	shardsNum := common.DefaultShardsNum
	prefix := "TestPartitionKeyIsolation"
	collectionName := prefix + funcutil.GenRandomStr()

	getSchema := func(colName string, hasPartitionKey bool) *schemapb.CollectionSchema {
		fieldName2Type := make(map[string]schemapb.DataType)
		fieldName2Type["fvec_field"] = schemapb.DataType_FloatVector
		fieldName2Type["varChar_field"] = schemapb.DataType_VarChar
		fieldName2Type["int64_field"] = schemapb.DataType_Int64
		schema := constructCollectionSchemaByDataType(colName, fieldName2Type, "int64_field", false)
		if hasPartitionKey {
			partitionKeyField := &schemapb.FieldSchema{
				Name:           "partition_key_field",
				DataType:       schemapb.DataType_Int64,
				IsPartitionKey: true,
			}
			fieldName2Type["partition_key_field"] = schemapb.DataType_Int64
			schema.Fields = append(schema.Fields, partitionKeyField)
		}
		return schema
	}

	getCollectionTask := func(colName string, isIso bool, marshaledSchema []byte) *CreateCollectionTask {
		isoStr := "false"
		if isIso {
			isoStr = "true"
		}

		return &CreateCollectionTask{
			Condition: NewTaskCondition(ctx),
			CreateCollectionRequest: &milvuspb.CreateCollectionRequest{
				Base: &commonpb.MsgBase{
					MsgID:     UniqueID(uniquegenerator.GetUniqueIntGeneratorIns().GetInt()),
					Timestamp: Timestamp(time.Now().UnixNano()),
				},
				DbName:         "",
				CollectionName: colName,
				Schema:         marshaledSchema,
				ShardsNum:      shardsNum,
				Properties:     []*commonpb.KeyValuePair{{Key: common.PartitionKeyIsolationKey, Value: isoStr}},
			},
			ctx:      ctx,
			mixCoord: qc,
			result:   nil,
			schema:   nil,
		}
	}

	createIsoCollection := func(colName string, hasPartitionKey bool, isIsolation bool, isIsoNil bool) {
		isoStr := "false"
		if isIsolation {
			isoStr = "true"
		}
		schema := getSchema(colName, hasPartitionKey)
		marshaledSchema, err := proto.Marshal(schema)
		assert.NoError(t, err)
		createColReq := &milvuspb.CreateCollectionRequest{
			Base: &commonpb.MsgBase{
				MsgType:   commonpb.MsgType_DropCollection,
				MsgID:     100,
				Timestamp: 100,
			},
			DbName:         dbName,
			CollectionName: colName,
			Schema:         marshaledSchema,
			ShardsNum:      1,
			Properties:     []*commonpb.KeyValuePair{{Key: common.PartitionKeyIsolationKey, Value: isoStr}},
		}
		if isIsoNil {
			createColReq.Properties = nil
		}

		stats, err := qc.CreateCollection(ctx, createColReq)
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, stats.ErrorCode)
	}

	getAlterCollectionTask := func(colName string, isIsolation bool) *AlterCollectionTask {
		isoStr := "false"
		if isIsolation {
			isoStr = "true"
		}

		return &AlterCollectionTask{
			baseTask: baseTask{MetaCache: cache},
			AlterCollectionRequest: &milvuspb.AlterCollectionRequest{
				Base:           &commonpb.MsgBase{},
				CollectionName: colName,
				Properties:     []*commonpb.KeyValuePair{{Key: common.PartitionKeyIsolationKey, Value: isoStr}},
			},
			mixCoord: qc,
		}
	}

	t.Run("create collection valid", func(t *testing.T) {
		paramtable.Get().CommonCfg.EnableMaterializedView.SwapTempValue("true")
		defer paramtable.Get().CommonCfg.EnableMaterializedView.SwapTempValue("false")
		schema := getSchema(collectionName, true)
		marshaledSchema, err := proto.Marshal(schema)
		assert.NoError(t, err)

		CreateCollectionTask := getCollectionTask(collectionName, true, marshaledSchema)
		err = CreateCollectionTask.PreExecute(ctx)
		assert.NoError(t, err)
		err = CreateCollectionTask.Execute(ctx)
		assert.NoError(t, err)
	})

	t.Run("create collection without isolation", func(t *testing.T) {
		schema := getSchema(collectionName, true)
		marshaledSchema, err := proto.Marshal(schema)
		assert.NoError(t, err)

		CreateCollectionTask := getCollectionTask(collectionName, false, marshaledSchema)
		err = CreateCollectionTask.PreExecute(ctx)
		assert.NoError(t, err)
		err = CreateCollectionTask.Execute(ctx)
		assert.NoError(t, err)
	})

	t.Run("create collection isolation but no partition key", func(t *testing.T) {
		schema := getSchema(collectionName, false)
		marshaledSchema, err := proto.Marshal(schema)
		assert.NoError(t, err)

		CreateCollectionTask := getCollectionTask(collectionName, true, marshaledSchema)
		assert.ErrorContains(t, CreateCollectionTask.PreExecute(ctx), "partition key isolation mode is enabled but no partition key field is set")
	})

	t.Run("create collection with isolation and partition key but MV is not enabled", func(t *testing.T) {
		paramtable.Get().CommonCfg.EnableMaterializedView.SwapTempValue("false")
		schema := getSchema(collectionName, true)
		marshaledSchema, err := proto.Marshal(schema)
		assert.NoError(t, err)

		CreateCollectionTask := getCollectionTask(collectionName, true, marshaledSchema)
		assert.ErrorContains(t, CreateCollectionTask.PreExecute(ctx), "partition key isolation mode is enabled but current Milvus does not support it")
	})

	t.Run("alter collection from valid", func(t *testing.T) {
		paramtable.Get().CommonCfg.EnableMaterializedView.SwapTempValue("true")
		defer paramtable.Get().CommonCfg.EnableMaterializedView.SwapTempValue("false")
		colName := collectionName + "AlterValid"
		createIsoCollection(colName, true, false, false)
		alterTask := getAlterCollectionTask(colName, true)
		err := alterTask.PreExecute(ctx)
		assert.NoError(t, err)
	})

	t.Run("alter collection without isolation property should succeed", func(t *testing.T) {
		colName := collectionName + "AlterNoIso"
		createIsoCollection(colName, true, false, true)
		alterTask := AlterCollectionTask{
			baseTask: baseTask{MetaCache: cache},
			AlterCollectionRequest: &milvuspb.AlterCollectionRequest{
				Base:           &commonpb.MsgBase{},
				CollectionName: colName,
				Properties:     nil,
			},
			mixCoord: qc,
		}
		err := alterTask.PreExecute(ctx)
		assert.NoError(t, err)
	})

	t.Run("alter collection isolation but no partition key", func(t *testing.T) {
		colName := collectionName + "AlterNoPartkey"
		createIsoCollection(colName, false, false, false)
		alterTask := getAlterCollectionTask(colName, true)
		assert.ErrorContains(t, alterTask.PreExecute(ctx), "partition key isolation mode is enabled but no partition key field is set")
	})

	t.Run("alter collection with isolation and partition key but MV is not enabled", func(t *testing.T) {
		paramtable.Get().CommonCfg.EnableMaterializedView.SwapTempValue("false")
		colName := collectionName + "AlterNoMv"
		createIsoCollection(colName, true, false, false)
		alterTask := getAlterCollectionTask(colName, true)
		assert.ErrorContains(t, alterTask.PreExecute(ctx), "partition key isolation mode is enabled but current Milvus does not support it")
	})

	t.Run("alter isolation with vector index should fail", func(t *testing.T) {
		paramtable.Get().CommonCfg.EnableMaterializedView.SwapTempValue("true")
		defer paramtable.Get().CommonCfg.EnableMaterializedView.SwapTempValue("false")
		colName := collectionName + "AlterVecIndex"
		createIsoCollection(colName, true, true, false)
		mockVectorIndexForCollection(t, ctx, qc, colName)
		alterTask := getAlterCollectionTask(colName, false)
		assert.ErrorContains(t, alterTask.PreExecute(ctx),
			"can not alter partition key isolation mode if the collection already has a vector index. Please drop the index first")
	})

	t.Run("delete isolation property with vector index should fail", func(t *testing.T) {
		paramtable.Get().CommonCfg.EnableMaterializedView.SwapTempValue("true")
		defer paramtable.Get().CommonCfg.EnableMaterializedView.SwapTempValue("false")
		colName := collectionName + "DeleteIsoWithIdx"
		createIsoCollection(colName, true, true, false)
		mockVectorIndexForCollection(t, ctx, qc, colName)
		alterTask := &AlterCollectionTask{
			baseTask: baseTask{MetaCache: cache},
			AlterCollectionRequest: &milvuspb.AlterCollectionRequest{
				Base:           &commonpb.MsgBase{},
				CollectionName: colName,
				DeleteKeys:     []string{common.PartitionKeyIsolationKey},
			},
			mixCoord: qc,
		}
		err = alterTask.PreExecute(ctx)
		assert.ErrorContains(t, err,
			"can not alter partition key isolation mode if the collection already has a vector index. Please drop the index first")
	})

	t.Run("delete isolation property without vector index should succeed", func(t *testing.T) {
		colName := collectionName + "DeleteIsoNoIdx"
		createIsoCollection(colName, true, true, false)
		alterTask := &AlterCollectionTask{
			baseTask: baseTask{MetaCache: cache},
			AlterCollectionRequest: &milvuspb.AlterCollectionRequest{
				Base:           &commonpb.MsgBase{},
				CollectionName: colName,
				DeleteKeys:     []string{common.PartitionKeyIsolationKey},
			},
			mixCoord: qc,
		}
		err := alterTask.PreExecute(ctx)
		assert.NoError(t, err)
	})

	t.Run("alter unrelated property with isolation enabled should not check index", func(t *testing.T) {
		paramtable.Get().CommonCfg.EnableMaterializedView.SwapTempValue("true")
		defer paramtable.Get().CommonCfg.EnableMaterializedView.SwapTempValue("false")
		colName := collectionName + "AlterOtherPropWithIso"
		createIsoCollection(colName, true, true, false)
		mockVectorIndexForCollection(t, ctx, qc, colName)
		alterTask := &AlterCollectionTask{
			baseTask: baseTask{MetaCache: cache},
			AlterCollectionRequest: &milvuspb.AlterCollectionRequest{
				Base:           &commonpb.MsgBase{},
				CollectionName: colName,
				Properties:     []*commonpb.KeyValuePair{{Key: common.CollectionTTLConfigKey, Value: "3600"}},
			},
			mixCoord: qc,
		}
		err = alterTask.PreExecute(ctx)
		assert.NoError(t, err)
	})
}

func TestAlterCollectionQueryMode(t *testing.T) {
	metacache.MockPublishedSchemaForTest(t)
	qc := NewMixCoordMock()
	ctx := context.Background()
	cache, err := initMetaCache(ctx, qc)
	assert.NoError(t, err)
	prefix := "TestQueryMode"

	getSchema := func(colName string) *schemapb.CollectionSchema {
		fieldName2Type := make(map[string]schemapb.DataType)
		fieldName2Type["fvec_field"] = schemapb.DataType_FloatVector
		fieldName2Type["int64_field"] = schemapb.DataType_Int64
		return constructCollectionSchemaByDataType(colName, fieldName2Type, "int64_field", false)
	}

	createCollection := func(colName string, largeTopKEnabled bool) {
		schema := getSchema(colName)
		marshaledSchema, err := proto.Marshal(schema)
		assert.NoError(t, err)
		props := []*commonpb.KeyValuePair{}
		if largeTopKEnabled {
			props = append(props, &commonpb.KeyValuePair{Key: common.QueryModeKey, Value: common.QueryModeLargeTopK})
		}
		createColReq := &milvuspb.CreateCollectionRequest{
			Base: &commonpb.MsgBase{
				MsgType:   commonpb.MsgType_CreateCollection,
				MsgID:     100,
				Timestamp: 100,
			},
			DbName:         dbName,
			CollectionName: colName,
			Schema:         marshaledSchema,
			ShardsNum:      1,
			Properties:     props,
		}
		stats, err := qc.CreateCollection(ctx, createColReq)
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, stats.ErrorCode)
	}

	t.Run("set query_mode to large_topk without vector index", func(t *testing.T) {
		colName := prefix + funcutil.GenRandomStr()
		createCollection(colName, false)
		alterTask := &AlterCollectionTask{
			baseTask: baseTask{MetaCache: cache},
			AlterCollectionRequest: &milvuspb.AlterCollectionRequest{
				Base:           &commonpb.MsgBase{},
				CollectionName: colName,
				Properties:     []*commonpb.KeyValuePair{{Key: common.QueryModeKey, Value: common.QueryModeLargeTopK}},
			},
			mixCoord: qc,
		}
		err := alterTask.PreExecute(ctx)
		assert.NoError(t, err)
	})

	t.Run("delete query_mode from collection without vector index", func(t *testing.T) {
		colName := prefix + funcutil.GenRandomStr()
		createCollection(colName, true)
		alterTask := &AlterCollectionTask{
			baseTask: baseTask{MetaCache: cache},
			AlterCollectionRequest: &milvuspb.AlterCollectionRequest{
				Base:           &commonpb.MsgBase{},
				CollectionName: colName,
				DeleteKeys:     []string{common.QueryModeKey},
			},
			mixCoord: qc,
		}
		err := alterTask.PreExecute(ctx)
		assert.NoError(t, err)
	})

	t.Run("set query_mode to large_topk with vector index should fail", func(t *testing.T) {
		colName := prefix + funcutil.GenRandomStr()
		createCollection(colName, false)
		mockVectorIndexForCollection(t, ctx, qc, colName)
		alterTask := &AlterCollectionTask{
			baseTask: baseTask{MetaCache: cache},
			AlterCollectionRequest: &milvuspb.AlterCollectionRequest{
				Base:           &commonpb.MsgBase{},
				CollectionName: colName,
				Properties:     []*commonpb.KeyValuePair{{Key: common.QueryModeKey, Value: common.QueryModeLargeTopK}},
			},
			mixCoord: qc,
		}
		err = alterTask.PreExecute(ctx)
		assert.ErrorContains(t, err,
			"can not alter query_mode if the collection already has a vector index. Please drop the index first")
	})

	t.Run("delete query_mode with vector index should fail", func(t *testing.T) {
		colName := prefix + funcutil.GenRandomStr()
		createCollection(colName, true)
		mockVectorIndexForCollection(t, ctx, qc, colName)
		alterTask := &AlterCollectionTask{
			baseTask: baseTask{MetaCache: cache},
			AlterCollectionRequest: &milvuspb.AlterCollectionRequest{
				Base:           &commonpb.MsgBase{},
				CollectionName: colName,
				DeleteKeys:     []string{common.QueryModeKey},
			},
			mixCoord: qc,
		}
		err = alterTask.PreExecute(ctx)
		assert.ErrorContains(t, err,
			"can not alter query_mode if the collection already has a vector index. Please drop the index first")
	})

	t.Run("delete query_mode property without vector index should succeed", func(t *testing.T) {
		colName := prefix + funcutil.GenRandomStr()
		createCollection(colName, true)
		alterTask := &AlterCollectionTask{
			baseTask: baseTask{MetaCache: cache},
			AlterCollectionRequest: &milvuspb.AlterCollectionRequest{
				Base:           &commonpb.MsgBase{},
				CollectionName: colName,
				DeleteKeys:     []string{common.QueryModeKey},
			},
			mixCoord: qc,
		}
		err := alterTask.PreExecute(ctx)
		assert.NoError(t, err)
	})

	t.Run("alter unrelated property with large_topk query mode should not check index", func(t *testing.T) {
		colName := prefix + funcutil.GenRandomStr()
		createCollection(colName, true)
		mockVectorIndexForCollection(t, ctx, qc, colName)
		alterTask := &AlterCollectionTask{
			baseTask: baseTask{MetaCache: cache},
			AlterCollectionRequest: &milvuspb.AlterCollectionRequest{
				Base:           &commonpb.MsgBase{},
				CollectionName: colName,
				Properties:     []*commonpb.KeyValuePair{{Key: common.CollectionTTLConfigKey, Value: "3600"}},
			},
			mixCoord: qc,
		}
		err = alterTask.PreExecute(ctx)
		assert.NoError(t, err)
	})
}

func TestCreateCollectionRejectsEnableNamespace(t *testing.T) {
	metacache.MockPublishedSchemaForTest(t)
	qc := NewMixCoordMock()
	ctx := context.Background()
	_, err := initMetaCache(ctx, qc)
	assert.NoError(t, err)
	colName := "TestRejectEnableNamespace" + funcutil.GenRandomStr()
	fieldName2Type := map[string]schemapb.DataType{
		"fvec_field":  schemapb.DataType_FloatVector,
		"int64_field": schemapb.DataType_Int64,
	}
	schema := constructCollectionSchemaByDataType(colName, fieldName2Type, "int64_field", false)
	schema.EnableNamespace = true
	marshaledSchema, err := proto.Marshal(schema)
	require.NoError(t, err)
	createTask := &CreateCollectionTask{
		Condition: NewTaskCondition(ctx),
		CreateCollectionRequest: &milvuspb.CreateCollectionRequest{
			Base: &commonpb.MsgBase{
				MsgID:     UniqueID(uniquegenerator.GetUniqueIntGeneratorIns().GetInt()),
				Timestamp: Timestamp(time.Now().UnixNano()),
			},
			DbName:         "",
			CollectionName: colName,
			Schema:         marshaledSchema,
			ShardsNum:      1,
		},
		ctx:      ctx,
		mixCoord: qc,
	}
	err = createTask.PreExecute(ctx)
	assert.ErrorIs(t, err, merr.ErrParameterInvalid)
}

func TestAlterCollectionFieldCheckLoaded(t *testing.T) {
	metacache.MockPublishedSchemaForTest(t)
	qc := NewMixCoordMock()
	cache, err := initMetaCache(context.Background(), qc)
	assert.NoError(t, err)
	collectionName := "test_alter_collection_field_check_loaded"
	createColReq := &milvuspb.CreateCollectionRequest{
		Base: &commonpb.MsgBase{
			MsgType:   commonpb.MsgType_DropCollection,
			MsgID:     100,
			Timestamp: 100,
		},
		DbName:         dbName,
		CollectionName: collectionName,
		Schema:         nil,
		ShardsNum:      1,
	}
	qc.CreateCollection(context.Background(), createColReq)
	resp, err := qc.DescribeCollection(context.Background(), &milvuspb.DescribeCollectionRequest{CollectionName: collectionName})
	assert.NoError(t, err)

	qc.ShowLoadCollectionsFunc = func(ctx context.Context, req *querypb.ShowCollectionsRequest, opts ...grpc.CallOption) (*querypb.ShowCollectionsResponse, error) {
		return &querypb.ShowCollectionsResponse{
			Status:              &commonpb.Status{ErrorCode: commonpb.ErrorCode_Success},
			CollectionIDs:       []int64{resp.CollectionID},
			InMemoryPercentages: []int64{100},
		}, nil
	}

	// update property "mmap.enabled" but the collection is loaded
	task := &AlterCollectionFieldTask{
		baseTask: baseTask{MetaCache: cache},
		AlterCollectionFieldRequest: &milvuspb.AlterCollectionFieldRequest{
			Base:           &commonpb.MsgBase{},
			CollectionName: collectionName,
			Properties:     []*commonpb.KeyValuePair{{Key: common.MmapEnabledKey, Value: "true"}},
		},
		mixCoord: qc,
	}
	err = task.PreExecute(context.Background())
	assert.Equal(t, merr.Code(merr.ErrCollectionLoaded), merr.Code(err))

	// delete property "mmap.enabled" but the collection is loaded
	task = &AlterCollectionFieldTask{
		baseTask: baseTask{MetaCache: cache},
		AlterCollectionFieldRequest: &milvuspb.AlterCollectionFieldRequest{
			Base:           &commonpb.MsgBase{},
			CollectionName: collectionName,
			DeleteKeys:     []string{common.MmapEnabledKey},
		},
		mixCoord: qc,
	}
	err = task.PreExecute(context.Background())
	assert.Equal(t, merr.Code(merr.ErrCollectionLoaded), merr.Code(err))

	// update property "evictable" but the collection is loaded
	task = &AlterCollectionFieldTask{
		baseTask: baseTask{MetaCache: cache},
		AlterCollectionFieldRequest: &milvuspb.AlterCollectionFieldRequest{
			Base:           &commonpb.MsgBase{},
			CollectionName: collectionName,
			Properties:     []*commonpb.KeyValuePair{{Key: common.EvictableKey, Value: "false"}},
		},
		mixCoord: qc,
	}
	err = task.PreExecute(context.Background())
	assert.Equal(t, merr.Code(merr.ErrCollectionLoaded), merr.Code(err))

	// delete property "evictable" but the collection is loaded
	task = &AlterCollectionFieldTask{
		baseTask: baseTask{MetaCache: cache},
		AlterCollectionFieldRequest: &milvuspb.AlterCollectionFieldRequest{
			Base:           &commonpb.MsgBase{},
			CollectionName: collectionName,
			DeleteKeys:     []string{common.EvictableKey},
		},
		mixCoord: qc,
	}
	err = task.PreExecute(context.Background())
	assert.Equal(t, merr.Code(merr.ErrCollectionLoaded), merr.Code(err))

	calls := 0
	qc.ShowLoadCollectionsFunc = func(ctx context.Context, req *querypb.ShowCollectionsRequest, opts ...grpc.CallOption) (*querypb.ShowCollectionsResponse, error) {
		calls++
		return &querypb.ShowCollectionsResponse{Status: merr.Success()}, nil
	}
	task.DeleteKeys = nil
	task.Properties = []*commonpb.KeyValuePair{
		{Key: common.MmapEnabledKey, Value: "true"},
		{Key: common.WarmupKey, Value: common.WarmupSync},
		{Key: common.EvictableKey, Value: "false"},
	}
	assert.NoError(t, task.PreExecute(t.Context()))
	assert.Equal(t, 1, calls)
	task.Properties = nil
	task.DeleteKeys = []string{common.MmapEnabledKey, common.WarmupKey, common.EvictableKey}
	assert.NoError(t, task.PreExecute(t.Context()))
	assert.Equal(t, 2, calls)
}

func TestAlterCollectionFieldOnStruct(t *testing.T) {
	metacache.MockPublishedSchemaForTest(t)
	paramtable.Init()

	qc := NewMixCoordMock()
	cache, err := initMetaCache(context.Background(), qc)
	assert.NoError(t, err)
	collectionName := "test_alter_collection_field_on_struct"
	schema := &schemapb.CollectionSchema{
		Name: collectionName,
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		},
		StructArrayFields: []*schemapb.StructArrayFieldSchema{{
			FieldID: 101,
			Name:    "profile",
			Fields: []*schemapb.FieldSchema{{
				FieldID: 102, Name: "profile[tags]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_VarChar,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "16"}, {Key: common.MaxLengthKey, Value: "32"}},
			}},
		}},
	}
	schemaBytes, err := proto.Marshal(schema)
	assert.NoError(t, err)
	qc.CreateCollection(context.Background(), &milvuspb.CreateCollectionRequest{
		Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_CreateCollection, MsgID: 100, Timestamp: 100},
		DbName:         dbName,
		CollectionName: collectionName,
		Schema:         schemaBytes,
		ShardsNum:      1,
	})
	qc.ShowLoadCollectionsFunc = func(ctx context.Context, req *querypb.ShowCollectionsRequest, opts ...grpc.CallOption) (*querypb.ShowCollectionsResponse, error) {
		return &querypb.ShowCollectionsResponse{Status: &commonpb.Status{ErrorCode: commonpb.ErrorCode_Success}}, nil
	}

	preExecute := func(fieldName string, props []*commonpb.KeyValuePair, deleteKeys ...string) error {
		task := &AlterCollectionFieldTask{
			baseTask: baseTask{MetaCache: cache},
			AlterCollectionFieldRequest: &milvuspb.AlterCollectionFieldRequest{
				Base:           &commonpb.MsgBase{},
				CollectionName: collectionName,
				FieldName:      fieldName,
				Properties:     props,
				DeleteKeys:     deleteKeys,
			},
			mixCoord: qc,
		}
		return task.PreExecute(context.Background())
	}

	assert.NoError(t, preExecute("profile", []*commonpb.KeyValuePair{{Key: common.MmapEnabledKey, Value: "true"}}))
	assert.NoError(t, preExecute("profile[tags]", []*commonpb.KeyValuePair{{Key: common.FieldDescriptionKey, Value: "tags"}}))
	assert.NoError(t, preExecute("profile[tags]", nil, MmapEnabledKey))
	for _, key := range []string{common.MaxCapacityKey, common.MaxLengthKey, common.EnableAnalyzerKey} {
		assert.ErrorContains(t, preExecute("profile[tags]", []*commonpb.KeyValuePair{{Key: key, Value: "64"}}),
			key+" can not be altered on struct sub-field profile[tags]")
	}
	assert.ErrorContains(t, preExecute("profile", nil, common.EnableAnalyzerKey),
		"enable_analyzer can not be altered on struct field profile")
	assert.ErrorContains(t, preExecute("missing", []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "64"}}),
		"missing can not modify the maxlength for non-string types")
}

func TestAlterCollectionField(t *testing.T) {
	metacache.MockPublishedSchemaForTest(t)
	paramtable.Init()

	qc := NewMixCoordMock()
	cache, err := initMetaCache(context.Background(), qc)
	assert.NoError(t, err)
	collectionName := "test_alter_collection_field"

	// Create collection with string and array fields
	schema := &schemapb.CollectionSchema{
		Name: collectionName,
		Fields: []*schemapb.FieldSchema{
			{
				FieldID:    100,
				Name:       "string_field",
				DataType:   schemapb.DataType_VarChar,
				TypeParams: []*commonpb.KeyValuePair{{Key: "max_length", Value: "100"}},
			},
			{
				FieldID:     101,
				Name:        "array_field",
				DataType:    schemapb.DataType_Array,
				ElementType: schemapb.DataType_Int64,
				TypeParams:  []*commonpb.KeyValuePair{{Key: "max_capacity", Value: "100"}},
			},
			{
				FieldID:  102,
				Name:     "text_match_field",
				DataType: schemapb.DataType_VarChar,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.MaxLengthKey, Value: "100"},
					{Key: "enable_match", Value: "true"},
					{Key: common.EnableAnalyzerKey, Value: "true"},
					{Key: common.AnalyzerParamKey, Value: `{"tokenizer":"standard"}`},
				},
			},
			{
				FieldID:  103,
				Name:     "bm25_input_field",
				DataType: schemapb.DataType_VarChar,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: common.MaxLengthKey, Value: "100"},
					{Key: common.EnableAnalyzerKey, Value: "true"},
					{Key: common.AnalyzerParamKey, Value: `{"tokenizer":"standard"}`},
				},
			},
			{
				FieldID:          104,
				Name:             "bm25_output_field",
				DataType:         schemapb.DataType_SparseFloatVector,
				IsFunctionOutput: true,
			},
			{FieldID: 105, Name: "minhash_input_field", DataType: schemapb.DataType_VarChar},
		},
		StructArrayFields: []*schemapb.StructArrayFieldSchema{
			{
				FieldID: 106, Name: "items",
				Fields: []*schemapb.FieldSchema{{FieldID: 107, Name: "items[body]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_VarChar}},
			},
		},
		Functions: []*schemapb.FunctionSchema{
			{
				Name:             "bm25_func",
				Type:             schemapb.FunctionType_BM25,
				InputFieldIds:    []int64{103},
				InputFieldNames:  []string{"bm25_input_field"},
				OutputFieldIds:   []int64{104},
				OutputFieldNames: []string{"bm25_output_field"},
			},
			{
				Name: "minhash_func", Type: schemapb.FunctionType_MinHash,
				InputFieldIds: []int64{105}, InputFieldNames: []string{"minhash_input_field"},
			},
		},
	}
	schemaBytes, err := proto.Marshal(schema)
	assert.NoError(t, err)

	createColReq := &milvuspb.CreateCollectionRequest{
		Base: &commonpb.MsgBase{
			MsgType:   commonpb.MsgType_CreateCollection,
			MsgID:     100,
			Timestamp: 100,
		},
		DbName:         dbName,
		CollectionName: collectionName,
		Schema:         schemaBytes,
		ShardsNum:      1,
	}
	qc.CreateCollection(context.Background(), createColReq)

	// The collection is not loaded
	qc.ShowLoadCollectionsFunc = func(ctx context.Context, req *querypb.ShowCollectionsRequest, opts ...grpc.CallOption) (*querypb.ShowCollectionsResponse, error) {
		return &querypb.ShowCollectionsResponse{
			Status:              &commonpb.Status{ErrorCode: commonpb.ErrorCode_Success},
			CollectionIDs:       []int64{},
			InMemoryPercentages: []int64{},
		}, nil
	}

	// Test cases
	// 1. the collection is not loaded, updating properties is allowed, deleting mmap.enabled/mmap_enabled is allowed
	// 2. max_length can only be updated on varchar field or arrar field with varchar element
	// 3. max_capacity can only be updated on array field
	// 4. invalid number for max_length/max_capacity is not allowed
	// 5. not allow to delete max_length/max_capacity
	tests := []struct {
		name        string
		fieldName   string
		properties  []*commonpb.KeyValuePair
		deleteKeys  []string
		expectError bool
		errCode     int32
		parseCause  error
	}{
		{
			name:      "update string field max_length",
			fieldName: "string_field",
			properties: []*commonpb.KeyValuePair{
				{Key: common.MaxLengthKey, Value: "200"},
			},
			expectError: false,
		},
		{
			name:      "update array field max_capacity",
			fieldName: "array_field",
			properties: []*commonpb.KeyValuePair{
				{Key: common.MaxCapacityKey, Value: "200"},
			},
			expectError: false,
		},
		{
			name:      "update mmap_enabled",
			fieldName: "string_field",
			properties: []*commonpb.KeyValuePair{
				{Key: common.MmapEnabledKey, Value: "true"},
			},
			expectError: false,
		},
		{
			name:      "update analyzer params on inactive string field",
			fieldName: "string_field",
			properties: []*commonpb.KeyValuePair{
				{Key: common.EnableAnalyzerKey, Value: "true"},
				{Key: common.AnalyzerParamKey, Value: `{"tokenizer":"standard"}`},
			},
			expectError: false,
		},
		{
			name:      "update evictable enabled",
			fieldName: "string_field",
			properties: []*commonpb.KeyValuePair{
				{Key: common.EvictableKey, Value: "false"},
			},
			expectError: false,
		},
		{
			name:      "update analyzer params without enable analyzer",
			fieldName: "string_field",
			properties: []*commonpb.KeyValuePair{
				{Key: common.AnalyzerParamKey, Value: `{"tokenizer":"standard"}`},
			},
			expectError: false,
		},
		{
			name:      "reject analyzer params on non-string field",
			fieldName: "array_field",
			properties: []*commonpb.KeyValuePair{
				{Key: common.EnableAnalyzerKey, Value: "true"},
				{Key: common.AnalyzerParamKey, Value: `{"tokenizer":"standard"}`},
			},
			expectError: true,
			errCode:     merr.Code(merr.ErrParameterInvalid),
		},
		{
			name:      "invalid enable analyzer value",
			fieldName: "string_field",
			properties: []*commonpb.KeyValuePair{
				{Key: common.EnableAnalyzerKey, Value: "not_bool"},
			},
			expectError: true,
			errCode:     merr.Code(merr.ErrParameterInvalid),
		},
		{
			name:      "reject analyzer params on text match field",
			fieldName: "text_match_field",
			properties: []*commonpb.KeyValuePair{
				{Key: common.AnalyzerParamKey, Value: `{"tokenizer":"whitespace"}`},
			},
			expectError: true,
			errCode:     merr.Code(merr.ErrParameterInvalid),
		},
		{
			name:      "reject analyzer params on bm25 input field",
			fieldName: "bm25_input_field",
			properties: []*commonpb.KeyValuePair{
				{Key: common.AnalyzerParamKey, Value: `{"tokenizer":"whitespace"}`},
			},
			expectError: true,
			errCode:     merr.Code(merr.ErrParameterInvalid),
		},
		{
			name:      "invalid evictable enabled value",
			fieldName: "string_field",
			properties: []*commonpb.KeyValuePair{
				{Key: common.EvictableKey, Value: "not-bool"},
			},
			expectError: true,
			errCode:     merr.Code(merr.ErrParameterInvalid),
		},
		{
			name:      "invalid property key",
			fieldName: "string_field",
			properties: []*commonpb.KeyValuePair{
				{Key: "invalid_key", Value: "value"},
			},
			expectError: true,
			errCode:     merr.Code(merr.ErrParameterInvalid),
		},
		{
			name:      "invalid max_length value type",
			fieldName: "string_field",
			properties: []*commonpb.KeyValuePair{
				{Key: common.MaxLengthKey, Value: "not_a_number"},
			},
			expectError: true,
			errCode:     merr.Code(merr.ErrParameterInvalid),
			parseCause:  strconv.ErrSyntax,
		},
		{
			name:      "invalid max_capacity value type",
			fieldName: "array_field",
			properties: []*commonpb.KeyValuePair{
				{Key: common.MaxCapacityKey, Value: "not_a_number"},
			},
			expectError: true,
			errCode:     merr.Code(merr.ErrParameterInvalid),
			parseCause:  strconv.ErrSyntax,
		},
		{
			name:      "max_length overflows int",
			fieldName: "string_field",
			properties: []*commonpb.KeyValuePair{
				{Key: common.MaxLengthKey, Value: "9223372036854775808"},
			},
			expectError: true,
			errCode:     merr.Code(merr.ErrParameterInvalid),
			parseCause:  strconv.ErrRange,
		},
		{
			name:      "max_capacity overflows int64",
			fieldName: "array_field",
			properties: []*commonpb.KeyValuePair{
				{Key: common.MaxCapacityKey, Value: "9223372036854775808"},
			},
			expectError: true,
			errCode:     merr.Code(merr.ErrParameterInvalid),
			parseCause:  strconv.ErrRange,
		},
		{
			name:      "max_length exceeds limit",
			fieldName: "string_field",
			properties: []*commonpb.KeyValuePair{
				{Key: common.MaxLengthKey, Value: "65536"},
			},
			expectError: true,
			errCode:     merr.Code(merr.ErrParameterInvalid),
		},
		{
			name:      "max_capacity exceeds limit",
			fieldName: "array_field",
			properties: []*commonpb.KeyValuePair{
				{Key: common.MaxCapacityKey, Value: "5000"},
			},
			expectError: true,
			errCode:     merr.Code(merr.ErrParameterInvalid),
		},
		{
			name:      "max_capacity invalid range",
			fieldName: "array_field",
			properties: []*commonpb.KeyValuePair{
				{Key: common.MaxCapacityKey, Value: "0"},
			},
			expectError: true,
			errCode:     merr.Code(merr.ErrParameterInvalid),
		},
		{
			name:      "max_capacity invalid type",
			fieldName: "string_field",
			properties: []*commonpb.KeyValuePair{
				{Key: common.MaxCapacityKey, Value: "3"},
			},
			expectError: true,
			errCode:     merr.Code(merr.ErrParameterInvalid),
		},
		{
			name:      "not allow to update max_length on non-varchar field",
			fieldName: "array_field",
			properties: []*commonpb.KeyValuePair{
				{Key: common.MaxLengthKey, Value: "10"},
			},
			expectError: true,
			errCode:     merr.Code(merr.ErrParameterInvalid),
		},
		{
			name:        "delete mmap.enabled is allowed",
			fieldName:   "string_field",
			deleteKeys:  []string{common.MmapEnabledKey},
			expectError: false,
		},
		{
			name:        "delete evictable is allowed",
			fieldName:   "string_field",
			deleteKeys:  []string{common.EvictableKey},
			expectError: false,
		},
		{
			name:        "delete mmap_enabled is allowed",
			fieldName:   "string_field",
			deleteKeys:  []string{MmapEnabledKey},
			expectError: false,
		},
		{
			name:        "delete analyzer params on inactive string field",
			fieldName:   "string_field",
			deleteKeys:  []string{common.EnableAnalyzerKey, common.AnalyzerParamKey},
			expectError: false,
		},
		{
			name:        "reject delete analyzer params on non-string field",
			fieldName:   "array_field",
			deleteKeys:  []string{common.EnableAnalyzerKey, common.AnalyzerParamKey},
			expectError: true,
			errCode:     merr.Code(merr.ErrParameterInvalid),
		},
		{
			name:        "reject delete analyzer params on text match field",
			fieldName:   "text_match_field",
			deleteKeys:  []string{common.AnalyzerParamKey},
			expectError: true,
			errCode:     merr.Code(merr.ErrParameterInvalid),
		},
		{
			name:        "reject delete analyzer params on bm25 input field",
			fieldName:   "bm25_input_field",
			deleteKeys:  []string{common.AnalyzerParamKey},
			expectError: true,
			errCode:     merr.Code(merr.ErrParameterInvalid),
		},
		{
			name:        "delete max_length is not allowed",
			fieldName:   "string_field",
			deleteKeys:  []string{common.MaxLengthKey},
			expectError: true,
			errCode:     merr.Code(merr.ErrParameterInvalid),
		},
		{
			name:        "delete max_capacity is not allowed",
			fieldName:   "array_field",
			deleteKeys:  []string{common.MaxCapacityKey},
			expectError: true,
			errCode:     merr.Code(merr.ErrParameterInvalid),
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			task := &AlterCollectionFieldTask{
				baseTask: baseTask{MetaCache: cache},
				AlterCollectionFieldRequest: &milvuspb.AlterCollectionFieldRequest{
					Base:           &commonpb.MsgBase{},
					CollectionName: collectionName,
					FieldName:      test.fieldName,
					Properties:     test.properties,
					DeleteKeys:     test.deleteKeys,
				},
				mixCoord: qc,
			}

			err := task.PreExecute(context.Background())
			if test.expectError {
				assert.Error(t, err)
				if test.errCode != 0 {
					assert.Equal(t, test.errCode, merr.Code(err))
				}
				if test.parseCause != nil {
					prop := test.properties[0]
					assertParameterParseError(t, err, test.parseCause, prop.Value, test.fieldName, prop.Key)
				}
			} else {
				assert.NoError(t, err)
			}
		})
	}

	t.Run("dormant multi analyzer corrections on a loaded collection", func(t *testing.T) {
		ctx := context.Background()
		id, err := cache.GetCollectionID(ctx, dbName, collectionName)
		require.NoError(t, err)
		qc.ShowLoadCollectionsFunc = func(context.Context, *querypb.ShowCollectionsRequest, ...grpc.CallOption) (*querypb.ShowCollectionsResponse, error) {
			return &querypb.ShowCollectionsResponse{
				Status: merr.Success(), CollectionIDs: []int64{id}, InMemoryPercentages: []int64{100},
			}, nil
		}
		for _, tc := range []struct {
			field string
			want  string
		}{
			{field: "string_field"},
			{field: "text_match_field", want: "after text match"},
			{field: "bm25_input_field", want: "BM25/MinHash"},
			{field: "minhash_input_field", want: "BM25/MinHash"},
			{field: "array_field", want: "non-string field"},
			{field: "items", want: "struct field"},
			{field: "items[body]", want: "struct sub-field"},
		} {
			for _, key := range []string{common.MultiAnalyzerParamKey, common.EnableMatchKey} {
				for _, drop := range []bool{false, true} {
					action := "set"
					if drop {
						action = "delete"
					}
					t.Run(tc.field+"/"+action+"/"+key, func(t *testing.T) {
						req := &milvuspb.AlterCollectionFieldRequest{CollectionName: collectionName, FieldName: tc.field}
						if drop {
							req.DeleteKeys = []string{key}
						} else {
							req.Properties = []*commonpb.KeyValuePair{{Key: key, Value: "{invalid"}}
						}
						task := &AlterCollectionFieldTask{
							baseTask: baseTask{MetaCache: cache}, AlterCollectionFieldRequest: req, mixCoord: qc,
						}
						err := task.PreExecute(ctx)
						want := tc.want
						if key == common.EnableMatchKey {
							want = key
						}
						if want == "" {
							require.NoError(t, err)
						} else {
							require.ErrorIs(t, err, merr.ErrParameterInvalid)
							require.ErrorContains(t, err, want)
						}
					})
				}
			}
		}
	})

	t.Run("update array field max_capacity with custom limit", func(t *testing.T) {
		err := paramtable.Get().Save(paramtable.Get().ProxyCfg.MaxArrayCapacity.Key, "5000")
		assert.NoError(t, err)
		defer paramtable.Get().Reset(paramtable.Get().ProxyCfg.MaxArrayCapacity.Key)

		task := &AlterCollectionFieldTask{
			baseTask: baseTask{MetaCache: cache},
			AlterCollectionFieldRequest: &milvuspb.AlterCollectionFieldRequest{
				Base:           &commonpb.MsgBase{},
				CollectionName: collectionName,
				FieldName:      "array_field",
				Properties: []*commonpb.KeyValuePair{
					{Key: common.MaxCapacityKey, Value: "5000"},
				},
			},
			mixCoord: qc,
		}

		err = task.PreExecute(context.Background())
		assert.NoError(t, err)
	})
}

// constructCollectionSchemaWithStructArrayField constructs a collection schema specifically for testing StructArrayField
func constructCollectionSchemaWithStructArrayField(collectionName string, structArrayFieldName string, autoID bool) *schemapb.CollectionSchema {
	// Primary key field
	pkField := &schemapb.FieldSchema{
		FieldID:      100,
		Name:         testInt64Field,
		IsPrimaryKey: true,
		Description:  "primary key field",
		DataType:     schemapb.DataType_Int64,
		AutoID:       autoID,
	}

	// Vector field
	vecField := &schemapb.FieldSchema{
		FieldID:      101,
		Name:         testFloatVecField,
		IsPrimaryKey: false,
		Description:  "float vector field",
		DataType:     schemapb.DataType_FloatVector,
		TypeParams: []*commonpb.KeyValuePair{
			{
				Key:   common.DimKey,
				Value: strconv.Itoa(testVecDim),
			},
		},
	}

	// StructArrayField with various sub-fields for comprehensive testing
	structArrayField := &schemapb.StructArrayFieldSchema{
		FieldID:     102,
		Name:        structArrayFieldName,
		Description: "struct array field for testing",
		Fields: []*schemapb.FieldSchema{
			{
				FieldID:     1021,
				Name:        "sub_text_array",
				DataType:    schemapb.DataType_Array,
				ElementType: schemapb.DataType_VarChar,
				TypeParams: []*commonpb.KeyValuePair{
					{
						Key:   common.MaxLengthKey,
						Value: strconv.Itoa(testMaxVarCharLength),
					},
					{
						Key:   common.MaxCapacityKey,
						Value: "50",
					},
				},
			},
			{
				FieldID:     1022,
				Name:        "sub_int_array",
				DataType:    schemapb.DataType_Array,
				ElementType: schemapb.DataType_Int32,
				TypeParams: []*commonpb.KeyValuePair{
					{
						Key:   common.MaxCapacityKey,
						Value: "50",
					},
				},
			},
			{
				FieldID:     1023,
				Name:        "sub_float_vector_array",
				DataType:    schemapb.DataType_ArrayOfVector,
				ElementType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{
						Key:   common.DimKey,
						Value: strconv.Itoa(testVecDim),
					},
					{
						Key:   common.MaxCapacityKey,
						Value: "50",
					},
				},
			},
		},
	}

	return &schemapb.CollectionSchema{
		Name:              collectionName,
		Description:       "test collection with struct array field",
		AutoID:            autoID,
		Fields:            []*schemapb.FieldSchema{pkField, vecField},
		StructArrayFields: []*schemapb.StructArrayFieldSchema{structArrayField},
	}
}

func TestCreateCollectionTaskRejectsStructSubFieldTextMatch(t *testing.T) {
	ctx := context.Background()
	for _, key := range []string{common.EnableMatchKey, common.EnableAnalyzerKey} {
		t.Run(key, func(t *testing.T) {
			mockCache := NewMockCache(t)
			mockCache.EXPECT().GetDatabaseInfo(mock.Anything, mock.Anything).Return(&databaseInfo{}, nil).Maybe()
			collectionName := "TestCreateCollectionTaskRejectsStructSubFieldTextMatch" + funcutil.GenRandomStr()
			schema := constructCollectionSchemaWithStructArrayField(collectionName, testStructArrayField, false)
			schema.StructArrayFields[0].Fields[1].TypeParams = append(schema.StructArrayFields[0].Fields[1].TypeParams,
				&commonpb.KeyValuePair{Key: key, Value: "true"})
			marshaledSchema, err := proto.Marshal(schema)
			require.NoError(t, err)

			task := &CreateCollectionTask{
				Condition: NewTaskCondition(ctx),
				CreateCollectionRequest: &milvuspb.CreateCollectionRequest{
					CollectionName: collectionName,
					Schema:         marshaledSchema,
					ShardsNum:      common.DefaultShardsNum,
				},
				ctx:      ctx,
				mixCoord: NewMixCoordMock(),
			}
			task.MetaCache = mockCache
			require.NoError(t, task.OnEnqueue())
			err = task.PreExecute(ctx)
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			require.ErrorContains(t, err, key+" is not supported on struct sub-field sub_int_array")
		})
	}
}

func TestProxyStructTextMatchParamAdmission(t *testing.T) {
	field := &schemapb.FieldSchema{
		Name: "body", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_VarChar,
		TypeParams: []*commonpb.KeyValuePair{
			{Key: common.EnableAnalyzerKey, Value: "true"},
			{Key: common.ArrayTextMatchKey, Value: "true"},
		},
	}
	require.ErrorContains(t, ValidateField(field, &schemapb.CollectionSchema{}), "is reserved")
	parent := &schemapb.StructArrayFieldSchema{Name: "reviews", Fields: []*schemapb.FieldSchema{field}}
	require.ErrorContains(t, validateAddStructSubFieldProperties(parent), "is reserved")

	// RejectStructSubFieldOriginParams still rejects provenance while
	// ValidateStructSubFieldTextMatchMarker allows ArrayTextMatchKey="true" on
	// VarChar struct children when enable_analyzer=true.
	require.NoError(t, schemautil.RejectStructSubFieldOriginParams(field))
	require.NoError(t, schemautil.ValidateStructSubFieldTextMatchMarker(field))

	withoutAnalyzer := &schemapb.FieldSchema{
		Name: "body", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_VarChar,
		TypeParams: []*commonpb.KeyValuePair{{Key: common.ArrayTextMatchKey, Value: "true"}},
	}
	err := schemautil.ValidateStructSubFieldTextMatchMarker(withoutAnalyzer)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.ErrorContains(t, err, "requires enable_analyzer=true")

	disabledAnalyzer := &schemapb.FieldSchema{
		Name: "body", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_VarChar,
		TypeParams: []*commonpb.KeyValuePair{
			{Key: common.EnableAnalyzerKey, Value: "false"},
			{Key: common.ArrayTextMatchKey, Value: "true"},
		},
	}
	err = schemautil.ValidateStructSubFieldTextMatchMarker(disabledAnalyzer)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.ErrorContains(t, err, "requires enable_analyzer=true")

	bad := &schemapb.FieldSchema{
		Name: "count", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64,
		TypeParams: []*commonpb.KeyValuePair{{Key: common.ArrayTextMatchKey, Value: "true"}},
	}
	require.ErrorContains(t, schemautil.ValidateStructSubFieldTextMatchMarker(bad), common.ArrayTextMatchKey)
}

// TestCreateCollectionTaskPreserveFieldIDs pins the proxy side of the
// preserve_field_ids contract: the dynamic and namespace fields must match
// schema flags and carry source field IDs only under preserve_field_ids=true,
// sub-fields use bare names, and text match on stored sub-fields is accepted
// for a restore.
func TestCreateCollectionTaskPreserveFieldIDs(t *testing.T) {
	enableMaterializedView := &paramtable.Get().CommonCfg.EnableMaterializedView
	previous := enableMaterializedView.SwapTempValue("true")
	t.Cleanup(func() { enableMaterializedView.SwapTempValue(previous) })
	ctx := context.Background()
	preserve := []*commonpb.KeyValuePair{{Key: util.PreserveFieldIdsKey, Value: "true"}}
	newTask := func(t *testing.T, schema *schemapb.CollectionSchema, properties []*commonpb.KeyValuePair) *CreateCollectionTask {
		mockCache := NewMockCache(t)
		mockCache.EXPECT().GetDatabaseInfo(mock.Anything, mock.Anything).Return(&databaseInfo{}, nil).Maybe()
		marshaledSchema, err := proto.Marshal(schema)
		require.NoError(t, err)
		task := &CreateCollectionTask{
			Condition: NewTaskCondition(ctx),
			CreateCollectionRequest: &milvuspb.CreateCollectionRequest{
				CollectionName: schema.GetName(),
				Schema:         marshaledSchema,
				ShardsNum:      common.DefaultShardsNum,
				Properties:     properties,
			},
			ctx:      ctx,
			mixCoord: NewMixCoordMock(),
		}
		task.MetaCache = mockCache
		require.NoError(t, task.OnEnqueue())
		return task
	}
	baseSchema := func() *schemapb.CollectionSchema {
		schema := constructCollectionSchemaWithStructArrayField("TestCreateCollectionTaskPreserveFieldIDs"+funcutil.GenRandomStr(), testStructArrayField, false)
		schema.EnableDynamicField = true
		schema.Fields = append(schema.Fields, &schemapb.FieldSchema{
			FieldID: 900, Name: common.MetaFieldName, DataType: schemapb.DataType_JSON, IsDynamic: true,
		})
		return schema
	}

	t.Run("dynamic field id is forwarded", func(t *testing.T) {
		schema := baseSchema()
		task := newTask(t, schema, preserve)
		require.NoError(t, task.PreExecute(ctx))
		forwarded := &schemapb.CollectionSchema{}
		require.NoError(t, proto.Unmarshal(task.Schema, forwarded))
		ids := make(map[string]int64)
		for _, field := range forwarded.GetFields() {
			ids[field.GetName()] = field.GetFieldID()
		}
		require.Equal(t, int64(900), ids[common.MetaFieldName])
		for i, sub := range forwarded.GetStructArrayFields()[0].GetFields() {
			source := schema.GetStructArrayFields()[0].GetFields()[i]
			require.Equal(t, typeutil.ConcatStructFieldName(testStructArrayField, source.GetName()), sub.GetName())
			require.Equal(t, source.GetFieldID(), sub.GetFieldID())
		}
	})

	t.Run("system field stubs ignore extraneous caller role flags", func(t *testing.T) {
		schema := baseSchema()
		// A caller-supplied IsPartitionKey=true on $meta must not fool partition-key validation.
		schema.Fields[len(schema.Fields)-1].IsPartitionKey = true
		task := newTask(t, schema, preserve)
		task.NumPartitions = 8
		err := task.PreExecute(ctx)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, "num_partitions should only be specified with partition key field enabled")
	})

	t.Run("preserve_field_ids rejects enable_namespace", func(t *testing.T) {
		schema := baseSchema()
		schema.EnableNamespace = true
		err := newTask(t, schema, preserve).PreExecute(ctx)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
	})

	t.Run("dynamic field rejected without the property", func(t *testing.T) {
		err := newTask(t, baseSchema(), nil).PreExecute(ctx)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, "cannot explicitly set a field as a dynamic field")
	})

	t.Run("dynamic field missing when enabled", func(t *testing.T) {
		schema := baseSchema()
		schema.Fields = schema.Fields[:len(schema.Fields)-1]
		err := newTask(t, schema, preserve).PreExecute(ctx)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, "must include the dynamic field: name $meta")
	})

	t.Run("dynamic field unexpected when disabled", func(t *testing.T) {
		schema := baseSchema()
		schema.EnableDynamicField = false
		err := newTask(t, schema, preserve).PreExecute(ctx)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, "does not enable the dynamic field")
	})

	t.Run("dynamic field must be dynamic JSON", func(t *testing.T) {
		schema := baseSchema()
		schema.Fields[len(schema.Fields)-1].DataType = schemapb.DataType_VarChar
		err := newTask(t, schema, preserve).PreExecute(ctx)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, "must have is_dynamic=true and data type JSON; only its field ID is used")
	})

	t.Run("stored sub-field name is rejected", func(t *testing.T) {
		schema := baseSchema()
		sub := schema.GetStructArrayFields()[0].GetFields()[0]
		sub.Name = typeutil.ConcatStructFieldName(testStructArrayField, sub.GetName())
		err := newTask(t, schema, preserve).PreExecute(ctx)
		require.ErrorIs(t, err, merr.ErrFieldInvalidName)
	})

	t.Run("preserve_field_ids keeps marked child and leaves unmarked legacy child unmarked", func(t *testing.T) {
		schema := baseSchema()
		sub := schema.GetStructArrayFields()[0].GetFields()[0]
		sub.TypeParams = append(sub.TypeParams,
			&commonpb.KeyValuePair{Key: common.EnableAnalyzerKey, Value: "true"},
			&commonpb.KeyValuePair{Key: common.EnableMatchKey, Value: "true"},
			&commonpb.KeyValuePair{Key: common.ArrayTextMatchKey, Value: "true"})
		task := newTask(t, schema, preserve)
		require.NoError(t, task.PreExecute(ctx))
		forwarded := &schemapb.CollectionSchema{}
		require.NoError(t, proto.Unmarshal(task.Schema, forwarded))
		require.True(t, typeutil.IsTextMatchEnabled(forwarded.GetStructArrayFields()[0].GetFields()[0]))

		unmarked := baseSchema()
		unmarkedSub := unmarked.GetStructArrayFields()[0].GetFields()[0]
		unmarkedSub.TypeParams = append(unmarkedSub.TypeParams,
			&commonpb.KeyValuePair{Key: common.EnableAnalyzerKey, Value: "true"},
			&commonpb.KeyValuePair{Key: common.EnableMatchKey, Value: "true"})
		unmarkedTask := newTask(t, unmarked, preserve)
		require.NoError(t, unmarkedTask.PreExecute(ctx))
		forwardedUnmarked := &schemapb.CollectionSchema{}
		require.NoError(t, proto.Unmarshal(unmarkedTask.Schema, forwardedUnmarked))
		require.False(t, typeutil.IsTextMatchEnabled(forwardedUnmarked.GetStructArrayFields()[0].GetFields()[0]))
	})

	t.Run("preserve_field_ids rejects invalid marked sub-field", func(t *testing.T) {
		schema := baseSchema()
		sub := schema.GetStructArrayFields()[0].GetFields()[0]
		sub.TypeParams = append(sub.TypeParams,
			&commonpb.KeyValuePair{Key: common.EnableMatchKey, Value: "true"},
			&commonpb.KeyValuePair{Key: common.ArrayTextMatchKey, Value: "true"})
		err := newTask(t, schema, preserve).PreExecute(ctx)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, "requires enable_analyzer")
	})

	for _, tc := range []struct {
		name       string
		properties []*commonpb.KeyValuePair
	}{
		{name: "public create", properties: nil},
		{name: "preserve_field_ids=true", properties: preserve},
	} {
		t.Run(tc.name+" rejects ArrayTextMatchKey without enable_analyzer=true", func(t *testing.T) {
			noAnalyzer := constructCollectionSchemaWithStructArrayField("TestMarkerNoAnalyzer"+funcutil.GenRandomStr(), testStructArrayField, false)
			sub := noAnalyzer.GetStructArrayFields()[0].GetFields()[0]
			sub.TypeParams = append(sub.TypeParams, &commonpb.KeyValuePair{Key: common.ArrayTextMatchKey, Value: "true"})
			err := newTask(t, noAnalyzer, tc.properties).PreExecute(ctx)
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			require.ErrorContains(t, err, "requires enable_analyzer=true")

			disabled := constructCollectionSchemaWithStructArrayField("TestMarkerDisabledAnalyzer"+funcutil.GenRandomStr(), testStructArrayField, false)
			disabledSub := disabled.GetStructArrayFields()[0].GetFields()[0]
			disabledSub.TypeParams = append(disabledSub.TypeParams,
				&commonpb.KeyValuePair{Key: common.EnableAnalyzerKey, Value: "false"},
				&commonpb.KeyValuePair{Key: common.ArrayTextMatchKey, Value: "true"})
			err = newTask(t, disabled, tc.properties).PreExecute(ctx)
			require.ErrorIs(t, err, merr.ErrParameterInvalid)
			require.ErrorContains(t, err, "requires enable_analyzer=true")
		})
	}

	t.Run("public create accepts ArrayTextMatchKey on VarChar child and still rejects StructSubFieldAddedKey", func(t *testing.T) {
		schema := constructCollectionSchemaWithStructArrayField("TestPublicMarker"+funcutil.GenRandomStr(), testStructArrayField, false)
		sub := schema.GetStructArrayFields()[0].GetFields()[0]
		sub.TypeParams = append(sub.TypeParams,
			&commonpb.KeyValuePair{Key: common.EnableAnalyzerKey, Value: "true"},
			&commonpb.KeyValuePair{Key: common.EnableMatchKey, Value: "true"},
			&commonpb.KeyValuePair{Key: common.ArrayTextMatchKey, Value: "true"})
		require.NoError(t, newTask(t, schema, nil).PreExecute(ctx))

		originSchema := constructCollectionSchemaWithStructArrayField("TestPublicOrigin"+funcutil.GenRandomStr(), testStructArrayField, false)
		originSub := originSchema.GetStructArrayFields()[0].GetFields()[0]
		originSub.TypeParams = append(originSub.TypeParams, &commonpb.KeyValuePair{Key: common.StructSubFieldAddedKey, Value: "true"})
		err := newTask(t, originSchema, nil).PreExecute(ctx)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, common.StructSubFieldAddedKey)
	})

	t.Run("legacy enable_match without enable_analyzer allowed under preserve_field_ids", func(t *testing.T) {
		schema := baseSchema()
		sub := schema.GetStructArrayFields()[0].GetFields()[0]
		sub.TypeParams = append(sub.TypeParams, &commonpb.KeyValuePair{Key: common.EnableMatchKey, Value: "true"})
		require.NoError(t, newTask(t, schema, preserve).PreExecute(ctx))
	})
}

// TestCreateCollectionTaskWithStructArrayField tests creating collections with StructArrayField
func TestCreateCollectionTaskWithStructArrayField(t *testing.T) {
	mix := NewMixCoordMock()
	mockCache := NewMockCache(t)
	mockCache.EXPECT().GetDatabaseInfo(mock.Anything, mock.Anything).Return(&databaseInfo{}, nil).Maybe()
	ctx := context.Background()
	shardsNum := common.DefaultShardsNum
	prefix := "TestCreateCollectionTaskWithStructArrayField"
	dbName := ""
	collectionName := prefix + funcutil.GenRandomStr()

	// Enable text matching on the VarChar child before its name is canonicalized.
	schema := constructCollectionSchemaWithStructArrayField(collectionName, testStructArrayField, false)
	text := schema.StructArrayFields[0].Fields[0]
	text.TypeParams = append(text.TypeParams,
		&commonpb.KeyValuePair{Key: common.EnableMatchKey, Value: "true"},
		&commonpb.KeyValuePair{Key: common.EnableAnalyzerKey, Value: "true"})
	marshaledSchema, err := proto.Marshal(schema)
	assert.NoError(t, err)

	task := &CreateCollectionTask{
		Condition: NewTaskCondition(ctx),
		CreateCollectionRequest: &milvuspb.CreateCollectionRequest{
			Base:           nil,
			DbName:         dbName,
			CollectionName: collectionName,
			Schema:         marshaledSchema,
			ShardsNum:      shardsNum,
		},
		ctx:      ctx,
		mixCoord: mix,
		result:   nil,
		schema:   nil,
	}
	task.MetaCache = mockCache

	t.Run("create collection with struct array field", func(t *testing.T) {
		err := task.OnEnqueue()
		assert.NoError(t, err)

		err = task.PreExecute(ctx)
		assert.NoError(t, err)

		// Verify schema contains StructArrayFields
		assert.NotNil(t, task.Schema)
		assert.Len(t, task.schema.StructArrayFields, 1)

		structArrayField := task.schema.StructArrayFields[0]
		assert.Equal(t, testStructArrayField, structArrayField.Name)
		assert.Len(t, structArrayField.Fields, 3)

		// Verify sub-fields in StructArrayField have been transformed to structName[fieldName] format
		subFields := structArrayField.Fields

		// After PreExecute, field names should be transformed to structName[fieldName] format
		// sub_text_array -> testStructArrayField[sub_text_array]
		assert.Equal(t, fmt.Sprintf("%s[sub_text_array]", testStructArrayField), subFields[0].Name)
		assert.Equal(t, schemapb.DataType_Array, subFields[0].DataType)
		assert.Equal(t, schemapb.DataType_VarChar, subFields[0].ElementType)
		assert.False(t, typeutil.IsTextMatchEnabled(subFields[0]), "Proxy validates raw flags; RootCoord stamps admission before committing DDL")

		// sub_int_array -> testStructArrayField[sub_int_array]
		assert.Equal(t, fmt.Sprintf("%s[sub_int_array]", testStructArrayField), subFields[1].Name)
		assert.Equal(t, schemapb.DataType_Array, subFields[1].DataType)
		assert.Equal(t, schemapb.DataType_Int32, subFields[1].ElementType)

		// sub_float_vector_array -> testStructArrayField[sub_float_vector_array]
		assert.Equal(t, fmt.Sprintf("%s[sub_float_vector_array]", testStructArrayField), subFields[2].Name)
		assert.Equal(t, schemapb.DataType_ArrayOfVector, subFields[2].DataType)
		assert.Equal(t, schemapb.DataType_FloatVector, subFields[2].ElementType)

		err = task.Execute(ctx)
		assert.NoError(t, err)
		assert.Equal(t, commonpb.ErrorCode_Success, task.result.ErrorCode)

		err = task.PostExecute(ctx)
		assert.NoError(t, err)
	})

	t.Run("test struct field name transformation with duplicate field names", func(t *testing.T) {
		// Create a schema with multiple structs having the same sub-field names
		schemaWithDuplicateNames := &schemapb.CollectionSchema{
			Name: collectionName + "_duplicate_names",
			Fields: []*schemapb.FieldSchema{
				{
					FieldID:      100,
					Name:         testInt64Field,
					IsPrimaryKey: true,
					DataType:     schemapb.DataType_Int64,
					AutoID:       false,
				},
				{
					FieldID:  101,
					Name:     testFloatVecField,
					DataType: schemapb.DataType_FloatVector,
					TypeParams: []*commonpb.KeyValuePair{
						{
							Key:   common.DimKey,
							Value: strconv.Itoa(testVecDim),
						},
					},
				},
			},
			StructArrayFields: []*schemapb.StructArrayFieldSchema{
				{
					FieldID:     102,
					Name:        "struct1",
					Description: "first struct",
					Fields: []*schemapb.FieldSchema{
						{
							FieldID:     1021,
							Name:        "field_name", // Duplicate name
							DataType:    schemapb.DataType_Array,
							ElementType: schemapb.DataType_Int32,
							TypeParams: []*commonpb.KeyValuePair{
								{
									Key:   common.MaxCapacityKey,
									Value: "100",
								},
							},
						},
						{
							FieldID:     1022,
							Name:        "common_field", // Another duplicate name
							DataType:    schemapb.DataType_Array,
							ElementType: schemapb.DataType_VarChar,
							TypeParams: []*commonpb.KeyValuePair{
								{
									Key:   common.MaxLengthKey,
									Value: "100",
								},
								{
									Key:   common.MaxCapacityKey,
									Value: "100",
								},
							},
						},
					},
				},
				{
					FieldID:     103,
					Name:        "struct2",
					Description: "second struct",
					Fields: []*schemapb.FieldSchema{
						{
							FieldID:     1031,
							Name:        "field_name", // Same name as struct1's field
							DataType:    schemapb.DataType_Array,
							ElementType: schemapb.DataType_Float,
							TypeParams: []*commonpb.KeyValuePair{
								{
									Key:   common.MaxCapacityKey,
									Value: "100",
								},
							},
						},
						{
							FieldID:     1032,
							Name:        "common_field", // Same name as struct1's field
							DataType:    schemapb.DataType_Array,
							ElementType: schemapb.DataType_Bool,
							TypeParams: []*commonpb.KeyValuePair{
								{
									Key:   common.MaxCapacityKey,
									Value: "100",
								},
							},
						},
					},
				},
			},
		}

		marshaledDuplicateSchema, err := proto.Marshal(schemaWithDuplicateNames)
		assert.NoError(t, err)

		duplicateTask := &CreateCollectionTask{
			Condition: NewTaskCondition(ctx),
			CreateCollectionRequest: &milvuspb.CreateCollectionRequest{
				Base:           nil,
				DbName:         dbName,
				CollectionName: collectionName + "_duplicate_names",
				Schema:         marshaledDuplicateSchema,
				ShardsNum:      shardsNum,
			},
			ctx:      ctx,
			mixCoord: mix,
			result:   nil,
			schema:   nil,
		}

		err = duplicateTask.OnEnqueue()
		assert.NoError(t, err)

		// PreExecute should succeed and transform the field names
		err = duplicateTask.PreExecute(ctx)
		assert.NoError(t, err)

		// Verify that field names have been transformed to avoid conflicts
		assert.NotNil(t, duplicateTask.schema)
		assert.Len(t, duplicateTask.schema.StructArrayFields, 2)

		// Check struct1's fields
		struct1 := duplicateTask.schema.StructArrayFields[0]
		assert.Equal(t, "struct1", struct1.Name)
		assert.Equal(t, "struct1[field_name]", struct1.Fields[0].Name)
		assert.Equal(t, "struct1[common_field]", struct1.Fields[1].Name)

		// Check struct2's fields
		struct2 := duplicateTask.schema.StructArrayFields[1]
		assert.Equal(t, "struct2", struct2.Name)
		assert.Equal(t, "struct2[field_name]", struct2.Fields[0].Name)
		assert.Equal(t, "struct2[common_field]", struct2.Fields[1].Name)

		// Verify that despite having the same original names, the transformed names are unique
		allFieldNames := make(map[string]bool)
		for _, structField := range duplicateTask.schema.StructArrayFields {
			for _, field := range structField.Fields {
				// Each transformed name should be unique
				assert.False(t, allFieldNames[field.Name], "Duplicate field name found: %s", field.Name)
				allFieldNames[field.Name] = true
			}
		}
	})

	t.Run("validate struct array field constraints", func(t *testing.T) {
		// Test invalid sub-field in StructArrayField
		invalidSchema := constructCollectionSchemaWithStructArrayField(collectionName+"_invalid", testStructArrayField, false)

		// Add an invalid sub-field (nested array)
		invalidSubField := &schemapb.FieldSchema{
			FieldID:     1024,
			Name:        "invalid_nested_array",
			DataType:    schemapb.DataType_Array,
			ElementType: schemapb.DataType_Array, // This should be invalid - nested arrays
		}
		invalidSchema.StructArrayFields[0].Fields = append(invalidSchema.StructArrayFields[0].Fields, invalidSubField)

		invalidMarshaledSchema, err := proto.Marshal(invalidSchema)
		assert.NoError(t, err)

		invalidTask := &CreateCollectionTask{
			Condition: NewTaskCondition(ctx),
			CreateCollectionRequest: &milvuspb.CreateCollectionRequest{
				Base:           nil,
				DbName:         dbName,
				CollectionName: collectionName + "_invalid",
				Schema:         invalidMarshaledSchema,
				ShardsNum:      shardsNum,
			},
			ctx:      ctx,
			mixCoord: mix,
			result:   nil,
			schema:   nil,
		}

		err = invalidTask.OnEnqueue()
		assert.NoError(t, err)

		err = invalidTask.PreExecute(ctx)
		assert.Error(t, err) // Should fail due to nested array validation
	})
}

// TestDescribeCollectionTaskWithStructArrayField tests describing collections with StructArrayField
func TestDescribeCollectionTaskWithStructArrayField(t *testing.T) {
	mix := NewMixCoordMock()
	ctx := context.Background()
	prefix := "TestDescribeCollectionTaskWithStructArrayField"
	collectionName := prefix + funcutil.GenRandomStr()

	// Create collection with StructArrayField first
	schema := constructCollectionSchemaWithStructArrayField(collectionName, testStructArrayField, true)
	marshaledSchema, err := proto.Marshal(schema)
	assert.NoError(t, err)

	createTask := &CreateCollectionTask{
		Condition: NewTaskCondition(ctx),
		CreateCollectionRequest: &milvuspb.CreateCollectionRequest{
			CollectionName: collectionName,
			Schema:         marshaledSchema,
		},
		ctx:      ctx,
		mixCoord: mix,
	}

	err = createTask.OnEnqueue()
	assert.NoError(t, err)
	err = createTask.PreExecute(ctx)
	assert.NoError(t, err)
	err = createTask.Execute(ctx)
	assert.NoError(t, err)

	// Now test describe collection
	describeTask := &DescribeCollectionTask{
		Condition: NewTaskCondition(ctx),
		DescribeCollectionRequest: &milvuspb.DescribeCollectionRequest{
			CollectionName: collectionName,
		},
		ctx:      ctx,
		mixCoord: mix,
	}

	t.Run("describe collection with struct array field", func(t *testing.T) {
		err := describeTask.PreExecute(ctx)
		assert.NoError(t, err)

		err = describeTask.Execute(ctx)
		assert.NoError(t, err)
		assert.NotNil(t, describeTask.result)
		assert.Equal(t, commonpb.ErrorCode_Success, describeTask.result.Status.ErrorCode)

		// Verify StructArrayFields are returned in describe response
		resultSchema := describeTask.result.Schema
		assert.NotNil(t, resultSchema)
		assert.Len(t, resultSchema.StructArrayFields, 1)

		structArrayField := resultSchema.StructArrayFields[0]
		assert.Equal(t, testStructArrayField, structArrayField.Name)
		assert.Len(t, structArrayField.Fields, 3)

		err = describeTask.PostExecute(ctx)
		assert.NoError(t, err)
	})
}

func TestAlterCollection_AllowInsertAutoID_AutoIDFalse(t *testing.T) {
	metacache.MockPublishedSchemaForTest(t)
	qc := NewMixCoordMock()
	cache, err := initMetaCache(context.Background(), qc)
	assert.NoError(t, err)
	ctx := context.Background()
	collectionName := "test_alter_allow_insert_autoid_autoid_false"

	schema := constructCollectionSchemaWithStructArrayField(collectionName, testStructArrayField, false)
	schemaBytes, err := proto.Marshal(schema)
	assert.NoError(t, err)

	createColReq := &milvuspb.CreateCollectionRequest{
		Base: &commonpb.MsgBase{
			MsgType:   commonpb.MsgType_CreateCollection,
			MsgID:     200,
			Timestamp: 200,
		},
		DbName:         dbName,
		CollectionName: collectionName,
		Schema:         schemaBytes,
		ShardsNum:      1,
	}
	qc.CreateCollection(ctx, createColReq)

	task := &AlterCollectionTask{
		baseTask: baseTask{MetaCache: cache},
		AlterCollectionRequest: &milvuspb.AlterCollectionRequest{
			Base:           &commonpb.MsgBase{},
			CollectionName: collectionName,
			Properties: []*commonpb.KeyValuePair{
				{Key: common.AllowInsertAutoIDKey, Value: "true"},
			},
		},
		mixCoord: qc,
	}

	err = task.PreExecute(ctx)
	assert.Error(t, err)
	assert.Equal(t, merr.Code(merr.ErrParameterInvalid), merr.Code(err))
}

func TestValidateCollectionTTL(t *testing.T) {
	cases := []struct {
		name      string
		value     string
		hasTTL    bool
		expectErr bool
	}{
		{"at_min_boundary", "-1", true, false},         // val <= -1
		{"out_of_lower_boundary", "-2", true, true},    // val < -1
		{"exceed_max", "3155760001", true, true},       // val > MaxTTLSeconds
		{"at_max_boundary", "3155760000", true, false}, // val == MaxTTLSeconds
		{"valid_value", "3600", true, false},
		{"min_valid", "1", true, false},
		{"invalid_format", "abc", true, true},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			hasTTL, err := validateCollectionTTL([]*commonpb.KeyValuePair{{Key: common.CollectionTTLConfigKey, Value: c.value}})
			assert.Equal(t, c.hasTTL, hasTTL)
			if c.expectErr {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestHasWarmupProp(t *testing.T) {
	t.Run("has generic warmup key", func(t *testing.T) {
		props := []*commonpb.KeyValuePair{
			{Key: common.WarmupKey, Value: common.WarmupSync},
		}
		assert.True(t, hasWarmupProp(props...))
	})

	t.Run("has scalar field warmup key", func(t *testing.T) {
		props := []*commonpb.KeyValuePair{
			{Key: common.WarmupScalarFieldKey, Value: common.WarmupDisable},
		}
		assert.True(t, hasWarmupProp(props...))
	})

	t.Run("has scalar index warmup key", func(t *testing.T) {
		props := []*commonpb.KeyValuePair{
			{Key: common.WarmupScalarIndexKey, Value: common.WarmupSync},
		}
		assert.True(t, hasWarmupProp(props...))
	})

	t.Run("has vector field warmup key", func(t *testing.T) {
		props := []*commonpb.KeyValuePair{
			{Key: common.WarmupVectorFieldKey, Value: common.WarmupDisable},
		}
		assert.True(t, hasWarmupProp(props...))
	})

	t.Run("has vector index warmup key", func(t *testing.T) {
		props := []*commonpb.KeyValuePair{
			{Key: common.WarmupVectorIndexKey, Value: common.WarmupSync},
		}
		assert.True(t, hasWarmupProp(props...))
	})

	t.Run("no warmup key", func(t *testing.T) {
		props := []*commonpb.KeyValuePair{
			{Key: "other_key", Value: "other_value"},
		}
		assert.False(t, hasWarmupProp(props...))
	})

	t.Run("empty props", func(t *testing.T) {
		assert.False(t, hasWarmupProp())
	})
}

func TestHasEvictableProp(t *testing.T) {
	t.Run("has field-level evictable key", func(t *testing.T) {
		props := []*commonpb.KeyValuePair{{Key: common.EvictableKey, Value: "false"}}
		assert.True(t, hasEvictableProp(props...))
	})

	t.Run("has collection evictable keys", func(t *testing.T) {
		assert.True(t, hasEvictableProp(&commonpb.KeyValuePair{Key: common.EvictableScalarFieldKey, Value: "false"}))
		assert.True(t, hasEvictableProp(&commonpb.KeyValuePair{Key: common.EvictableScalarIndexKey, Value: "false"}))
		assert.True(t, hasEvictableProp(&commonpb.KeyValuePair{Key: common.EvictableVectorFieldKey, Value: "false"}))
		assert.True(t, hasEvictableProp(&commonpb.KeyValuePair{Key: common.EvictableVectorIndexKey, Value: "false"}))
	})

	t.Run("no evictable key", func(t *testing.T) {
		assert.False(t, hasEvictableProp(&commonpb.KeyValuePair{Key: "other_key", Value: "other_value"}))
		assert.False(t, hasEvictableProp())
	})
}

func TestHasPropInDeletekeys(t *testing.T) {
	t.Run("has mmap key", func(t *testing.T) {
		keys := []string{common.MmapEnabledKey}
		assert.Equal(t, common.MmapEnabledKey, hasPropInDeletekeys(keys))
	})

	t.Run("has generic warmup key", func(t *testing.T) {
		keys := []string{common.WarmupKey}
		assert.Equal(t, common.WarmupKey, hasPropInDeletekeys(keys))
	})

	t.Run("has granular warmup keys", func(t *testing.T) {
		assert.Equal(t, common.WarmupScalarFieldKey, hasPropInDeletekeys([]string{common.WarmupScalarFieldKey}))
		assert.Equal(t, common.WarmupScalarIndexKey, hasPropInDeletekeys([]string{common.WarmupScalarIndexKey}))
		assert.Equal(t, common.WarmupVectorFieldKey, hasPropInDeletekeys([]string{common.WarmupVectorFieldKey}))
		assert.Equal(t, common.WarmupVectorIndexKey, hasPropInDeletekeys([]string{common.WarmupVectorIndexKey}))
	})

	t.Run("has evictable keys", func(t *testing.T) {
		assert.Equal(t, common.EvictableKey, hasPropInDeletekeys([]string{common.EvictableKey}))
		assert.Equal(t, common.EvictableScalarFieldKey, hasPropInDeletekeys([]string{common.EvictableScalarFieldKey}))
		assert.Equal(t, common.EvictableScalarIndexKey, hasPropInDeletekeys([]string{common.EvictableScalarIndexKey}))
		assert.Equal(t, common.EvictableVectorFieldKey, hasPropInDeletekeys([]string{common.EvictableVectorFieldKey}))
		assert.Equal(t, common.EvictableVectorIndexKey, hasPropInDeletekeys([]string{common.EvictableVectorIndexKey}))
	})

	t.Run("no special key", func(t *testing.T) {
		keys := []string{"other_key"}
		assert.Equal(t, "", hasPropInDeletekeys(keys))
	})

	t.Run("empty keys", func(t *testing.T) {
		assert.Equal(t, "", hasPropInDeletekeys([]string{}))
	})
}

func TestValidateAddFieldRequest(t *testing.T) {
	// Build a base schema with one int64 PK and one float vector field.
	baseSchema := func() *schemapb.CollectionSchema {
		return &schemapb.CollectionSchema{
			Name: "test_coll",
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{
					FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector,
					TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "128"}},
				},
			},
		}
	}

	t.Run("happy path", func(t *testing.T) {
		schema := baseSchema()
		newField := &schemapb.FieldSchema{
			Name:     "new_field",
			DataType: schemapb.DataType_Int64,
			Nullable: true,
		}
		err := validateAddFieldRequest(schema, newField)
		assert.NoError(t, err)
	})

	t.Run("scalar field on a collection without vector field", func(t *testing.T) {
		schema := baseSchema()
		schema.Fields = schema.Fields[:1]
		newField := &schemapb.FieldSchema{
			Name:     "new_field",
			DataType: schemapb.DataType_Int64,
			Nullable: true,
		}
		err := validateAddFieldRequest(schema, newField)
		assert.NoError(t, err)
	})

	t.Run("vector field on a collection without vector field", func(t *testing.T) {
		schema := baseSchema()
		schema.Fields = schema.Fields[:1]
		newField := &schemapb.FieldSchema{
			Name:       "vec",
			DataType:   schemapb.DataType_FloatVector,
			Nullable:   true,
			TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "8"}},
		}
		// A collection without a vector field may gain one.
		assert.NoError(t, validateAddFieldRequest(schema, newField))
	})

	t.Run("rejects invalid evictable value", func(t *testing.T) {
		schema := baseSchema()
		newField := &schemapb.FieldSchema{
			Name:       "new_field",
			DataType:   schemapb.DataType_Int64,
			Nullable:   true,
			TypeParams: []*commonpb.KeyValuePair{{Key: common.EvictableKey, Value: "not-bool"}},
		}
		err := ValidateField(newField, schema)
		require.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "invalid evictable value for field new_field")
	})

	t.Run("rejects collection-level evictable key", func(t *testing.T) {
		schema := baseSchema()
		newField := &schemapb.FieldSchema{
			Name:       "new_field",
			DataType:   schemapb.DataType_Int64,
			Nullable:   true,
			TypeParams: []*commonpb.KeyValuePair{{Key: common.EvictableScalarFieldKey, Value: "false"}},
		}
		err := ValidateField(newField, schema)
		require.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "only allowed at collection level")
	})

	t.Run("text field requires storage v3", func(t *testing.T) {
		paramtable.Get().Save(paramtable.Get().CommonCfg.UseLoonFFI.Key, "false")
		t.Cleanup(func() {
			paramtable.Get().Reset(paramtable.Get().CommonCfg.UseLoonFFI.Key)
		})
		schema := baseSchema()
		newField := &schemapb.FieldSchema{
			Name:     "text_field",
			DataType: schemapb.DataType_Text,
			Nullable: true,
		}
		err := validateAddFieldRequest(schema, newField)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "TEXT field requires StorageV3")
	})

	t.Run("text field allowed with storage v3", func(t *testing.T) {
		paramtable.Get().Save(paramtable.Get().CommonCfg.UseLoonFFI.Key, "true")
		t.Cleanup(func() {
			paramtable.Get().Reset(paramtable.Get().CommonCfg.UseLoonFFI.Key)
		})
		schema := baseSchema()
		newField := &schemapb.FieldSchema{
			Name:     "text_field",
			DataType: schemapb.DataType_Text,
			Nullable: true,
		}
		err := validateAddFieldRequest(schema, newField)
		assert.NoError(t, err)
	})

	t.Run("text add field does not support default value", func(t *testing.T) {
		paramtable.Get().Save(paramtable.Get().CommonCfg.UseLoonFFI.Key, "true")
		t.Cleanup(func() {
			paramtable.Get().Reset(paramtable.Get().CommonCfg.UseLoonFFI.Key)
		})
		schema := baseSchema()
		newField := &schemapb.FieldSchema{
			Name:     "text_field",
			DataType: schemapb.DataType_Text,
			Nullable: true,
			DefaultValue: &schemapb.ValueField{
				Data: &schemapb.ValueField_StringData{StringData: "default text"},
			},
		}
		err := validateAddFieldRequest(schema, newField)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "default value is not supported when adding TEXT field")
	})

	t.Run("field count exceeds MaxFieldNum", func(t *testing.T) {
		schema := baseSchema()
		// Build exactly MaxFieldNum fields so that the check triggers.
		maxFieldNum := paramtable.Get().ProxyCfg.MaxFieldNum.GetAsInt()
		for i := len(schema.Fields); i < maxFieldNum; i++ {
			schema.Fields = append(schema.Fields, &schemapb.FieldSchema{
				FieldID:  int64(200 + i),
				Name:     fmt.Sprintf("field_%d", i),
				DataType: schemapb.DataType_Int64,
			})
		}
		newField := &schemapb.FieldSchema{
			Name:     "overflow_field",
			DataType: schemapb.DataType_Int64,
		}
		err := validateAddFieldRequest(schema, newField)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	})

	t.Run("duplicate field name", func(t *testing.T) {
		schema := baseSchema()
		newField := &schemapb.FieldSchema{
			Name:     "vec", // already exists
			DataType: schemapb.DataType_Int64,
		}
		err := validateAddFieldRequest(schema, newField)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	})

	t.Run("invalid DataType_None", func(t *testing.T) {
		schema := baseSchema()
		newField := &schemapb.FieldSchema{
			Name:     "invalid_type_field",
			DataType: schemapb.DataType_None,
		}
		err := validateAddFieldRequest(schema, newField)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	})

	t.Run("nested array", func(t *testing.T) {
		schema := baseSchema()
		newField := &schemapb.FieldSchema{
			Name:        "nested_array",
			DataType:    schemapb.DataType_Array,
			ElementType: schemapb.DataType_Array,
			Nullable:    true,
			TypeParams:  []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "32"}},
			TypeSchema: &schemapb.TypeSchema{
				TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "32"}},
				Kind: &schemapb.TypeSchema_ArrayElement{
					ArrayElement: &schemapb.TypeSchema{
						TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "16"}},
						Kind: &schemapb.TypeSchema_ArrayElement{
							ArrayElement: &schemapb.TypeSchema{
								Kind: &schemapb.TypeSchema_LeafType{LeafType: schemapb.DataType_Int64},
							},
						},
					},
				},
			},
		}
		require.NoError(t, validateAddFieldRequest(schema, newField))
	})

	t.Run("external field mapping", func(t *testing.T) {
		schema := baseSchema()
		newField := &schemapb.FieldSchema{
			Name:          "external_field",
			DataType:      schemapb.DataType_Int64,
			ExternalField: "remote_field",
		}
		err := validateAddFieldRequest(schema, newField)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "does not support external field mapping")
	})

	t.Run("external collection requires external field mapping", func(t *testing.T) {
		schema := baseSchema()
		for _, field := range schema.GetFields() {
			field.ExternalField = field.GetName()
		}
		newField := &schemapb.FieldSchema{
			Name:     "score",
			DataType: schemapb.DataType_Double,
			Nullable: true,
		}
		err := validateAddFieldRequest(schema, newField)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.Contains(t, err.Error(), "requires external_field mapping")
	})

	t.Run("external collection allows external field mapping", func(t *testing.T) {
		schema := baseSchema()
		for _, field := range schema.GetFields() {
			field.ExternalField = field.GetName()
		}
		newField := &schemapb.FieldSchema{
			Name:          "score",
			DataType:      schemapb.DataType_Double,
			Nullable:      true,
			ExternalField: "score",
		}
		err := validateAddFieldRequest(schema, newField)
		assert.NoError(t, err)
	})

	t.Run("external collection allows precomputed sparse field", func(t *testing.T) {
		schema := baseSchema()
		for _, field := range schema.GetFields() {
			field.ExternalField = field.GetName()
		}
		newField := &schemapb.FieldSchema{
			Name:          "sparse",
			DataType:      schemapb.DataType_SparseFloatVector,
			ExternalField: "sparse",
		}
		err := validateAddFieldRequest(schema, newField)
		assert.NoError(t, err)
	})

	t.Run("external collection rejects duplicate external field mapping", func(t *testing.T) {
		schema := baseSchema()
		for _, field := range schema.GetFields() {
			field.ExternalField = field.GetName()
		}
		newField := &schemapb.FieldSchema{
			Name:          "score",
			DataType:      schemapb.DataType_Double,
			Nullable:      true,
			ExternalField: "vec",
		}
		err := validateAddFieldRequest(schema, newField)
		if assert.Error(t, err) {
			assert.ErrorIs(t, err, merr.ErrParameterInvalid)
			assert.Contains(t, err.Error(), "external_field \"vec\" is mapped by multiple fields")
		}
	})

	t.Run("system field name RowID", func(t *testing.T) {
		schema := baseSchema()
		newField := &schemapb.FieldSchema{
			Name:     "RowID",
			DataType: schemapb.DataType_Int64,
		}
		err := validateAddFieldRequest(schema, newField)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	})

	t.Run("is_primary_key = true", func(t *testing.T) {
		schema := baseSchema()
		newField := &schemapb.FieldSchema{
			Name:         "new_pk",
			DataType:     schemapb.DataType_Int64,
			IsPrimaryKey: true,
		}
		err := validateAddFieldRequest(schema, newField)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	})

	t.Run("auto_id = true", func(t *testing.T) {
		schema := baseSchema()
		newField := &schemapb.FieldSchema{
			Name:     "auto_field",
			DataType: schemapb.DataType_Int64,
			AutoID:   true,
		}
		err := validateAddFieldRequest(schema, newField)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	})

	t.Run("is_partition_key = true", func(t *testing.T) {
		schema := baseSchema()
		newField := &schemapb.FieldSchema{
			Name:           "part_key",
			DataType:       schemapb.DataType_Int64,
			IsPartitionKey: true,
		}
		err := validateAddFieldRequest(schema, newField)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	})

	t.Run("timestamptz clustering key", func(t *testing.T) {
		schema := baseSchema()
		newField := &schemapb.FieldSchema{
			Name:            "event_time",
			DataType:        schemapb.DataType_Timestamptz,
			Nullable:        true,
			IsClusteringKey: true,
		}
		err := validateAddFieldRequest(schema, newField)
		assert.NoError(t, err)
	})

	t.Run("clustering key when schema already has one", func(t *testing.T) {
		schema := baseSchema()
		// Mark an existing field as clustering key.
		schema.Fields[0].IsClusteringKey = true
		newField := &schemapb.FieldSchema{
			Name:            "new_cluster",
			DataType:        schemapb.DataType_Int64,
			IsClusteringKey: true,
		}
		err := validateAddFieldRequest(schema, newField)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	})

	t.Run("timestamptz clustering key when schema already has one", func(t *testing.T) {
		schema := baseSchema()
		schema.Fields[0].IsClusteringKey = true
		newField := &schemapb.FieldSchema{
			Name:            "event_time",
			DataType:        schemapb.DataType_Timestamptz,
			Nullable:        true,
			IsClusteringKey: true,
		}
		err := validateAddFieldRequest(schema, newField)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		// Rejected for the second key, not for the type.
		assert.ErrorContains(t, err, "already has another clustering key")
	})

	t.Run("vector type with max vector fields exceeded", func(t *testing.T) {
		schema := baseSchema()
		// Fill up vector fields to MaxVectorFieldNum.
		maxVecFieldNum := paramtable.Get().ProxyCfg.MaxVectorFieldNum.GetAsInt()
		// schema already has one FloatVector; add more to reach the limit.
		for i := 1; i < maxVecFieldNum; i++ {
			schema.Fields = append(schema.Fields, &schemapb.FieldSchema{
				FieldID:  int64(300 + i),
				Name:     fmt.Sprintf("vec_%d", i),
				DataType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{
					{Key: "dim", Value: "128"},
				},
			})
		}
		newVecField := &schemapb.FieldSchema{
			Name:     "extra_vec",
			DataType: schemapb.DataType_FloatVector,
			TypeParams: []*commonpb.KeyValuePair{
				{Key: "dim", Value: "128"},
			},
		}
		err := validateAddFieldRequest(schema, newVecField)
		assert.Error(t, err)
	})
}

func TestAlterCollectionSchemaTask(t *testing.T) {
	// Add-function cases require StorageV3 + schema-bump/storage-version compaction enabled
	// (validateAddFunctionRequiresStorageV3). storageVersion.enabled defaults true;
	// bumpSchemaVersion.enabled defaults false, so it must be set explicitly.
	paramtable.Get().Save(paramtable.Get().CommonCfg.UseLoonFFI.Key, "true")
	paramtable.Get().Save(paramtable.Get().DataCoordCfg.BumpSchemaVersionCompactionEnabled.Key, "true")
	defer paramtable.Get().Reset(paramtable.Get().CommonCfg.UseLoonFFI.Key)
	defer paramtable.Get().Reset(paramtable.Get().DataCoordCfg.BumpSchemaVersionCompactionEnabled.Key)
	rc := NewMixCoordMock()
	ctx := context.Background()
	prefix := "TestAlterCollectionSchemaTask"
	dbName := ""
	collectionName := prefix + funcutil.GenRandomStr()
	collectionID := int64(1)

	rc.collName2ID[collectionName] = collectionID
	rc.collID2Meta[collectionID] = collectionMeta{
		name: collectionName,
		id:   collectionID,
		schema: &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, DataType: schemapb.DataType_Int64, AutoID: true, Name: "ID", IsPrimaryKey: true},
				{
					FieldID: 101, DataType: schemapb.DataType_VarChar, Name: "text",
					TypeParams: []*commonpb.KeyValuePair{
						{Key: "max_length", Value: "65535"},
					},
				},
				{FieldID: 102, DataType: schemapb.DataType_FloatVector, Name: "vec", TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "8"}}},
			},
		},
	}

	// oldSchema matches the collection: has a varchar field "text" used as BM25 input,
	// and a vector field, since a collection created without one cannot gain a
	// vector-output function.
	oldSchema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, DataType: schemapb.DataType_Int64, AutoID: true, Name: "ID", IsPrimaryKey: true},
			{
				FieldID: 101, DataType: schemapb.DataType_VarChar, Name: "text",
				TypeParams: []*commonpb.KeyValuePair{
					{Key: "max_length", Value: "65535"},
					{Key: "enable_analyzer", Value: "true"},
				},
			},
			{FieldID: 102, DataType: schemapb.DataType_FloatVector, Name: "vec", TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "8"}}},
		},
	}

	// sparseOutputField is the output field for the BM25 function.
	sparseOutputField := &schemapb.FieldSchema{
		Name:     "sparse_bm25",
		DataType: schemapb.DataType_SparseFloatVector,
	}

	// BM25 function schema: input "text", output "sparse_bm25".
	functionSchema := &schemapb.FunctionSchema{
		Name:             "bm25_func",
		Type:             schemapb.FunctionType_BM25,
		InputFieldNames:  []string{"text"},
		OutputFieldNames: []string{"sparse_bm25"},
	}
	functionOnlyOldSchema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
	functionOnlyOldSchema.Fields = append(functionOnlyOldSchema.Fields, &schemapb.FieldSchema{
		FieldID:  102,
		Name:     "existing_minhash_output",
		DataType: schemapb.DataType_BinaryVector,
		TypeParams: []*commonpb.KeyValuePair{
			{Key: common.DimKey, Value: "4096"},
		},
	})
	minHashFunctionOnlySchema := &schemapb.FunctionSchema{
		Name:             "minhash_existing_func",
		Type:             schemapb.FunctionType_MinHash,
		InputFieldNames:  []string{"text"},
		OutputFieldNames: []string{"existing_minhash_output"},
		Params: []*commonpb.KeyValuePair{
			{Key: "num_hashes", Value: "128"},
			{Key: "shingle_size", Value: "3"},
			{Key: "hash_function", Value: "xxhash64"},
			{Key: "seed", Value: "42"},
		},
	}

	buildValidRequest := func() *milvuspb.AlterCollectionSchemaRequest {
		return &milvuspb.AlterCollectionSchemaRequest{
			DbName:         dbName,
			CollectionName: collectionName,
			Action: &milvuspb.AlterCollectionSchemaRequest_Action{
				Op: &milvuspb.AlterCollectionSchemaRequest_Action_AddRequest{
					AddRequest: &milvuspb.AlterCollectionSchemaRequest_AddRequest{
						FieldInfos: []*milvuspb.AlterCollectionSchemaRequest_FieldInfo{
							{
								FieldSchema: proto.Clone(sparseOutputField).(*schemapb.FieldSchema),
								ExtraParams: []*commonpb.KeyValuePair{
									{Key: common.IndexTypeKey, Value: "SPARSE_INVERTED_INDEX"},
									{Key: common.MetricTypeKey, Value: "BM25"},
								},
							},
						},
						FuncSchema: []*schemapb.FunctionSchema{proto.Clone(functionSchema).(*schemapb.FunctionSchema)},
					},
				},
			},
		}
	}
	buildValidMinHashRequest := func() *milvuspb.AlterCollectionSchemaRequest {
		req := buildValidRequest()
		addRequest := req.GetAction().GetAddRequest()
		addRequest.FieldInfos[0].FieldSchema = &schemapb.FieldSchema{
			Name:     "binary_minhash",
			DataType: schemapb.DataType_BinaryVector,
			TypeParams: []*commonpb.KeyValuePair{
				{Key: common.DimKey, Value: "4096"},
			},
		}
		addRequest.FieldInfos[0].ExtraParams = []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: "MINHASH_LSH"},
			{Key: common.MetricTypeKey, Value: "MHJACCARD"},
		}
		functionSchema := proto.Clone(addRequest.GetFuncSchema()[0]).(*schemapb.FunctionSchema)
		functionSchema.Name = "minhash_func"
		functionSchema.Type = schemapb.FunctionType_MinHash
		functionSchema.OutputFieldNames = []string{"binary_minhash"}
		functionSchema.Params = []*commonpb.KeyValuePair{
			{Key: "num_hashes", Value: "128"},
			{Key: "shingle_size", Value: "3"},
			{Key: "hash_function", Value: "xxhash64"},
			{Key: "seed", Value: "42"},
		}
		addRequest.FuncSchema = []*schemapb.FunctionSchema{functionSchema}
		return req
	}

	buildAddFieldRequest := func(fieldName string, nullable bool, doBackfill bool) *milvuspb.AlterCollectionSchemaRequest {
		return &milvuspb.AlterCollectionSchemaRequest{
			DbName:         dbName,
			CollectionName: collectionName,
			Action: &milvuspb.AlterCollectionSchemaRequest_Action{
				Op: &milvuspb.AlterCollectionSchemaRequest_Action_AddRequest{
					AddRequest: &milvuspb.AlterCollectionSchemaRequest_AddRequest{
						FieldInfos: []*milvuspb.AlterCollectionSchemaRequest_FieldInfo{
							{FieldSchema: &schemapb.FieldSchema{
								Name:     fieldName,
								DataType: schemapb.DataType_VarChar,
								Nullable: nullable,
								TypeParams: []*commonpb.KeyValuePair{
									{Key: common.MaxLengthKey, Value: "128"},
								},
							}},
						},
						DoPhysicalBackfill: doBackfill,
					},
				},
			},
		}
	}

	buildAddFunctionRequest := func(functionSchema *schemapb.FunctionSchema) *milvuspb.AlterCollectionSchemaRequest {
		return &milvuspb.AlterCollectionSchemaRequest{
			DbName:         dbName,
			CollectionName: collectionName,
			Action: &milvuspb.AlterCollectionSchemaRequest_Action{
				Op: &milvuspb.AlterCollectionSchemaRequest_Action_AddRequest{
					AddRequest: &milvuspb.AlterCollectionSchemaRequest_AddRequest{
						FuncSchema: []*schemapb.FunctionSchema{functionSchema},
					},
				},
			},
		}
	}

	buildTask := func(req *milvuspb.AlterCollectionSchemaRequest, schema *schemapb.CollectionSchema) *AlterCollectionSchemaTask {
		return &AlterCollectionSchemaTask{
			Condition:                     NewTaskCondition(ctx),
			AlterCollectionSchemaRequest:  req,
			AlterCollectionSchemaResponse: nil,
			ctx:                           ctx,
			mixCoord:                      rc,
			oldSchema:                     schema,
		}
	}

	t.Run("OnEnqueue", func(t *testing.T) {
		task := buildTask(buildValidRequest(), oldSchema)
		err := task.OnEnqueue()
		assert.NoError(t, err)
		assert.Equal(t, commonpb.MsgType_AlterCollectionSchema, task.Type())
	})

	t.Run("ctx", func(t *testing.T) {
		task := buildTask(buildValidRequest(), oldSchema)
		assert.NotNil(t, task.TraceCtx())
	})

	t.Run("id", func(t *testing.T) {
		task := buildTask(buildValidRequest(), oldSchema)
		_ = task.OnEnqueue()
		id := UniqueID(uniquegenerator.GetUniqueIntGeneratorIns().GetInt())
		task.SetID(id)
		assert.Equal(t, id, task.ID())
	})

	t.Run("name", func(t *testing.T) {
		task := buildTask(buildValidRequest(), oldSchema)
		assert.Equal(t, AlterCollectionSchemaTaskName, task.Name())
	})

	t.Run("ts", func(t *testing.T) {
		task := buildTask(buildValidRequest(), oldSchema)
		_ = task.OnEnqueue()
		ts := Timestamp(time.Now().UnixNano())
		task.SetTs(ts)
		assert.Equal(t, ts, task.BeginTs())
		assert.Equal(t, ts, task.EndTs())
	})

	t.Run("PostExecute", func(t *testing.T) {
		task := buildTask(buildValidRequest(), oldSchema)
		assert.NoError(t, task.PostExecute(ctx))
	})

	t.Run("PreExecute nil oldSchema", func(t *testing.T) {
		task := buildTask(buildValidRequest(), nil)
		err := task.PreExecute(ctx)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	})

	t.Run("PreExecute nil action", func(t *testing.T) {
		req := &milvuspb.AlterCollectionSchemaRequest{
			DbName:         dbName,
			CollectionName: collectionName,
			Action:         nil,
		}
		task := buildTask(req, oldSchema)
		err := task.PreExecute(ctx)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	})

	t.Run("PreExecute nil addRequest", func(t *testing.T) {
		// Action is set but Op is not AddRequest (use nil oneof).
		req := &milvuspb.AlterCollectionSchemaRequest{
			DbName:         dbName,
			CollectionName: collectionName,
			Action:         &milvuspb.AlterCollectionSchemaRequest_Action{
				// Op is nil — GetAddRequest() returns nil.
			},
		}
		task := buildTask(req, oldSchema)
		err := task.PreExecute(ctx)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	})

	t.Run("PreExecute add field without funcSchema", func(t *testing.T) {
		task := buildTask(buildAddFieldRequest("extra_text", true, false), oldSchema)
		err := task.PreExecute(ctx)
		assert.NoError(t, err)
	})

	t.Run("PreExecute add field without funcSchema ignores physical backfill flag", func(t *testing.T) {
		task := buildTask(buildAddFieldRequest("extra_text_backfill", true, true), oldSchema)
		err := task.PreExecute(ctx)
		assert.NoError(t, err)
	})

	t.Run("PreExecute add field without funcSchema requires nullable field", func(t *testing.T) {
		task := buildTask(buildAddFieldRequest("extra_text_not_nullable", false, false), oldSchema)
		err := task.PreExecute(ctx)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.ErrorContains(t, err, "added field must be nullable")
	})

	t.Run("PreExecute rejects duplicated add field name", func(t *testing.T) {
		task := buildTask(buildAddFieldRequest("text", true, false), oldSchema)
		err := task.PreExecute(ctx)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.ErrorContains(t, err, "duplicated field name")
	})

	t.Run("PreExecute rejects invalid add field name", func(t *testing.T) {
		task := buildTask(buildAddFieldRequest("invalid field name", true, false), oldSchema)
		err := task.PreExecute(ctx)
		assert.Error(t, err)
		assert.ErrorContains(t, err, "Invalid field name")
	})

	t.Run("PreExecute multiple funcSchemas", func(t *testing.T) {
		req := &milvuspb.AlterCollectionSchemaRequest{
			DbName:         dbName,
			CollectionName: collectionName,
			Action: &milvuspb.AlterCollectionSchemaRequest_Action{
				Op: &milvuspb.AlterCollectionSchemaRequest_Action_AddRequest{
					AddRequest: &milvuspb.AlterCollectionSchemaRequest_AddRequest{
						FieldInfos: []*milvuspb.AlterCollectionSchemaRequest_FieldInfo{
							{FieldSchema: sparseOutputField},
						},
						FuncSchema: []*schemapb.FunctionSchema{functionSchema, functionSchema}, // two functions
					},
				},
			},
		}
		task := buildTask(req, oldSchema)
		err := task.PreExecute(ctx)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	})

	t.Run("PreExecute nil funcSchema", func(t *testing.T) {
		task := buildTask(buildAddFunctionRequest(nil), oldSchema)
		err := task.PreExecute(ctx)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.ErrorContains(t, err, "function schema is nil")
	})

	t.Run("PreExecute add function without fieldInfos", func(t *testing.T) {
		task := buildTask(buildAddFunctionRequest(minHashFunctionOnlySchema), functionOnlyOldSchema)
		err := task.PreExecute(ctx)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.ErrorContains(t, err, "adding a function over existing fields is not supported")
	})

	t.Run("PreExecute rejects function-only BM25 request", func(t *testing.T) {
		task := buildTask(buildAddFunctionRequest(functionSchema), oldSchema)
		err := task.PreExecute(ctx)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.ErrorContains(t, err, "add_function_field")
	})

	t.Run("PreExecute rejects empty add request", func(t *testing.T) {
		req := &milvuspb.AlterCollectionSchemaRequest{
			DbName:         dbName,
			CollectionName: collectionName,
			Action: &milvuspb.AlterCollectionSchemaRequest_Action{
				Op: &milvuspb.AlterCollectionSchemaRequest_Action_AddRequest{
					AddRequest: &milvuspb.AlterCollectionSchemaRequest_AddRequest{},
				},
			},
		}
		task := buildTask(req, oldSchema)
		err := task.PreExecute(ctx)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	})

	t.Run("PreExecute multiple fieldInfos", func(t *testing.T) {
		req := &milvuspb.AlterCollectionSchemaRequest{
			DbName:         dbName,
			CollectionName: collectionName,
			Action: &milvuspb.AlterCollectionSchemaRequest_Action{
				Op: &milvuspb.AlterCollectionSchemaRequest_Action_AddRequest{
					AddRequest: &milvuspb.AlterCollectionSchemaRequest_AddRequest{
						FieldInfos: []*milvuspb.AlterCollectionSchemaRequest_FieldInfo{
							{FieldSchema: sparseOutputField},
							{FieldSchema: &schemapb.FieldSchema{Name: "extra", DataType: schemapb.DataType_Int64}},
						},
						FuncSchema: []*schemapb.FunctionSchema{functionSchema},
					},
				},
			},
		}
		task := buildTask(req, oldSchema)
		err := task.PreExecute(ctx)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	})

	t.Run("PreExecute nil fieldSchema in fieldInfo", func(t *testing.T) {
		req := &milvuspb.AlterCollectionSchemaRequest{
			DbName:         dbName,
			CollectionName: collectionName,
			Action: &milvuspb.AlterCollectionSchemaRequest_Action{
				Op: &milvuspb.AlterCollectionSchemaRequest_Action_AddRequest{
					AddRequest: &milvuspb.AlterCollectionSchemaRequest_AddRequest{
						FieldInfos: []*milvuspb.AlterCollectionSchemaRequest_FieldInfo{
							{FieldSchema: nil}, // nil inner schema
						},
						FuncSchema: []*schemapb.FunctionSchema{functionSchema},
					},
				},
			},
		}
		task := buildTask(req, oldSchema)
		err := task.PreExecute(ctx)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	})

	t.Run("PreExecute output field points to existing field", func(t *testing.T) {
		// OutputFieldNames must only reference newly-added fields, not pre-existing ones.
		// "text" is already in oldSchema; pointing function output to it must be rejected.
		req := &milvuspb.AlterCollectionSchemaRequest{
			DbName:         dbName,
			CollectionName: collectionName,
			Action: &milvuspb.AlterCollectionSchemaRequest_Action{
				Op: &milvuspb.AlterCollectionSchemaRequest_Action_AddRequest{
					AddRequest: &milvuspb.AlterCollectionSchemaRequest_AddRequest{
						FieldInfos: []*milvuspb.AlterCollectionSchemaRequest_FieldInfo{
							{FieldSchema: sparseOutputField},
						},
						FuncSchema: []*schemapb.FunctionSchema{
							{
								Name:             "bm25_func",
								Type:             schemapb.FunctionType_BM25,
								InputFieldNames:  []string{"text"},
								OutputFieldNames: []string{"text"}, // "text" exists in oldSchema — must be rejected
							},
						},
					},
				},
			},
		}
		task := buildTask(req, oldSchema)
		err := task.PreExecute(ctx)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	})

	t.Run("PreExecute supports MinHash function with new output field", func(t *testing.T) {
		task := buildTask(buildValidMinHashRequest(), oldSchema)
		err := task.PreExecute(ctx)
		assert.NoError(t, err)
	})

	t.Run("PreExecute rejects MinHash AutoIndex with non-MHJACCARD metric", func(t *testing.T) {
		req := buildValidMinHashRequest()
		req.GetAction().GetAddRequest().GetFieldInfos()[0].ExtraParams = []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: common.AutoIndexName},
			{Key: common.MetricTypeKey, Value: "HAMMING"},
		}
		task := buildTask(req, oldSchema)
		err := task.PreExecute(ctx)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.ErrorContains(t, err, "must be MHJACCARD")
	})

	t.Run("PreExecute rejects unsupported function", func(t *testing.T) {
		req := buildValidRequest()
		addRequest := req.GetAction().GetAddRequest()
		functionSchema := proto.Clone(addRequest.GetFuncSchema()[0]).(*schemapb.FunctionSchema)
		functionSchema.Type = schemapb.FunctionType_TextEmbedding
		addRequest.FuncSchema = []*schemapb.FunctionSchema{functionSchema}

		task := buildTask(req, oldSchema)
		err := task.PreExecute(ctx)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.ErrorContains(t, err, "only BM25 and MinHash functions are supported")
	})

	t.Run("PreExecute ignores legacy DoPhysicalBackfill", func(t *testing.T) {
		schema := proto.Clone(oldSchema).(*schemapb.CollectionSchema)
		schema.DoPhysicalBackfill = true
		task := buildTask(buildValidRequest(), schema)
		err := task.PreExecute(ctx)
		assert.NoError(t, err)
	})

	t.Run("PreExecute rejects multiple function outputs", func(t *testing.T) {
		req := buildValidRequest()
		req.GetAction().GetAddRequest().GetFuncSchema()[0].OutputFieldNames = []string{"sparse_bm25", "sparse_bm25_extra"}
		task := buildTask(req, oldSchema)
		err := task.PreExecute(ctx)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.ErrorContains(t, err, "exactly one output field")
	})

	t.Run("PreExecute rejects function-only request with missing output field", func(t *testing.T) {
		req := buildAddFunctionRequest(&schemapb.FunctionSchema{
			Name:             "missing_output_func",
			Type:             schemapb.FunctionType_MinHash,
			InputFieldNames:  []string{"text"},
			OutputFieldNames: []string{"missing_output"},
			Params: []*commonpb.KeyValuePair{
				{Key: "num_hashes", Value: "128"},
				{Key: "shingle_size", Value: "3"},
				{Key: "hash_function", Value: "xxhash64"},
				{Key: "seed", Value: "42"},
			},
		})
		task := buildTask(req, oldSchema)
		err := task.PreExecute(ctx)
		assert.Error(t, err)
		assert.ErrorContains(t, err, "adding a function over existing fields is not supported")
	})

	t.Run("PreExecute happy path", func(t *testing.T) {
		task := buildTask(buildValidRequest(), oldSchema)
		err := task.PreExecute(ctx)
		assert.NoError(t, err)
	})

	t.Run("PreExecute rejects invalid bound index name", func(t *testing.T) {
		req := buildValidRequest()
		req.GetAction().GetAddRequest().GetFieldInfos()[0].IndexName = "1bad-index-name"
		task := buildTask(req, oldSchema)
		err := task.PreExecute(ctx)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.ErrorContains(t, err, "Invalid index name")
	})

	t.Run("PreExecute keeps the user's original index params in the request", func(t *testing.T) {
		req := buildValidRequest()
		original := proto.Clone(req.GetAction().GetAddRequest().GetFieldInfos()[0]).(*milvuspb.AlterCollectionSchemaRequest_FieldInfo)
		task := buildTask(req, oldSchema)
		err := task.PreExecute(ctx)
		assert.NoError(t, err)
		// Validation-only: no normalization write-back, so the persisted
		// UserIndexParams stay aligned with the create_index convention and a
		// later create_index with identical params remains idempotent.
		assert.True(t, proto.Equal(original, req.GetAction().GetAddRequest().GetFieldInfos()[0]))
	})

	t.Run("PreExecute empty index params resolve via AutoIndex", func(t *testing.T) {
		req := buildValidRequest()
		req.GetAction().GetAddRequest().GetFieldInfos()[0].ExtraParams = nil
		task := buildTask(req, oldSchema)
		err := task.PreExecute(ctx)
		assert.NoError(t, err)
		// Validation-only: the request still carries no params; rootcoord
		// resolves and persists the concrete index at prepare.
		assert.Empty(t, req.GetAction().GetAddRequest().GetFieldInfos()[0].GetExtraParams())
	})

	t.Run("PreExecute AUTOINDEX with metric passes", func(t *testing.T) {
		req := buildValidRequest()
		req.GetAction().GetAddRequest().GetFieldInfos()[0].ExtraParams = []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: common.AutoIndexName},
			{Key: common.MetricTypeKey, Value: "BM25"},
		}
		task := buildTask(req, oldSchema)
		assert.NoError(t, task.PreExecute(ctx))
	})

	t.Run("PreExecute AUTOINDEX with non-metric param rejected", func(t *testing.T) {
		req := buildValidRequest()
		req.GetAction().GetAddRequest().GetFieldInfos()[0].ExtraParams = []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: common.AutoIndexName},
			{Key: "drop_ratio_build", Value: "0.2"},
		}
		task := buildTask(req, oldSchema)
		err := task.PreExecute(ctx)
		assert.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrParameterInvalid)
		assert.ErrorContains(t, err, "only metric type can be passed")
	})

	t.Run("PreExecute AUTOINDEX with wrong metric for BM25 rejected", func(t *testing.T) {
		req := buildValidRequest()
		req.GetAction().GetAddRequest().GetFieldInfos()[0].ExtraParams = []*commonpb.KeyValuePair{
			{Key: common.IndexTypeKey, Value: common.AutoIndexName},
			{Key: common.MetricTypeKey, Value: "IP"},
		}
		task := buildTask(req, oldSchema)
		err := task.PreExecute(ctx)
		assert.Error(t, err)
		assert.ErrorContains(t, err, "must be BM25")
	})

	t.Run("Execute leaves function output marker to RootCoord", func(t *testing.T) {
		req := buildValidRequest()
		task := buildTask(req, oldSchema)

		// Ensure PreExecute passes first.
		err := task.PreExecute(ctx)
		assert.NoError(t, err)

		err = task.Execute(ctx)
		assert.NoError(t, err)

		addReq := req.GetAction().GetAddRequest()
		assert.NotNil(t, addReq)
		for _, fi := range addReq.GetFieldInfos() {
			assert.False(t, fi.GetFieldSchema().GetIsFunctionOutput())
		}
	})

	t.Run("Execute keeps plain added field as non-function output", func(t *testing.T) {
		req := buildAddFieldRequest("execute_plain_text", true, true)
		task := buildTask(req, oldSchema)

		err := task.PreExecute(ctx)
		assert.NoError(t, err)

		err = task.Execute(ctx)
		assert.NoError(t, err)

		addReq := req.GetAction().GetAddRequest()
		assert.NotNil(t, addReq)
		for _, fi := range addReq.GetFieldInfos() {
			assert.False(t, fi.GetFieldSchema().GetIsFunctionOutput())
		}
	})

	t.Run("PreExecute rejects function-only add request", func(t *testing.T) {
		req := buildAddFunctionRequest(minHashFunctionOnlySchema)
		task := buildTask(req, functionOnlyOldSchema)

		err := task.PreExecute(ctx)
		assert.Error(t, err)
		assert.ErrorContains(t, err, "adding a function over existing fields is not supported")
	})

	t.Run("Execute skips nil field infos", func(t *testing.T) {
		req := buildValidRequest()
		req.GetAction().GetAddRequest().FieldInfos = []*milvuspb.AlterCollectionSchemaRequest_FieldInfo{
			nil,
			{FieldSchema: nil},
		}
		task := buildTask(req, oldSchema)

		err := task.Execute(ctx)
		assert.NoError(t, err)
	})

	t.Run("Execute returns error when mixCoord AlterCollectionSchema fails", func(t *testing.T) {
		mockey.PatchConvey("mixCoord returns error status", t, func() {
			mockey.Mock((*MixCoordMock).AlterCollectionSchema).Return(
				&milvuspb.AlterCollectionSchemaResponse{
					AlterStatus: merr.Status(merr.ErrServiceUnavailable),
				}, nil,
			).Build()

			req := buildValidRequest()
			task := buildTask(req, oldSchema)
			err := task.PreExecute(ctx)
			assert.NoError(t, err)

			err = task.Execute(ctx)
			assert.Error(t, err)
		})
	})
}

// TestAlterCollection_RejectExternalTupleMutation verifies the proxy-layer
// guard rejects user alter_collection_properties calls that target the
// external_source / external_spec tuple. Mutation of this tuple is reserved
// to RefreshExternalCollection; see issue #49335.
func TestAlterCollection_RejectExternalTupleMutation(t *testing.T) {
	ctx := context.Background()
	task := &AlterCollectionTask{
		AlterCollectionRequest: &milvuspb.AlterCollectionRequest{
			Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_AlterCollection},
			DbName:         dbName,
			CollectionName: "ext_guard_test",
		},
	}

	t.Run("reject properties with external_source", func(t *testing.T) {
		task.Properties = []*commonpb.KeyValuePair{
			{Key: common.CollectionExternalSource, Value: "s3://bucket/a/"},
		}
		task.DeleteKeys = nil
		err := task.PreExecute(ctx)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "RefreshExternalCollection")
	})

	t.Run("reject properties with external_spec", func(t *testing.T) {
		task.Properties = []*commonpb.KeyValuePair{
			{Key: common.CollectionExternalSpec, Value: `{"format":"parquet"}`},
		}
		task.DeleteKeys = nil
		err := task.PreExecute(ctx)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "RefreshExternalCollection")
	})

	t.Run("reject delete of external_source", func(t *testing.T) {
		task.Properties = nil
		task.DeleteKeys = []string{common.CollectionExternalSource}
		err := task.PreExecute(ctx)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "immutable")
	})

	t.Run("reject delete of external_spec", func(t *testing.T) {
		task.Properties = nil
		task.DeleteKeys = []string{common.CollectionExternalSpec}
		err := task.PreExecute(ctx)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "immutable")
	})
}

func testDropFieldBaseSchema() *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{
		Name: "test_collection",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "vector", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "128"}}},
			{FieldID: 102, Name: "scalar_field", DataType: schemapb.DataType_VarChar},
			{FieldID: 103, Name: "partition_key", DataType: schemapb.DataType_Int64, IsPartitionKey: true},
			{FieldID: 104, Name: "clustering_key", DataType: schemapb.DataType_Int64, IsClusteringKey: true},
			{FieldID: 105, Name: "dynamic_field", DataType: schemapb.DataType_JSON, IsDynamic: true},
		},
		Functions: []*schemapb.FunctionSchema{
			{Name: "test_func", InputFieldNames: []string{"scalar_field"}, OutputFieldNames: []string{"vector"}},
		},
	}
}

func TestValidateDropField(t *testing.T) {
	baseSchema := testDropFieldBaseSchema()

	t.Run("empty field name", func(t *testing.T) {
		err := validateDropField(baseSchema, "")
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "field name is empty")
	})

	t.Run("field not found", func(t *testing.T) {
		err := validateDropField(baseSchema, "nonexistent_field")
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "field not found")
	})

	t.Run("cannot drop primary key", func(t *testing.T) {
		err := validateDropField(baseSchema, "id")
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "cannot drop primary key field")
	})

	t.Run("the last vector field may be dropped while collections without vector are enabled", func(t *testing.T) {
		// "vector" is also a function output here, which is a separate rule; the
		// last-vector rule itself no longer rejects the drop.
		if err := validateDropField(baseSchema, "vector"); err != nil {
			assert.NotContains(t, err.Error(), "cannot drop the last vector field")
		}
		withCollectionWithoutVectorDisabled(func() {
			err := validateDropField(baseSchema, "vector")
			assert.Error(t, err)
			assert.Contains(t, err.Error(), "cannot drop the last vector field")
		})
	})

	t.Run("can drop vector field when multiple exist", func(t *testing.T) {
		multiVecSchema := &schemapb.CollectionSchema{
			Name: "test_collection",
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "vector1", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "128"}}},
				{FieldID: 102, Name: "vector2", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "64"}}},
			},
		}
		err := validateDropField(multiVecSchema, "vector2")
		assert.NoError(t, err)
	})

	t.Run("cannot drop partition key", func(t *testing.T) {
		err := validateDropField(baseSchema, "partition_key")
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "cannot drop partition key field")
	})

	t.Run("cannot drop clustering key", func(t *testing.T) {
		err := validateDropField(baseSchema, "clustering_key")
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "cannot drop clustering key field")
	})

	t.Run("cannot drop dynamic field", func(t *testing.T) {
		err := validateDropField(baseSchema, "dynamic_field")
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "cannot drop dynamic field")
	})

	t.Run("cannot drop active ttl field", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{
			Name: "test_collection",
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "vector", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "128"}}},
				{FieldID: 102, Name: "ttl", DataType: schemapb.DataType_Timestamptz, Nullable: true},
			},
			Properties: []*commonpb.KeyValuePair{
				{Key: common.CollectionTTLFieldKey, Value: "ttl"},
			},
		}

		err := validateDropField(schema, "ttl")
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "referenced by collection property ttl_field")
	})

	t.Run("field referenced by function - input", func(t *testing.T) {
		err := validateDropField(baseSchema, "scalar_field")
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "is referenced by function test_func as input")
	})

	t.Run("field referenced by function - output", func(t *testing.T) {
		// Need two vector fields so the "last vector field" check passes,
		// allowing us to reach the output field reference check.
		schema := &schemapb.CollectionSchema{
			Name: "test_collection",
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "vec_output", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "128"}}},
				{FieldID: 102, Name: "vec_other", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "64"}}},
				{FieldID: 103, Name: "text", DataType: schemapb.DataType_VarChar},
			},
			Functions: []*schemapb.FunctionSchema{
				{Name: "embed_func", InputFieldNames: []string{"text"}, OutputFieldNames: []string{"vec_output"}},
			},
		}
		err := validateDropField(schema, "vec_output")
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "is referenced by function embed_func as output")
	})

	t.Run("success - field can be dropped", func(t *testing.T) {
		schemaNoFunc := &schemapb.CollectionSchema{
			Name: "test_collection",
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "vector", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "128"}}},
				{FieldID: 102, Name: "droppable_field", DataType: schemapb.DataType_VarChar},
			},
		}
		err := validateDropField(schemaNoFunc, "droppable_field")
		assert.NoError(t, err)
	})

	t.Run("can drop vector when struct array field also has vector", func(t *testing.T) {
		// Top-level vector is the only Fields-level vector, but the struct
		// array field also contains a vector, so total vector count == 2 and
		// the drop should succeed.
		schema := &schemapb.CollectionSchema{
			Name: "test_collection",
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "128"}}},
			},
			StructArrayFields: []*schemapb.StructArrayFieldSchema{
				{
					FieldID: 102, Name: "paragraphs",
					Fields: []*schemapb.FieldSchema{
						{FieldID: 103, Name: "para_embed", DataType: schemapb.DataType_ArrayOfVector},
					},
				},
			},
		}
		err := validateDropField(schema, "vec")
		assert.NoError(t, err)
	})

	t.Run("drop whole struct array field by name - success", func(t *testing.T) {
		// Top-level vector remains after dropping the struct, so the drop is allowed.
		schema := &schemapb.CollectionSchema{
			Name: "test_collection",
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "128"}}},
			},
			StructArrayFields: []*schemapb.StructArrayFieldSchema{
				{
					FieldID: 102, Name: "paragraphs",
					Fields: []*schemapb.FieldSchema{
						{FieldID: 103, Name: "para_text", DataType: schemapb.DataType_Array},
					},
				},
			},
		}
		err := validateDropField(schema, "paragraphs")
		assert.NoError(t, err)
	})

	t.Run("drop struct array field on a collection without vector field", func(t *testing.T) {
		// No vector anywhere: removedVectors is 0 and the guard must not fire.
		schema := &schemapb.CollectionSchema{
			Name: "test_collection",
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			},
			StructArrayFields: []*schemapb.StructArrayFieldSchema{
				{
					FieldID: 101, Name: "paragraphs",
					Fields: []*schemapb.FieldSchema{
						{FieldID: 102, Name: "para_text", DataType: schemapb.DataType_Array},
					},
				},
			},
		}
		err := validateDropField(schema, "paragraphs")
		assert.NoError(t, err)
	})

	t.Run("reject drop struct array field when it holds the only vector", func(t *testing.T) {
		// The struct contains the only vector in the collection (an ArrayOfVector
		// sub-field); dropping it would leave no vector field.
		schema := &schemapb.CollectionSchema{
			Name: "test_collection",
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			},
			StructArrayFields: []*schemapb.StructArrayFieldSchema{
				{
					FieldID: 101, Name: "paragraphs",
					Fields: []*schemapb.FieldSchema{
						{FieldID: 102, Name: "para_text", DataType: schemapb.DataType_Array},
						{FieldID: 103, Name: "para_embed", DataType: schemapb.DataType_ArrayOfVector},
					},
				},
			},
		}
		assert.NoError(t, validateDropField(schema, "paragraphs"))
		withCollectionWithoutVectorDisabled(func() {
			err := validateDropField(schema, "paragraphs")
			assert.Error(t, err)
			assert.Contains(t, err.Error(), "would leave no vector field")
		})
	})

	t.Run("reject drop struct array field with protected sub-field", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{
			Name: "test_collection",
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "128"}}},
			},
			StructArrayFields: []*schemapb.StructArrayFieldSchema{
				{
					FieldID: 102, Name: "paragraphs",
					Fields: []*schemapb.FieldSchema{
						{FieldID: 103, Name: "para_key", DataType: schemapb.DataType_Array, IsPartitionKey: true},
					},
				},
			},
		}
		err := validateDropField(schema, "paragraphs")
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "sub-field para_key is partition key")
	})

	t.Run("reject drop struct array field referenced by function", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{
			Name: "test_collection",
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "128"}}},
			},
			StructArrayFields: []*schemapb.StructArrayFieldSchema{
				{
					FieldID: 102, Name: "paragraphs",
					Fields: []*schemapb.FieldSchema{
						{FieldID: 103, Name: "para_text", DataType: schemapb.DataType_Array},
					},
				},
			},
			Functions: []*schemapb.FunctionSchema{
				{Name: "embed_func", InputFieldNames: []string{"para_text"}, OutputFieldNames: []string{"vec"}},
			},
		}
		err := validateDropField(schema, "paragraphs")
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "sub-field para_text is referenced by function embed_func as input")
	})

	t.Run("drop sub-field of struct array field by stored name", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{
			Name: "test_collection",
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "128"}}},
			},
			StructArrayFields: []*schemapb.StructArrayFieldSchema{
				{
					FieldID: 102, Name: "paragraphs",
					Fields: []*schemapb.FieldSchema{
						{FieldID: 103, Name: "paragraphs[para_text]", DataType: schemapb.DataType_Array},
						{FieldID: 104, Name: "paragraphs[other]", DataType: schemapb.DataType_Array},
					},
				},
			},
		}
		err := validateDropField(schema, "para_text")
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "field not found")
		assert.NoError(t, validateDropField(schema, "paragraphs[para_text]"))
	})
}

func TestAlterCollectionSchemaTask_PreExecute(t *testing.T) {
	ctx := context.Background()
	baseSchema := testDropFieldBaseSchema()

	t.Run("nil action", func(t *testing.T) {
		task := &AlterCollectionSchemaTask{
			ctx:       ctx,
			oldSchema: baseSchema,
			AlterCollectionSchemaRequest: &milvuspb.AlterCollectionSchemaRequest{
				CollectionName: "test_collection",
				Action:         nil,
			},
		}
		err := task.PreExecute(ctx)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "action is nil")
	})

	t.Run("empty add request fails validation", func(t *testing.T) {
		task := &AlterCollectionSchemaTask{
			ctx:       ctx,
			oldSchema: baseSchema,
			AlterCollectionSchemaRequest: &milvuspb.AlterCollectionSchemaRequest{
				CollectionName: "test_collection",
				Action: &milvuspb.AlterCollectionSchemaRequest_Action{
					Op: &milvuspb.AlterCollectionSchemaRequest_Action_AddRequest{},
				},
			},
		}
		err := task.PreExecute(ctx)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "add_request is nil")
	})

	t.Run("drop by field_name - validation error", func(t *testing.T) {
		task := &AlterCollectionSchemaTask{
			ctx:       ctx,
			oldSchema: baseSchema,
			AlterCollectionSchemaRequest: &milvuspb.AlterCollectionSchemaRequest{
				CollectionName: "test_collection",
				Action: &milvuspb.AlterCollectionSchemaRequest_Action{
					Op: &milvuspb.AlterCollectionSchemaRequest_Action_DropRequest{
						DropRequest: &milvuspb.AlterCollectionSchemaRequest_DropRequest{
							Identifier: &milvuspb.AlterCollectionSchemaRequest_DropRequest_FieldName{
								FieldName: "id",
							},
						},
					},
				},
			},
		}
		err := task.PreExecute(ctx)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "cannot drop primary key field")
	})

	t.Run("drop by field_id - success", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{
			Name: "test_collection",
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "vector", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "128"}}},
				{FieldID: 102, Name: "droppable", DataType: schemapb.DataType_VarChar},
			},
		}
		task := &AlterCollectionSchemaTask{
			ctx:       ctx,
			oldSchema: schema,
			AlterCollectionSchemaRequest: &milvuspb.AlterCollectionSchemaRequest{
				CollectionName: "test_collection",
				Action: &milvuspb.AlterCollectionSchemaRequest_Action{
					Op: &milvuspb.AlterCollectionSchemaRequest_Action_DropRequest{
						DropRequest: &milvuspb.AlterCollectionSchemaRequest_DropRequest{
							Identifier: &milvuspb.AlterCollectionSchemaRequest_DropRequest_FieldId{
								FieldId: 102,
							},
						},
					},
				},
			},
		}
		err := task.PreExecute(ctx)
		assert.NoError(t, err)
	})

	t.Run("drop by field_id - not found", func(t *testing.T) {
		task := &AlterCollectionSchemaTask{
			ctx:       ctx,
			oldSchema: baseSchema,
			AlterCollectionSchemaRequest: &milvuspb.AlterCollectionSchemaRequest{
				CollectionName: "test_collection",
				Action: &milvuspb.AlterCollectionSchemaRequest_Action{
					Op: &milvuspb.AlterCollectionSchemaRequest_Action_DropRequest{
						DropRequest: &milvuspb.AlterCollectionSchemaRequest_DropRequest{
							Identifier: &milvuspb.AlterCollectionSchemaRequest_DropRequest_FieldId{
								FieldId: 999,
							},
						},
					},
				},
			},
		}
		err := task.PreExecute(ctx)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "field not found with id")
	})

	t.Run("drop by field_name - success", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{
			Name: "test_collection",
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "vector", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "128"}}},
				{FieldID: 102, Name: "droppable", DataType: schemapb.DataType_VarChar},
			},
		}
		task := &AlterCollectionSchemaTask{
			ctx:       ctx,
			oldSchema: schema,
			AlterCollectionSchemaRequest: &milvuspb.AlterCollectionSchemaRequest{
				CollectionName: "test_collection",
				Action: &milvuspb.AlterCollectionSchemaRequest_Action{
					Op: &milvuspb.AlterCollectionSchemaRequest_Action_DropRequest{
						DropRequest: &milvuspb.AlterCollectionSchemaRequest_DropRequest{
							Identifier: &milvuspb.AlterCollectionSchemaRequest_DropRequest_FieldName{
								FieldName: "droppable",
							},
						},
					},
				},
			},
		}
		err := task.PreExecute(ctx)
		assert.NoError(t, err)
	})

	t.Run("drop by function_name - detach minhash rejected", func(t *testing.T) {
		schemaWithFunc := &schemapb.CollectionSchema{
			Name: "test_collection",
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "vector", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "128"}}},
				{FieldID: 102, Name: "text", DataType: schemapb.DataType_VarChar},
			},
			Functions: []*schemapb.FunctionSchema{
				{Name: "minhash_func", Type: schemapb.FunctionType_MinHash},
			},
		}
		task := &AlterCollectionSchemaTask{
			ctx:       ctx,
			oldSchema: schemaWithFunc,
			AlterCollectionSchemaRequest: &milvuspb.AlterCollectionSchemaRequest{
				CollectionName: "test_collection",
				Action: &milvuspb.AlterCollectionSchemaRequest_Action{
					Op: &milvuspb.AlterCollectionSchemaRequest_Action_DropRequest{
						DropRequest: &milvuspb.AlterCollectionSchemaRequest_DropRequest{
							Identifier: &milvuspb.AlterCollectionSchemaRequest_DropRequest_FunctionName{
								FunctionName: "minhash_func",
							},
						},
					},
				},
			},
		}
		err := task.PreExecute(ctx)
		assert.Error(t, err)
		assert.ErrorContains(t, err, "detaching a function without dropping its output field is not supported")
	})

	t.Run("drop by function_name - bm25 function field success", func(t *testing.T) {
		schemaWithFunc := &schemapb.CollectionSchema{
			Name: "test_collection",
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "dense_vector", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "128"}}},
				{FieldID: 102, Name: "text", DataType: schemapb.DataType_VarChar},
				{FieldID: 103, Name: "sparse_vector", DataType: schemapb.DataType_SparseFloatVector},
			},
			Functions: []*schemapb.FunctionSchema{
				{
					Name:             "bm25_func",
					Type:             schemapb.FunctionType_BM25,
					InputFieldNames:  []string{"text"},
					OutputFieldNames: []string{"sparse_vector"},
				},
			},
		}
		task := &AlterCollectionSchemaTask{
			ctx:       ctx,
			oldSchema: schemaWithFunc,
			AlterCollectionSchemaRequest: &milvuspb.AlterCollectionSchemaRequest{
				CollectionName: "test_collection",
				Action: &milvuspb.AlterCollectionSchemaRequest_Action{
					Op: &milvuspb.AlterCollectionSchemaRequest_Action_DropRequest{
						DropRequest: &milvuspb.AlterCollectionSchemaRequest_DropRequest{
							Identifier: &milvuspb.AlterCollectionSchemaRequest_DropRequest_FunctionName{
								FunctionName: "bm25_func",
							},
							DropFunctionOutputFields: true,
						},
					},
				},
			},
		}
		err := task.PreExecute(ctx)
		assert.NoError(t, err)
	})

	t.Run("drop by function_name - not found", func(t *testing.T) {
		task := &AlterCollectionSchemaTask{
			ctx:       ctx,
			oldSchema: baseSchema,
			AlterCollectionSchemaRequest: &milvuspb.AlterCollectionSchemaRequest{
				CollectionName: "test_collection",
				Action: &milvuspb.AlterCollectionSchemaRequest_Action{
					Op: &milvuspb.AlterCollectionSchemaRequest_Action_DropRequest{
						DropRequest: &milvuspb.AlterCollectionSchemaRequest_DropRequest{
							Identifier: &milvuspb.AlterCollectionSchemaRequest_DropRequest_FunctionName{
								FunctionName: "nonexistent_func",
							},
						},
					},
				},
			},
		}
		err := task.PreExecute(ctx)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "function not found")
	})

	t.Run("drop with empty schema", func(t *testing.T) {
		task := &AlterCollectionSchemaTask{
			ctx:       ctx,
			oldSchema: nil,
			AlterCollectionSchemaRequest: &milvuspb.AlterCollectionSchemaRequest{
				CollectionName: "test_collection",
				Action: &milvuspb.AlterCollectionSchemaRequest_Action{
					Op: &milvuspb.AlterCollectionSchemaRequest_Action_DropRequest{
						DropRequest: &milvuspb.AlterCollectionSchemaRequest_DropRequest{
							Identifier: &milvuspb.AlterCollectionSchemaRequest_DropRequest_FieldName{
								FieldName: "field",
							},
						},
					},
				},
			},
		}
		err := task.PreExecute(ctx)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "empty old schema")
	})

	t.Run("drop by field_id - struct array field success", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{
			Name: "test_collection",
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "128"}}},
			},
			StructArrayFields: []*schemapb.StructArrayFieldSchema{
				{
					FieldID: 102, Name: "paragraphs",
					Fields: []*schemapb.FieldSchema{
						{FieldID: 103, Name: "para_text", DataType: schemapb.DataType_Array},
					},
				},
			},
		}
		task := &AlterCollectionSchemaTask{
			ctx:       ctx,
			oldSchema: schema,
			AlterCollectionSchemaRequest: &milvuspb.AlterCollectionSchemaRequest{
				CollectionName: "test_collection",
				Action: &milvuspb.AlterCollectionSchemaRequest_Action{
					Op: &milvuspb.AlterCollectionSchemaRequest_Action_DropRequest{
						DropRequest: &milvuspb.AlterCollectionSchemaRequest_DropRequest{
							Identifier: &milvuspb.AlterCollectionSchemaRequest_DropRequest_FieldId{
								FieldId: 102,
							},
						},
					},
				},
			},
		}
		err := task.PreExecute(ctx)
		assert.NoError(t, err)
	})

	t.Run("drop by field_id - sub-field of struct array field", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{
			Name: "test_collection",
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "128"}}},
			},
			StructArrayFields: []*schemapb.StructArrayFieldSchema{
				{
					FieldID: 102, Name: "paragraphs",
					Fields: []*schemapb.FieldSchema{
						{FieldID: 103, Name: "paragraphs[para_text]", DataType: schemapb.DataType_Array},
						{FieldID: 104, Name: "paragraphs[other]", DataType: schemapb.DataType_Array},
					},
				},
			},
		}
		task := &AlterCollectionSchemaTask{
			ctx:       ctx,
			oldSchema: schema,
			AlterCollectionSchemaRequest: &milvuspb.AlterCollectionSchemaRequest{
				CollectionName: "test_collection",
				Action: &milvuspb.AlterCollectionSchemaRequest_Action{
					Op: &milvuspb.AlterCollectionSchemaRequest_Action_DropRequest{
						DropRequest: &milvuspb.AlterCollectionSchemaRequest_DropRequest{
							Identifier: &milvuspb.AlterCollectionSchemaRequest_DropRequest_FieldId{
								FieldId: 103,
							},
						},
					},
				},
			},
		}
		err := task.PreExecute(ctx)
		assert.NoError(t, err)
	})

	t.Run("unknown action type", func(t *testing.T) {
		task := &AlterCollectionSchemaTask{
			ctx:       ctx,
			oldSchema: baseSchema,
			AlterCollectionSchemaRequest: &milvuspb.AlterCollectionSchemaRequest{
				CollectionName: "test_collection",
				Action:         &milvuspb.AlterCollectionSchemaRequest_Action{},
			},
		}
		err := task.PreExecute(ctx)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "unknown action type")
	})
}

func structSubFieldDDLTestSchema(nullable bool) *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{
		Name: "test_collection",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "8"}}},
		},
		StructArrayFields: []*schemapb.StructArrayFieldSchema{{
			FieldID: 102, Name: "profile", Nullable: nullable,
			Fields: []*schemapb.FieldSchema{
				{FieldID: 103, Name: "profile[a]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, Nullable: nullable, TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "16"}}},
				{FieldID: 104, Name: "profile[b]", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, Nullable: nullable, TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "16"}}},
			},
		}},
	}
}

func TestAlterCollectionSchemaTask_StructSubFieldAdd(t *testing.T) {
	newField := func(name string) *schemapb.FieldSchema {
		return &schemapb.FieldSchema{
			Name: name, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64,
			ElementNullable: true, TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "16"}},
		}
	}
	preExecute := func(schema *schemapb.CollectionSchema, field *schemapb.FieldSchema, fn *schemapb.FunctionSchema, indexName string) error {
		request := &milvuspb.AlterCollectionSchemaRequest_AddRequest{FieldInfos: []*milvuspb.AlterCollectionSchemaRequest_FieldInfo{{
			FieldSchema: field, IndexName: indexName,
		}}}
		if fn != nil {
			request.FuncSchema = []*schemapb.FunctionSchema{fn}
		}
		task := &AlterCollectionSchemaTask{
			oldSchema: schema,
			AlterCollectionSchemaRequest: &milvuspb.AlterCollectionSchemaRequest{
				Action: &milvuspb.AlterCollectionSchemaRequest_Action{Op: &milvuspb.AlterCollectionSchemaRequest_Action_AddRequest{AddRequest: request}},
			},
		}
		return task.PreExecute(context.Background())
	}

	t.Run("valid name", func(t *testing.T) {
		field := newField("profile[c]")
		field.FieldID = 103 // RootCoord assigns the real ID; proxy ignores this value.
		require.NoError(t, preExecute(structSubFieldDDLTestSchema(true), field, nil, ""))
		assert.True(t, field.GetNullable())
		assert.Equal(t, "profile[c]", field.GetName())
	})
	t.Run("stored text flags do not prevent adding a sibling", func(t *testing.T) {
		schema := structSubFieldDDLTestSchema(true)
		field := schema.StructArrayFields[0].Fields[0]
		field.ElementType = schemapb.DataType_VarChar
		field.TypeParams = append(field.TypeParams,
			&commonpb.KeyValuePair{Key: common.MaxLengthKey, Value: "32"},
			&commonpb.KeyValuePair{Key: common.EnableMatchKey, Value: "true"})
		require.NoError(t, preExecute(schema, newField("profile[c]"), nil, ""))
	})
	t.Run("parquet mapped short child", func(t *testing.T) {
		schema := structSubFieldDDLTestSchema(true)
		schema.ExternalSource = "s3://bucket/snapshot"
		schema.ExternalSpec = `{"format":"parquet"}`
		schema.StructArrayFields[0].ExternalField = "source"
		field := newField("profile[c]")
		field.ExternalField = "c"
		require.NoError(t, preExecute(schema, field, nil, ""))
		assert.Equal(t, "source[c]", field.GetExternalField())
	})
	t.Run("milvus-table canonical and short child", func(t *testing.T) {
		schema := structSubFieldDDLTestSchema(true)
		schema.ExternalSource = "s3://bucket/snapshot"
		schema.ExternalSpec = `{"format":"milvus-table"}`
		schema.StructArrayFields[0].ExternalField = "source"
		canonical := newField("profile[c]")
		canonical.ExternalField = "source[c]"
		require.NoError(t, preExecute(schema, canonical, nil, ""))
		assert.Equal(t, "source[c]", canonical.GetExternalField())
		short := newField("profile[c]")
		short.ExternalField = "c"
		require.ErrorContains(t, preExecute(schema, short, nil, ""), "must map to")
	})
	t.Run("milvus table renamed child", func(t *testing.T) {
		schema := structSubFieldDDLTestSchema(true)
		schema.StructArrayFields[0].ExternalField = "profile"
		schema.ExternalSource = "s3://bucket/snapshot"
		schema.ExternalSpec = `{"format":"milvus-table"}`
		field := newField("profile[c]")
		field.ExternalField = "profile[other]"
		require.ErrorContains(t, preExecute(schema, field, nil, ""), "must map to")
	})
	t.Run("non nullable parent", func(t *testing.T) {
		field := newField("profile[c]")
		require.NoError(t, preExecute(structSubFieldDDLTestSchema(false), field, nil, ""))
		assert.False(t, field.GetNullable())
	})
	// The new sub-field is stored as profile[x]; only that name can clash
	// with a top-level field or a struct, so a top-level name or the struct's
	// own name is a valid sub-field name, as at create collection.
	t.Run("sub-field names of other containers", func(t *testing.T) {
		for _, name := range []string{"profile[id]", "profile[vec]", "profile[profile]"} {
			require.NoError(t, preExecute(structSubFieldDDLTestSchema(true), newField(name), nil, ""), name)
		}
	})
	t.Run("omitted max_capacity comes from the struct", func(t *testing.T) {
		field := newField("profile[c]")
		field.TypeParams = nil
		require.NoError(t, preExecute(structSubFieldDDLTestSchema(true), field, nil, ""))
		value, ok := common.GetStringValue(field.GetTypeParams(), common.MaxCapacityKey)
		assert.True(t, ok)
		assert.Equal(t, "16", value)
	})
	t.Run("nested array nullability propagation", func(t *testing.T) {
		for _, nullable := range []bool{false, true} {
			field := newField("profile[nested]")
			field.ElementType = schemapb.DataType_Array
			field.TypeSchema = &schemapb.TypeSchema{
				TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "16"}},
				Kind: &schemapb.TypeSchema_ArrayElement{ArrayElement: &schemapb.TypeSchema{
					Nullable:   true,
					TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "4"}},
					Kind: &schemapb.TypeSchema_ArrayElement{ArrayElement: &schemapb.TypeSchema{
						Kind: &schemapb.TypeSchema_LeafType{LeafType: schemapb.DataType_Int64},
					}},
				}},
			}
			require.NoError(t, preExecute(structSubFieldDDLTestSchema(nullable), field, nil, ""))
			assert.Equal(t, nullable, field.GetNullable())
			assert.Equal(t, nullable, field.GetTypeSchema().GetNullable())
			assert.True(t, field.GetTypeSchema().GetArrayElement().GetNullable())
		}
	})
	for _, test := range []struct {
		name, fieldName, message string
		mutate                   func(*schemapb.CollectionSchema, *schemapb.FieldSchema)
	}{
		{"missing parent", "missing[c]", "struct field \"missing\" not found", nil},
		{"nested struct", "profile[inner][c]", "nested struct is not supported", nil},
		{"empty sub-field name", "profile[]", "invalid struct sub-field name", nil},
		{"empty struct name", "[c]", "invalid struct sub-field name", nil},
		{"unbalanced brackets", "profile[c", "invalid struct sub-field name", nil},
		{"element nullable false", "profile[c]", "must set element_nullable=true", func(_ *schemapb.CollectionSchema, f *schemapb.FieldSchema) { f.ElementNullable = false }},
		{"default value", "profile[c]", "default value is not supported", func(_ *schemapb.CollectionSchema, f *schemapb.FieldSchema) {
			f.DefaultValue = &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: 1}}
		}},
		{"primary key", "profile[c]", "primary key is not supported", func(_ *schemapb.CollectionSchema, f *schemapb.FieldSchema) { f.IsPrimaryKey = true }},
		{"auto ID", "profile[c]", "autoID is not supported", func(_ *schemapb.CollectionSchema, f *schemapb.FieldSchema) { f.AutoID = true }},
		{"partition key", "profile[c]", "partition key is not supported", func(_ *schemapb.CollectionSchema, f *schemapb.FieldSchema) { f.IsPartitionKey = true }},
		{"clustering key", "profile[c]", "clustering key is not supported", func(_ *schemapb.CollectionSchema, f *schemapb.FieldSchema) { f.IsClusteringKey = true }},
		{"function output", "profile[c]", "function output is not supported", func(_ *schemapb.CollectionSchema, f *schemapb.FieldSchema) { f.IsFunctionOutput = true }},
		{"dynamic", "profile[c]", "protected role", func(_ *schemapb.CollectionSchema, f *schemapb.FieldSchema) { f.IsDynamic = true }},
		{"external", "profile[c]", "does not support external field mapping", func(_ *schemapb.CollectionSchema, f *schemapb.FieldSchema) { f.ExternalField = "source" }},
		{"duplicate sibling", "profile[a]", "duplicated field name", nil},
		{"capacity mismatch", "profile[c]", "but struct field profile uses 16", func(_ *schemapb.CollectionSchema, f *schemapb.FieldSchema) { f.TypeParams[0].Value = "32" }},
		{"nullable child of non nullable parent", "profile[c]", "cannot be nullable individually", func(s *schemapb.CollectionSchema, f *schemapb.FieldSchema) {
			s.StructArrayFields[0].Nullable = false
			s.StructArrayFields[0].Fields[0].Nullable = false
			s.StructArrayFields[0].Fields[1].Nullable = false
			f.Nullable = true
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			schema := structSubFieldDDLTestSchema(true)
			field := newField(test.fieldName)
			if test.mutate != nil {
				test.mutate(schema, field)
			}
			require.ErrorContains(t, preExecute(schema, field, nil, ""), test.message)
		})
	}
	t.Run("field limit", func(t *testing.T) {
		paramtable.Get().Save(paramtable.Get().ProxyCfg.MaxFieldNum.Key, "5")
		defer paramtable.Get().Reset(paramtable.Get().ProxyCfg.MaxFieldNum.Key)
		require.ErrorContains(t, preExecute(structSubFieldDDLTestSchema(true), newField("profile[c]"), nil, ""), "maximum field's number")
	})
	t.Run("vector limit", func(t *testing.T) {
		paramtable.Get().Save(paramtable.Get().ProxyCfg.MaxVectorFieldNum.Key, "1")
		defer paramtable.Get().Reset(paramtable.Get().ProxyCfg.MaxVectorFieldNum.Key)
		field := newField("profile[c]")
		field.DataType = schemapb.DataType_ArrayOfVector
		field.ElementType = schemapb.DataType_FloatVector
		field.TypeParams = []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "16"}, {Key: common.DimKey, Value: "8"}}
		require.ErrorContains(t, preExecute(structSubFieldDDLTestSchema(true), field, nil, ""), "maximum vector field's number")
	})
	t.Run("function with sub-field", func(t *testing.T) {
		require.ErrorContains(t, preExecute(structSubFieldDDLTestSchema(true), newField("profile[c]"), &schemapb.FunctionSchema{Name: "f"}, ""), "adding a struct sub-field cannot be combined with a function")
	})
	t.Run("index with sub-field", func(t *testing.T) {
		require.ErrorContains(t, preExecute(structSubFieldDDLTestSchema(true), newField("profile[c]"), nil, "idx"), "binding an index while adding a struct sub-field is not supported yet")
	})
}

func TestValidateDropStructSubField(t *testing.T) {
	schema := structSubFieldDDLTestSchema(true)
	require.NoError(t, validateDropField(schema, "profile[b]"))
	require.ErrorContains(t, validateDropField(schema, "b"), "field not found")

	last := proto.Clone(schema).(*schemapb.CollectionSchema)
	last.StructArrayFields[0].Fields = last.StructArrayFields[0].Fields[:1]
	require.ErrorContains(t, validateDropField(last, "profile[a]"), "cannot drop the last sub-field")

	vector := proto.Clone(schema).(*schemapb.CollectionSchema)
	vector.Fields = vector.Fields[:1]
	vector.StructArrayFields[0].Fields[1].DataType = schemapb.DataType_ArrayOfVector
	require.NoError(t, validateDropField(vector, "profile[b]"))
	withCollectionWithoutVectorDisabled(func() {
		require.ErrorContains(t, validateDropField(vector, "profile[b]"), "cannot drop the last vector field")
	})

	used := proto.Clone(schema).(*schemapb.CollectionSchema)
	used.Functions = []*schemapb.FunctionSchema{{Name: "f", InputFieldNames: []string{"profile[b]"}}}
	require.ErrorContains(t, validateDropField(used, "profile[b]"), "referenced by function f as input")
	used.Functions[0].InputFieldNames = nil
	used.Functions[0].OutputFieldNames = []string{"profile[b]"}
	require.ErrorContains(t, validateDropField(used, "profile[b]"), "referenced by function f as output")

	protected := proto.Clone(schema).(*schemapb.CollectionSchema)
	protected.StructArrayFields[0].Fields[1].IsPartitionKey = true
	require.ErrorContains(t, validateDropField(protected, "profile[b]"), "protected role")
}

// A struct must keep an original sub-field: old segments only store the
// original sub-fields, so they are the only stored siblings for the added
// ones.
func TestValidateDropStructSubFieldKeepsOriginal(t *testing.T) {
	schema := structSubFieldDDLTestSchema(true)
	schemautil.MarkAddedStructSubField(schema.StructArrayFields[0].Fields[1])

	err := validateDropField(schema, "profile[a]")
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.ErrorContains(t, err, `cannot drop sub-field "profile[a]" of struct field "profile"`)
	require.NoError(t, validateDropField(schema, "profile[b]"))
	require.NoError(t, validateDropField(schema, "profile"))

	// Without the marker both sub-fields are original.
	require.NoError(t, validateDropField(structSubFieldDDLTestSchema(true), "profile[a]"))
}

func TestValidateDropFunction(t *testing.T) {
	t.Run("empty function name", func(t *testing.T) {
		err := validateDropFunction(&schemapb.CollectionSchema{}, "", false)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "function name is empty")
	})

	t.Run("function not found", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{
			Functions: []*schemapb.FunctionSchema{
				{Name: "embedding_func", Type: schemapb.FunctionType_TextEmbedding},
			},
		}
		err := validateDropFunction(schema, "nonexistent", false)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "function not found")
	})

	t.Run("detach minhash function rejected", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar},
				{FieldID: 102, Name: "minhash_vec", DataType: schemapb.DataType_BinaryVector},
			},
			Functions: []*schemapb.FunctionSchema{
				{
					Name: "minhash_func", Type: schemapb.FunctionType_MinHash,
					InputFieldNames: []string{"text"}, OutputFieldNames: []string{"minhash_vec"},
				},
			},
		}
		err := validateDropFunction(schema, "minhash_func", false)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "detaching a function without dropping its output field is not supported")
	})

	t.Run("detach bm25 function rejected", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar},
				{FieldID: 102, Name: "sparse_vec", DataType: schemapb.DataType_SparseFloatVector},
			},
			Functions: []*schemapb.FunctionSchema{
				{
					Name: "bm25_func", Type: schemapb.FunctionType_BM25,
					InputFieldNames: []string{"text"}, OutputFieldNames: []string{"sparse_vec"},
				},
			},
		}
		err := validateDropFunction(schema, "bm25_func", false)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "detaching a function without dropping its output field is not supported")
	})

	t.Run("detach text embedding function rejected (coupled like all types)", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar},
				{FieldID: 102, Name: "vec_func_out", DataType: schemapb.DataType_FloatVector},
			},
			Functions: []*schemapb.FunctionSchema{
				{
					Name: "embed_func", Type: schemapb.FunctionType_TextEmbedding,
					InputFieldNames: []string{"text"}, OutputFieldNames: []string{"vec_func_out"},
				},
			},
		}
		err := validateDropFunction(schema, "embed_func", false)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "detaching a function without dropping its output field is not supported")
	})

	t.Run("drop function field leaves another vector field", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar},
				{FieldID: 102, Name: "sparse_vec", DataType: schemapb.DataType_SparseFloatVector},
				{FieldID: 103, Name: "vec_other", DataType: schemapb.DataType_FloatVector},
			},
			Functions: []*schemapb.FunctionSchema{
				{
					Name: "bm25_func", Type: schemapb.FunctionType_BM25,
					InputFieldNames: []string{"text"}, OutputFieldNames: []string{"sparse_vec"},
				},
			},
		}
		err := validateDropFunction(schema, "bm25_func", true)
		assert.NoError(t, err)
	})

	t.Run("drop minhash function field succeeds", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar},
				{FieldID: 102, Name: "minhash_vec", DataType: schemapb.DataType_BinaryVector},
				{FieldID: 103, Name: "vec_other", DataType: schemapb.DataType_FloatVector},
			},
			Functions: []*schemapb.FunctionSchema{
				{
					Name: "minhash_func", Type: schemapb.FunctionType_MinHash,
					InputFieldNames: []string{"text"}, OutputFieldNames: []string{"minhash_vec"},
				},
			},
		}
		err := validateDropFunction(schema, "minhash_func", true)
		assert.NoError(t, err)
	})

	t.Run("drop text embedding function field succeeds", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar},
				{FieldID: 102, Name: "vec_func_out", DataType: schemapb.DataType_FloatVector},
				{FieldID: 103, Name: "vec_other", DataType: schemapb.DataType_FloatVector},
			},
			Functions: []*schemapb.FunctionSchema{
				{
					Name: "embed_func", Type: schemapb.FunctionType_TextEmbedding,
					InputFieldNames: []string{"text"}, OutputFieldNames: []string{"vec_func_out"},
				},
			},
		}
		err := validateDropFunction(schema, "embed_func", true)
		assert.NoError(t, err)
	})

	t.Run("drop function on a collection without vector field", func(t *testing.T) {
		// removedVectors is 0 here; the guard must not fire because 0 >= 0.
		schema := &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar},
				{FieldID: 102, Name: "label", DataType: schemapb.DataType_VarChar, IsFunctionOutput: true},
			},
			Functions: []*schemapb.FunctionSchema{
				{
					Name: "label_func", Type: schemapb.FunctionType_Unknown,
					InputFieldNames: []string{"text"}, OutputFieldNames: []string{"label"},
				},
			},
		}
		err := validateDropFunction(schema, "label_func", true)
		assert.NoError(t, err)
	})

	t.Run("drop function field would leave no vector field", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar},
				{FieldID: 102, Name: "sparse_vec", DataType: schemapb.DataType_SparseFloatVector},
			},
			Functions: []*schemapb.FunctionSchema{
				{
					Name: "bm25_func", Type: schemapb.FunctionType_BM25,
					InputFieldNames: []string{"text"}, OutputFieldNames: []string{"sparse_vec"},
				},
			},
		}
		assert.NoError(t, validateDropFunction(schema, "bm25_func", true))
		withCollectionWithoutVectorDisabled(func() {
			err := validateDropFunction(schema, "bm25_func", true)
			assert.Error(t, err)
			assert.Contains(t, err.Error(), "would leave no vector field")
		})
	})

	t.Run("drop function field preserves vector in struct array field", func(t *testing.T) {
		schema := &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar},
				{FieldID: 102, Name: "sparse_vec", DataType: schemapb.DataType_SparseFloatVector},
			},
			StructArrayFields: []*schemapb.StructArrayFieldSchema{
				{
					FieldID: 103, Name: "paragraphs",
					Fields: []*schemapb.FieldSchema{
						{FieldID: 104, Name: "para_embed", DataType: schemapb.DataType_ArrayOfVector},
					},
				},
			},
			Functions: []*schemapb.FunctionSchema{
				{
					Name: "bm25_func", Type: schemapb.FunctionType_BM25,
					InputFieldNames: []string{"text"}, OutputFieldNames: []string{"sparse_vec"},
				},
			},
		}
		err := validateDropFunction(schema, "bm25_func", true)
		assert.NoError(t, err)
	})
}

// withCollectionWithoutVectorDisabled runs fn with
// common.enableCollectionWithoutVector turned off: a schema change that would
// leave a collection with no vector field is rejected then.
func withCollectionWithoutVectorDisabled(fn func()) {
	key := paramtable.Get().CommonCfg.EnableCollectionWithoutVector.Key
	paramtable.Get().Save(key, "false")
	defer paramtable.Get().Reset(key)
	fn()
}

func TestCreateCollectionTaskOrdinaryExternalStruct(t *testing.T) {
	for _, mapping := range []string{"", "raw_items[other]"} {
		t.Run(fmt.Sprintf("mapping=%s", mapping), func(t *testing.T) {
			ctx := context.Background()
			schema := &schemapb.CollectionSchema{
				Name: "external_struct", ExternalSource: "s3://bucket/data",
				ExternalSpec:      `{"format":"parquet","extfs":{"cloud_provider":"aws","region":"us-east-1","anonymous":"true"}}`,
				Fields:            []*schemapb.FieldSchema{{Name: "vec", DataType: schemapb.DataType_FloatVector, ExternalField: "vec", TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "8"}}}},
				StructArrayFields: []*schemapb.StructArrayFieldSchema{{Name: "items", ExternalField: "raw_items", Fields: []*schemapb.FieldSchema{{Name: "score", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, ExternalField: mapping, TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "16"}}}}}},
			}
			encoded, err := proto.Marshal(schema)
			require.NoError(t, err)
			task := &CreateCollectionTask{ctx: ctx, Condition: NewTaskCondition(ctx), CreateCollectionRequest: &milvuspb.CreateCollectionRequest{CollectionName: schema.Name, Schema: encoded, ShardsNum: 1}}
			require.NoError(t, task.OnEnqueue())
			err = task.PreExecute(ctx)
			if mapping != "" {
				require.ErrorContains(t, err, "must map to")
				return
			}
			require.NoError(t, err)
			resolved := &schemapb.CollectionSchema{}
			require.NoError(t, proto.Unmarshal(task.Schema, resolved))
			parent := resolved.GetStructArrayFields()[0]
			child := parent.GetFields()[0]
			require.True(t, parent.GetNullable())
			require.True(t, child.GetNullable())
			require.Equal(t, "raw_items", parent.GetExternalField())
			require.Equal(t, "items[score]", child.GetName())
			require.Equal(t, "raw_items[score]", child.GetExternalField())
			pk, err := typeutil.GetPrimaryFieldSchema(resolved)
			require.NoError(t, err)
			require.Equal(t, common.VirtualPKFieldName, pk.GetName())
			require.False(t, pk.GetNullable())
		})
	}
}

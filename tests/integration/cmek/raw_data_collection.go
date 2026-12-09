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

//go:build test && dynamic

package cmek

import (
	"context"
	"strconv"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
	"github.com/milvus-io/milvus/tests/integration"
)

const RawDataDim = 8

// RawDataCampaign describes one shared scalar, vector, or StructArray scenario.
type RawDataCampaign struct {
	name       string
	Schema     *schemapb.CollectionSchema
	fields     []*schemapb.FieldData
	LoadFields []string
	search     bool
	shardsNum  int32
	checkRows  func(*RawDataSuite, context.Context, string)
}

// PrepareRawDataCollection creates a collection that can accept more batches.
func (s *RawDataSuite) PrepareRawDataCollection(ctx context.Context, c RawDataCampaign) *milvuspb.DescribeCollectionResponse {
	return s.PrepareRawDataCollectionFor(ctx, s.T(), c)
}

// PrepareRawDataCollectionFor ties collection cleanup to the test that owns the data.
func (s *RawDataSuite) PrepareRawDataCollectionFor(ctx context.Context, owner *testing.T, c RawDataCampaign) *milvuspb.DescribeCollectionResponse {
	collection := "cmek_raw_" + c.name + "_" + funcutil.GenRandomStr()
	shardsNum := c.shardsNum
	if shardsNum == 0 {
		shardsNum = common.DefaultShardsNum
	}
	c.Schema.Name = collection
	encoded, err := proto.Marshal(c.Schema)
	s.Require().NoError(err)
	status, err := s.Cluster.MilvusClient.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{
		DbName: s.DBName, CollectionName: collection, Schema: encoded, ShardsNum: shardsNum,
	})
	s.Require().NoError(merr.CheckRPCCall(status, err))
	dbName := s.DBName
	owner.Cleanup(func() { s.cleanupRawCollectionInDB(dbName, collection) })
	description, err := s.Cluster.MilvusClient.DescribeCollection(ctx, &milvuspb.DescribeCollectionRequest{DbName: s.DBName, CollectionName: collection})
	s.Require().NoError(merr.CheckRPCCall(description, err))
	expectedEZ := ""
	if s.EZID != 0 {
		expectedEZ = strconv.FormatInt(s.EZID, 10)
	}
	s.Require().Equal(expectedEZ, PropertyValue(description.GetProperties(), common.EncryptionEzIDKey))
	s.Require().Equal(expectedEZ, PropertyValue(description.GetSchema().GetProperties(), common.EncryptionEzIDKey))
	if description.GetSchema().GetEnableDynamicField() {
		// The public schema omits $meta. Keep its user-facing struct names,
		// and obtain the dynamic field ID from the coordinator's full schema.
		internal, err := s.Cluster.MixCoordClient.DescribeCollection(ctx, &milvuspb.DescribeCollectionRequest{
			Base:   &commonpb.MsgBase{MsgType: commonpb.MsgType_DescribeCollection},
			DbName: s.DBName, CollectionName: collection,
		})
		s.Require().NoError(merr.CheckRPCCall(internal, err))
		s.Require().Equal(description.GetCollectionID(), internal.GetCollectionID())
		for _, field := range internal.GetSchema().GetFields() {
			if field.GetIsDynamic() {
				description.Schema.Fields = append(description.Schema.Fields, field)
			}
		}
	}
	s.bindRawDataFieldIDs(description.GetSchema(), c.fields)
	// Finish logical-index broadcasts before insert/flush starts the segment lifecycle.
	s.createRawVectorIndexes(ctx, collection, description.GetSchema())
	return description
}

func (s *RawDataSuite) InsertRawDataBatch(ctx context.Context, description *milvuspb.DescribeCollectionResponse, fields []*schemapb.FieldData, rows int) *milvuspb.MutationResult {
	s.bindRawDataFieldIDs(description.GetSchema(), fields)
	insert, err := s.Cluster.MilvusClient.Insert(ctx, &milvuspb.InsertRequest{
		DbName: s.DBName, CollectionName: description.GetCollectionName(), FieldsData: fields,
		HashKeys: integration.GenerateHashKeys(rows), NumRows: uint32(rows),
	})
	s.Require().NoError(merr.CheckRPCCall(insert, err))
	s.Require().Equal(int64(rows), insert.GetInsertCnt())
	return insert
}

func (s *RawDataSuite) bindRawDataFieldIDs(schema *schemapb.CollectionSchema, data []*schemapb.FieldData) {
	ids := make(map[string]int64)
	for _, field := range schema.GetFields() {
		ids[field.GetName()] = field.GetFieldID()
	}
	for _, field := range schema.GetStructArrayFields() {
		ids[field.GetName()] = field.GetFieldID()
		for _, child := range field.GetFields() {
			ids[typeutil.ConcatStructFieldName(field.GetName(), child.GetName())] = child.GetFieldID()
		}
	}
	for _, field := range data {
		field.FieldId = ids[field.GetFieldName()]
		s.Require().Positive(field.FieldId, "field %s is missing from accepted schema", field.GetFieldName())
		for _, child := range field.GetStructArrays().GetFields() {
			name := typeutil.ConcatStructFieldName(field.GetFieldName(), child.GetFieldName())
			child.FieldId = ids[name]
			s.Require().Positive(child.FieldId, "field %s is missing from accepted schema", name)
		}
	}
}

func RequestedFieldIDs(schema *schemapb.CollectionSchema, names []string) []int64 {
	fields := make(map[string][]int64)
	for _, field := range schema.GetFields() {
		fields[field.GetName()] = []int64{field.GetFieldID()}
	}
	for _, field := range schema.GetStructArrayFields() {
		for _, child := range field.GetFields() {
			fields[field.GetName()] = append(fields[field.GetName()], child.GetFieldID())
		}
	}
	var ids []int64
	for _, name := range names {
		ids = append(ids, fields[name]...)
	}
	return ids
}

func vectorSchema(name string, dataType schemapb.DataType, dim int) *schemapb.FieldSchema {
	field := &schemapb.FieldSchema{Name: name, DataType: dataType}
	if dataType != schemapb.DataType_SparseFloatVector {
		field.TypeParams = []*commonpb.KeyValuePair{{Key: common.DimKey, Value: strconv.Itoa(dim)}}
	}
	return field
}

func fieldDataByName(fields []*schemapb.FieldData) map[string]*schemapb.FieldData {
	result := make(map[string]*schemapb.FieldData, len(fields))
	for _, field := range fields {
		result[field.GetFieldName()] = field
	}
	return result
}

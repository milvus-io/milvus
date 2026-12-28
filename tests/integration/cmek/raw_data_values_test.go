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

package cmek

import (
	"context"
	"fmt"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/testutils"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func newRawValuesCampaign() rawDataCampaign {
	// Insert carries compact columns. Row 0 supplies no value, row 1 supplies
	// an explicit empty value (zero for score), and row 2 has ordinary data.
	valid := make([]bool, rawDataRows)
	labels := make([]string, rawDataRows-1)
	scores := make([]int64, rawDataRows-1)
	for i := 1; i < rawDataRows; i++ {
		valid[i] = true
		if i > 1 {
			labels[i-1] = fmt.Sprintf("label-%d", i)
			scores[i-1] = int64(i)
		}
	}
	values := deterministicArrayField("numbers", schemapb.DataType_Int64, rawDataRows-1)
	values.GetScalars().GetArrayData().Data[0].GetLongData().Data = nil
	label := stringFieldData("label", labels)
	score := newInt64FieldData("score", scores)
	for _, field := range []*schemapb.FieldData{label, values, score} {
		typeutil.SetFieldDataValidData(field, valid)
	}
	return rawDataCampaign{
		name: "values", shardsNum: 1,
		schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
			{Name: fixturePrimaryKey, IsPrimaryKey: true, DataType: schemapb.DataType_Int64},
			{Name: "label", DataType: schemapb.DataType_VarChar, Nullable: true, TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxLengthKey, Value: "64"}}},
			{Name: "numbers", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, Nullable: true, TypeParams: []*commonpb.KeyValuePair{{Key: common.MaxCapacityKey, Value: "4"}}},
			{Name: "score", DataType: schemapb.DataType_Int64, DefaultValue: &schemapb.ValueField{Data: &schemapb.ValueField_LongData{LongData: 73}}},
			vectorSchema("helper", schemapb.DataType_FloatVector, rawDataDim),
		}},
		fields:     []*schemapb.FieldData{testutils.NewInt64FieldData(fixturePrimaryKey, rawDataRows), label, values, score, deterministicFloatVectors("helper", rawDataRows, rawDataDim)},
		loadFields: []string{fixturePrimaryKey, "label", "numbers", "score", "helper"},
		checkRows:  (*rawDataSuite).assertRawValues,
	}
}

func (s *rawDataSuite) assertRawValues(ctx context.Context, collection string) {
	result, err := s.Cluster.MilvusClient.Query(ctx, &milvuspb.QueryRequest{
		DbName: s.dbName, CollectionName: collection, Expr: fixturePrimaryKey + " in [0, 1, 2]",
		OutputFields:     []string{fixturePrimaryKey, "label", "numbers", "score"},
		ConsistencyLevel: commonpb.ConsistencyLevel_Strong,
	})
	s.Require().NoError(merr.CheckRPCCall(result, err))
	fields := fieldDataByName(result.GetFieldsData())
	s.Require().Equal([]int64{0, 1, 2}, fields[fixturePrimaryKey].GetScalars().GetLongData().GetData())
	s.Require().Equal([]int64{73, 0, 2}, fields["score"].GetScalars().GetLongData().GetData())
	for _, name := range []string{"label", "numbers"} {
		s.Require().Equal([]bool{false, true, true}, typeutil.GetFieldDataValidData(fields[name]), name)
	}
	labels := fields["label"].GetScalars().GetStringData().GetData()
	s.Require().Len(labels, 3)
	s.Require().Equal([]string{"", "label-2"}, labels[1:])
	numbers := fields["numbers"].GetScalars().GetArrayData().GetData()
	s.Require().Len(numbers, 3)
	s.Require().Empty(numbers[1].GetLongData().GetData())
	s.Require().Equal([]int64{1, 2}, numbers[2].GetLongData().GetData())
}

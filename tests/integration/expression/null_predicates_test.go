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

package expression

import (
	"context"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
	"github.com/milvus-io/milvus/tests/integration"
)

func (s *ExpressionSuite) TestNullPredicatesWithJSONPathIndex() {
	restore := s.Cluster.MustModifyMilvusConfig(map[string]string{
		"indexCoord.segment.minSegmentNumRowsToEnableIndex": "1",
		"rootCoord.minSegmentSizeToEnableIndex":             "1",
	})
	defer restore()
	ctx, cancel := context.WithTimeout(s.Cluster.GetContext(), 2*time.Minute)
	defer cancel()
	s.checkNullPredicates(ctx)
}

func (s *ExpressionSuite) checkNullPredicates(ctx context.Context) {
	client, require := s.Cluster.MilvusClient, s.Require()
	name := "NullPredicates" + funcutil.GenRandomStr()
	schema, err := proto.Marshal(&schemapb.CollectionSchema{Name: name, Fields: []*schemapb.FieldSchema{
		{Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{Name: "vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: "4"}}},
		{Name: "doc", DataType: schemapb.DataType_JSON, Nullable: true},
		{
			Name: "arr", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64, Nullable: true, ElementNullable: true,
			TypeParams: []*commonpb.KeyValuePair{{Key: "max_capacity", Value: "2"}},
		},
	}})
	require.NoError(err)
	require.NoError(merr.CheckRPCCall(client.CreateCollection(ctx, &milvuspb.CreateCollectionRequest{
		CollectionName: name, Schema: schema, ShardsNum: 1,
	})))
	defer func() {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
		defer cancel()
		require.NoError(merr.CheckRPCCall(client.DropCollection(cleanupCtx, &milvuspb.DropCollectionRequest{CollectionName: name})))
	}()
	require.NoError(merr.CheckRPCCall(client.CreateIndex(ctx, &milvuspb.CreateIndexRequest{
		CollectionName: name, FieldName: "vec", IndexName: "idx_vec",
		ExtraParams: []*commonpb.KeyValuePair{{Key: "index_type", Value: "FLAT"}, {Key: "metric_type", Value: "L2"}},
	})))
	load := func() {
		require.NoError(merr.CheckRPCCall(client.LoadCollection(ctx, &milvuspb.LoadCollectionRequest{CollectionName: name})))
		s.WaitForLoad(ctx, name)
	}
	load()
	// Row 1 is SQL NULL in both columns. The wire format omits null rows and null elements.
	docs := []string{
		`null`, `{}`, `{"a":null}`, `{"a":""}`, `{"a":[]}`, `{"a":{}}`,
		`{"a":[null,{}]}`, `{"a":{"0":null}}`, `{"a":1}`, `{"a":"abc"}`, `{"a":"xyz"}`,
	}
	n := len(docs) + 1
	valid := make([]bool, n)
	jsonData := &schemapb.JSONArray{}
	arrayData := &schemapb.ArrayArray{ElementType: schemapb.DataType_Int64}
	for i, doc := range docs {
		valid[i+1] = true
		jsonData.Data = append(jsonData.Data, []byte(doc))
		values, mask := []int64{11, 12}, []bool{true, true}
		switch i + 2 {
		case 2: // []
			values, mask = nil, nil
		case 3: // [null, 12]
			values, mask = []int64{12}, []bool{false, true}
		case 4: // [11, null]
			values, mask = []int64{11}, []bool{true, false}
		}
		arrayData.Data = append(arrayData.Data, &schemapb.ScalarField{
			Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: values}}, ValidData: mask,
		})
	}
	nullable := func(field string, typ schemapb.DataType, data *schemapb.ScalarField) *schemapb.FieldData {
		fd := &schemapb.FieldData{FieldName: field, Type: typ, Field: &schemapb.FieldData_Scalars{Scalars: data}}
		typeutil.SetFieldDataValidData(fd, valid)
		return fd
	}
	require.NoError(merr.CheckRPCCall(client.Insert(ctx, &milvuspb.InsertRequest{
		CollectionName: name, NumRows: uint32(n), HashKeys: integration.GenerateHashKeys(n),
		FieldsData: []*schemapb.FieldData{
			integration.NewInt64FieldDataWithStart("pk", n, 1), integration.NewFloatVectorFieldData("vec", n, 4),
			nullable("doc", schemapb.DataType_JSON, &schemapb.ScalarField{Data: &schemapb.ScalarField_JsonData{JsonData: jsonData}}),
			nullable("arr", schemapb.DataType_Array, &schemapb.ScalarField{Data: &schemapb.ScalarField_ArrayData{ArrayData: arrayData}}),
		},
	})))
	check := func(stage string, params ...*commonpb.KeyValuePair) {
		for _, tc := range []struct {
			expr string
			ids  []int64
		}{
			{`doc IS NULL`, []int64{1}},
			{`doc IS JSON_NULL`, []int64{2}},
			{`exists doc["a"]`, []int64{4, 5, 6, 7, 8, 9, 10, 11, 12}},
			{`not exists doc["a"]`, []int64{1, 2, 3}},
			{`doc["a"] IS NULL`, []int64{1, 2, 3}},
			{`doc["a"] IS JSON_NULL`, []int64{4}},
			{`doc["a"][0] IS JSON_NULL`, []int64{8, 9}},
			{`doc["a"]["0"] IS JSON_NULL`, []int64{8, 9}},
			{`doc["a"] == 1`, []int64{10}},
			{`not (doc["a"] == "abc")`, []int64{5, 12}},
			{`arr[0] IS NULL`, []int64{1, 2, 3}},
			{`arr[1] IS NULL`, []int64{1, 2, 4}},
			{`arr[1] IS NOT NULL`, []int64{3, 5, 6, 7, 8, 9, 10, 11, 12}},
		} {
			res, err := client.Query(ctx, &milvuspb.QueryRequest{
				CollectionName: name, Expr: tc.expr, OutputFields: []string{"pk"},
				ConsistencyLevel: commonpb.ConsistencyLevel_Strong, QueryParams: params,
			})
			require.NoError(merr.CheckRPCCall(res, err), "%s %s", stage, tc.expr)
			require.Len(res.GetFieldsData(), 1)
			require.ElementsMatch(tc.ids, res.GetFieldsData()[0].GetScalars().GetLongData().GetData(), "%s %s", stage, tc.expr)
		}
	}
	check("growing")
	flush, err := client.Flush(ctx, &milvuspb.FlushRequest{CollectionNames: []string{name}})
	require.NoError(merr.CheckRPCCall(flush, err))
	s.WaitForFlush(ctx, flush.GetFlushCollSegIDs()[name].GetData(), flush.GetCollFlushTs()[name], "", name)
	require.NoError(merr.CheckRPCCall(client.ReleaseCollection(ctx, &milvuspb.ReleaseCollectionRequest{CollectionName: name})))
	require.NoError(merr.CheckRPCCall(client.CreateIndex(ctx, &milvuspb.CreateIndexRequest{
		CollectionName: name, FieldName: "doc", IndexName: "idx_doc",
		ExtraParams: []*commonpb.KeyValuePair{
			{Key: "index_type", Value: "INVERTED"}, {Key: "json_cast_type", Value: "varchar"}, {Key: "json_path", Value: `doc["a"]`},
		},
	})))
	s.WaitForIndexBuiltWithIndexName(ctx, name, "doc", "idx_doc")
	desc, err := client.DescribeIndex(ctx, &milvuspb.DescribeIndexRequest{CollectionName: name, IndexName: "idx_doc"})
	require.NoError(merr.CheckRPCCall(desc, err))
	require.Len(desc.GetIndexDescriptions(), 1)
	index := desc.GetIndexDescriptions()[0]
	require.Equal(int64(n), index.GetIndexedRows())
	// A segment below the build threshold can report all rows indexed
	// without a physical index. This test needs the packed format (v3+).
	require.GreaterOrEqual(index.GetMinIndexVersion(), int32(3), "expected a packed JSON path index")
	require.LessOrEqual(index.GetMinIndexVersion(), index.GetMaxIndexVersion())
	load()
	check("sealed with varchar index", &commonpb.KeyValuePair{Key: "ignore_growing", Value: "true"})
}

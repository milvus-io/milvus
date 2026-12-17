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

package queryclient

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/testutils"
)

func TestQueryCompilationRejectsInvalidRequests(t *testing.T) {
	meta := testCollection(t, 1)
	schema := proto.Clone(meta.Schema.CollectionSchema).(*schemapb.CollectionSchema)
	schema.Fields = append(schema.Fields, &schemapb.FieldSchema{FieldID: 102, Name: "json", DataType: schemapb.DataType_JSON})
	meta.Schema = calcSchema(schema)
	client := booksClient(t, meta, func(*LegacyQueryRequest) (*LegacyQueryResult, error) {
		t.Error("invalid request reached the scanner")
		return nil, merr.ErrServiceInternal
	})
	key := "not-an-integer"
	for _, tc := range []struct {
		name   string
		change func(*QueryRequest)
		want   error
	}{
		{"missing expression", func(r *QueryRequest) { r.Expr = "" }, merr.ErrParameterInvalid},
		{"invalid expression", func(r *QueryRequest) { r.Expr = "missing > 1" }, merr.ErrParameterInvalid},
		{"invalid delete", func(r *QueryRequest) {
			r.Expr = "missing > 1"
			r.Purpose = DeleteRead
			r.RequireComplete = true
			r.Time.BarrierMVCC = 1
		}, merr.ErrParameterInvalid},
		{"empty delete", func(r *QueryRequest) {
			r.Expr = ""
			r.Purpose = DeleteRead
			r.RequireComplete = true
			r.Time.BarrierMVCC = 1
		}, merr.ErrParameterInvalid},
		{"ids and expression", func(r *QueryRequest) { r.IDs = shardTestIDs(1) }, merr.ErrParameterInvalid},
		{"missing pk", func(r *QueryRequest) { r.Expr = ""; r.IDs = &schemapb.IDs{} }, merr.ErrParameterInvalid},
		{"wrong pk", func(r *QueryRequest) {
			r.Expr = ""
			r.IDs = &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: []string{"1"}}}}
		}, merr.ErrParameterInvalid},
		{"invalid zone", func(r *QueryRequest) { r.Timezone = "outside/the/universe" }, merr.ErrParameterInvalid},
		{"invalid limit", func(r *QueryRequest) { r.Limit = 0 }, merr.ErrParameterInvalid},
		{"overflow", func(r *QueryRequest) { r.Limit = 1<<63 - 1; r.Offset = 1 }, merr.ErrParameterInvalid},
		{"count paged", func(r *QueryRequest) { r.OutputFields = []string{"count(*)"}; r.Limit = 1 }, merr.ErrParameterInvalid},
		{"unknown field", func(r *QueryRequest) { r.OutputFields = []string{"missing"} }, merr.ErrParameterInvalid},
		{"unknown source", func(r *QueryRequest) { r.ReadFields = []string{"missing"} }, merr.ErrServiceInternal},
		{"message id", func(r *QueryRequest) { r.MessageID = func() (int64, error) { return 0, merr.ErrServiceUnavailable } }, merr.ErrServiceUnavailable},
		{"order without limit", func(r *QueryRequest) { r.OrderBy = []OrderByField{{Name: "id"}} }, merr.ErrParameterInvalid},
		{"order iterator", func(r *QueryRequest) {
			r.OrderBy = []OrderByField{{Name: "id"}}
			r.Iterator = &IteratorSpec{}
			r.Limit = 1
		}, merr.ErrParameterInvalid},
		{"order missing", func(r *QueryRequest) { r.OrderBy = []OrderByField{{Name: "missing"}}; r.Limit = 1 }, merr.ErrParameterInvalid},
		{"order json", func(r *QueryRequest) { r.OrderBy = []OrderByField{{Name: "json"}}; r.Limit = 1 }, merr.ErrParameterInvalid},
		{"group missing", func(r *QueryRequest) { r.GroupBy = []string{"missing"} }, merr.ErrParameterInvalid},
		{"group json", func(r *QueryRequest) { r.GroupBy = []string{"json"} }, merr.ErrParameterInvalid},
		{"order aggregate", func(r *QueryRequest) {
			r.OutputFields = []string{"sum(tenant)"}
			r.GroupBy = []string{"id"}
			r.Limit = 5
			r.OrderBy = []OrderByField{{Name: "sum(tenant)"}}
		}, merr.ErrParameterInvalid},
		{"order outside group", func(r *QueryRequest) {
			r.GroupBy = []string{"tenant"}
			r.OrderBy = []OrderByField{{Name: "id"}}
			r.Limit = 5
		}, merr.ErrParameterInvalid},
		{"percentile iterator", func(r *QueryRequest) {
			r.OutputFields = []string{"percentile_cont(tenant, 0.5)"}
			r.Iterator = &IteratorSpec{}
		}, merr.ErrParameterInvalid},
		{"percentile unknown field", func(r *QueryRequest) { r.OutputFields = []string{"percentile_disc(missing, 0.5)"} }, merr.ErrParameterInvalid},
		{"percentile over range", func(r *QueryRequest) { r.OutputFields = []string{"percentile_cont(tenant, 2)"} }, merr.ErrParameterInvalid},
		{"invalid cursor", func(r *QueryRequest) { r.Iterator = &IteratorSpec{LastPK: &key} }, merr.ErrParameterInvalid},
		{"distance aggregation", func(r *QueryRequest) { r.OutputFields = []string{"count(*)"}; r.CalcDistance = &CalcDistanceRequest{} }, merr.ErrParameterInvalid},
		{"distance unnamed", func(r *QueryRequest) { r.CalcDistance = &CalcDistanceRequest{} }, merr.ErrParameterInvalid},
		{"distance no reference", func(r *QueryRequest) { r.CalcDistance = &CalcDistanceRequest{OutputName: "distance"} }, merr.ErrParameterInvalid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := booksQuery("tenant")
			req.Time.BeginTs = 123456789
			tc.change(req)
			out, err := client.Query(t.Context(), req)
			require.ErrorIs(t, err, tc.want)
			require.Nil(t, out)
		})
	}
}

func TestQueryCursorTypes(t *testing.T) {
	_, err := (&IteratorSpec{LastElementOffset: 1}).cursor(schemapb.DataType_Int64)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	key := ""
	cursor, err := (&IteratorSpec{LastPK: &key}).cursor(schemapb.DataType_VarChar)
	require.NoError(t, err)
	require.NotNil(t, cursor.LastStrPk)
	require.Empty(t, *cursor.LastStrPk)
	typed := &IteratorSpec{QueryCursor: cursor}
	got, err := typed.cursor(schemapb.DataType_VarChar)
	require.NoError(t, err)
	require.Same(t, cursor, got)
	_, err = typed.cursor(schemapb.DataType_Int64)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	typed.LastPK = &key
	_, err = typed.cursor(schemapb.DataType_VarChar)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	_, err = (&IteratorSpec{LastPK: &key}).cursor(schemapb.DataType_JSON)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
}

func TestQueryPartitionKeyAndDynamicProjection(t *testing.T) {
	meta := testCollection(t, 1)
	schema := proto.Clone(meta.Schema.CollectionSchema).(*schemapb.CollectionSchema)
	schema.Fields[1].IsPartitionKey = true
	schema.EnableDynamicField = true
	schema.Fields = append(schema.Fields, &schemapb.FieldSchema{FieldID: 102, Name: "$meta", DataType: schemapb.DataType_JSON, IsDynamic: true})
	meta.Schema = calcSchema(schema)
	meta.IndexedPartitionNames = []string{"p0", "p1", "p2"}
	client := booksClient(t, meta, func(r *LegacyQueryRequest) (*LegacyQueryResult, error) {
		assert.Len(t, r.Req.PartitionIDs, 1)
		var plan planpb.PlanNode
		assert.NoError(t, proto.Unmarshal(r.Req.SerializedExprPlan, &plan))
		assert.Equal(t, []string{"owner"}, plan.DynamicFields)
		assert.Contains(t, plan.OutputFieldIds, int64(102))
		return scanResult(), nil
	})
	req := booksQuery("$meta[\"owner\"]")
	req.Expr = "tenant == 42"
	out, err := client.Query(t.Context(), req)
	require.NoError(t, err)
	require.Len(t, out.Binding.PartitionIDs, 1)
	require.Contains(t, out.Result.OutputFields, "$meta[\"owner\"]")
	req.Expr = "tenant == 'not a number'"
	_, err = client.Query(t.Context(), req)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
}

func TestQueryStructTimeAndGeometry(t *testing.T) {
	meta := testCollection(t, 3)
	schema := proto.Clone(meta.Schema.CollectionSchema).(*schemapb.CollectionSchema)
	schema.Fields = append(schema.Fields,
		&schemapb.FieldSchema{Name: "geo", FieldID: 108, DataType: schemapb.DataType_Geometry},
		&schemapb.FieldSchema{Name: "event", FieldID: 109, DataType: schemapb.DataType_Timestamptz})
	schema.StructArrayFields = []*schemapb.StructArrayFieldSchema{{Name: "clips", FieldID: 200, Fields: []*schemapb.FieldSchema{
		{Name: "clips[size]", FieldID: 201, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64},
	}}}
	meta.Schema = calcSchema(schema)
	meta.Properties = []*commonpb.KeyValuePair{{Key: common.TimezoneKey, Value: "Asia/Shanghai"}}
	wkb, err := common.ConvertWKTToWKB("POINT (4 7)")
	require.NoError(t, err)
	stamp := time.Date(2025, 10, 21, 5, 6, 7, 0, time.UTC).UnixMicro()
	client := booksClient(t, meta, func(r *LegacyQueryRequest) (*LegacyQueryResult, error) {
		assert.ElementsMatch(t, []int64{100, 108, 109, 201, common.TimeStampField}, r.Req.OutputFieldsId)
		child := shardTestPercentileField([]int64{3, 5})
		child.FieldId, child.FieldName = 201, "clips[size]"
		geo := testutils.GenerateScalarFieldDataWithValue(schemapb.DataType_Geometry, "geo", 108, [][]byte{wkb})
		event := &schemapb.FieldData{FieldId: 109, Type: schemapb.DataType_Timestamptz, Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_TimestamptzData{TimestamptzData: &schemapb.TimestamptzArray{Data: []int64{stamp}}}},
		}}
		return scanResult(&internalpb.RetrieveResults{Ids: shardTestIDs(5), FieldsData: []*schemapb.FieldData{shardTestField(100, 5), child, geo, event}}), nil
	})
	req := booksQuery("clips", "geo", "event")
	req.Wire.TimeFields = []string{"year", "hour"}
	result, err := client.Query(t.Context(), req)
	require.NoError(t, err)
	fields := result.Result.FieldsData
	require.ElementsMatch(t, []string{"id", "clips", "geo", "event"}, result.Result.OutputFields)
	require.Equal(t, []string{"POINT (4 7)"}, queryField(fields, "geo").GetScalars().GetGeometryWktData().GetData())
	require.Equal(t, []int64{2025, 13}, queryField(fields, "event").GetScalars().GetArrayData().GetData()[0].GetLongData().GetData())
	clips := queryField(fields, "clips").GetStructArrays().GetFields()
	require.Len(t, clips, 1)
	require.Equal(t, "size", clips[0].GetFieldName())
	require.Equal(t, []int64{3, 5}, clips[0].GetScalars().GetArrayData().GetData()[0].GetLongData().GetData())
}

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
	"context"
	"math"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/util/querymeter"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/testutils"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestRetainedSearchReadUsesWinningBinding(t *testing.T) {
	parent := searchCollection(t, 0)
	now := time.Unix(1700000000, 0)
	b := &frame.ReadBinding{
		CollectionID: parent.CollectionID, DBName: "origin", ResolvedCollectionName: "books",
		ReadSchema: parent.Schema.CollectionSchema, BeginTs: tsoutil.ComposeTSByTime(now), GuaranteeTimestamp: tsoutil.ComposeTSByTime(now.Add(time.Second)),
		CollectionTTLTimestamps: tsoutil.ComposeTSByTime(now.Add(-time.Minute)), EntityTTLPhysicalTime: uint64(now.Add(time.Second).UnixMicro()),
		ConsistencyLevel: commonpb.ConsistencyLevel_Strong, PartitionIDs: []int64{7}, VChannels: []string{"p_1v0"},
	}
	ids := makeTestIntIDs([]int64{1})
	fields := []string{"id", "tenant"}
	var calls int
	// A retained read must succeed without metadata, even for an alias that
	// now names another collection and even when no shards won.
	client := testViewClient(t, ViewQueryClientConfig{})
	compiler := &searchCompiler{client: client, schema: parent.Schema, request: booksSearch(t)}
	scan := mockey.Mock((*shardScanner).queryRetainedPlans).To(func(_ context.Context, request *queryScanRequest) (*queryScanResult, error) {
		calls++
		r := request.Req
		assert.Equal(t, metrics.ReQueryLabel, r.QueryLabel)
		assert.Equal(t, b.CollectionID, r.CollectionID)
		assert.Equal(t, b.PartitionIDs, r.PartitionIDs)
		assert.Same(t, b.ReadSchema, request.Schema)
		assert.EqualValues(t, 0, r.SchemaVersion)
		assert.Equal(t, b.GuaranteeTimestamp, r.GuaranteeTimestamp)
		assert.Equal(t, b.EntityTTLPhysicalTime, r.EntityTtlPhysicalTime)
		assert.Equal(t, b.CollectionTTLTimestamps, r.CollectionTtlTimestamps)
		assert.EqualValues(t, typeutil.Unlimited, r.Limit)
		assert.NotNil(t, request.Plans)
		assert.False(t, request.AllowStreaming)
		assert.Len(t, request.Plans, 1)
		row := booksRows(1)
		row.ScannedRemoteBytes, row.ScannedTotalBytes = 10, 17
		return scanResult(row), nil
	}).Build()
	defer scan.UnPatch()
	_, _, err := compiler.fetchFields(t.Context(), frame.ExecutionMeta{Binding: b}, ids, fields)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	require.Zero(t, calls)
	for _, plans := range [][]frame.ShardPlan{{}, {{ShardID: qviews.ShardID{VChannel: "p_1v0"}, Mvcc: &viewpb.QueryPlanMVCC{TransformingTimetick: 17, GrowingTimetick: 19}}}} {
		result, cost, err := compiler.fetchFields(t.Context(), frame.NewExecutionMeta(b, plans), ids, fields)
		require.NoError(t, err)
		require.Equal(t, frame.FieldsFromRetainedRead, result.Source)
		if len(plans) > 0 {
			require.EqualValues(t, 10, cost.ScannedRemoteBytes)
			require.EqualValues(t, 17, cost.ScannedTotalBytes)
		}
	}
	require.Equal(t, 1, calls, "the empty selection must not dispatch")
}

func TestRetainedSearchRawProjectionMatchesQuery(t *testing.T) {
	parent := searchCollection(t, 17)
	schema := parent.Schema.CollectionSchema
	schema.EnableDynamicField = true
	schema.Fields = append(schema.Fields,
		&schemapb.FieldSchema{FieldID: 103, Name: "$meta", DataType: schemapb.DataType_JSON, IsDynamic: true},
		&schemapb.FieldSchema{FieldID: 104, Name: "payload", DataType: schemapb.DataType_JSON},
		&schemapb.FieldSchema{FieldID: 108, Name: "geo", DataType: schemapb.DataType_Geometry},
		&schemapb.FieldSchema{FieldID: 109, Name: "event", DataType: schemapb.DataType_Timestamptz})
	schema.StructArrayFields = []*schemapb.StructArrayFieldSchema{{Name: "clips", FieldID: 200, Fields: []*schemapb.FieldSchema{
		{Name: "clips[size]", FieldID: 201, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_Int64},
	}}}
	parent.Schema = calcSchema(schema)
	meta := frame.NewExecutionMeta(&frame.ReadBinding{
		CollectionID: parent.CollectionID, ReadSchema: schema, DBName: "db", ResolvedCollectionName: "books",
	}, winningPlans())
	wkb, err := common.ConvertWKTToWKB("POINT (4 7)")
	require.NoError(t, err)
	ids := shardTestIDs(5)
	stamp := time.Date(2025, 10, 21, 5, 6, 7, 0, time.UTC).UnixMicro()
	for _, tc := range []struct {
		field   string
		dynamic []string
	}{
		{"owner", []string{"owner"}},
		{"$meta", nil},
	} {
		t.Run(tc.field, func(t *testing.T) {
			calls := 0
			client := booksClient(t, parent, func(r *queryScanRequest) (*queryScanResult, error) {
				calls++
				assert.True(t, r.Req.IgnoreGrowing)
				assert.True(t, r.Req.CollectQueryReadUsage)
				assert.Equal(t, "reader", r.Req.Username)
				assert.Equal(t, metrics.ReQueryLabel, r.Req.QueryLabel)
				assert.ElementsMatch(t, []int64{100, 103, 104, 108, 109, 201, common.TimeStampField}, r.Req.OutputFieldsId)
				var plan planpb.PlanNode
				assert.NoError(t, proto.Unmarshal(r.Req.SerializedExprPlan, &plan))
				assert.ElementsMatch(t, tc.dynamic, plan.DynamicFields)
				assert.ElementsMatch(t, r.Req.OutputFieldsId, plan.OutputFieldIds)
				assert.EqualValues(t, typeutil.Unlimited, plan.GetQuery().GetLimit())
				assert.True(t, proto.Equal(planparserv2.CreateRequeryPlan(parent.Schema.PkField, ids).GetQuery().GetPredicates(), plan.GetQuery().GetPredicates()))
				child := shardTestPercentileField([]int64{3, 5})
				child.FieldId, child.FieldName = 201, "clips[size]"
				dyn := testutils.GenerateScalarFieldDataWithValue(schemapb.DataType_JSON, "$meta", 103, [][]byte{[]byte(`{"owner":"A"}`)})
				dyn.IsDynamic = true
				payload := testutils.GenerateScalarFieldDataWithValue(schemapb.DataType_JSON, "payload", 104, [][]byte{[]byte(`{"key":1}`)})
				geo := testutils.GenerateScalarFieldDataWithValue(schemapb.DataType_Geometry, "geo", 108, [][]byte{wkb})
				event := &schemapb.FieldData{FieldId: 109, Type: schemapb.DataType_Timestamptz, Field: &schemapb.FieldData_Scalars{
					Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_TimestamptzData{TimestamptzData: &schemapb.TimestamptzArray{Data: []int64{stamp}}}},
				}}
				row := &internalpb.RetrieveResults{
					Ids: shardTestIDs(5), FieldsData: []*schemapb.FieldData{shardTestField(100, 5), dyn, payload, child, geo, event, shardTestField(common.TimeStampField, 42)},
					ScannedRemoteBytes: 8, ScannedTotalBytes: 21,
					CostAggregation: &internalpb.CostAggregation{QueryReadUsage: &internalpb.QueryReadUsage{DataBytes: 37, ValidityBits: map[int64]uint64{103: 3}}},
				}
				return scanResult(row), nil
			})
			fields := []string{tc.field, "payload", "clips", "geo", "event"}
			req := booksSearch(t)
			req.Wire.NotReturnAllMeta = len(tc.dynamic) > 0
			req.Username, req.IgnoreGrowing, req.CollectReadUsage = "reader", true, true
			compiler := &searchCompiler{client: client, schema: parent.Schema, request: req, resolvedTimezoneStr: "Asia/Shanghai"}
			// Keep the public raw Query path as a compatibility oracle.
			reference, err := client.Query(t.Context(), &QueryRequest{
				ReadRequest: ReadRequest{
					DBName: "db", CollectionName: "books", Time: TimeSpec{Retained: &meta}, OutputFields: fields,
					Timezone: compiler.resolvedTimezoneStr, CollectReadUsage: true, Wire: WireOptions{Raw: true, NotReturnAllMeta: req.Wire.NotReturnAllMeta},
				},
				Purpose: QueryRead, IDs: ids, Limit: typeutil.Unlimited, Username: req.Username, IgnoreGrowing: true,
			})
			require.NoError(t, err)
			ctx, usage := querymeter.WithSearchUsage(t.Context())
			require.NoError(t, usage.AddRead(&internalpb.QueryReadUsage{DataBytes: 10, ValidityBits: map[int64]uint64{103: 5}}))
			out, cost, err := compiler.fetchFields(ctx, meta, ids, fields)
			require.NoError(t, err)
			require.Equal(t, 2, calls)
			require.Equal(t, reference.ScanCost, cost)
			require.Len(t, out.Fields, 6)
			for i, f := range out.Fields {
				require.True(t, proto.Equal(reference.Result.FieldsData[i], f), "field %s", f.GetFieldName())
			}
			require.True(t, queryField(out.Fields, "$meta").GetIsDynamic())
			require.Equal(t, []int64{stamp}, queryField(out.Fields, "event").GetScalars().GetTimestamptzData().GetData())
			require.Equal(t, []string{"POINT (4 7)"}, queryField(out.Fields, "geo").GetScalars().GetGeometryWktData().GetData())
			require.NotNil(t, queryField(out.Fields, "clips[size]"))
			report, err := usage.Bytes(0)
			require.NoError(t, err)
			require.EqualValues(t, 48, report.Queried, "round validity bits only once")
		})
	}
}

func TestRetainedSearchRejectsInvalidProjectionAndMetering(t *testing.T) {
	parent := searchCollection(t, 1)
	client := testViewClient(t, ViewQueryClientConfig{})
	compiler := &searchCompiler{client: client, schema: parent.Schema, request: booksSearch(t)}
	meta := frame.NewExecutionMeta(&frame.ReadBinding{ReadSchema: parent.Schema.CollectionSchema}, winningPlans())
	ids := shardTestIDs(5)
	_, _, err := compiler.fetchFields(t.Context(), meta, &schemapb.IDs{}, []string{"id"})
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	_, _, err = compiler.fetchFields(t.Context(), meta, ids, []string{"missing"})
	require.ErrorIs(t, err, merr.ErrParameterInvalid)

	compiler.request.CollectReadUsage = true
	row := booksRows(5)
	dispatch := mockey.Mock((*shardScanner).queryRetainedPlans).Return(scanResult(row), nil).Build()
	defer dispatch.UnPatch()
	_, _, err = compiler.fetchFields(t.Context(), meta, ids, []string{"id"})
	require.ErrorContains(t, err, "did not report read usage")
	ctx, usage := querymeter.WithSearchUsage(t.Context())
	require.NoError(t, usage.AddRead(&internalpb.QueryReadUsage{DataBytes: math.MaxUint64}))
	row.CostAggregation = &internalpb.CostAggregation{QueryReadUsage: &internalpb.QueryReadUsage{DataBytes: 1}}
	_, _, err = compiler.fetchFields(ctx, meta, ids, []string{"id"})
	require.ErrorContains(t, err, "exceeds the byte counter")
}

func TestRetainedSearchPreservesDuplicatePKFailure(t *testing.T) {
	parent := searchCollection(t, 1)
	compiler := &searchCompiler{schema: parent.Schema, request: booksSearch(t)}
	meta := frame.NewExecutionMeta(&frame.ReadBinding{ReadSchema: parent.Schema.CollectionSchema}, winningPlans())
	compiler.client = booksClient(t, parent, func(*queryScanRequest) (*queryScanResult, error) {
		return scanResult(booksRows(5), booksRows(5)), nil
	})
	out, cost, err := compiler.fetchFields(t.Context(), meta, shardTestIDs(5), []string{"id", "tenant"})
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	require.ErrorContains(t, err, "duplicate PK")
	require.Nil(t, out)
	require.Zero(t, cost)
}

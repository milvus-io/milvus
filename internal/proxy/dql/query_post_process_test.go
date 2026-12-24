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

package dql

import (
	"context"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/function/chain"
	"github.com/milvus-io/milvus/internal/util/function/chain/types"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/commonpbutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func postProcessPipeline(t *testing.T, pb *schemapb.FunctionChain, proj chain.RetrieveProjection, limit, offset int64) *QueryPipeline {
	t.Helper()
	schema := testSchema()
	schema.Fields = append(schema.Fields, &schemapb.FieldSchema{FieldID: 102, Name: "$meta", IsDynamic: true, DataType: schemapb.DataType_JSON}, &schemapb.FieldSchema{FieldID: 103, Name: "embedding", DataType: schemapb.DataType_FloatVector})
	plan, err := chain.PrepareQueryPostProcessChain(pb, schema, proj)
	require.NoError(t, err)
	pipeline, err := NewQueryPipeline(schema, limit, offset, reduce.IReduceNoOrder, nil, nil, nil, nil, []int64{100}, nil, plan)
	require.NoError(t, err)
	return pipeline
}

func postProcessMeta(documents ...string) *schemapb.FieldData {
	var rows [][]byte
	for _, doc := range documents {
		rows = append(rows, []byte(doc))
	}
	return &schemapb.FieldData{FieldId: 102, FieldName: "$meta", Type: schemapb.DataType_JSON, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_JsonData{JsonData: &schemapb.JSONArray{Data: rows}}}}}
}

func TestPostProcessNumericPage(t *testing.T) {
	pb := queryPostProcessTestChain()
	decay := mapOp("weight", "decay", columnArg("matches"))
	decay.Expr.Params = map[string]*schemapb.FunctionParamValue{"function": chainStringParam("exp"), "origin": chainDoubleParam(2), "scale": chainDoubleParam(1)}
	combine := mapOp("weighted", "num_combine", columnArg("weight"), columnArg("pk"))
	round := mapOp("rounded", "round_decimal", columnArg("weighted"))
	round.Expr.Params["decimal"] = chainIntParam(2)
	pb.Ops = []*schemapb.FunctionChainOp{decay, combine, round, {Op: "sort", Inputs: []string{"rounded"}}}
	pb.OutputColumns = []string{"rounded"}
	pipeline := postProcessPipeline(t, pb, chain.RetrieveProjection{}, 2, 1)
	result, err := pipeline.Execute(context.Background(), []*internalpb.RetrieveResults{computedQueryInput([]int64{1, 3}), computedQueryInput([]int64{2, 4})})
	require.NoError(t, err)
	require.Len(t, result.FieldsData, 3)
	for i, name := range []string{"pk", "matches", "rounded"} {
		require.Equal(t, name, result.FieldsData[i].FieldName)
	}
	require.Equal(t, []int64{3, 2}, result.FieldsData[0].GetScalars().GetLongData().Data)
	require.Equal(t, []int64{3, 2}, result.FieldsData[1].GetScalars().GetLongData().Data)
	require.Equal(t, []float32{1.5, 2}, result.FieldsData[2].GetScalars().GetFloatData().Data)

	result.OutputFields = []string{"pk"}
	reconstructStructFieldDataForQuery(result, testSchema())
	require.ElementsMatch(t, []string{"pk", "matches", "rounded"}, result.OutputFields)
}

func TestPostProcessSortResultPayloads(t *testing.T) {
	pb := queryPostProcessTestChain()
	pb.OutputColumns = nil
	pb.Ops = []*schemapb.FunctionChainOp{{Op: "sort", Inputs: []string{"matches"}}}
	pipeline := postProcessPipeline(t, pb, chain.RetrieveProjection{HasDynamic: true}, 10, 0)
	src := computedQueryInput([]int64{1, 2})
	src.ComputedResults[0].GetScalars().GetLongData().Data = []int64{20, 10}
	src.ElementLevel = true
	src.ElementIndices = []*internalpb.ElementIndices{{Indices: []int32{5}}, {Indices: []int32{3, 6}}}
	src.FieldsData = append(src.FieldsData, postProcessMeta(`{"k":2}`, `{"k":1}`), &schemapb.FieldData{FieldId: 103, Type: schemapb.DataType_FloatVector, Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{Dim: 1, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: []float32{11, 12}}}}}})
	result, err := pipeline.Execute(context.Background(), []*internalpb.RetrieveResults{src})
	require.NoError(t, err)
	require.Len(t, result.FieldsData, 4)
	require.Equal(t, []int64{2, 1}, result.FieldsData[0].GetScalars().GetLongData().Data)
	require.Equal(t, [][]byte{[]byte(`{"k":1}`), []byte(`{"k":2}`)}, result.FieldsData[1].GetScalars().GetJsonData().Data)
	require.Equal(t, []float32{12, 11}, result.FieldsData[2].GetVectors().GetFloatVector().Data)
	require.Equal(t, []int64{10, 20}, result.FieldsData[3].GetScalars().GetLongData().Data)
	require.Len(t, result.ElementIndices, 2)
	require.Equal(t, []int64{3, 6}, result.ElementIndices[0].GetIndices().Data)
	require.Equal(t, []int64{5}, result.ElementIndices[1].GetIndices().Data)
}

func TestPostProcessDynamicInputs(t *testing.T) {
	pb := queryPostProcessTestChain()
	op := mapOp("combined", "num_combine", columnArg("views"), columnArg(`$meta["likes"]`))
	op.Params = map[string]*schemapb.FunctionParamValue{types.InputDataTypesParam: chainDataTypesParam(schemapb.DataType_Int64, schemapb.DataType_Int64)}
	pb.Ops = []*schemapb.FunctionChainOp{op}
	for _, keys := range [][]string{nil, {"views", "likes"}} {
		pipeline := postProcessPipeline(t, pb, chain.RetrieveProjection{HasDynamic: true, DynamicFields: keys}, 2, 0)
		src := computedQueryInput([]int64{1, 2})
		src.FieldsData = append(src.FieldsData, postProcessMeta(`{"views":2,"likes":3}`, `{"views":4,"likes":5}`))
		result, err := pipeline.Execute(context.Background(), []*internalpb.RetrieveResults{src})
		require.NoError(t, err)
		require.Equal(t, []float32{6, 20}, result.FieldsData[3].GetScalars().GetFloatData().Data)
	}
}

func TestPostProcessEmptyExports(t *testing.T) {
	pb := queryPostProcessTestChain()
	pb.OutputColumns = nil
	pipeline := postProcessPipeline(t, pb, chain.RetrieveProjection{}, 1, 0)
	_, err := pipeline.Execute(context.Background(), nil)
	require.NoError(t, err)
	_, err = pipeline.Execute(context.Background(), []*internalpb.RetrieveResults{computedQueryInput([]int64{1})})
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.ErrorContains(t, err, "absent from query results")
}

func TestPostProcessSortStoredFieldSkipsDynamicJSON(t *testing.T) {
	pb := queryPostProcessTestChain()
	pb.OutputColumns = nil
	pb.Ops = []*schemapb.FunctionChainOp{{Op: "sort", Inputs: []string{"pk"}}}
	pipeline := postProcessPipeline(t, pb, chain.RetrieveProjection{HasDynamic: true}, 1, 0)
	src := computedQueryInput([]int64{1})
	src.FieldsData = append(src.FieldsData, postProcessMeta("{"))
	result, err := pipeline.Execute(context.Background(), []*internalpb.RetrieveResults{src})
	require.NoError(t, err)
	require.Equal(t, [][]byte{[]byte("{")}, result.FieldsData[1].GetScalars().GetJsonData().Data)
}

func TestPostProcessRuntimeErrors(t *testing.T) {
	pb := queryPostProcessTestChain() // Its missing "id" input must be checked after output collisions.
	pipeline := postProcessPipeline(t, pb, chain.RetrieveProjection{HasDynamic: true}, 1, 0)
	for _, tc := range []struct {
		name, doc, computed string
		cause               error
		message             string
	}{
		{"upstream", `{}`, "combined", merr.ErrParameterInvalid, "conflicts"},
		{"dynamic", `{"combined":null}`, "matches", merr.ErrParameterInvalid, "conflicts"},
		{"malformed", `{`, "matches", merr.ErrDataIntegrity, "invalid JSON"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := computedQueryInput([]int64{1})
			src.ComputedResults[0].FieldName = tc.computed
			src.FieldsData = append(src.FieldsData, postProcessMeta(tc.doc))
			_, err := pipeline.Execute(context.Background(), []*internalpb.RetrieveResults{src})
			require.ErrorIs(t, err, tc.cause)
			require.ErrorContains(t, err, tc.message)
		})
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := pipeline.Execute(ctx, []*internalpb.RetrieveResults{computedQueryInput([]int64{1})})
	require.ErrorIs(t, err, context.Canceled)
}

func TestPostProcessFinalSize(t *testing.T) {
	paramtable.Init()
	item := &paramtable.Get().QuotaConfig.MaxOutputSize
	previous := item.GetValue()
	t.Cleanup(func() { require.NoError(t, paramtable.Get().Save(item.Key, previous)) })
	schema := testSchema()
	pb := queryPostProcessTestChain()
	pb.Ops = []*schemapb.FunctionChainOp{mapOp("combined", "num_combine", columnArg("pk"), columnArg("matches"))}
	exportPlan, err := chain.PrepareQueryPostProcessChain(pb, schema, chain.RetrieveProjection{})
	require.NoError(t, err)
	sortOnlyPB := queryPostProcessTestChain()
	sortOnlyPB.OutputColumns = nil
	sortOnlyPB.Ops = []*schemapb.FunctionChainOp{{Op: "sort", Inputs: []string{"pk"}}}
	sortOnlyPlan, err := chain.PrepareQueryPostProcessChain(sortOnlyPB, schema, chain.RetrieveProjection{})
	require.NoError(t, err)
	newTask := func(plan *chain.QueryPostProcessPlan) *QueryTask {
		buf := typeutil.NewConcurrentSet[*internalpb.RetrieveResults]()
		buf.Insert(computedQueryInput([]int64{1}))
		return &QueryTask{
			ctx:              context.Background(),
			RetrieveRequest:  &internalpb.RetrieveRequest{Base: commonpbutil.NewMsgBase(), OutputFieldsId: []int64{100}},
			schema:           mustNewSchemaInfo(schema),
			queryParams:      &queryParams{limit: 1, offset: 0, reduceType: reduce.IReduceNoOrder},
			userOutputFields: []string{"pk"},
			collectionName:   "test",
			postProcessPlan:  plan,
			resultBuf:        buf,
			internalTask:     true,
		}
	}

	require.NoError(t, paramtable.Get().Save(item.Key, "0"))
	baseline := newTask(nil)
	require.NoError(t, baseline.PostExecute(context.Background()))
	baselineSize := proto.Size(baseline.result)

	// The baseline result fits exactly. Only the new export crosses the limit.
	require.NoError(t, paramtable.Get().Save(item.Key, strconv.Itoa(baselineSize)))
	err = newTask(exportPlan).PostExecute(context.Background())
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.ErrorContains(t, err, "maxOutputSize Limit")

	require.NoError(t, paramtable.Get().Save(item.Key, "1"))
	// Search may discard large sort fields after the internal query returns.
	requery := newTask(nil)
	requery.reQuery = true
	require.NoError(t, requery.PostExecute(context.Background()))
	require.Greater(t, proto.Size(requery.result), 1)

	plain := newTask(nil)
	plain.internalTask = false
	require.NoError(t, plain.PostExecute(context.Background()))

	err = newTask(sortOnlyPlan).PostExecute(context.Background())
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.ErrorContains(t, err, "maxOutputSize Limit")

	require.NoError(t, paramtable.Get().Save(item.Key, "0"))
	require.NoError(t, newTask(exportPlan).PostExecute(context.Background()))
}

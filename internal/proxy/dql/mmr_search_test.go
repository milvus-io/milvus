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

package dql

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace/noop"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func mmrTestSchema() *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{
		Name: "mmr_collection",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "vec", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "2"}}},
			{FieldID: 102, Name: "tag", DataType: schemapb.DataType_Int64},
		},
	}
}

func mmrMultiFieldSchema() *schemapb.CollectionSchema {
	schema := mmrTestSchema()
	schema.Fields = append(schema.Fields, &schemapb.FieldSchema{
		FieldID: 103, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector,
	})
	return schema
}

func mmrFunctionScore(params ...*commonpb.KeyValuePair) *schemapb.FunctionScore {
	return &schemapb.FunctionScore{Functions: []*schemapb.FunctionSchema{{
		Name:   "mmr",
		Type:   schemapb.FunctionType_Rerank,
		Params: append([]*commonpb.KeyValuePair{{Key: "reranker", Value: "mmr"}}, params...),
	}}}
}

func TestSearchTask_MMRInitSearchRequest(t *testing.T) {
	paramtable.Init()
	ctx := context.Background()
	schemaInfo := mustNewSchemaInfo(mmrTestSchema())

	newRequest := func(limit, offset int, extra ...*commonpb.KeyValuePair) *milvuspb.SearchRequest {
		return &milvuspb.SearchRequest{
			CollectionName: "mmr_collection",
			OutputFields:   []string{"tag"},
			SearchParams: append([]*commonpb.KeyValuePair{
				{Key: AnnsFieldKey, Value: "vec"},
				{Key: TopKKey, Value: strconv.Itoa(limit)},
				{Key: OffsetKey, Value: strconv.Itoa(offset)},
				{Key: common.MetricTypeKey, Value: metric.COSINE},
				{Key: ParamsKey, Value: `{"nprobe": 10}`},
			}, extra...),
			SearchInput:   &milvuspb.SearchRequest_PlaceholderGroup{PlaceholderGroup: nil},
			FunctionScore: mmrFunctionScore(),
		}
	}
	newTask := func(request *milvuspb.SearchRequest) *SearchTask {
		translated, _, _, _, _, err := translateOutputFields(request.GetOutputFields(), schemaInfo, true)
		require.NoError(t, err)
		outputIDs, err := getOutputFieldIDs(schemaInfo, translated)
		require.NoError(t, err)
		return &SearchTask{
			ctx:            ctx,
			collectionName: request.GetCollectionName(),
			SearchRequest: &internalpb.SearchRequest{
				Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_Search},
				CollectionID:   1,
				PartitionIDs:   []int64{1},
				DslType:        commonpb.DslType_BoolExprV1,
				IsTopkReduce:   true,
				OutputFieldsId: outputIDs,
			},
			request:                request,
			schema:                 schemaInfo,
			translatedOutputFields: translated,
			tr:                     timerecord.NewTimeRecorder("test"),
			queryInfos:             []*planpb.QueryInfo{{}},
		}
	}

	t.Run("window retrieval", func(t *testing.T) {
		task := newTask(newRequest(5, 3))
		require.NoError(t, task.initSearchRequest(ctx))

		// The ANN field becomes the default MMR input.
		assert.Equal(t, []string{"vec"}, task.rerankMeta.GetInputFieldNames())
		assert.Empty(t, task.request.GetFunctionScore().GetFunctions()[0].GetInputFieldNames())
		require.NotNil(t, task.mmrPage)
		assert.Equal(t, mmrPage{window: 100, limit: 5, offset: 3}, *task.mmrPage)

		// QueryNode returns the window from rank 0; reduce applies no offset.
		assert.False(t, task.GetIsTopkReduce())
		assert.Equal(t, int64(100), task.GetTopk())
		assert.Equal(t, int64(0), task.GetOffset())
		plan := &planpb.PlanNode{}
		require.NoError(t, proto.Unmarshal(task.SerializedExprPlan, plan))
		assert.Equal(t, int64(100), plan.GetVectorAnns().GetQueryInfo().GetTopk())

		// Read vectors from the merged window and user fields from the final
		// page using the physical locations carried by the search hits.
		assert.True(t, task.needRequery)
		assert.Empty(t, plan.GetOutputFieldIds())

		p, err := newBuiltInPipeline(task)
		require.NoError(t, err)
		assert.Equal(t, searchWithRerankRequeryPipe.name, p.name)

		op, err := newRerankOperator(task, nil)
		require.NoError(t, err)
		rr := op.(*rerankOperator)
		assert.Equal(t, int64(5), rr.topK)
		assert.Equal(t, int64(3), rr.offset)
		assert.Equal(t, []string{"vec"}, rr.annsFields)
	})

	t.Run("explicit candidate size", func(t *testing.T) {
		request := newRequest(10, 0)
		request.FunctionScore = mmrFunctionScore(&commonpb.KeyValuePair{Key: "candidate_size", Value: "40"})
		task := newTask(request)
		require.NoError(t, task.initSearchRequest(ctx))
		assert.Equal(t, int64(40), task.GetTopk())
	})

	t.Run("only scalar inputs reach QueryNode", func(t *testing.T) {
		for _, useChain := range []bool{false, true} {
			request := newRequest(2, 1)
			vectors := []string{"sparse", "vec"}
			if useChain {
				// The scalar input may appear after the vector block.
				request.FunctionScore = nil
				request.FunctionChains = []*schemapb.FunctionChain{l2FunctionChain(
					&schemapb.FunctionChainOp{Op: "mmr", Inputs: vectors},
					&schemapb.FunctionChainOp{Op: "sort", Inputs: []string{"tag"}},
				)}
			} else {
				decay := &schemapb.FunctionSchema{
					Type: schemapb.FunctionType_Rerank, InputFieldNames: []string{"tag"},
					Params: []*commonpb.KeyValuePair{
						{Key: "reranker", Value: "decay"},
						{Key: "function", Value: "gauss"},
						{Key: "origin", Value: "0"},
						{Key: "scale", Value: "10"},
					},
				}
				mmr := request.FunctionScore.Functions[0]
				mmr.InputFieldNames = vectors
				request.FunctionScore.Functions = []*schemapb.FunctionSchema{decay, mmr}
			}
			task := newTask(request)
			task.schema = mustNewSchemaInfo(mmrMultiFieldSchema())
			require.NoError(t, task.initSearchRequest(ctx))
			plan := &planpb.PlanNode{}
			require.NoError(t, proto.Unmarshal(task.SerializedExprPlan, plan))
			require.Equal(t, []int64{102}, plan.GetOutputFieldIds())
			scalars, inputs := splitMMRInputs(task.rerankMeta.GetInputPlan())
			require.Equal(t, []string{"tag"}, scalars.PhysicalFieldNames())
			require.Len(t, inputs, 2)
			require.Equal(t, "sparse", inputs[0].VectorField.GetName())
			require.Equal(t, "vec", inputs[1].VectorField.GetName())
		}
	})

	t.Run("expected rows", func(t *testing.T) {
		assert.Equal(t, int64(5), (&mmrPage{window: 20, limit: 5, offset: 0}).expectedRows())
		assert.Equal(t, int64(2), (&mmrPage{window: 20, limit: 5, offset: 18}).expectedRows())
		assert.Equal(t, int64(0), (&mmrPage{window: 20, limit: 5, offset: 30}).expectedRows())
	})

	t.Run("rejections", func(t *testing.T) {
		request := newRequest(10, 0)
		request.FunctionScore = mmrFunctionScore(&commonpb.KeyValuePair{Key: "candidate_size", Value: "5"})
		err := newTask(request).initSearchRequest(ctx)
		assert.ErrorContains(t, err, "must not exceed candidate_size")

		err = newTask(newRequest(5, 0, &commonpb.KeyValuePair{Key: GroupByFieldKey, Value: "tag"})).initSearchRequest(ctx)
		assert.ErrorContains(t, err, "group_by")

		err = newTask(newRequest(5, 0, &commonpb.KeyValuePair{Key: IteratorField, Value: "true"})).initSearchRequest(ctx)
		assert.ErrorContains(t, err, "iterator")

		// The window becomes the QueryNode top-k, so it obeys the top-k limit.
		key := paramtable.Get().QuotaConfig.TopKLimit.Key
		require.NoError(t, paramtable.Get().Save(key, "50"))
		err = newTask(newRequest(5, 0)).initSearchRequest(ctx)
		require.NoError(t, paramtable.Get().Reset(key))
		assert.ErrorContains(t, err, "candidate_size [100] is invalid")

		for _, lambda := range []string{"2", "NaN"} {
			request = newRequest(5, 0)
			request.FunctionScore = mmrFunctionScore(&commonpb.KeyValuePair{Key: "lambda", Value: lambda})
			err = newTask(request).initSearchRequest(ctx)
			assert.ErrorContains(t, err, "lambda")
		}
	})

	t.Run("function chains window", func(t *testing.T) {
		chainRequest := func(candidateSize int64) *milvuspb.SearchRequest {
			request := newRequest(5, 2)
			request.FunctionScore = nil
			request.FunctionChains = []*schemapb.FunctionChain{l2FunctionChain(&schemapb.FunctionChainOp{
				Op:     "mmr",
				Inputs: []string{"vec"},
				Params: map[string]*schemapb.FunctionParamValue{
					"candidate_size": chainIntParam(candidateSize),
				},
			})}
			return request
		}
		task := newTask(chainRequest(30))
		require.NoError(t, task.initSearchRequest(ctx))
		assert.Equal(t, mmrPage{window: 30, limit: 5, offset: 2}, *task.mmrPage)
		assert.False(t, task.GetIsTopkReduce())
		assert.Equal(t, int64(30), task.GetTopk())
		op, err := newRerankOperator(task, nil)
		require.NoError(t, err)
		assert.True(t, op.(*rerankOperator).useRequestLimit)

		t.Run("default respects a smaller configured window", func(t *testing.T) {
			cap := &paramtable.Get().FunctionCfg.MMRMaxCandidateSize
			previous := cap.SwapTempValue("25")
			defer cap.SwapTempValue(previous)
			request := chainRequest(30)
			request.FunctionChains[0].Ops[0].Params = nil
			task := newTask(request)
			require.NoError(t, task.initSearchRequest(ctx))
			require.Equal(t, int64(25), task.GetTopk())
		})

		// The window is bounded before it becomes the QueryNode top-k.
		err = newTask(chainRequest(5_000_000)).initSearchRequest(ctx)
		assert.ErrorContains(t, err, "candidate_size must be in")
		err = newTask(chainRequest(3)).initSearchRequest(ctx)
		assert.ErrorContains(t, err, "must not exceed candidate_size")

		// An explicit L2 limit overrides the SDK page size (5), so only
		// the actual ANN window (3) needs to fit the top-k quota.
		quota := &paramtable.Get().QuotaConfig.TopKLimit
		previous := quota.SwapTempValue("3")
		t.Cleanup(func() { quota.SwapTempValue(previous) })
		request := chainRequest(3)
		request.FunctionChains[0].Ops = append(request.FunctionChains[0].Ops, l2LimitFunctionChain(2).Ops...)
		task = newTask(request)
		require.NoError(t, task.initSearchRequest(ctx))
		require.Equal(t, int64(3), task.GetTopk())
		op, err = newRerankOperator(task, nil)
		require.NoError(t, err)
		require.False(t, op.(*rerankOperator).useRequestLimit)

		for _, limit := range []int{0, -1} {
			invalid := newRequest(limit, 0)
			invalid.FunctionScore, invalid.FunctionChains = nil, request.FunctionChains
			require.ErrorContains(t, newTask(invalid).initSearchRequest(ctx), "topk")
		}
		request.FunctionChains[0].Ops[0].Params["candidate_size"] = chainIntParam(4)
		require.ErrorContains(t, newTask(request).initSearchRequest(ctx), "candidate_size [4] is invalid")
		request.FunctionChains[0] = l2LimitFunctionChain(2)
		require.ErrorContains(t, newTask(request).initSearchRequest(ctx), "topk [5] is invalid")
	})

	t.Run("other rerankers keep reduce paging", func(t *testing.T) {
		request := newRequest(5, 3)
		request.FunctionScore = &schemapb.FunctionScore{Functions: []*schemapb.FunctionSchema{{
			Type:            schemapb.FunctionType_Rerank,
			InputFieldNames: []string{"tag"},
			Params: []*commonpb.KeyValuePair{
				{Key: "reranker", Value: "decay"}, {Key: "origin", Value: "0"}, {Key: "scale", Value: "10"},
			},
		}}}
		task := newTask(request)
		require.NoError(t, task.initSearchRequest(ctx))
		assert.True(t, task.GetIsTopkReduce())
		assert.Nil(t, task.mmrPage)
		assert.Equal(t, int64(8), task.GetTopk())
		assert.Equal(t, int64(3), task.GetOffset())
	})
}

// mmrSearchResult builds one QueryNode result with ids 1..n, scores
// descending.
func mmrSearchResult(n int) *internalpb.SearchResults {
	return mmrSearchResultWithFields(n, nil)
}

func mmrSearchResultWithFields(n int, fields []*schemapb.FieldData) *internalpb.SearchResults {
	ids := make([]int64, n)
	scores := make([]float32, n)
	for i := range ids {
		ids[i] = int64(i + 1)
		scores[i] = 0.95 - 0.01*float32(i)
	}
	data := &schemapb.SearchResultData{
		NumQueries: 1,
		TopK:       int64(n),
		Topks:      []int64{int64(n)},
		Scores:     scores,
		Ids:        &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: ids}}},
		FieldsData: fields,
	}
	blob, _ := proto.Marshal(data)
	return &internalpb.SearchResults{
		Status:         &commonpb.Status{ErrorCode: commonpb.ErrorCode_Success},
		MetricType:     metric.COSINE,
		NumQueries:     1,
		TopK:           int64(n),
		SlicedBlob:     blob,
		SlicedNumCount: 1,
	}
}

// mmrRequeryFields returns pk, vec and tag for ids 1..n: ids 1-5 point one
// way, ids 6-n the other, and tag = 10*id.
func mmrRequeryFields(n int) []*schemapb.FieldData {
	pks := make([]int64, n)
	tags := make([]int64, n)
	vecs := make([]float32, 0, 2*n)
	for i := range pks {
		pks[i] = int64(i + 1)
		tags[i] = int64(10 * (i + 1))
		if i < 5 {
			vecs = append(vecs, 1, 0.01*float32(i))
		} else {
			vecs = append(vecs, 0.01*float32(i), 1)
		}
	}
	long := func(id int64, name string, v []int64) *schemapb.FieldData {
		return &schemapb.FieldData{FieldId: id, FieldName: name, Type: schemapb.DataType_Int64, Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: v}}},
		}}
	}
	return []*schemapb.FieldData{
		long(100, "pk", pks),
		{FieldId: 101, FieldName: "vec", Type: schemapb.DataType_FloatVector, Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
			Dim: 2, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: vecs}},
		}}},
		long(102, "tag", tags),
	}
}

// mmrHitReader projects the supplied physical offsets, including repeated PKs.
type mmrHitReader struct {
	fields  []*schemapb.FieldData
	reads   [][]int64
	offsets [][]int64
	err     error
	reverse bool
}

func (r *mmrHitReader) Read(_ context.Context, hits *internalpb.SearchHitLocations, ids []int64, _ []string) ([]*schemapb.FieldData, error) {
	r.reads = append(r.reads, ids)
	r.offsets = append(r.offsets, hits.GetSegmentOffsets())
	if r.err != nil {
		return nil, r.err
	}
	var src []*schemapb.FieldData
	for _, id := range ids {
		for _, field := range r.fields {
			if field.GetFieldId() == id {
				src = append(src, field)
			}
		}
	}
	out := typeutil.PrepareResultFieldData(src, int64(len(hits.GetSegmentOffsets())))
	for _, row := range hits.GetSegmentOffsets() {
		typeutil.AppendFieldData(out, src, row)
	}
	if r.reverse {
		slices.Reverse(out)
	}
	return out, nil
}

func mmrLocations(offsets ...int64) *internalpb.SearchHitLocations {
	segments := make([]int64, len(offsets))
	for i := range segments {
		segments[i] = 17
	}
	return &internalpb.SearchHitLocations{SegmentIds: segments, SegmentOffsets: offsets}
}

func TestSearchWithMMRPipe_Paging(t *testing.T) {
	paramtable.Init()
	schema := mmrTestSchema()
	funcScore := mmrFunctionScore(
		&commonpb.KeyValuePair{Key: "candidate_size", Value: "8"},
		&commonpb.KeyValuePair{Key: "lambda", Value: "0.3"},
	)
	funcScore.Functions[0].InputFieldNames = []string{"vec"}

	run := func(limit, offset int64) *milvuspb.SearchResults {
		reader := &mmrHitReader{fields: mmrRequeryFields(8)}
		task := &SearchTask{
			ctx:            context.Background(),
			needRequery:    true,
			physicalHits:   queryclient.NewSearchHitMaterialization(reader),
			collectionName: "mmr_collection",
			SearchRequest: &internalpb.SearchRequest{
				Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_Search, Timestamp: uint64(time.Now().UnixNano())},
				MetricType:     metric.COSINE,
				Topk:           8,
				Nq:             1,
				PartitionIDs:   []int64{1},
				CollectionID:   1,
				DbID:           1,
				FieldId:        101,
				OutputFieldsId: []int64{102},
			},
			schema:                 mustNewSchemaInfo(schema),
			queryInfos:             []*planpb.QueryInfo{{QueryFieldId: 101, Topk: 8, RoundDecimal: -1}},
			translatedOutputFields: []string{"tag"},
			rerankMeta:             mustNewRerankMeta(t, schema, funcScore),
			mmrPage:                &mmrPage{window: 8, limit: limit, offset: offset},
			request:                &milvuspb.SearchRequest{},
		}
		p, err := newSearchPipeline(task)
		require.NoError(t, err)
		span := noop.NewTracerProvider().Tracer("test")
		_, sp := span.Start(context.Background(), "test")
		input := mmrSearchResult(8)
		input.HitLocations = mmrLocations(0, 1, 2, 3, 4, 5, 6, 7)
		result, _, err := p.Run(context.Background(), sp, []*internalpb.SearchResults{input}, segcore.StorageCost{})
		require.NoError(t, err)
		if offset < 8 {
			require.Equal(t, [][]int64{{101}, {102}}, reader.reads)
			require.Len(t, reader.offsets[0], 8)
			require.Len(t, reader.offsets[1], len(result.GetResults().GetScores()))
		}
		return result
	}
	ids := func(r *milvuspb.SearchResults) []int64 { return r.GetResults().GetIds().GetIntId().GetData() }

	full := run(8, 0)
	order := ids(full)
	require.Len(t, order, 8)
	// The best row of the second direction is promoted to second place.
	assert.Equal(t, []int64{1, 6}, order[:2])
	for _, id := range order {
		assert.LessOrEqual(t, id, int64(8))
	}

	// Output fields are aligned with the MMR order and exclude the vector.
	require.Len(t, full.GetResults().GetFieldsData(), 1)
	tag := full.GetResults().GetFieldsData()[0]
	assert.Equal(t, "tag", tag.GetFieldName())
	for i, id := range order {
		assert.Equal(t, 10*id, tag.GetScalars().GetLongData().GetData()[i])
	}
	// Each row keeps its search score.
	for i, id := range order {
		assert.InDelta(t, 0.95-0.01*float64(id-1), full.GetResults().GetScores()[i], 1e-6)
	}

	assert.Equal(t, order[0:3], ids(run(3, 0)))
	assert.Equal(t, order[3:6], ids(run(3, 3)))
	assert.Equal(t, order[6:8], ids(run(3, 6)))
	assert.Empty(t, ids(run(3, 9)))
}

func TestSearchWithMMRPipe_HitFields(t *testing.T) {
	paramtable.Init()
	schema := mmrTestSchema()
	score := mmrFunctionScore(&commonpb.KeyValuePair{Key: "candidate_size", Value: "2"})
	score.Functions[0].InputFieldNames = []string{"vec"}

	// Two queries can each match a different physical row with PK 1.
	// Keep the tag and vector of each query's own hit.
	fields := mmrRequeryFields(4)
	copy(fields[0].GetScalars().GetLongData().GetData(), []int64{1, 2, 1, 3})
	copy(fields[2].GetScalars().GetLongData().GetData(), []int64{11, 20, 12, 30})
	hitVectors := []float32{1, 0, 1, 0.1, 0, 1, 0.1, 1}
	copy(fields[1].GetVectors().GetFloatVector().GetData(), hitVectors)

	hits := &schemapb.SearchResultData{
		NumQueries: 2,
		TopK:       2,
		Topks:      []int64{2, 2},
		Ids: &schemapb.IDs{IdField: &schemapb.IDs_IntId{
			IntId: &schemapb.LongArray{Data: []int64{1, 2, 1, 3}},
		}},
		Scores: []float32{0.95, 0.85, 0.97, 0.88},
	}
	ctx, span := noop.NewTracerProvider().Tracer("test").Start(context.Background(), "test")
	defer span.End()
	task := &SearchTask{
		ctx:          ctx,
		needRequery:  true,
		physicalHits: queryclient.NewSearchHitMaterialization(&mmrHitReader{fields: fields}),
		SearchRequest: &internalpb.SearchRequest{
			Base: &commonpb.MsgBase{}, Topk: 2, Nq: 2, FieldId: 101, OutputFieldsId: []int64{101, 102},
		},
		schema:                 mustNewSchemaInfo(schema),
		queryInfos:             []*planpb.QueryInfo{{QueryFieldId: 101, Topk: 2, RoundDecimal: -1}},
		translatedOutputFields: []string{"vec", "tag"},
		rerankMeta:             mustNewRerankMeta(t, schema, score),
		mmrPage:                &mmrPage{window: 2, limit: 1},
		request:                &milvuspb.SearchRequest{},
	}
	pipeline, err := newSearchPipeline(task)
	require.NoError(t, err)
	result, _, err := pipeline.Run(ctx, span, []*internalpb.SearchResults{
		{NumQueries: 2, TopK: 2, MetricType: metric.COSINE, ResultData: hits, HitLocations: mmrLocations(0, 1, 2, 3)},
	}, segcore.StorageCost{})
	require.NoError(t, err)

	require.Equal(t, []int64{1, 1}, result.GetResults().GetTopks())
	require.Equal(t, []int64{1, 1}, result.GetResults().GetIds().GetIntId().GetData())
	require.Equal(t, []float32{0.95, 0.97}, result.GetResults().GetScores())
	output := result.GetResults().GetFieldsData()
	require.Len(t, output, 2)
	byID := make(map[int64]*schemapb.FieldData, len(output))
	for _, column := range output {
		byID[column.GetFieldId()] = column
	}
	assert.Equal(t, []float32{1, 0, 0, 1}, byID[101].GetVectors().GetFloatVector().GetData())
	assert.Equal(t, []int64{11, 12}, byID[102].GetScalars().GetLongData().GetData())
}

func TestHybridMMRPhysicalWindow(t *testing.T) {
	paramtable.Init()
	for _, tc := range []struct {
		name         string
		useChain     bool
		readErr      error
		loadErr      error
		distinctRows bool
	}{
		{name: "same_pk_distinct_rows", distinctRows: true},
		{name: "function_score"},
		{name: "function_chain", useChain: true},
		{name: "expired_view", readErr: merr.ErrQueryViewNotReady},
		{name: "released_collection", readErr: merr.ErrQueryViewNotReady, loadErr: merr.ErrCollectionNotLoaded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := hybridMMRPageRequest(t, 0, tc.useChain)
			req.OutputFields = []string{"tag"}
			task, err := planHybridMMRPage(req)
			require.NoError(t, err)
			require.True(t, task.needRequery)
			task.translatedOutputFields = req.OutputFields
			task.userOutputFields = req.OutputFields
			task.OutputFieldsId = []int64{102}
			for _, sub := range task.GetSubReqs() {
				plan := &planpb.PlanNode{}
				require.NoError(t, proto.Unmarshal(sub.GetSerializedExprPlan(), plan))
				require.Empty(t, plan.GetOutputFieldIds())
			}

			// PK 5 is stored twice. Routes may match the same row or
			// distinct rows; a PK lookup would always return tag 99.
			fields := mmrRequeryFields(7)
			copy(fields[0].GetScalars().GetLongData().GetData(), []int64{5, 6, 7, 8, 9, 10, 5})
			copy(fields[1].GetVectors().GetFloatVector().GetData(), []float32{1, 0, 1, 0, -1, 0, 1, 0, 1, 0, 1, 0, -1, 0})
			copy(fields[2].GetScalars().GetLongData().GetData(), []int64{11, 20, 30, 40, 50, 60, 99})
			reader := &mmrHitReader{fields: fields, err: tc.readErr}
			var subs []*internalpb.SubSearchResults
			routes := [][]int64{{0, 1, 2, 3}, {0, 1, 4, 5}}
			if tc.distinctRows {
				routes[1] = []int64{4, 6, 5}
			}
			for i, offsets := range routes {
				var ids []int64
				for _, offset := range offsets {
					ids = append(ids, fields[0].GetScalars().GetLongData().GetData()[offset])
				}
				subs = append(subs, &internalpb.SubSearchResults{
					ReqIndex: int64(i), MetricType: metric.COSINE, NumQueries: 1, TopK: 4,
					ResultData: &schemapb.SearchResultData{
						NumQueries: 1, TopK: 4, Topks: []int64{int64(len(ids))},
						Ids: testSearchResultIDs(ids...), Scores: []float32{1, 0.9, 0.8, 0.7}[:len(ids)],
					},
					HitLocations: mmrLocations(offsets...),
				})
			}
			legacy := &fakeLegacyQueryClient{searchResult: &queryclient.LegacySearchResult{
				Hits:    queryclient.NewSearchHitMaterialization(reader),
				Results: []*internalpb.SearchResults{{IsAdvanced: true, SubResults: subs}},
			}}
			if tc.readErr != nil {
				coord := mocks.NewMockMixCoordClient(t)
				coord.EXPECT().GetQueryViewLoadInfo(mock.Anything, mock.Anything).Return(&querypb.GetQueryViewLoadInfoResponse{Status: merr.Status(tc.loadErr)}, nil).Once()
				task.node = mmrIndexMetricNode{TaskNode: task.node, mixCoord: coord}
			}
			task.viewQueryClient = &fakeLegacyViewQueryClient{legacy: legacy}
			require.NoError(t, task.executeByQueryView(t.Context()))
			require.True(t, legacy.lastSearchRequest.ReturnHitLocations)
			err = task.PostExecute(t.Context())
			require.Zero(t, legacy.queryCalled)
			if tc.readErr != nil {
				if tc.loadErr != nil {
					require.ErrorIs(t, err, tc.loadErr)
				} else {
					require.ErrorIs(t, err, tc.readErr)
				}
				require.Equal(t, [][]int64{{101}}, reader.reads)
				return
			}
			require.NoError(t, err)
			require.Equal(t, [][]int64{{101}, {102}}, reader.reads)
			if tc.distinctRows {
				require.Equal(t, [][]int64{{0, 4, 6, 1}, {0, 6}}, reader.offsets)
				require.Equal(t, []int64{5, 5}, task.result.Results.Ids.GetIntId().Data)
				require.InDeltaSlice(t, []float32{1.0 / 61, 1.0 / 62}, task.result.Results.Scores, 1e-6)
				require.Equal(t, []int64{11, 99}, task.result.Results.FieldsData[0].GetScalars().GetLongData().Data)
				return
			}
			require.Equal(t, [][]int64{{0, 1, 2, 4}, {0, 2}}, reader.offsets)
			require.Equal(t, []int64{5, 7}, task.result.Results.Ids.GetIntId().Data)
			require.InDeltaSlice(t, []float32{2.0 / 61, 1.0 / 63}, task.result.Results.Scores, 1e-6)
			require.Equal(t, []int64{11, 30}, task.result.Results.FieldsData[0].GetScalars().GetLongData().Data)
		})
	}
}

func mmrSparseField(rows ...[]byte) *schemapb.FieldData {
	return &schemapb.FieldData{
		FieldId: 103, FieldName: "sparse", Type: schemapb.DataType_SparseFloatVector,
		Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
			Dim: 3, Data: &schemapb.VectorField_SparseFloatVector{SparseFloatVector: &schemapb.SparseFloatArray{
				Dim: 3, Contents: rows,
			}},
		}},
	}
}

func TestHybridMMRMultiFieldProjection(t *testing.T) {
	paramtable.Init()
	// Each query finds a different physical row with PK 5. The second hit
	// repeats its dense vector, the third repeats its sparse vector.
	fields := mmrRequeryFields(6)
	copy(fields[0].GetScalars().GetLongData().Data, []int64{5, 6, 7, 5, 8, 9})
	copy(fields[1].GetVectors().GetFloatVector().Data, []float32{1, 0, 1, 0, -1, 0, 1, 0, 1, 0, -1, 0})
	copy(fields[2].GetScalars().GetLongData().Data, []int64{11, 20, 30, 12, 40, 50})
	a := typeutil.CreateSparseFloatRow([]uint32{1}, []float32{1})
	b := typeutil.CreateSparseFloatRow([]uint32{2}, []float32{1})
	fields = append(fields, mmrSparseField(a, b, a, b, a, b))

	for _, tc := range []struct {
		name         string
		useChain     bool
		sparseMetric string
		weights      []int64
		readIDs      []int64
		winners      []int64
	}{
		{"function score", false, metric.IP, []int64{9, 1}, []int64{103, 101}, []int64{0, 1, 3, 4}},
		{"function chain", true, metric.IP, []int64{9, 1}, []int64{103, 101}, []int64{0, 1, 3, 4}},
		{"equal weights", false, metric.IP, nil, []int64{103, 101}, []int64{0, 2, 3, 5}},
		{"chain equal weights", true, metric.IP, nil, []int64{103, 101}, []int64{0, 2, 3, 5}},
		{"skip zero weight", true, metric.IP, []int64{0, 1}, []int64{101}, []int64{0, 2, 3, 5}},
		{"BM25 function score", false, metric.BM25, []int64{9, 1}, []int64{103, 101}, []int64{0, 1, 3, 4}},
		{"BM25 function chain", true, metric.BM25, []int64{9, 1}, []int64{103, 101}, []int64{0, 1, 3, 4}},
		{"BM25 zero weight", false, metric.BM25, []int64{0, 1}, []int64{101}, []int64{0, 2, 3, 5}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := hybridMMRPageRequest(t, 0, tc.useChain)
			req.OutputFields = []string{"tag"}
			schema := mmrMultiFieldSchema()
			if tc.sparseMetric == metric.BM25 {
				schema.Fields[3].IsFunctionOutput = true
				schema.Fields = append(schema.Fields, &schemapb.FieldSchema{
					FieldID: 104, Name: "text", DataType: schemapb.DataType_VarChar,
					TypeParams: []*commonpb.KeyValuePair{{Key: "enable_analyzer", Value: "true"}},
				})
				schema.Functions = []*schemapb.FunctionSchema{{
					Name: "lexical", Type: schemapb.FunctionType_BM25,
					InputFieldIds: []int64{104}, InputFieldNames: []string{"text"},
					OutputFieldIds: []int64{103}, OutputFieldNames: []string{"sparse"},
				}}
			}
			for i, sub := range req.Requests {
				value := &commonpb.PlaceholderValue{Tag: "$0", Type: commonpb.PlaceholderType_FloatVector, Values: [][]byte{make([]byte, 8), make([]byte, 8)}}
				if i == 1 {
					value.Type, value.Values = commonpb.PlaceholderType_SparseFloatVector, [][]byte{a, b}
					if tc.sparseMetric == metric.BM25 {
						value.Type, value.Values = commonpb.PlaceholderType_VarChar, [][]byte{[]byte("ruby"), []byte("jade")}
					}
					sub.SearchParams = []*commonpb.KeyValuePair{
						{Key: AnnsFieldKey, Value: "sparse"}, {Key: common.MetricTypeKey, Value: tc.sparseMetric},
					}
				}
				payload, err := proto.Marshal(&commonpb.PlaceholderGroup{Placeholders: []*commonpb.PlaceholderValue{value}})
				require.NoError(t, err)
				sub.Nq = 2
				sub.SearchInput = &milvuspb.SearchRequest_PlaceholderGroup{PlaceholderGroup: payload}
			}
			// Declare fields in the opposite order to the ANN routes. No
			// explicit metric or metadata RPC is needed for either column.
			names := []string{"sparse", "vec"}
			if tc.useChain {
				mmr := req.FunctionChains[0].Ops[1]
				mmr.Inputs = names
				delete(mmr.Params, "similarity")
				if tc.weights != nil {
					mmr.Params["weights"] = chainArrayParam(chainIntParam(tc.weights[0]), chainIntParam(tc.weights[1]))
				}
			} else {
				mmr := req.FunctionScore.Functions[1]
				mmr.InputFieldNames = names
				if tc.weights != nil {
					mmr.Params = append(mmr.Params, &commonpb.KeyValuePair{Key: "weights", Value: fmt.Sprintf("[%d,%d]", tc.weights[0], tc.weights[1])})
				}
			}
			task, err := planHybridMMR(req, schema, 2)
			require.NoError(t, err)
			task.translatedOutputFields, task.userOutputFields = req.OutputFields, req.OutputFields
			task.OutputFieldsId = []int64{102}
			for _, sub := range task.GetSubReqs() {
				plan := &planpb.PlanNode{}
				require.NoError(t, proto.Unmarshal(sub.SerializedExprPlan, plan))
				require.Empty(t, plan.GetOutputFieldIds())
			}

			// Only the sparse route has hits for query 0. Query 1 fuses both.
			subs := []*internalpb.SubSearchResults{
				{
					ReqIndex: 0, MetricType: metric.COSINE, NumQueries: 2, TopK: 4, HitLocations: mmrLocations(3, 4, 5),
					ResultData: &schemapb.SearchResultData{
						NumQueries: 2, TopK: 4, Topks: []int64{0, 3}, Ids: testSearchResultIDs(5, 8, 9), Scores: []float32{1, .9, .8},
					},
				},
				{
					ReqIndex: 1, MetricType: tc.sparseMetric, NumQueries: 2, TopK: 4, HitLocations: mmrLocations(0, 1, 2, 3, 4, 5),
					ResultData: &schemapb.SearchResultData{
						NumQueries: 2, TopK: 4, Topks: []int64{3, 3}, Ids: testSearchResultIDs(5, 6, 7, 5, 8, 9), Scores: []float32{1, .9, .8, 1, .9, .8},
					},
				},
			}
			reader := &mmrHitReader{fields: fields, reverse: true}
			legacy := &fakeLegacyQueryClient{searchResult: &queryclient.LegacySearchResult{
				Hits:    queryclient.NewSearchHitMaterialization(reader),
				Results: []*internalpb.SearchResults{{IsAdvanced: true, SubResults: subs}},
			}}
			task.viewQueryClient = &fakeLegacyViewQueryClient{legacy: legacy}
			require.NoError(t, task.executeByQueryView(t.Context()))
			require.NoError(t, task.PostExecute(t.Context()))
			require.Zero(t, legacy.queryCalled)
			require.Equal(t, [][]int64{tc.readIDs, {102}}, reader.reads)
			require.Equal(t, [][]int64{{0, 1, 2, 3, 4, 5}, tc.winners}, reader.offsets)
			require.Equal(t, []int64{2, 2}, task.result.Results.Topks)
			require.Len(t, task.result.Results.FieldsData, 1)
			for i, row := range tc.winners {
				// Each contributing route adds the reciprocal of 60 + rank.
				require.InDelta(t, float64(1+i/2)/float64(61+row%3), task.result.Results.Scores[i], 1e-6)
				require.Equal(t, fields[0].GetScalars().GetLongData().Data[row], task.result.Results.Ids.GetIntId().Data[i])
				require.Equal(t, fields[2].GetScalars().GetLongData().Data[row], task.result.Results.FieldsData[0].GetScalars().GetLongData().Data[i])
			}
		})
	}
}

func TestMMRInputFields(t *testing.T) {
	paramtable.Init()
	schema := &schemapb.CollectionSchema{
		Name: "mmr_inputs",
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{FieldID: 101, Name: "text", DataType: schemapb.DataType_VarChar, TypeParams: []*commonpb.KeyValuePair{{Key: "enable_analyzer", Value: "true"}}},
			{FieldID: 102, Name: "sparse", DataType: schemapb.DataType_SparseFloatVector, IsFunctionOutput: true},
		},
		StructArrayFields: []*schemapb.StructArrayFieldSchema{{
			FieldID: 200, Name: "chunks",
			Fields: []*schemapb.FieldSchema{{
				FieldID: 201, Name: "chunks[emb]", DataType: schemapb.DataType_ArrayOfVector, ElementType: schemapb.DataType_FloatVector,
				TypeParams: []*commonpb.KeyValuePair{{Key: common.DimKey, Value: "2"}},
			}},
		}},
		Functions: []*schemapb.FunctionSchema{{
			Name: "bm25", Type: schemapb.FunctionType_BM25,
			InputFieldIds: []int64{101}, InputFieldNames: []string{"text"},
			OutputFieldIds: []int64{102}, OutputFieldNames: []string{"sparse"},
		}},
	}
	withInput := func(names ...string) *schemapb.FunctionScore {
		fs := mmrFunctionScore()
		fs.Functions[0].InputFieldNames = names
		return fs
	}

	_, err := newRerankMeta(mustNewSchemaInfo(schema), withInput("text"))
	require.ErrorContains(t, err, "not a vector field")

	// The TF column is a private MMR dependency, never a public output.
	info := mustNewSchemaInfo(schema)
	score := withDefaultMMRInput(mmrFunctionScore(), schema, 102)
	bm25Meta, err := newRerankMeta(info, score)
	require.NoError(t, err)
	require.Equal(t, []int64{102}, bm25Meta.GetInputFieldIDs())
	require.Empty(t, queryNodeRerankFields(bm25Meta))
	_, _, _, _, _, err = translateOutputFields([]string{"sparse"}, info, false)
	require.ErrorContains(t, err, "not allowed to retrieve raw data")
	outputs, _, _, _, _, err := translateOutputFields([]string{"*"}, info, false)
	require.NoError(t, err)
	require.NotContains(t, outputs, "sparse")

	mixed := []string{"chunks[emb]", "sparse"}
	fs, err := newRerankMeta(info, withInput(mixed...))
	require.NoError(t, err)
	fc := l2FunctionChain(&schemapb.FunctionChainOp{Op: "mmr", Inputs: mixed})
	l2, err := newFunctionChainRerankMeta([]*schemapb.FunctionChain{fc}, info)
	require.NoError(t, err)
	for _, m := range []rerankMeta{fs, l2} {
		require.Equal(t, []int64{201, 102}, m.GetInputFieldIDs())
		require.Empty(t, queryNodeRerankFields(m))
	}

	for _, tc := range []struct{ second, reason string }{
		{"chunks[emb]", "duplicate vector input field"},
		{"text", "not a vector field"},
	} {
		fields := []string{"chunks[emb]", tc.second}
		_, err = newRerankMeta(mustNewSchemaInfo(schema), withInput(fields...))
		require.ErrorContains(t, err, tc.reason)
		fc := l2FunctionChain(&schemapb.FunctionChainOp{Op: "mmr", Inputs: fields})
		_, err = newFunctionChainRerankMeta([]*schemapb.FunctionChain{fc}, mustNewSchemaInfo(schema))
		require.ErrorContains(t, err, tc.reason)
	}

	// A struct-array vector sub-field is a valid input and is requeried by its
	// flattened name, which output-field translation accepts.
	meta, err := newRerankMeta(mustNewSchemaInfo(schema), withInput("chunks[emb]"))
	require.NoError(t, err)
	assert.Equal(t, []int64{201}, meta.GetInputFieldIDs())
	translated, _, _, _, _, err := translateOutputFields([]string{"chunks[emb]"}, mustNewSchemaInfo(schema), false)
	require.NoError(t, err)
	assert.Contains(t, translated, "chunks[emb]")

	// Other rerankers still reject vector inputs.
	decay := &schemapb.FunctionScore{Functions: []*schemapb.FunctionSchema{{
		Type: schemapb.FunctionType_Rerank, InputFieldNames: []string{"chunks[emb]"},
		Params: []*commonpb.KeyValuePair{{Key: "reranker", Value: "decay"}},
	}}}
	_, err = newRerankMeta(mustNewSchemaInfo(schema), decay)
	assert.ErrorContains(t, err, "unsupported field type")
}

// Element-level search can return several hits of one row (one per matched
// element). MMR sees the same stored vector for both and pushes the second
// hit behind the other rows; element indices stay aligned with the hits.
func TestSearchWithMMRPipe_ElementLevel(t *testing.T) {
	paramtable.Init()
	schema := mmrTestSchema()
	funcScore := mmrFunctionScore(&commonpb.KeyValuePair{Key: "candidate_size", Value: "8"})
	funcScore.Functions[0].InputFieldNames = []string{"vec"}

	long := func(id int64, name string, v ...int64) *schemapb.FieldData {
		return &schemapb.FieldData{FieldId: id, FieldName: name, Type: schemapb.DataType_Int64, Field: &schemapb.FieldData_Scalars{
			Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: v}}},
		}}
	}
	fields := []*schemapb.FieldData{
		long(100, "pk", 1, 1, 2, 2, 3, 3, 4, 4),
		{FieldId: 101, FieldName: "vec", Type: schemapb.DataType_FloatVector, Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
			Dim: 2, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{
				Data: []float32{1, 0, 1, 0, 0, 1, 0, 1, -1, 0, -1, 0, 0, -1, 0, -1},
			}},
		}}},
		long(102, "tag", 10, 10, 20, 20, 30, 30, 40, 40),
	}

	// Hits: (pk, element) = (1,0) (1,1) (2,0) (2,1) (3,0) (3,1) (4,0) (4,1).
	data := &schemapb.SearchResultData{
		NumQueries:     1,
		TopK:           8,
		Topks:          []int64{8},
		Scores:         []float32{0.95, 0.94, 0.93, 0.92, 0.91, 0.90, 0.89, 0.88},
		Ids:            &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 1, 2, 2, 3, 3, 4, 4}}}},
		ElementIndices: &schemapb.LongArray{Data: []int64{0, 1, 0, 1, 0, 1, 0, 1}},
	}
	blob, _ := proto.Marshal(data)
	qn := &internalpb.SearchResults{
		Status: &commonpb.Status{ErrorCode: commonpb.ErrorCode_Success}, MetricType: metric.COSINE,
		NumQueries: 1, TopK: 8, SlicedBlob: blob, SlicedNumCount: 1,
		HitLocations: mmrLocations(0, 0, 2, 2, 4, 4, 6, 6),
	}

	task := &SearchTask{
		ctx: context.Background(),
		SearchRequest: &internalpb.SearchRequest{
			Base:           &commonpb.MsgBase{MsgType: commonpb.MsgType_Search, Timestamp: uint64(time.Now().UnixNano())},
			Topk:           8,
			Nq:             1,
			FieldId:        101,
			DbID:           1,
			PartitionIDs:   []int64{1},
			OutputFieldsId: []int64{102},
		},
		schema:                 mustNewSchemaInfo(schema),
		needRequery:            true,
		physicalHits:           queryclient.NewSearchHitMaterialization(&mmrHitReader{fields: fields}),
		queryInfos:             []*planpb.QueryInfo{{QueryFieldId: 101, Topk: 8, RoundDecimal: -1}},
		translatedOutputFields: []string{"tag"},
		rerankMeta:             mustNewRerankMeta(t, schema, funcScore),
		mmrPage:                &mmrPage{window: 8, limit: 8, offset: 0},
		request:                &milvuspb.SearchRequest{},
	}
	p, err := newSearchPipeline(task)
	require.NoError(t, err)
	_, sp := noop.NewTracerProvider().Tracer("test").Start(context.Background(), "test")
	result, _, err := p.Run(context.Background(), sp, []*internalpb.SearchResults{qn}, segcore.StorageCost{})
	require.NoError(t, err)

	ids := result.GetResults().GetIds().GetIntId().GetData()
	require.Len(t, ids, 8)
	// Each row's best hit comes before any second hit of a row.
	assert.ElementsMatch(t, []int64{1, 2, 3, 4}, ids[:4])
	assert.Equal(t, int64(1), ids[0])
	assert.ElementsMatch(t, []int64{1, 2, 3, 4}, ids[4:])
	elems := result.GetResults().GetElementIndices().GetData()
	require.Len(t, elems, 8)
	assert.Equal(t, []int64{0, 0, 0, 0, 1, 1, 1, 1}, elems)
	tags := result.GetResults().GetFieldsData()[0].GetScalars().GetLongData().GetData()
	for i, id := range ids {
		assert.Equal(t, 10*id, tags[i])
	}
}

// The requery replaces the search output fields, so it must also fetch the
// fields that highlighting reads.
func TestRequeryOutputFieldsIncludeHighlightDependencies(t *testing.T) {
	task := &SearchTask{
		schema:                 mustNewSchemaInfo(mmrTestSchema()),
		translatedOutputFields: []string{"pk"},
		highlighter:            &mockHighlighter{fieldIDs: []int64{102}, dynamicFieldNames: []string{"dyn"}},
	}
	fields, err := task.requeryOutputFields()
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"pk", "tag", "dyn"}, fields)
}

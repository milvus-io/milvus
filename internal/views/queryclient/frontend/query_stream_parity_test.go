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
package frontend

import (
	"context"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/agg"
	"github.com/milvus-io/milvus/internal/util/queryutil"
	queryreducestream "github.com/milvus-io/milvus/internal/util/queryutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/util/reduce/orderby"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type streamQueryChunk struct {
	chunk *internalpb.RetrieveResults
	err   error
}

type sliceQueryStream struct {
	recv       []streamQueryChunk
	next       int
	closeCalls int
	closeErr   error
}

func (s *sliceQueryStream) Recv() (*internalpb.RetrieveResults, error) {
	if s.next >= len(s.recv) {
		return nil, io.EOF
	}
	result := s.recv[s.next]
	s.next++
	return result.chunk, result.err
}

func (s *sliceQueryStream) Close() error {
	s.closeCalls++
	return s.closeErr
}

func (*sliceQueryStream) Interrupt() (*internalpb.RetrieveResults, error) {
	return nil, nil
}

func newFinalQueryChunk(ids []int64, mvcc uint64) *internalpb.RetrieveResults {
	values := append([]int64(nil), ids...)
	return &internalpb.RetrieveResults{
		Status:        merr.Success(),
		MvccTimestamp: mvcc,
		Ids: &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: ids}},
		},
		FieldsData: []*schemapb.FieldData{{
			Type:      schemapb.DataType_Int64,
			FieldName: "value",
			Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{
				Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: values}},
			}},
		}},
	}
}

func streamQueryPlan(limit int64) *QueryPlan {
	return &QueryPlan{schema: &schemaInfo{CollectionSchema: &schemapb.CollectionSchema{}}, RetrieveRequest: &internalpb.RetrieveRequest{Limit: limit}, request: &milvuspb.QueryRequest{}}
}

func TestQueryScanStreamComputedResultsMatchBatch(t *testing.T) {
	for _, chunkBytes := range []int{1, 256, 1 << 20} {
		for _, empty := range []bool{false, true} {
			for _, page := range [][2]int64{{2, 0}, {2, 1}, {2, 100}, {typeutil.Unlimited, 0}} {
				t.Run(fmt.Sprintf("bytes=%d/empty=%t/page=%v", chunkBytes, empty, page), func(t *testing.T) {
					limit, offset := page[0], page[1]
					internalLimit := limit
					if limit > 0 {
						internalLimit += offset
					}

					task := streamQueryPlan(internalLimit)
					task.schema = mustNewSchemaInfo(testSchema())
					task.request.FunctionChains = []*schemapb.FunctionChain{{Stage: schemapb.FunctionChainStage_FunctionChainStageQueryScan}}
					var shards []queryreducestream.ReduceStream
					var batches []*internalpb.RetrieveResults
					for shard := int64(0); shard < 2; shard++ {
						var children []queryreducestream.ReduceStream
						var inputs []*internalpb.RetrieveResults
						for child := int64(0); child < 2; child++ {
							ids := []int64{1 + shard + 2*child, 5 + shard}
							if empty {
								ids = nil
							}
							input := computedQueryInput(ids)
							input.Status = merr.Success()
							var timestamps []int64
							var details [][]byte
							for _, id := range ids {
								timestamps = append(timestamps, 10+child)
								details = append(details, []byte(fmt.Sprintf(`[{"content":"pk=%d version=%d","starts":[0],"ends":[2]}]`, id, child)))
							}
							input.FieldsData = append(input.FieldsData, makeTestInt64Field(1, "", timestamps))
							input.ComputedResults[0].FieldId = 300 + child // Computed identities are names, not IDs.
							jsonField := &schemapb.FieldData{
								FieldName: "scan.matches", Type: schemapb.DataType_JSON,
								Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_JsonData{JsonData: &schemapb.JSONArray{Data: details}}}},
							}
							input.ComputedResults = append(input.ComputedResults, jsonField)
							if child == 1 {
								if !empty {
									typeutil.SetFieldDataValidData(input.ComputedResults[0], []bool{true, false})
								}
								input.ComputedResults[0], input.ComputedResults[1] = input.ComputedResults[1], input.ComputedResults[0]
							}
							inputs = append(inputs, proto.Clone(input).(*internalpb.RetrieveResults))
							chunks, err := queryreducestream.SplitRetrieveResult(input, chunkBytes)
							require.NoError(t, err)
							worker := &sliceQueryStream{}
							for _, chunk := range chunks {
								worker.recv = append(worker.recv, streamQueryChunk{chunk: chunk})
							}
							children = append(children, worker)
						}
						batch, err := queryutil.NewReduceByPKWithTimestampOperator(0, 1<<20, internalLimit, testSchema()).Run(t.Context(), nil, inputs)
						require.NoError(t, err)
						batches = append(batches, batch[0].(*internalpb.RetrieveResults))
						stream, err := queryreducestream.NewShardReduceStream(task.RetrieveRequest, testSchema(), children, chunkBytes)
						require.NoError(t, err)
						shards = append(shards, stream)
					}
					stream, err := queryreducestream.NewReduceStream(task.RetrieveRequest, testSchema(), shards, chunkBytes)
					require.NoError(t, err)
					t.Cleanup(func() { require.NoError(t, stream.Close()) })

					chunk, err := task.ConsumeStream(stream, 1<<20)
					require.NoError(t, err)
					require.NoError(t, stream.Close())

					pipeline, err := NewQueryPipeline(testSchema(), limit, offset, 0, nil, nil, nil, nil, []int64{100}, nil)
					require.NoError(t, err)
					want, err := pipeline.Execute(t.Context(), batches)
					require.NoError(t, err)
					got, err := pipeline.Execute(t.Context(), []*internalpb.RetrieveResults{chunk})
					require.NoError(t, err)
					// Header order/producer-local IDs may differ; names, types and row values must agree.
					require.Len(t, got.FieldsData, len(want.FieldsData))
					for _, expected := range want.FieldsData {
						var actual *schemapb.FieldData
						for _, field := range got.FieldsData {
							if field.FieldName == expected.FieldName {
								actual = field
							}
						}
						require.NotNil(t, actual)
						require.Equal(t, expected.Type, actual.Type)
						// An omitted validity mask and an explicit all-valid mask are equivalent.
						for _, field := range []*schemapb.FieldData{expected, actual} {
							if len(typeutil.GetFieldDataValidData(field)) == 0 {
								rows := len(field.GetScalars().GetLongData().GetData())
								if field.Type == schemapb.DataType_JSON {
									rows = len(field.GetScalars().GetJsonData().GetData())
								}
								valid := make([]bool, rows)
								for i := range valid {
									valid[i] = true
								}
								typeutil.SetFieldDataValidData(field, valid)
							}
						}
						require.True(t, proto.Equal(expected.GetScalars(), actual.GetScalars()), "batch=%v streaming=%v", expected, actual)
					}
				})
			}
		}
	}
}

func TestConsumeQueryStreamComputedValidationAndQuota(t *testing.T) {
	paramtable.Init()
	for _, missingFirst := range []bool{false, true} {
		first, second := computedQueryInput([]int64{1}), computedQueryInput([]int64{2})
		first.Status, second.Status = merr.Success(), merr.Success()
		if missingFirst {
			first.ComputedResults = nil
		} else {
			second.ComputedResults = nil
		}
		task := &QueryPlan{RetrieveRequest: &internalpb.RetrieveRequest{Limit: 2}}
		_, err := task.ConsumeStream(&sliceQueryStream{recv: []streamQueryChunk{{chunk: first}, {chunk: second}}}, 1<<20)
		require.ErrorContains(t, err, "computed")
	}
	input := computedQueryInput([]int64{1})
	input.Status = merr.Success()
	input.ComputedResults[0].Type = schemapb.DataType_JSON
	input.ComputedResults[0].GetScalars().Data = &schemapb.ScalarField_JsonData{JsonData: &schemapb.JSONArray{Data: [][]byte{[]byte(`"` + strings.Repeat("x", 4096) + `"`)}}}
	task := &QueryPlan{RetrieveRequest: &internalpb.RetrieveRequest{Limit: 1}}
	_, err := task.ConsumeStream(&sliceQueryStream{recv: []streamQueryChunk{{chunk: input}}}, 1024)
	require.ErrorContains(t, err, "maxOutputSize")
}

func TestConsumeQueryStreamStopsAtOutputLimit(t *testing.T) {
	chunk := func(id int64, value string) streamQueryChunk {
		r := newFinalQueryChunk([]int64{id}, 100)
		r.FieldsData = []*schemapb.FieldData{
			multiGroupByTestStringField(101, []string{value}),
			makeTestInt64Field(1, "timestamp", []int64{100}),
		}
		return streamQueryChunk{chunk: r}
	}
	for _, limit := range []int64{typeutil.Unlimited, 2} {
		stream := &sliceQueryStream{recv: []streamQueryChunk{
			chunk(1, strings.Repeat("a", 64)), chunk(2, "b"), {err: io.ErrUnexpectedEOF},
		}}
		task := streamQueryPlan(limit)
		task.OutputFieldsId = []int64{101, 1}
		if limit > 0 {
			task.OrderByFields = []*planpb.OrderByField{{FieldId: 102, Ascending: true}}
			for _, c := range stream.recv[:2] {
				c.chunk.FieldsData = append(c.chunk.FieldsData, makeTestInt64Field(102, "sort_key", []int64{1}))
			}
		}
		_, err := task.ConsumeStream(stream, 64)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.ErrorContains(t, err, "maxOutputSize Limit 64")
		require.Equal(t, 2, stream.next)
	}
}

func TestQueryGlobalAggregationBatchParity(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 101, Name: "val", DataType: schemapb.DataType_Int64, Nullable: true},
	}}
	for _, outputs := range [][]string{{"count(*)"}, {"count(val)", "sum(val)", "avg(val)", "min(val)", "max(val)"}} {
		for _, shape := range []string{"values", "zero", "null", "empty", "no_children"} {
			for _, chunkBytes := range []int{1, 1 << 20} {
				t.Run(fmt.Sprintf("%v/%s/bytes=%d", outputs, shape, chunkBytes), func(t *testing.T) {
					task := streamQueryPlan(typeutil.Unlimited)
					task.schema = mustNewSchemaInfo(schema)
					task.queryParams = &queryParams{limit: typeutil.Unlimited}
					task.request.Expr, task.request.OutputFields = "pk >= 0", outputs
					require.NoError(t, task.createPlanArgs(t.Context(), nil))
					require.NotEmpty(t, task.GetAggregates()) // COUNT(*) uses the same aggregate plan.
					require.False(t, task.GetIsCount())
					var batches []*internalpb.RetrieveResults
					var shards []queryreducestream.ReduceStream
					var workers []*sliceQueryStream
					for shard := 0; shard < 2; shard++ {
						var children []queryreducestream.ReduceStream
						if shape != "no_children" {
							for child := 0; child < 2; child++ {
								n := int64(1 + shard*2 + child)
								batch := &internalpb.RetrieveResults{Status: merr.Success(), AllRetrieveCount: n}
								if shape != "empty" {
									for _, operator := range task.GetAggregates() {
										value, valid := 30*n, shape != "null"
										if shape == "zero" || shape == "null" {
											value = 0
										}
										if operator.GetOp() == planpb.AggregateOp_count {
											value, valid = n+1, true
											if shape == "null" && outputs[0] != "count(*)" {
												value = 0
											}
										}
										field := makeTestInt64Field(101, "", []int64{value})
										typeutil.SetFieldDataValidData(field, []bool{valid})
										batch.FieldsData = append(batch.FieldsData, field)
									}
								}
								batches = append(batches, proto.Clone(batch).(*internalpb.RetrieveResults))
								chunks, err := queryreducestream.SplitRetrieveResult(batch, chunkBytes)
								require.NoError(t, err)
								worker := &sliceQueryStream{}
								for _, chunk := range chunks {
									worker.recv = append(worker.recv, streamQueryChunk{chunk: chunk})
								}
								workers = append(workers, worker)
								children = append(children, worker)
							}
						}
						stream, err := queryreducestream.NewShardReduceStream(task.RetrieveRequest, schema, children, chunkBytes)
						require.NoError(t, err)
						require.IsType(t, &queryreducestream.UnOrderedReduceStream{}, stream)
						shards = append(shards, stream)
					}
					stream, err := queryreducestream.NewReduceStream(task.RetrieveRequest, schema, shards, chunkBytes)
					require.NoError(t, err)
					t.Cleanup(func() { require.NoError(t, stream.Close()) })

					chunk, err := task.ConsumeStream(stream, 1<<20)
					require.NoError(t, err)
					require.NoError(t, stream.Close())

					output := []*internalpb.RetrieveResults{chunk}
					require.Len(t, output, 1)
					require.Equal(t, 1, queryutil.GetRowCount(output[0]))
					wantCount := int64(10)
					if shape == "no_children" {
						wantCount = 0
					}
					require.Equal(t, wantCount, output[0].GetAllRetrieveCount())
					for _, worker := range workers {
						require.Equal(t, len(worker.recv), worker.next)
						require.Equal(t, 1, worker.closeCalls)
					}
					pipeline, err := NewQueryPipeline(schema, typeutil.Unlimited, 0, 0, nil, nil, task.GetAggregates(), task.aggregationFieldMap, nil, nil)
					require.NoError(t, err)
					want, err := pipeline.Execute(t.Context(), batches)
					require.NoError(t, err)
					got, err := pipeline.Execute(t.Context(), output)
					require.NoError(t, err)
					require.True(t, proto.Equal(want, got), "batch=%v streaming=%v", want, got)
					for _, field := range got.GetFieldsData() {
						isCount := strings.HasPrefix(field.GetFieldName(), "count(")
						isNull := !isCount && (shape == "empty" || shape == "no_children" || shape == "null")
						if isNull {
							require.Equal(t, []bool{false}, typeutil.GetFieldDataValidData(field))
							continue
						}
						if field.GetFieldName() == "avg(val)" {
							expected := float64(0)
							if shape == "values" {
								expected = 300.0 / 14
							}
							require.InDelta(t, expected, field.GetScalars().GetDoubleData().GetData()[0], 1e-12)
						} else {
							expected := int64(0)
							if isCount && (shape == "values" || shape == "zero" || (shape == "null" && field.GetFieldName() == "count(*)")) {
								expected = 14
							} else if shape == "values" {
								expected = map[string]int64{"sum(val)": 300, "min(val)": 30, "max(val)": 120}[field.GetFieldName()]
							}
							require.Equal(t, []int64{expected}, field.GetScalars().GetLongData().GetData())
						}
					}
				})
			}
		}
	}
}

func TestQueryGroupedOrderByBatchParity(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 201, Name: "region", DataType: schemapb.DataType_Int64, Nullable: true},
		{FieldID: 202, Name: "city", DataType: schemapb.DataType_Int64},
		{FieldID: 203, Name: "value", DataType: schemapb.DataType_Int64, Nullable: true},
	}}
	for _, operation := range []string{"distinct", "count", "sum", "avg", "min", "max"} {
		for _, ascending := range []bool{false, true} {
			for _, chunkBytes := range []int{1, 1 << 20} {
				for _, offset := range []int64{0, 1, 10} {
					t.Run(fmt.Sprintf("%s/asc=%v/bytes=%d/offset=%d", operation, ascending, chunkBytes, offset), func(t *testing.T) {
						var operators []agg.AggregateBase
						names := []string{"city", "region"} // Output order differs from the raw group layout.
						if operation != "distinct" {
							name := operation + "(value)"
							var err error
							operators, err = agg.NewAggregate(operation, 203, name, schemapb.DataType_Int64)
							require.NoError(t, err)
							names = append(names, name)
						}
						outputMap, err := agg.NewAggregationFieldMap(names, []string{"region", "city"}, operators)
						require.NoError(t, err)
						direction := "desc"
						if ascending {
							direction = "asc"
						}
						orderFields, err := translateOrderByFields([]string{"region:" + direction}, []int64{201, 202}, schema)
						require.NoError(t, err)
						request := &internalpb.RetrieveRequest{
							Limit: 2 + offset, GroupByFieldIds: []int64{201, 202},
							Aggregates: agg.AggregatesToPB(operators), OrderByFields: orderFields,
						}
						var batches []*internalpb.RetrieveResults
						var shards []queryreducestream.ReduceStream
						var workers []*sliceQueryStream
						for shard := 0; shard < 2; shard++ {
							var children []queryreducestream.ReduceStream
							for child := 0; child < 2; child++ {
								n := int64(1 + shard*2 + child)
								region := makeTestInt64Field(201, "region", []int64{1, 1, 2, 0})
								typeutil.SetFieldDataValidData(region, []bool{true, true, true, false})
								fields := []*schemapb.FieldData{region, makeTestInt64Field(202, "city", []int64{2, 1, 1, 1})}
								for _, operator := range operators {
									values := makeTestInt64Field(203, "value", []int64{10 * n, 20 * n, 0, 0})
									typeutil.SetFieldDataValidData(values, []bool{true, true, true, false})
									if operator.ToPB().GetOp() == planpb.AggregateOp_count {
										values = makeTestInt64Field(203, "count", []int64{n + 1, n + 2, 1, 0})
									}
									fields = append(fields, values)
								}
								batch := &internalpb.RetrieveResults{Status: merr.Success(), FieldsData: fields, AllRetrieveCount: n}
								batches = append(batches, proto.Clone(batch).(*internalpb.RetrieveResults))
								chunks, err := queryreducestream.SplitRetrieveResult(batch, chunkBytes)
								require.NoError(t, err)
								worker := &sliceQueryStream{}
								for _, chunk := range chunks {
									worker.recv = append(worker.recv, streamQueryChunk{chunk: chunk})
								}
								workers = append(workers, worker)
								children = append(children, worker)
							}
							stream, err := queryreducestream.NewShardReduceStream(request, schema, children, chunkBytes)
							require.NoError(t, err)
							shards = append(shards, stream)
						}
						stream, err := queryreducestream.NewReduceStream(request, schema, shards, chunkBytes)
						require.NoError(t, err)
						t.Cleanup(func() { require.NoError(t, stream.Close()) })

						task := streamQueryPlan(request.Limit)
						task.GroupByFieldIds, task.Aggregates, task.OrderByFields = request.GroupByFieldIds, request.Aggregates, request.OrderByFields
						task.schema.CollectionSchema = schema
						task.queryParams = &queryParams{limit: 2, offset: offset}
						task.aggregationFieldMap = outputMap
						// Only two final rows fit. Four groups and AVG's intermediate states must reach the sorter.
						task.maxOutputSize = int64(2 * len(names) * 8)
						chunk, err := task.ConsumeStream(stream, task.maxOutputSize)
						require.NoError(t, err)
						require.NoError(t, stream.Close())

						output := []*internalpb.RetrieveResults{chunk}
						require.Len(t, output, 1)
						require.Equal(t, 4, queryutil.GetRowCount(output[0])) // Never truncate before ordering.
						require.EqualValues(t, 10, output[0].GetAllRetrieveCount())
						require.Equal(t, request.Limit, task.GetLimit())
						for _, worker := range workers {
							require.Equal(t, len(worker.recv), worker.next)
							require.Equal(t, 1, worker.closeCalls)
						}
						ordering, err := orderby.ConvertFromPlanOrderByFields(orderFields, schema)
						require.NoError(t, err)
						pipeline, err := NewQueryPipeline(schema, 2, offset, 0, ordering, request.GroupByFieldIds, request.Aggregates, outputMap, nil, nil)
						require.NoError(t, err)
						want, err := pipeline.Execute(t.Context(), batches)
						require.NoError(t, err)
						got, err := task.Reduce(t.Context(), output, nil)
						require.NoError(t, err)
						require.True(t, proto.Equal(want, got), "batch=%v streaming=%v", want, got)
						if offset == 0 {
							task.maxOutputSize--
							_, err = task.Reduce(t.Context(), output, nil)
							require.ErrorIs(t, err, merr.ErrParameterInvalid)
						}
					})
				}
			}
		}
	}
}

func TestQueryGroupedOrderByEmptyStream(t *testing.T) {
	task := streamQueryPlan(1)
	task.GroupByFieldIds = []int64{101}
	task.OrderByFields = []*planpb.OrderByField{{FieldId: 101, Ascending: true}}
	stream, err := queryreducestream.NewReduceStream(task.RetrieveRequest, testSchema(), nil, 1)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, stream.Close()) })
	output, err := task.ConsumeStream(stream, 1<<20)
	require.NoError(t, err)
	require.Zero(t, queryutil.GetRowCount(output))
	outputMap, err := agg.NewAggregationFieldMap([]string{"val"}, []string{"val"}, nil)
	require.NoError(t, err)
	ordering, err := orderby.ConvertFromPlanOrderByFields(task.OrderByFields, testSchema())
	require.NoError(t, err)
	pipeline, err := NewQueryPipeline(testSchema(), 1, 0, 0, ordering, task.GroupByFieldIds, nil, outputMap, nil, nil)
	require.NoError(t, err)
	result, err := pipeline.Execute(t.Context(), []*internalpb.RetrieveResults{output})
	require.NoError(t, err)
	require.Len(t, result.GetFieldsData(), 1)
	require.Empty(t, result.GetFieldsData()[0].GetScalars().GetLongData().GetData())
}

func TestQueryStreamCountsRowsWithEmptyElementIndices(t *testing.T) {
	// An empty index list advances no element offset, but the page still
	// contains the document and its projected fields.
	row := newFinalQueryChunk([]int64{1}, 10)
	row.ElementLevel = true
	row.ElementIndices = []*internalpb.ElementIndices{{}}
	task := streamQueryPlan(typeutil.Unlimited)
	task.queryParams = &queryParams{limit: typeutil.Unlimited}
	task.maxOutputSize = 7
	_, err := task.Reduce(t.Context(), []*internalpb.RetrieveResults{proto.CloneOf(row)}, nil)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	stream := &sliceQueryStream{recv: []streamQueryChunk{{chunk: row}, {err: io.ErrUnexpectedEOF}}}
	_, err = task.ConsumeStream(stream, task.maxOutputSize)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.Equal(t, 1, stream.next)

	// The first empty row precedes the offset. The second starts the page.
	rows := newFinalQueryChunk([]int64{1, 2, 3, 4}, 10)
	rows.ElementLevel = true
	rows.ElementIndices = []*internalpb.ElementIndices{{}, {Indices: []int32{1}}, {}, {Indices: []int32{2}}}
	task = streamQueryPlan(2)
	task.queryParams = &queryParams{limit: 1, offset: 1}
	task.maxOutputSize = 16 + 3 // Two int64 rows and one encoded index.
	consume := func(limit int64) (*internalpb.RetrieveResults, error) {
		return task.ConsumeStream(&sliceQueryStream{recv: []streamQueryChunk{{chunk: rows}}}, limit)
	}
	output, err := consume(task.maxOutputSize)
	require.NoError(t, err)
	page, err := task.Reduce(t.Context(), []*internalpb.RetrieveResults{output}, nil)
	require.NoError(t, err)
	require.Equal(t, []int64{3, 4}, page.FieldsData[0].GetScalars().GetLongData().GetData())
	_, err = consume(task.maxOutputSize - 1)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
}

func TestQueryConsumesElementChunks(t *testing.T) {
	first := newFinalQueryChunk([]int64{1}, 10)
	first.ElementLevel = true
	first.ElementIndices = []*internalpb.ElementIndices{{Indices: []int32{0, 2, 4}}}
	second := newFinalQueryChunk([]int64{2}, 10)
	second.ElementLevel = true
	second.ElementIndices = []*internalpb.ElementIndices{{Indices: []int32{1, 3}}}
	task := streamQueryPlan(4)
	task.queryParams = &queryParams{limit: 3, offset: 1}
	// Two int64 rows and only the returned indices [2,4] and [1].
	task.maxOutputSize = 16 + 4 + 3
	output, err := task.ConsumeStream(&sliceQueryStream{recv: []streamQueryChunk{
		{chunk: &internalpb.RetrieveResults{Status: merr.Success(), ElementLevel: true}},
		{chunk: first},
		{chunk: second},
		{err: io.ErrUnexpectedEOF},
	}}, task.maxOutputSize)
	require.NoError(t, err)
	require.True(t, output.GetElementLevel())
	require.Equal(t, []int64{1, 2}, output.GetIds().GetIntId().GetData())
	require.Equal(t, []*internalpb.ElementIndices{first.ElementIndices[0], second.ElementIndices[0]}, output.ElementIndices)
	// Slice trims the ElementIndices slice in place. Each reduction owns its input.
	page, err := task.Reduce(t.Context(), []*internalpb.RetrieveResults{proto.CloneOf(output)}, nil)
	require.NoError(t, err)
	require.Len(t, page.ElementIndices, 2)
	require.Equal(t, []int64{2, 4}, page.ElementIndices[0].GetIndices().Data)
	require.Equal(t, []int64{1}, page.ElementIndices[1].GetIndices().Data)
	task.maxOutputSize--
	_, err = task.Reduce(t.Context(), []*internalpb.RetrieveResults{proto.CloneOf(output)}, nil)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	for _, page := range [][2]int64{{4, 0}, {4, 4}, {3, 1}, {1, 3}, {1, 6}} {
		op := queryutil.NewSortAndCheckPKPageOperator(0, nil, page[0], page[1])
		got, err := op.Run(context.Background(), nil, []*internalpb.RetrieveResults{proto.Clone(output).(*internalpb.RetrieveResults)})
		require.NoError(t, err)
		batch, err := op.Run(context.Background(), nil, []*internalpb.RetrieveResults{first, second})
		require.NoError(t, err)
		require.True(t, proto.Equal(batch[0].(*internalpb.RetrieveResults), got[0].(*internalpb.RetrieveResults)),
			"page=%v batch=%v streaming=%v", page, batch[0], got[0])
	}
	for _, inconsistent := range []bool{false, true} {
		invalid := proto.Clone(second).(*internalpb.RetrieveResults)
		if inconsistent {
			invalid.ElementLevel = false
		} else {
			invalid.ElementIndices = nil
		}
		_, err := task.ConsumeStream(&sliceQueryStream{recv: []streamQueryChunk{{chunk: first}, {chunk: invalid}}}, 1<<20)
		require.ErrorContains(t, err, "element")
	}
}

// Metering fields describe unary read accounting independently of the reduction schema.
func TestStreamingReductionSchemaCoverage(t *testing.T) {
	for _, tc := range []struct {
		message   proto.Message
		reduction string
		other     string
	}{
		{
			message: &internalpb.RetrieveRequest{},
			reduction: `serialized_expr_plan output_fields_id limit is_count reduce_type is_iterator
				group_by_field_ids aggregates order_by_fields`,
			other: `base reqID dbID collectionID partitionIDs mvcc_timestamp guarantee_timestamp timeout_timestamp
				ignoreGrowing iteration_extension_reduce_rate username reduce_stop_for_best consistency_level
				collection_ttl_timestamps entity_ttl_physical_time query_label pk_filter schema_version
				collect_query_read_usage query_read_field_ids`,
		},
		{
			message: &internalpb.SearchRequest{},
			reduction: `serialized_expr_plan output_fields_id nq topk metricType sub_reqs is_advanced offset
				group_by_field_id group_size is_topk_reduce is_recall_evaluation is_iterator search_type group_by_field_ids`,
			other: `base reqID dbID collectionID partitionIDs dsl placeholder_group dsl_type mvcc_timestamp
				guarantee_timestamp timeout_timestamp ignoreGrowing username consistency_level field_id analyzer_name
				collection_ttl_timestamps entity_ttl_physical_time pk_filter schema_version
				collect_search_read_usage search_read_field_ids`,
		},
		{
			message:   &internalpb.SubSearchRequest{},
			reduction: `serialized_expr_plan nq topk offset metricType group_by_field_id group_size search_type skip`,
			other:     `dsl placeholder_group dsl_type partitionIDs field_id ignore_growing analyzer_name`,
		},
		{
			message:   &planpb.PlanNode{},
			reduction: `vector_anns query output_field_ids dynamic_fields scorers score_option querynode_function_chains`,
			other:     `predicates plan_options namespace`,
		},
		{
			message:   &planpb.QueryPlanNode{},
			reduction: `is_count limit group_by_field_ids aggregates order_by_fields query_iterator_cursor`,
			other:     `predicates`,
		},
		{
			message: &planpb.QueryInfo{},
			reduction: `topk metric_type search_params round_decimal group_by_field_id group_size strict_group_size
				hints search_iterator_v2_info json_path json_type strict_cast group_by_field_ids max_group_size`,
			other: `materialized_view_involved bm25_avgdl query_field_id search_topk_ratio refine_topk_ratio`,
		},
		{
			message:   &milvuspb.QueryRequest{},
			reduction: `output_fields query_params function_chains`,
			other: `base db_name collection_name expr partition_names travel_timestamp guarantee_timestamp
				not_return_all_meta consistency_level use_default_consistency expr_template_values namespace rls_principal skip_rls`,
		},
		{
			message:   &milvuspb.SearchRequest{},
			reduction: `output_fields search_params nq sub_reqs function_score search_aggregation function_chains`,
			other: `base db_name collection_name partition_names dsl placeholder_group ids dsl_type travel_timestamp
				guarantee_timestamp not_return_all_meta consistency_level use_default_consistency search_by_primary_keys
				expr_template_values namespace highlighter rls_principal skip_rls`,
		},
		{
			message:   &milvuspb.SubSearchRequest{},
			reduction: `search_params nq function_chains`,
			other:     `dsl placeholder_group dsl_type expr_template_values namespace`,
		},
	} {
		descriptor := tc.message.ProtoReflect().Descriptor()
		t.Run(string(descriptor.FullName()), func(t *testing.T) {
			fields := descriptor.Fields()
			names := make([]string, fields.Len())
			for i := range names {
				names[i] = string(fields.Get(i).Name())
			}
			require.ElementsMatch(t, strings.Fields(tc.reduction+" "+tc.other), names,
				"Review new fields for streaming compatibility and classify them as reduction-related or independent; update parity tests where needed")
		})
	}
	require.Equal(t, map[int32]string{0: "sum", 1: "count", 2: "avg", 3: "min", 4: "max", 5: "m2", 6: "mean", 7: "percentile"}, planpb.AggregateOp_name)
	require.Equal(t, map[int32]string{0: "DEFAULT", 1: "PURE_ANN_SEARCH_NO_FILTER", 2: "PURE_ANN_SEARCH_WITH_FILTER"}, internalpb.SearchType_name)
	require.Equal(t, map[int32]string{
		0: "FunctionChainStageUnspecified", 1: "FunctionChainStageIngestion", 2: "FunctionChainStagePreProcess",
		3: "FunctionChainStageL0Rerank", 4: "FunctionChainStageL1Rerank", 5: "FunctionChainStageL2Rerank",
		6: "FunctionChainStagePostProcess", 7: "FunctionChainStageQueryScan",
	}, schemapb.FunctionChainStage_name)
}

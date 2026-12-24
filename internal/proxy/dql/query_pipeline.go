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

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/trace"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/agg"
	"github.com/milvus-io/milvus/internal/util/function/chain"
	"github.com/milvus-io/milvus/internal/util/queryutil"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/internal/util/reduce/orderby"
	typeutil2 "github.com/milvus-io/milvus/internal/util/typeutil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Channel names for query pipeline data flow
const (
	chanInput   = queryutil.PipelineInput  // []*internalpb.RetrieveResults
	chanReduced = "reduced"                // *internalpb.RetrieveResults (after reduce)
	chanSorted  = "sorted"                 // *internalpb.RetrieveResults (after order/merge)
	chanSliced  = "sliced"                 // *internalpb.RetrieveResults (after slice)
	chanOutput  = queryutil.PipelineOutput // *internalpb.RetrieveResults
)

//=============================================================================
// QueryPipeline - Pipeline for query result processing at proxy level
//=============================================================================

// QueryPipeline processes query results through a composable pipeline.
//
// Pipeline patterns (proxy-side):
//
// Plain query:
//
//	input -> [sort_and_check_pk_page] -> [complement_fields] -> [optional post_process] -> output
//
// ORDER BY (no aggregation):
//
//	input -> [concat_and_check_pk] -> [order] -> [slice] -> [remap] -> [complement_fields] -> output
//
// GROUP BY (no ORDER BY):
//
//	input -> [reduce_by_groups] -> output (unlimited)
//	input -> [reduce_by_groups(raw)] -> [slice] -> [agg_remap] -> output (paginated)
//
// GROUP BY + ORDER BY:
//
//	input -> [reduce_by_groups(raw)] -> [order] -> [slice] -> [agg_remap] -> output
type QueryPipeline struct {
	pipeline       *queryutil.Pipeline
	schema         *schemapb.CollectionSchema
	outputFieldIDs []int64
}

// NewQueryPipeline dispatches to the appropriate pipeline builder based on
// query configuration. Each builder constructs a self-contained pipeline.
func NewQueryPipeline(
	schema *schemapb.CollectionSchema,
	limit, offset int64,
	reduceType reduce.IReduceType,
	orderByFields []*orderby.OrderByField,
	groupByFieldIDs []int64,
	aggregates []*planpb.Aggregate,
	outputMap *agg.AggregationFieldMap,
	outputFieldIDs []int64,
	rescan agg.AggregateRescan,
	postProcessPlan *chain.QueryPostProcessPlan,
) (*QueryPipeline, error) {
	hasAggregation := len(groupByFieldIDs) > 0 || len(aggregates) > 0
	hasOrderBy := len(orderByFields) > 0
	hasPostProcess := postProcessPlan != nil
	if hasPostProcess && (hasAggregation || hasOrderBy) {
		return nil, merr.WrapErrServiceInternalMsg("PostProcess requires a plain Query pipeline")
	}

	var p *queryutil.Pipeline
	var err error
	// Direct reduction validates its own bindings in ReduceAndFinalize.
	// Check other paths before selection changes the physical column layout.
	deferred := hasAggregation && agg.RequiresSelection(aggregates)
	if hasAggregation && outputMap != nil && (deferred || hasOrderBy || limit != typeutil.Unlimited || offset != 0) {
		if err := outputMap.ValidateLayout(len(groupByFieldIDs), aggregates); err != nil {
			return nil, err
		}
	}
	if deferred {
		p, err = buildDeferredPipeline(schema, limit, offset, orderByFields, groupByFieldIDs, aggregates, outputMap, rescan)
	} else if hasAggregation && hasOrderBy {
		p, err = buildGroupByOrderByPipeline(schema, limit, offset, orderByFields, groupByFieldIDs, aggregates, outputMap)
	} else if hasAggregation {
		p = buildGroupByPipeline(schema, limit, offset, groupByFieldIDs, aggregates, outputMap)
	} else if hasOrderBy {
		p = buildOrderByPipeline(schema, limit, offset, orderByFields, outputFieldIDs)
	} else {
		p = buildPlainQueryPipeline(schema, limit, offset, reduceType, postProcessPlan)
	}
	if err != nil {
		return nil, err
	}

	return &QueryPipeline{
		pipeline:       p,
		schema:         schema,
		outputFieldIDs: outputFieldIDs,
	}, nil
}

func buildDeferredPipeline(
	schema *schemapb.CollectionSchema,
	limit, offset int64,
	orderByFields []*orderby.OrderByField,
	groupByFieldIDs []int64,
	aggregates []*planpb.Aggregate,
	outputMap *agg.AggregationFieldMap,
	rescan agg.AggregateRescan,
) (*queryutil.Pipeline, error) {
	var positions []int
	if len(orderByFields) > 0 {
		var err error
		positions, err = queryutil.ComputeGroupByOrderPositions(orderByFields, groupByFieldIDs, nil)
		if err != nil {
			return nil, err
		}
	}
	builder := queryutil.NewPipelineBuilder("proxy-query-percentile")
	builder.Add(
		queryutil.OpReduceByGroups,
		in(),
		out(),
		newDeferredReduceOperator(schema, limit, offset, orderByFields, positions, groupByFieldIDs, aggregates, outputMap, rescan),
	)
	return builder.Build(), nil
}

// buildPlainQueryPipeline adds PostProcess after pagination and field completion.
func buildPlainQueryPipeline(
	schema *schemapb.CollectionSchema,
	limit, offset int64,
	reduceType reduce.IReduceType,
	postProcessPlan *chain.QueryPostProcessPlan,
) *queryutil.Pipeline {
	b := queryutil.NewPipelineBuilder("proxy-query-plain")
	b.Add(queryutil.OpReduceByPK, in(), ch(chanSliced), queryutil.NewSortAndCheckPKPageOperator(reduceType, schema, limit, offset))
	if postProcessPlan == nil {
		b.Add("complement_fields", ch(chanSliced), out(), newComplementFieldOperator(schema))
	} else {
		b.Add("complement_fields", ch(chanSliced), ch("complemented"), newComplementFieldOperator(schema))
		b.Add("post_process", ch("complemented"), out(), newPostProcessOperator(postProcessPlan))
	}
	return b.Build()
}

// buildOrderByPipeline: concat_and_check_pk -> order -> slice -> remap -> complement_fields -> output
func buildOrderByPipeline(
	schema *schemapb.CollectionSchema,
	limit, offset int64,
	orderByFields []*orderby.OrderByField,
	outputFieldIDs []int64,
) *queryutil.Pipeline {
	b := queryutil.NewPipelineBuilder("proxy-query-orderby")
	b.Add(queryutil.OpConcatAndCheckPK, in(), ch(chanReduced), queryutil.NewConcatAndCheckPKOperator(schema))
	b.Add(queryutil.OpOrderByLimit, ch(chanReduced), ch(chanSorted), queryutil.NewOrderByLimitOperator(orderByFields, offset+limit))
	b.Add(queryutil.OpSlice, ch(chanSorted), ch(chanSliced), queryutil.NewSliceOperator(limit, offset))

	// Remap by FieldID: select and reorder fields to match user's output_fields.
	// Uses FieldID matching instead of name matching to correctly handle dynamic
	// field subkeys (e.g., user requests "x" which maps to $meta's FieldID).
	b.Add(queryutil.OpRemap, ch(chanSliced), ch("remapped"), queryutil.NewFieldIDRemapOperator(outputFieldIDs))
	b.Add("complement_fields", ch("remapped"), out(), newComplementFieldOperator(schema))
	return b.Build()
}

// Paginated queries slice the physical states before expanding logical results.
func buildGroupByPipeline(
	schema *schemapb.CollectionSchema,
	limit, offset int64,
	groupByFieldIDs []int64,
	aggregates []*planpb.Aggregate,
	outputMap *agg.AggregationFieldMap,
) *queryutil.Pipeline {
	b := queryutil.NewPipelineBuilder("proxy-query-groupby")
	if limit == typeutil.Unlimited && offset == 0 {
		b.Add(queryutil.OpReduceByGroups, in(), out(), newReduceByGroupsOperator(schema, groupByFieldIDs, aggregates, outputMap))
	} else {
		b.Add(queryutil.OpReduceByGroups, in(), ch(chanReduced), newRawReduceByGroupsOperator(schema, groupByFieldIDs, aggregates))
		b.Add(queryutil.OpSlice, ch(chanReduced), ch(chanSliced), queryutil.NewSliceOperator(limit, offset))
		b.Add(queryutil.OpRemap, ch(chanSliced), out(), newAggRemapOperator(outputMap))
	}
	return b.Build()
}

// buildGroupByOrderByPipeline: reduce_by_groups(raw) -> order -> slice -> agg_remap -> output
func buildGroupByOrderByPipeline(
	schema *schemapb.CollectionSchema,
	limit, offset int64,
	orderByFields []*orderby.OrderByField,
	groupByFieldIDs []int64,
	aggregates []*planpb.Aggregate,
	outputMap *agg.AggregationFieldMap,
) (*queryutil.Pipeline, error) {
	// Positions based on reducer raw layout [group_cols..., agg_cols...]
	positions, err := queryutil.ComputeGroupByOrderPositions(orderByFields, groupByFieldIDs, aggregates)
	if err != nil {
		return nil, err
	}

	b := queryutil.NewPipelineBuilder("proxy-query-groupby-orderby")
	b.Add(queryutil.OpReduceByGroups, in(), ch(chanReduced), newRawReduceByGroupsOperator(schema, groupByFieldIDs, aggregates))
	b.Add(queryutil.OpOrderByLimit, ch(chanReduced), ch(chanSorted), queryutil.NewOrderByLimitOperatorWithPositions(orderByFields, positions, offset+limit))
	b.Add(queryutil.OpSlice, ch(chanSorted), ch(chanSliced), queryutil.NewSliceOperator(limit, offset))
	b.Add(queryutil.OpRemap, ch(chanSliced), out(), newAggRemapOperator(outputMap))
	return b.Build(), nil
}

// Channel helper functions for readability.
func in() []string            { return []string{chanInput} }
func out() []string           { return []string{chanOutput} }
func ch(name string) []string { return []string{name} }

// Execute runs the pipeline on input results.
func (p *QueryPipeline) Execute(ctx context.Context, results []*internalpb.RetrieveResults) (*milvuspb.QueryResults, error) {
	ctx, span := otel.Tracer(typeutil.ProxyRole).Start(ctx, "QueryPipeline.Execute")
	defer span.End()

	msg := queryutil.OpMsg{chanInput: results}

	finalMsg, err := p.pipeline.Run(ctx, span, msg)
	if err != nil {
		return nil, err
	}

	output := finalMsg[chanOutput].(*internalpb.RetrieveResults)
	result := &milvuspb.QueryResults{
		Status:     merr.Success(),
		FieldsData: output.GetFieldsData(),
	}

	// Propagate element-level indices for element_filter queries
	if output.GetElementLevel() {
		for _, ei := range output.GetElementIndices() {
			result.ElementIndices = append(result.ElementIndices, convertInternalElementIndicesToMilvus(ei))
		}
	}

	// Fill empty field data when result has no rows, so pymilvus gets proper field schema.
	if err := typeutil2.FillRetrieveResultIfEmpty(typeutil2.NewMilvusResult(result), p.outputFieldIDs, p.schema); err != nil {
		return nil, err
	}

	// Computed columns have already followed the same row selection and pagination
	// as stored fields. Publish them as ordinary output columns only after all
	// schema/FieldID-based pipeline processing and empty-field completion.
	if computed := output.GetComputedResults(); len(computed) > 0 {
		fields := make([]*schemapb.FieldData, 0, len(result.FieldsData)+len(computed))
		fields = append(fields, result.FieldsData...)
		result.FieldsData = append(fields, computed...)
	}

	return result, nil
}

//=============================================================================
// Operators
//=============================================================================

// newComplementFieldOperator sets FieldName/Type/IsDynamic from schema and
// drops the internal timestamp column. Used for non-aggregation queries.
func newComplementFieldOperator(schema *schemapb.CollectionSchema) queryutil.Operator {
	return queryutil.NewLambdaOperator("complement_fields", func(ctx context.Context, span trace.Span, inputs ...any) ([]any, error) {
		result := inputs[0].(*internalpb.RetrieveResults)
		if result == nil {
			return []any{result}, nil
		}

		for _, fd := range result.GetFieldsData() {
			if fd == nil {
				continue
			}
			field := typeutil.GetField(schema, fd.GetFieldId())
			if field != nil {
				fd.FieldName = field.GetName()
				fd.Type = field.GetDataType()
				fd.IsDynamic = field.GetIsDynamic()
			}
		}

		// Drop internal timestamp column (FieldID=1).
		for i := 0; i < len(result.FieldsData); i++ {
			if result.FieldsData[i] != nil && result.FieldsData[i].FieldId == common.TimeStampField {
				result.FieldsData = append(result.FieldsData[:i], result.FieldsData[i+1:]...)
				i--
			}
		}

		return []any{result}, nil
	})
}

func newDeferredReduceOperator(
	schema *schemapb.CollectionSchema,
	limit, offset int64,
	orderByFields []*orderby.OrderByField,
	orderPositions []int,
	groupByFieldIDs []int64,
	aggregates []*planpb.Aggregate,
	outputMap *agg.AggregationFieldMap,
	rescan agg.AggregateRescan,
) queryutil.Operator {
	return queryutil.NewLambdaOperator(queryutil.OpReduceByGroups, func(ctx context.Context, span trace.Span, inputs ...any) ([]any, error) {
		results := inputs[0].([]*internalpb.RetrieveResults)
		reducer := agg.NewGroupAggReducer(groupByFieldIDs, aggregates, -1, schema)
		partials, err := reducer.DecodeInternalResults(results)
		if err != nil {
			return nil, err
		}
		reduced, err := reducer.ReduceForFinal(ctx, partials)
		if err != nil {
			return nil, err
		}

		rowCount, err := reduced.GetRowCount()
		if err != nil {
			return nil, err
		}
		indices := make([]int, rowCount)
		for index := range indices {
			indices[index] = index
		}
		if len(orderByFields) > 0 {
			topK := limit
			if limit > 0 {
				topK = offset + limit
			}
			indices, err = queryutil.SelectTopKRowIndices(
				ctx,
				&internalpb.RetrieveResults{FieldsData: reduced.GetFieldDatas()},
				orderByFields,
				orderPositions,
				topK,
			)
			if err != nil {
				return nil, err
			}
		}

		start := offset
		if start > int64(len(indices)) {
			start = int64(len(indices))
		}
		end := int64(len(indices))
		if limit >= 0 && start+limit < end {
			end = start + limit
		}
		selected, err := reduced.SelectRows(indices[int(start):int(end)])
		if err != nil {
			return nil, err
		}
		rawFields, err := outputMap.FinalizeBatch(ctx, selected, rescan)
		if err != nil {
			return nil, err
		}
		fields, err := outputMap.Finalize(rawFields)
		if err != nil {
			return nil, err
		}
		return []any{&internalpb.RetrieveResults{FieldsData: fields}}, nil
	})
}

// newReduceByGroupsOperator aggregates results and reorganizes output by
// outputMap to match the user's output_fields order.
// Used for GROUP BY queries without ORDER BY.
func newReduceByGroupsOperator(
	schema *schemapb.CollectionSchema,
	groupByFieldIDs []int64,
	aggregates []*planpb.Aggregate,
	outputMap *agg.AggregationFieldMap,
) queryutil.Operator {
	return queryutil.NewLambdaOperator(queryutil.OpReduceByGroups, func(ctx context.Context, span trace.Span, inputs ...any) ([]any, error) {
		results := inputs[0].([]*internalpb.RetrieveResults)

		reducer := agg.NewGroupAggReducer(groupByFieldIDs, aggregates, -1, schema)
		partials, err := reducer.DecodeInternalResults(results)
		if err != nil {
			return nil, err
		}
		reOrganizedFieldDatas, err := reducer.ReduceAndFinalize(ctx, partials, outputMap)
		if err != nil {
			return nil, err
		}

		return []any{&internalpb.RetrieveResults{
			FieldsData: reOrganizedFieldDatas,
		}}, nil
	})
}

// newRawReduceByGroupsOperator aggregates results and outputs the
// GroupAggReducer's raw layout [group_cols..., agg_cols...] without
// reorganization. Sorting and pagination operate on this layout.
func newRawReduceByGroupsOperator(
	schema *schemapb.CollectionSchema,
	groupByFieldIDs []int64,
	aggregates []*planpb.Aggregate,
) queryutil.Operator {
	return queryutil.NewLambdaOperator(queryutil.OpReduceByGroups, func(ctx context.Context, span trace.Span, inputs ...any) ([]any, error) {
		results := inputs[0].([]*internalpb.RetrieveResults)

		reducer := agg.NewGroupAggReducer(groupByFieldIDs, aggregates, -1, schema)
		partials, err := reducer.DecodeInternalResults(results)
		if err != nil {
			return nil, err
		}
		merged, err := reducer.Merge(ctx, partials)
		if err != nil {
			return nil, err
		}
		reducedRes, err := reducer.EncodePartial(merged)
		if err != nil {
			return nil, err
		}

		return []any{&internalpb.RetrieveResults{
			FieldsData: reducedRes.GetFieldsData(),
		}}, nil
	})
}

// newAggRemapOperator reorganizes fields from the GroupAggReducer's raw layout
// to the user's output_fields order, computing avg and variance results where needed.
// Runs after pagination with or without ORDER BY.
func newAggRemapOperator(outputMap *agg.AggregationFieldMap) queryutil.Operator {
	return queryutil.NewLambdaOperator(queryutil.OpRemap, func(ctx context.Context, span trace.Span, inputs ...any) ([]any, error) {
		result := inputs[0].(*internalpb.RetrieveResults)
		if result == nil || len(result.GetFieldsData()) == 0 {
			return []any{result}, nil
		}

		remapped, err := outputMap.Finalize(result.GetFieldsData())
		if err != nil {
			return nil, err
		}

		return []any{&internalpb.RetrieveResults{
			FieldsData: remapped,
		}}, nil
	})
}

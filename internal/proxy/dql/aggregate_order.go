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
	"slices"
	"strings"

	"go.opentelemetry.io/otel/trace"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/agg"
	"github.com/milvus-io/milvus/internal/util/queryutil"
	"github.com/milvus-io/milvus/internal/util/reduce/orderby"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Final result positions are local to the proxy. They are never serialized
// as physical collection field IDs.
type aggregateOrder struct {
	fields     []*orderby.OrderByField
	positions  []int
	projection *agg.AggregationFieldMap
	visible    int
	empty      []*schemapb.FieldData
}

func needsAggregateOrder(groups, specs []string) bool {
	if len(groups) == 0 || len(specs) == 0 {
		return false
	}
	for _, spec := range specs {
		name, _, _ := strings.Cut(spec, ":")
		if ok, _, arg := agg.MatchAggregationExpression(strings.TrimSpace(name)); ok && typeutil.IsStructSubField(arg) {
			return true
		}
	}
	return slices.ContainsFunc(groups, typeutil.IsStructSubField)
}

func planAggregateOrder(schema *schemapb.CollectionSchema, query *planpb.QueryPlanNode, outputs, groups, specs []string, aggregates []agg.AggregateBase) (*aggregateOrder, error) {
	if agg.HasPercentile(query.GetAggregates()) {
		return nil, merr.WrapErrParameterInvalidMsg("ordering by aggregate values with percentile is unsupported")
	}
	// Carry unselected grouping keys through the sort to break ties across pages.
	names := slices.Clone(outputs)
	for i, name := range names {
		names[i] = strings.TrimSpace(name)
	}
	keys := make([]int64, 0, len(groups))
	for _, key := range groups {
		pos := slices.Index(names, key)
		if pos < 0 {
			pos = len(names)
			names = append(names, key)
		}
		keys = append(keys, int64(pos))
	}
	projection, err := agg.NewAggregationFieldMap(names, groups, aggregates)
	if err != nil {
		return nil, err
	}
	reducer := agg.NewGroupAggReducer(query.GetGroupByFieldIds(), query.GetAggregates(), -1, schema)
	empty, err := projection.EmptyOutput(reducer)
	if err != nil {
		return nil, err
	}
	// Field IDs in this layout are positions in the finalized projection.
	result := &schemapb.CollectionSchema{Fields: make([]*schemapb.FieldSchema, len(empty))}
	for i, field := range empty {
		result.Fields[i] = &schemapb.FieldSchema{FieldID: int64(i), Name: names[i], DataType: field.GetType()}
	}
	fields, err := orderby.ParseOrderByFields(specs, result)
	if err != nil {
		return nil, err
	}
	if len(fields) == 0 {
		return nil, merr.WrapErrParameterInvalidMsg("empty aggregate order")
	}
	fields, err = orderby.AppendGroupByTieBreakers(fields, keys, result)
	if err != nil {
		return nil, err
	}
	positions := make([]int, len(fields))
	for i, field := range fields {
		positions[i] = int(field.FieldID)
	}
	return &aggregateOrder{
		fields: fields, positions: positions, projection: projection,
		visible: len(outputs), empty: empty[:len(outputs)],
	}, nil
}

func buildOrderedAggregatePipeline(schema *schemapb.CollectionSchema, limit, offset int64, groups []int64, aggregates []*planpb.Aggregate, order *aggregateOrder) *QueryPipeline {
	b := queryutil.NewPipelineBuilder("proxy-query-aggregate-order")
	b.Add(queryutil.OpReduceByGroups, in(), ch(chanReduced), newReduceByGroupsOperator(schema, groups, aggregates, order.projection))
	b.Add(queryutil.OpOrderByLimit, ch(chanReduced), ch(chanSorted), queryutil.NewOrderByLimitOperatorWithPositions(order.fields, order.positions, offset+limit))
	b.Add(queryutil.OpSlice, ch(chanSorted), ch(chanSliced), queryutil.NewSliceOperator(limit, offset))
	b.Add(queryutil.OpRemap, ch(chanSliced), out(), queryutil.NewLambdaOperator(queryutil.OpRemap, func(_ context.Context, _ trace.Span, inputs ...any) ([]any, error) {
		page := inputs[0].(*internalpb.RetrieveResults)
		if len(page.FieldsData) == 0 {
			page.FieldsData = order.empty
		} else {
			page.FieldsData = page.FieldsData[:order.visible]
		}
		return []any{page}, nil
	}))
	return &QueryPipeline{pipeline: b.Build(), schema: schema}
}

func (t *QueryTask) bindQueryOrder() error {
	if needsAggregateOrder(t.queryParams.groupByFields, t.queryParams.orderByFields) {
		order, err := planAggregateOrder(t.schema.CollectionSchema, t.plan.GetQuery(), t.request.GetOutputFields(),
			t.queryParams.groupByFields, t.queryParams.orderByFields, t.userAggregates)
		if err != nil {
			return err
		}
		// A partial group cannot be paged before all its contributions arrive.
		order.hintExtrema(t.plan.GetQuery(), t.Limit)
		t.Limit = typeutil.Unlimited
		t.resultOrder = order
		return nil
	}
	if err := validateOrderByFieldsWithGroupBy(
		t.queryParams.orderByFields,
		t.queryParams.groupByFields,
		t.userAggregates,
	); err != nil {
		return err
	}

	// parse order by fields
	orderByFields, err := translateOrderByFields(t.queryParams.orderByFields, t.GroupByFieldIds, t.schema.CollectionSchema)
	if err != nil {
		return err
	}
	t.plan.GetQuery().OrderByFields = orderByFields
	// Also populate on RetrieveRequest so QN/Delegator can read directly
	// without re-parsing serialized_expr_plan.
	t.OrderByFields = orderByFields
	return nil
}

// hintExtrema encodes only a total ordering of the form MAX DESC / MIN ASC,
// key ASC. Workers independently check their physical layout and group quota.
// The ordinary limit stays unlimited so ignoring the hint is always safe.
func (order *aggregateOrder) hintExtrema(q *planpb.QueryPlanNode, k int64) {
	if k <= 0 || len(q.GetGroupByFieldIds()) != 1 || len(q.GetAggregates()) != 1 || len(order.fields) != 2 {
		return
	}
	if order.projection.IndexAt(order.positions[0]) != 1 || order.projection.IndexAt(order.positions[1]) != 0 || !order.fields[1].Ascending {
		return
	}
	op := q.GetAggregates()[0]
	asc := order.fields[0].Ascending
	if (op.GetOp() == planpb.AggregateOp_max && !asc) || (op.GetOp() == planpb.AggregateOp_min && asc) {
		op.ExtremaTopk = k
	}
}

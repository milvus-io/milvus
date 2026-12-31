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

	"github.com/samber/lo"
	"go.opentelemetry.io/otel/trace"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/agg"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/util/queryutil"
	"github.com/milvus-io/milvus/internal/util/reduce/orderby"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// groupedAggregateOrder addresses finalized result columns by position. AVG and
// variance depend on several physical state columns, and different aggregates
// can consume the same input field. Percentile queries without an aggregate
// sort key use it too, ordered by group keys or not at all.
type groupedAggregateOrder struct {
	fields    []string // visible projection followed by hidden sort and tie-break keys
	visible   int
	order     []*orderby.OrderByField
	positions []int
}

// HasAggregateOrderBy lets REST defer the default projection to the query
// planner. Group keys are bare field names. Only aggregates take arguments,
// which the planner parses and validates before execution. Parentheses in the
// quoted key of a JSON path do not count. The planner reports unclosed quotes.
func HasAggregateOrderBy(order string) bool {
	i, err := orderby.IndexUnquoted(order, "(")
	return err == nil && i >= 0
}

// Include sort expressions in the projection so they go through the same
// validation and state planning as visible aggregates, including percentiles.
func planGroupedAggregateOrder(specs, output, groups []string, groupIDs []int64, schema *schemaInfo) (*groupedAggregateOrder, error) {
	if len(specs) == 0 {
		return nil, nil
	}
	groupNames := typeutil.NewSet(groups...)
	var metrics []string
	for _, spec := range specs {
		name := spec
		end, err := orderby.IndexUnquoted(spec, ":")
		if err != nil {
			return nil, err
		}
		if end >= 0 {
			name = spec[:end]
		}
		name = strings.TrimSpace(name)
		if HasAggregateOrderBy(name) {
			if len(groups) == 0 {
				return nil, merr.WrapErrParameterInvalidMsg("ORDER BY on aggregate expression '%s' requires GROUP BY", name)
			}
			// Planning treats sort expressions as output fields. Reject typos
			// here, where the error can still name the ORDER BY item.
			percentile, err := planparserv2.ParsePercentileExpression(name)
			if err != nil {
				return nil, err
			}
			if isAgg, _, _ := agg.MatchAggregationExpression(name); !isAgg && percentile == nil {
				return nil, merr.WrapErrParameterInvalidMsg("invalid ORDER BY item '%s': use a supported aggregate, with a colon before the direction, such as 'count(*):desc'", name)
			}
			metrics = append(metrics, name)
		} else if len(groups) > 0 && !groupNames.Contain(name) {
			return nil, merr.WrapErrParameterInvalidMsg("ORDER BY field '%s' is not valid: ORDER BY can only reference GROUP BY columns or aggregate results", name)
		}
	}
	if len(metrics) == 0 {
		return nil, nil
	}
	order, err := orderby.ParseOrderByFields(specs, schema.CollectionSchema, metrics...)
	if err != nil {
		return nil, err
	}
	order, err = orderby.AppendGroupByTieBreakers(order, groupIDs, schema.CollectionSchema)
	if err != nil {
		return nil, err
	}
	if len(output) == 0 {
		output = groups
	}
	plan := &groupedAggregateOrder{fields: slices.Clone(output), visible: len(output), order: order}
	for _, key := range order {
		plan.fields = append(plan.fields, key.FieldName)
	}
	return plan, nil
}

// Repeated comparisons cannot break a tie. Keep the first occurrence of
// each logical output, even when several aggregates share physical states.
func (o *groupedAggregateOrder) bind(m *agg.AggregationFieldMap) {
	seen := typeutil.NewSet[int]()
	keys := o.order[:0]
	for i, pos := range m.OrderPositions {
		if !seen.Contain(pos) {
			keys = append(keys, o.order[i])
			o.positions = append(o.positions, pos)
			seen.Insert(pos)
		}
	}
	o.order = keys
}

func (o *groupedAggregateOrder) pipeline(name string, schema *schemapb.CollectionSchema, groupIDs []int64, aggregates []*planpb.Aggregate,
	outputMap *agg.AggregationFieldMap, limit, offset int64, rescan agg.AggregateRescan,
) (*QueryPipeline, error) {
	if err := outputMap.ValidateLayout(len(groupIDs), aggregates); err != nil {
		return nil, err
	}
	b := queryutil.NewPipelineBuilder(name)
	b.Add(queryutil.OpReduceByGroups, in(), out(), queryutil.NewLambdaOperator(queryutil.OpReduceByGroups,
		func(ctx context.Context, _ trace.Span, inputs ...any) ([]any, error) {
			reducer := agg.NewGroupAggReducer(groupIDs, aggregates, -1, schema)
			partials, err := reducer.DecodeInternalResults(inputs[0].([]*internalpb.RetrieveResults))
			if err != nil {
				return nil, err
			}
			reduced, err := reducer.ReduceForFinal(ctx, partials)
			if err != nil {
				return nil, err
			}
			fields, err := outputMap.FinalizeOrdered(ctx, reduced, o.positions, limit, offset, rescan, o.selectRows)
			if err != nil {
				return nil, err
			}
			return []any{&internalpb.RetrieveResults{FieldsData: fields}}, nil
		}))
	return &QueryPipeline{pipeline: b.Build(), schema: schema}, nil
}

func (o *groupedAggregateOrder) selectRows(ctx context.Context, keys []*schemapb.FieldData, topK int64) ([]int, error) {
	if len(keys) == 0 {
		return lo.Range(int(topK)), nil // Percentiles without ORDER BY keep the merged order.
	}
	positions := make([]int, len(keys))
	for i, key := range keys {
		o.order[i].DataType = key.GetType()
		positions[i] = i
	}
	return queryutil.SelectTopKRowIndices(ctx, &internalpb.RetrieveResults{FieldsData: keys}, o.order, positions, topK)
}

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
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/agg"
	"github.com/milvus-io/milvus/internal/util/function/chain"
	"github.com/milvus-io/milvus/internal/util/queryutil"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/internal/util/reduce/orderby"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/internal/views/queryclient/nodes"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// AddQueryReduction connects the same reduction operators to a standalone
// scanner or the batch produced by a retained Search requery.
func AddQueryReduction(
	b *dag.Builder,
	input dag.Ref[*frame.QueryBatch],
	schema *schemapb.CollectionSchema,
	limit, offset int64,
	reduceType reduce.IReduceType,
	orderByFields []*orderby.OrderByField,
	groupByFieldIDs []int64,
	aggregates []*planpb.Aggregate,
	outputMap *agg.AggregationFieldMap,
	outputFieldIDs []int64,
	rescanPercentile nodes.PercentileRescan,
	postProcessPlan *chain.QueryPostProcessPlan,
) (dag.Ref[*frame.QueryFrame], string, error) {
	var output dag.Ref[*frame.QueryFrame]
	var name string
	grouped := len(groupByFieldIDs) > 0 || len(aggregates) > 0
	ordered := len(orderByFields) > 0
	if postProcessPlan != nil && (grouped || ordered) {
		return output, "", merr.WrapErrServiceInternalMsg("PostProcess requires a plain Query pipeline")
	}
	order := nodes.OrderSpec{Fields: orderByFields}
	if grouped && ordered {
		positions, err := queryutil.ComputeGroupByOrderPositions(orderByFields, groupByFieldIDs, aggregates)
		if err != nil {
			return output, "", err
		}
		order.Positions = positions
	}
	group := nodes.GroupSpec{Schema: schema, GroupByFieldIDs: groupByFieldIDs, Aggregates: aggregates, OutputMap: outputMap}
	if agg.HasPercentile(aggregates) {
		// The percentile reducer pages groups together with their rescan state.
		name = "proxy-query-percentile"
		output = dag.Add(b, nodes.QueryPercentileAggNode(queryutil.OpReduceByGroups, input, group, order, limit, offset, rescanPercentile))
	} else {
		switch {
		case grouped:
			name = "proxy-query-groupby"
			if ordered {
				name = "proxy-query-groupby-orderby"
			}
			output = dag.Add(b, nodes.QueryGroupAggNode(queryutil.OpReduceByGroups, input, group, ordered))
		case ordered:
			name = "proxy-query-orderby"
			output = dag.Add(b, nodes.QueryMergeNode(queryutil.OpConcatAndCheckPK, input, nodes.MergeSpec{Mode: frame.QueryOrderBy, Schema: schema}))
		default:
			name = "proxy-query-plain"
			output = dag.Add(b, nodes.QueryMergeNode(queryutil.OpReduceByPK, input, nodes.MergeSpec{
				Mode: frame.QueryPlain, Schema: schema, ReduceType: reduceType, Limit: limit, Offset: offset,
			}))
		}
		if ordered {
			output = dag.Add(b, nodes.QueryOrderByNode(queryutil.OpOrderByLimit, output, order, offset+limit))
		}
		if grouped || ordered {
			output = dag.Add(b, nodes.QuerySliceNode(queryutil.OpSlice, output, limit, offset))
		}
		if ordered {
			output = dag.Add(b, nodes.QueryRemapNode(queryutil.OpRemap, output, outputFieldIDs, outputMap))
		}
		if !grouped {
			output = dag.Add(b, nodes.QueryComplementFieldsNode("complement_fields", output, schema))
		}
		if postProcessPlan != nil {
			output = dag.Add(b, nodes.QueryPostProcessNode("post_process", output, postProcessPlan))
		}
	}
	return output, name, nil
}

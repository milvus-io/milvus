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

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/agg"
	"github.com/milvus-io/milvus/internal/util/function/chain"
	"github.com/milvus-io/milvus/internal/util/queryutil"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/internal/util/reduce/orderby"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/internal/views/queryclient/nodes"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// QueryPipeline is a compiled proxy reduction graph. Each Execute binds its
// own batch. QueryTask keeps the reduced frame until wire finalization.
type QueryPipeline struct {
	graph          *dag.Graph
	input          dag.Ref[*frame.QueryBatch]
	output         dag.Ref[*frame.QueryFrame]
	name           string
	purpose        frame.QueryPurpose
	schema         *schemapb.CollectionSchema
	outputFieldIDs []int64
}

func NewQueryPipeline(
	schema *schemapb.CollectionSchema,
	limit, offset int64,
	reduceType reduce.IReduceType,
	orderByFields []*orderby.OrderByField,
	groupByFieldIDs []int64,
	aggregates []*planpb.Aggregate,
	outputMap *agg.AggregationFieldMap,
	outputFieldIDs []int64,
	rescanPercentile agg.PercentileRescan,
	postProcessPlan *chain.QueryPostProcessPlan,
) (*QueryPipeline, error) {
	grouped := len(groupByFieldIDs) > 0 || len(aggregates) > 0
	ordered := len(orderByFields) > 0
	if postProcessPlan != nil && (grouped || ordered) {
		return nil, merr.WrapErrServiceInternalMsg("PostProcess requires a plain Query pipeline")
	}
	order := nodes.OrderSpec{Fields: orderByFields}
	if grouped && ordered {
		positions, err := queryutil.ComputeGroupByOrderPositions(orderByFields, groupByFieldIDs, aggregates)
		if err != nil {
			return nil, err
		}
		order.Positions = positions
	}
	group := nodes.GroupSpec{Schema: schema, GroupByFieldIDs: groupByFieldIDs, Aggregates: aggregates, OutputMap: outputMap}
	var b dag.Builder
	input := dag.AddInput[*frame.QueryBatch](&b, "input")
	p := &QueryPipeline{input: input, schema: schema, outputFieldIDs: outputFieldIDs}
	var output dag.Ref[*frame.QueryFrame]
	if agg.HasPercentile(aggregates) {
		// The percentile reducer pages groups together with their rescan state.
		p.name, p.purpose = "proxy-query-percentile", frame.QueryPercentile
		output = dag.Add(&b, nodes.QueryPercentileAggNode(queryutil.OpReduceByGroups, input, group, order, limit, offset, rescanPercentile))
	} else {
		switch {
		case grouped:
			p.name = "proxy-query-groupby"
			if ordered {
				p.name = "proxy-query-groupby-orderby"
			}
			output = dag.Add(&b, nodes.QueryGroupAggNode(queryutil.OpReduceByGroups, input, group, ordered))
		case ordered:
			p.name = "proxy-query-orderby"
			output = dag.Add(&b, nodes.QueryMergeNode(queryutil.OpConcatAndCheckPK, input, nodes.MergeSpec{Mode: frame.QueryOrderBy, Schema: schema}))
		default:
			p.name = "proxy-query-plain"
			output = dag.Add(&b, nodes.QueryMergeNode(queryutil.OpReduceByPK, input, nodes.MergeSpec{
				Mode: frame.QueryPlain, Schema: schema, ReduceType: reduceType, Limit: limit, Offset: offset,
			}))
		}
		if ordered {
			output = dag.Add(&b, nodes.QueryOrderByNode(queryutil.OpOrderByLimit, output, order, offset+limit))
		}
		if grouped || ordered {
			output = dag.Add(&b, nodes.QuerySliceNode(queryutil.OpSlice, output, limit, offset))
		}
		if ordered {
			output = dag.Add(&b, nodes.QueryRemapNode(queryutil.OpRemap, output, outputFieldIDs, outputMap))
		}
		if !grouped {
			output = dag.Add(&b, nodes.QueryComplementFieldsNode("complement_fields", output, schema))
		}
		if postProcessPlan != nil {
			output = dag.Add(&b, nodes.QueryPostProcessNode("post_process", output, postProcessPlan))
		}
	}
	graph, err := b.Build(output.NodeID())
	if err != nil {
		return nil, err
	}
	p.graph, p.output = graph, output
	return p, nil
}

func (p *QueryPipeline) Execute(ctx context.Context, results []*internalpb.RetrieveResults) (*milvuspb.QueryResults, error) {
	batch := frame.NewQueryBatch(results, &frame.ReadBinding{ReadSchema: p.schema}, nil, p.purpose)
	batch.Public = true
	output, err := p.reduce(ctx, batch)
	if err != nil {
		return nil, err
	}
	return p.queryResults(output.Result)
}

func (p *QueryPipeline) reduce(ctx context.Context, batch *frame.QueryBatch) (*frame.QueryFrame, error) {
	ctx, span := otel.Tracer(typeutil.ProxyRole).Start(ctx, "QueryPipeline.Execute")
	defer span.End()
	run, err := dag.NewExecutor(dag.ExecConfig{}).Run(ctx, p.graph, p.input.Bind(batch))
	if err != nil {
		return nil, merr.Wrapf(err, "pipeline [%s]", p.name)
	}
	return dag.MustRead(run, p.output)
}

func (p *QueryPipeline) queryResults(output *internalpb.RetrieveResults) (*milvuspb.QueryResults, error) {
	wire := nodes.QueryWireFinalizeNode{Wire: frame.QueryWireSpec{OutputFieldIDs: p.outputFieldIDs}}
	return wire.QueryResults(output, p.schema)
}

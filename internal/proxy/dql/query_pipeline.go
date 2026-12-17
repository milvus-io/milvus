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
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/internal/util/reduce/orderby"
	"github.com/milvus-io/milvus/internal/views/queryclient"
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
	var b dag.Builder
	input := dag.AddInput[*frame.QueryBatch](&b, "input")
	p := &QueryPipeline{input: input, schema: schema, outputFieldIDs: outputFieldIDs}
	if agg.HasPercentile(aggregates) {
		p.purpose = frame.QueryPercentile
	}
	output, name, err := queryclient.AddQueryReduction(&b, input, schema, limit, offset, reduceType, orderByFields,
		groupByFieldIDs, aggregates, outputMap, outputFieldIDs,
		func(*frame.QueryMeta) agg.PercentileRescan { return rescanPercentile }, postProcessPlan)
	if err != nil {
		return nil, err
	}
	p.name = name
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

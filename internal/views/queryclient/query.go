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

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/agg"
	"github.com/milvus-io/milvus/internal/util/function/chain"
	"github.com/milvus-io/milvus/internal/util/reduce/orderby"
	"github.com/milvus-io/milvus/internal/util/schemautil"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/internal/views/queryclient/nodes"
	"github.com/milvus-io/milvus/internal/views/queryclient/plan"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func (c *viewQueryClient) Query(ctx context.Context, req *QueryRequest) (*frame.QueryResponse, error) {
	// A delete always needs all matches across every shard.
	if req.Purpose == DeleteRead && (!req.RequireComplete || req.Limit != typeutil.Unlimited || req.Offset != 0) {
		return nil, merr.WrapErrServiceInternalMsg("delete read requires a complete, unlimited query")
	}
	c = c.withTrace(req.TraceEnabled)
	var response *frame.QueryResponse
	_, err := c.runWithPolicy(ctx, readPolicy{
		readSpec: readSpec{ReadRequest: &req.ReadRequest, kind: req.Purpose},
		build: func(ctx context.Context, _ int, b *boundRead) (dag.Attempt, error) {
			b, opt := b.forPlan(ctx)
			env := c.lowerEnv(b, req.Wire)
			env.OptimizeContext, env.TraceEnabled = opt, req.TraceEnabled
			report := frame.ExecutionReport{PlanName: "query"}
			physical, err := compileQuery(ctx, b, req, env, &report)
			if err != nil {
				return dag.Attempt{}, err
			}
			return dag.Attempt{Graph: physical.Graph, Decode: func(run *dag.RunResult) error {
				result, err := queryResult(run, physical.Outputs[0])
				if err != nil {
					return err
				}
				report.ScanCost, report.FeatureBits, report.Trace = result.ScanCost, result.FeatureBits, run.Trace
				out := *result
				out.Report = report
				response = &out
				return nil
			}}, nil
		},
	})
	if err != nil {
		return nil, err
	}
	return response, nil
}

func compileQuery(ctx context.Context, b *boundRead, req *QueryRequest, env plan.LowerEnv, report *frame.ExecutionReport) (*plan.LoweredGraph, error) {
	meta := b.collection
	if meta == nil {
		// Retained reads must not consult current collection metadata.
		schema, err := schemautil.NewSchemaInfo(b.ReadSchema)
		if err != nil {
			return nil, err
		}
		meta = &CollectionMetadata{Schema: schema, Properties: b.ReadSchema.GetProperties()}
	}
	q := &queryCompiler{req: req}
	if err := q.prepare(ctx, meta); err != nil {
		return nil, err
	}
	logical, err := q.logicalQuery(b)
	if err != nil {
		return nil, err
	}
	env.BuildQueryPlan = func(_ *plan.LogicalScalarScan, vector []byte) (frame.CompiledQueryPlan, error) {
		r, err := q.compile(ctx, b, vector)
		return frame.CompiledQueryPlan{Request: r, OnScanned: req.Observer.OnScanned}, err
	}
	env.BuildLookupQueryPlan = func(lookup *plan.LogicalLookup) (frame.CompiledQueryPlan, error) {
		return q.referencePlan(ctx, b, lookup)
	}
	env.ExtractCalcDistanceRef = q.extractCalcDistanceRef
	env.OnCompleteShard = req.Observer.OnCompleteShard
	return lowerPlan(logical, env, report)
}

func (q *queryCompiler) logicalQuery(b *boundRead) (*plan.LogicalGraph, error) {
	req, query := q.req, q.plan.GetQuery()
	order, err := orderby.ConvertFromPlanOrderByFields(query.OrderByFields, b.ReadSchema)
	if err != nil {
		return nil, err
	}
	scan := plan.LogicalScalarScan{
		Schema: b.ReadSchema, CollectionID: b.CollectionID, Purpose: q.purpose(b),
		Public: req.Purpose == QueryRead && !req.Wire.Raw, RequireComplete: req.RequireComplete,
		Predicates: []*planpb.Expr{query.GetPredicates()}, PartitionIDs: b.PartitionIDs,
		Limit: req.Limit, Offset: req.Offset, ReduceType: q.reduceType,
		GroupByFieldIDs: query.GroupByFieldIds, Aggregates: query.Aggregates, OrderByFields: order,
		CollectReadUsage: req.CollectReadUsage, HasRetainedPlans: b.RetainedPlans != nil,
		OutputFieldIDs: q.outputIDs,
	}
	if req.Purpose == DeleteRead {
		scan.CompletePurpose = "complex delete"
	}
	wire := frame.QueryWireSpec{
		WireSpec: req.wireSpec(b, q.timezone), OutputFieldIDs: FilterSystemFields(q.outputIDs), OutputFields: q.OutputFields,
		CollectionName: req.CollectionName, PrimaryFieldName: q.pk.GetName(), Requery: req.Wire.Raw,
	}
	project := plan.LogicalProject{
		Schema: b.ReadSchema, OutputFieldIDs: wire.OutputFieldIDs, OutputMap: q.OutputMap,
		HasWire: req.Purpose != DeleteRead, IsDelete: req.Purpose == DeleteRead, QueryWire: wire,
	}
	var builder plan.LogicalBuilder
	if d := q.distance; d != nil {
		scan.CalcDistanceOutputName = d.OutputName
		if d.Expression != "" {
			scan.Input = builder.Add(q.distanceLookup(b))
		}
	}
	return buildQueryGraph(&builder, scan, project, q.PostProcess)
}

// Plain queries page in the PK merge. Grouping and ordering page after the
// corresponding operator. Percentile keeps each group and its rescan state
// together and owns its own page.
func buildQueryGraph(builder *plan.LogicalBuilder, scan plan.LogicalScalarScan, project plan.LogicalProject, post *chain.QueryPostProcessPlan) (*plan.LogicalGraph, error) {
	current := builder.Add(scan)
	grouped := len(scan.GroupByFieldIDs) > 0 || len(scan.Aggregates) > 0
	ordered := len(scan.OrderByFields) > 0
	percentile := agg.HasPercentile(scan.Aggregates)
	if grouped {
		current = builder.Add(plan.LogicalGroupAgg{
			Input: current, HasPercentile: percentile, Limit: scan.Limit, Offset: scan.Offset,
			Spec: nodes.GroupSpec{Schema: scan.Schema, GroupByFieldIDs: scan.GroupByFieldIDs, Aggregates: scan.Aggregates, OutputMap: project.OutputMap},
		})
	}
	if ordered {
		current = builder.Add(plan.LogicalSort{
			Input: current, QueryOrder: nodes.OrderSpec{Fields: scan.OrderByFields}, TopK: scan.Limit + scan.Offset,
		})
	}
	if (grouped || ordered) && !percentile {
		current = builder.Add(plan.LogicalSlice{Input: current, Limit: scan.Limit, Offset: scan.Offset})
	}
	project.Input = current
	project.QueryRemap, project.ComplementFields = ordered, !grouped
	current = builder.Add(project)
	if post != nil {
		current = builder.Add(plan.LogicalPostProcess{Input: current, Plan: post})
	}
	return builder.Build(current)
}

func queryResult(run *dag.RunResult, out plan.Output) (*frame.QueryResponse, error) {
	if out.Delete.NodeID() == "" {
		return dag.MustRead(run, out.Query)
	}
	batch, err := dag.MustRead(run, out.Delete)
	if err != nil {
		return nil, err
	}
	return deleteResponse(batch), nil
}

func deleteResponse(batch *frame.QueryBatch) *frame.QueryResponse {
	ids := make([]*schemapb.IDs, 0, len(batch.Results))
	for _, shard := range batch.Results {
		ids = append(ids, shard.GetIds())
	}
	return &frame.QueryResponse{QueryMeta: batch.QueryMeta, ShardIDs: ids, Result: &milvuspb.QueryResults{Status: merr.Success()}}
}

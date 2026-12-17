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

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/agg"
	"github.com/milvus-io/milvus/internal/util/querymeter"
	"github.com/milvus-io/milvus/internal/util/reduce/orderby"
	"github.com/milvus-io/milvus/internal/util/schemautil"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/internal/views/queryclient/nodes"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func (c *viewQueryClient) Query(ctx context.Context, req *QueryRequest) (*frame.QueryResponse, error) {
	// A delete cannot accept a page, even when the worker reports a
	// complete page. It always needs all matches across every shard.
	if req.Purpose == DeleteRead && (!req.RequireComplete || req.Limit != typeutil.Unlimited || req.Offset != 0) {
		return nil, merr.WrapErrServiceInternalMsg("delete read requires a complete, unlimited query")
	}
	var response *frame.QueryResponse
	var routed *queryCompiler
	policy := readPolicy{
		readSpec:   readSpec{ReadRequest: &req.ReadRequest, kind: req.Purpose},
		RetryHooks: req.RetryHooks, parent: req.parent,
	}
	// Reuse the very same predicate for partition selection and the scan.
	policy.predicates = func(ctx context.Context, meta *CollectionMetadata) ([]*planpb.Expr, error) {
		routed = &queryCompiler{client: c, req: req}
		if err := routed.prepare(ctx, meta); err != nil {
			return nil, err
		}
		return []*planpb.Expr{routed.plan.GetQuery().GetPredicates()}, nil
	}
	policy.build = func(ctx context.Context, _ int, b *boundRead) (dag.Attempt, error) {
		q := routed
		routed = nil
		if q == nil || b.collection == nil || q.schema != b.collection.Schema {
			meta := b.collection
			if meta == nil {
				// Retained reads must not consult current collection metadata.
				schema, err := schemautil.NewSchemaInfo(b.ReadSchema)
				if err != nil {
					return dag.Attempt{}, err
				}
				meta = &CollectionMetadata{Schema: schema, Properties: b.ReadSchema.GetProperties()}
			}
			q = &queryCompiler{client: c, req: req}
			if err := q.prepare(ctx, meta); err != nil {
				return dag.Attempt{}, err
			}
		}
		r, err := q.compile(ctx, b)
		if err != nil {
			return dag.Attempt{}, err
		}
		return q.build(b, q.scanPlan(b, r), func(out *frame.QueryResponse) { response = out })
	}
	if _, err := c.runWithPolicy(ctx, policy); err != nil {
		return nil, err
	}
	return response, nil
}

func (q *queryCompiler) build(b *boundRead, plan frame.CompiledQueryPlan, accept func(*frame.QueryResponse)) (dag.Attempt, error) {
	req, r := q.req, plan.Request
	scan := nodes.BatchQueryScanNode{
		ID: "query_scan", Plan: plan, Scanner: LegacyScanner{LegacyClient: q.client.Legacy()}, Classify: b.classify,
	}
	var selected dag.Node[*frame.QueryBatch] = scan
	if !r.CollectQueryReadUsage && b.RetainedPlans == nil && !agg.HasPercentile(r.Aggregates) &&
		!req.RequireComplete && paramtable.Get().ProxyCfg.EnableReduceStream.GetAsBool() {
		selected = nodes.StreamQueryNode(scan)
	}
	var builder dag.Builder
	batch := dag.Add(&builder, selected)
	if req.RequireComplete {
		purpose := ""
		if req.Purpose == DeleteRead {
			purpose = "complex delete"
		}
		batch = dag.Add(&builder, nodes.RequireCompleteBatchNode{ID: "complete", Input: batch, Purpose: purpose, OnCompleteShard: req.Observer.OnCompleteShard})
		if req.Purpose == DeleteRead {
			// Raw Delete shards can contain IDs without any projected columns.
			graph, err := builder.Build(batch.NodeID())
			return dag.Attempt{Graph: graph, Decode: func(run *dag.RunResult) error {
				complete, err := dag.MustRead(run, batch)
				if err != nil {
					return err
				}
				accept(deleteResponse(complete))
				return nil
			}}, err
		}
	}
	order, err := orderby.ConvertFromPlanOrderByFields(r.OrderByFields, b.ReadSchema)
	if err != nil {
		return dag.Attempt{}, err
	}
	wire := frame.QueryWireSpec{
		WireSpec: frame.WireSpec{
			IsIterator: b.IsIterator, GuaranteeTimestamp: req.Time.GuaranteeTimestamp, SessionTs: b.SessionTs,
			Timezone: q.timezone, TimeFields: req.Wire.TimeFields, OnReduced: req.Wire.OnReduced,
			MeasureReturnedBytes: req.Wire.MeasureReturnedBytes,
		},
		OutputFieldIDs: FilterSystemFields(r.OutputFieldsId), OutputFields: q.OutputFields,
		CollectionName: req.CollectionName, PrimaryFieldName: q.pk.GetName(), Requery: req.Wire.Raw,
	}
	if q.PostProcess != nil {
		wire.MaxOutputSize = plan.MaxOutputSize
	}
	if req.CalcDistance != nil {
		wire.CalcDistanceOutputName = req.CalcDistance.OutputName
		wire.OutputFieldIDs = append(wire.OutputFieldIDs, common.CalcDistanceFieldID)
	}
	reduced, _, err := AddQueryReduction(&builder, batch, b.ReadSchema, req.Limit, req.Offset, q.reduceType, order,
		r.GroupByFieldIds, r.Aggregates, q.OutputMap, wire.OutputFieldIDs, q.percentileRescan, q.PostProcess)
	if err != nil {
		return dag.Attempt{}, err
	}
	out := dag.Add(&builder, nodes.QueryWireFinalizeNode{ID: "query_wire", Input: reduced, Wire: wire})
	graph, err := builder.Build(out.NodeID())
	return dag.Attempt{Graph: graph, Decode: func(run *dag.RunResult) error {
		response, err := dag.MustRead(run, out)
		if err != nil {
			return err
		}
		accept(response)
		return nil
	}}, err
}

func deleteResponse(batch *frame.QueryBatch) *frame.QueryResponse {
	ids := make([]*schemapb.IDs, 0, len(batch.Results))
	for _, shard := range batch.Results {
		ids = append(ids, shard.GetIds())
	}
	return &frame.QueryResponse{QueryMeta: batch.QueryMeta, ShardIDs: ids, Result: &milvuspb.QueryResults{Status: merr.Success()}}
}

func (q *queryCompiler) percentileRescan(meta *frame.QueryMeta) agg.PercentileRescan {
	if meta.ReadUsage != nil {
		meta.ReadUsage = proto.Clone(meta.ReadUsage).(*internalpb.QueryReadUsage)
	}
	return func(ctx context.Context, scans []*planpb.Aggregate) (*agg.FinalAggregationResult, error) {
		groups := q.plan.GetQuery().GetGroupByFieldIds()
		req := &internalpb.RetrieveRequest{GroupByFieldIds: groups, Aggregates: scans, CollectQueryReadUsage: meta.ReadUsage != nil}
		// A non-nil empty slice is a successful empty selection. Never sample
		// current views when resolving the candidates of an earlier selection.
		if meta.Plans == nil {
			return nil, merr.WrapErrServiceInternalMsg("missing retained percentile plans")
		}
		result, err := q.client.Legacy().Query(ctx, &LegacyQueryRequest{
			Req: req, Schema: meta.Binding.ReadSchema, Plans: meta.Plans, PercentileCandidates: true,
		})
		if err != nil {
			return nil, q.client.classifyLoadError(meta.Binding)(ctx, err)
		}
		for _, res := range result.Results {
			if meta.ReadUsage != nil {
				if err := querymeter.AddReadUsage(meta.ReadUsage, res.GetCostAggregation().GetQueryReadUsage()); err != nil {
					return nil, err
				}
			}
			meta.ScanCost.ScannedRemoteBytes += res.GetScannedRemoteBytes()
			meta.ScanCost.ScannedTotalBytes += res.GetScannedTotalBytes()
			meta.RelatedDataSize += res.GetCostAggregation().GetTotalRelatedDataSize()
		}
		reducer := agg.NewGroupAggReducer(groups, scans, -1, meta.Binding.ReadSchema)
		parts, err := reducer.DecodeInternalResults(result.Results)
		if err != nil {
			return nil, err
		}
		return reducer.ReduceForFinal(ctx, parts)
	}
}

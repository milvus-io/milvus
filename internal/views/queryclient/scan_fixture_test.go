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
	"github.com/milvus-io/milvus/internal/agg"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/internal/views/queryclient/nodes"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type queryScanFixture struct {
	*internalpb.RetrieveRequest
	schema              *schemaInfo
	request             *milvuspb.QueryRequest
	viewQueryClient     *fakeLegacyViewQueryClient
	resultBuf           *typeutil.ConcurrentSet[*internalpb.RetrieveResults]
	queryViewPlans      []ShardPlan
	scanMeta            frame.QueryMeta
	aggregationFieldMap *agg.AggregationFieldMap
	loadInfo            LoadInfoClient
}

func (t *queryScanFixture) createPlan(ctx context.Context) error {
	q := &queryCompiler{req: &QueryRequest{Filter: Filter{Expr: t.request.GetExpr()}, Limit: t.Limit, ReadRequest: ReadRequest{OutputFields: t.request.GetOutputFields()}}}
	if t.request.FunctionChains != nil {
		q.req.PostProcess = &PostProcessRequest{FunctionChains: t.request.FunctionChains}
	}
	meta := &CollectionMetadata{Schema: t.schema}
	if err := q.prepare(ctx, meta); err != nil {
		return err
	}
	r, err := q.compile(ctx, &boundRead{ReadBinding: &frame.ReadBinding{ReadSchema: t.schema.CollectionSchema}, collection: meta})
	if err == nil {
		t.RetrieveRequest, t.aggregationFieldMap = r, q.OutputMap
	}
	return err
}

func (t *queryScanFixture) Execute(ctx context.Context) error {
	t.resultBuf = typeutil.NewConcurrentSet[*internalpb.RetrieveResults]()
	binding := &frame.ReadBinding{
		DBName: t.request.GetDbName(), CollectionID: t.CollectionID, ReadSchema: t.schema.CollectionSchema,
		PartitionIDs: t.PartitionIDs, RetainedPlans: t.queryViewPlans, BarrierMVCC: t.MvccTimestamp,
	}
	plan := frame.CompiledQueryPlan{
		Request: t.RetrieveRequest, Binding: binding,
		ReduceStreamChunkBytes: paramtable.Get().ProxyCfg.ReduceStreamChunkBytes.GetAsInt(),
		MaxOutputSize:          paramtable.Get().QuotaConfig.MaxOutputSize.GetAsInt64(),
	}
	switch {
	case agg.HasPercentile(t.Aggregates):
		plan.Purpose = frame.QueryPercentile
	case t.queryViewPlans != nil:
		plan.Purpose = frame.QueryRetained
	}
	scan := nodes.BatchQueryScanNode{
		ID: "query_scan", Plan: plan,
		Scanner:  LegacyScanner{LegacyClient: t.viewQueryClient.Legacy()},
		Classify: scanClassifier(t.loadInfo, binding),
	}
	// Pin the selection and chunk size for the entire retry loop. Retained
	// reads, per-shard billing and percentile rescans all require a batch.
	var selected dag.Node[*frame.QueryBatch] = scan
	if plan.Purpose == frame.QueryOrdinary && !t.GetCollectQueryReadUsage() && paramtable.Get().ProxyCfg.EnableReduceStream.GetAsBool() {
		selected = nodes.StreamQueryNode(scan)
	}
	result, err := selected.Run(ctx, nil, nil)
	if err != nil {
		return err
	}
	batch := result.Output
	t.scanMeta = batch.QueryMeta
	if plan.Purpose == frame.QueryPercentile {
		t.queryViewPlans = batch.Plans
	}
	for _, r := range batch.Results {
		t.resultBuf.Insert(r)
	}
	return nil
}

func scanClassifier(client LoadInfoClient, binding *frame.ReadBinding) frame.LoadErrorClassifier {
	return (&viewQueryClient{cfg: ViewQueryClientConfig{LoadInfoClient: client}}).classifyLoadError(binding)
}

func (t *searchFixture) searchReadBinding() *frame.ReadBinding {
	t.compile()
	return t.binding
}
func (t *searchFixture) Execute(ctx context.Context) error { return t.executeByQueryView(ctx) }
func (t *searchFixture) searchScanPlan() frame.CompiledSearchPlan {
	return frame.CompiledSearchPlan{
		Request: t.SearchRequest, Binding: t.searchReadBinding(), Scores: searchLayout(t.compile()).Scores,
		OrderBy: len(t.orderByFields) > 0, Reduce: frame.SearchReduceSpec{Aggregation: t.aggCtx != nil},
		ReduceStreamChunkBytes: paramtable.Get().ProxyCfg.ReduceStreamChunkBytes.GetAsInt(),
		MaxOutputSize:          paramtable.Get().QuotaConfig.MaxOutputSize.GetAsInt64(),
	}
}

func (t *searchFixture) executeByQueryView(ctx context.Context) error {
	if t.resultBuf == nil {
		t.resultBuf = typeutil.NewConcurrentSet[*internalpb.SearchResults]()
	}
	scan := nodes.BatchSearchScanNode{
		ID: "search_scan", Plan: t.searchScanPlan(),
		Scanner:  LegacyScanner{LegacyClient: t.viewQueryClient.Legacy()},
		Classify: scanClassifier(t.loadInfo, t.binding),
	}
	// The legacy transport can select a batch even when streaming is allowed.
	// Keep that batch raw until PostExecute, just like an explicit batch read.
	var batch *frame.SearchBatch
	if !t.GetCollectSearchReadUsage() && paramtable.Get().ProxyCfg.EnableReduceStream.GetAsBool() {
		reduced, raw, err := nodes.StreamSearchNode(scan).Scan(ctx, nil)
		if err != nil {
			return err
		}
		if reduced != nil {
			results := searchResultsFromFrame(reduced)
			if reduced.IsAdvanced {
				t.reducedSubResults, t.reducedSubScoreInfos = results, reduced.Scores
			} else {
				t.reducedResult, t.reducedScoreInfo = results[0], reduced.Scores[0]
			}
			t.setScanMeta(reduced.ExecutionMeta)
			return nil
		}
		batch = raw
	} else {
		result, err := scan.Run(ctx, nil, nil)
		if err != nil {
			return err
		}
		batch = result.Output
	}
	for _, r := range batch.Results {
		t.resultBuf.Insert(r)
	}
	t.setScanMeta(batch.ExecutionMeta)
	return nil
}

func searchResultsFromFrame(f *frame.SearchFrame) []*milvuspb.SearchResults {
	results := make([]*milvuspb.SearchResults, len(f.Results))
	for i, data := range f.Results {
		results[i] = &milvuspb.SearchResults{Status: merr.Success(), Results: data, CollectionName: f.CollectionName}
	}
	return results
}

func (t *searchFixture) setScanMeta(meta frame.ExecutionMeta) {
	t.reducedFeatureBits = meta.FeatureBits
	t.queryChannelsTs = meta.ChannelSnapshots
	t.relatedDataSize = meta.RelatedDataSize
	t.isTopkReduce = meta.IsTopkReduce
	t.isRecallEvaluation = meta.IsRecallEvaluation
	t.storageCost = meta.ScanCost
	// A successful empty selection must not trigger planning during requery.
	t.queryViewPlans = append([]ShardPlan{}, meta.Plans...)
}

func (t *searchFixture) PostExecute(ctx context.Context) error {
	p, err := fixtureSearchPipeline(t)
	if err != nil {
		return err
	}
	wire := frame.SearchWireSpec{
		WireSpec:   frame.WireSpec{IsIterator: t.isIterator, GuaranteeTimestamp: t.request.GetGuaranteeTimestamp(), SessionTs: t.MvccTimestamp, Timezone: t.resolvedTimezoneStr},
		Output:     frame.SearchOutputSpec{PrimaryField: t.schema.PkField, CollectionName: t.request.GetCollectionName(), UserOutputFields: t.userOutputFields, IncludePrimaryKey: t.userRequestedPkFieldExplicitly},
		QueryInfos: t.queryInfos, MetricType: t.MetricType,
	}
	p.projection.Output = &wire.Output
	var final *frame.SearchFrame
	switch {
	case t.reducedResult != nil:
		final, _, err = p.runFromReduced(ctx, nil, []*milvuspb.SearchResults{t.reducedResult}, []frame.ScoreInfo{t.reducedScoreInfo}, t.storageCost)
	case t.reducedSubResults != nil:
		final, _, err = p.runFromReduced(ctx, nil, t.reducedSubResults, t.reducedSubScoreInfos, t.storageCost)
	default:
		final, _, err = p.runBatch(ctx, nil, t.resultBuf.Collect(), t.storageCost)
	}
	if err != nil {
		return err
	}
	r, err := (nodes.SearchWireFinalizeNode{Wire: wire}).Finalize(ctx, final)
	if err == nil {
		t.result = r.Result
	}
	return err
}

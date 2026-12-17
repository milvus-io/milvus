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

package nodes

import (
	"context"
	"slices"

	"github.com/apache/arrow/go/v17/arrow/memory"
	"go.opentelemetry.io/otel"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/function/chain"
	chaintypes "github.com/milvus-io/milvus/internal/util/function/chain/types"
	"github.com/milvus-io/milvus/internal/util/function/models"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// ScoreRerankNode translates classic protobuf scores into the same execution
// engine used by FunctionChain. Its builders own the final ranking window.
func ScoreRerankNode(id dag.NodeID, input dag.Ref[*frame.SearchFrame], spec frame.RerankSpec) dag.Node[*frame.SearchFrame] {
	return rerankNode(id, input, spec, func(metrics []string, p *chain.SearchParams, alloc memory.Allocator, _ bool) (*chain.FuncChain, error) {
		if spec.FunctionScore != nil {
			return chain.BuildRerankChain(spec.Schema, spec.FunctionScore, metrics, p, alloc)
		}
		return chain.BuildRerankChainWithLegacy(spec.Schema, spec.LegacyParams, metrics, p, alloc)
	})
}

// FunctionChainNode builds fresh operators for each execution. Only hybrid
// chains without their own limit inherit the request window.
func FunctionChainNode(id dag.NodeID, input dag.Ref[*frame.SearchFrame], spec frame.RerankSpec) dag.Node[*frame.SearchFrame] {
	return rerankNode(id, input, spec, func(metrics []string, p *chain.SearchParams, alloc memory.Allocator, advanced bool) (*chain.FuncChain, error) {
		fc, err := chain.FuncChainFromReprWithContext(spec.Chain, alloc, chaintypes.FunctionBuildContext{
			ModelExtraInfo: p.ModelExtraInfo,
			Search:         &chaintypes.SearchRuntimeInfo{MetricTypes: metrics, ScoresRewritten: p.ScoresRewritten},
		})
		if err != nil {
			return nil, err
		}
		if advanced && !slices.ContainsFunc(spec.Chain.Operators, func(op chain.OperatorRepr) bool { return op.Type == chaintypes.OpTypeLimit }) {
			fc.LimitWithOffset(spec.Limit, spec.Offset)
		}
		return fc, nil
	})
}

type chainBuilder func([]string, *chain.SearchParams, memory.Allocator, bool) (*chain.FuncChain, error)

func rerankNode(id dag.NodeID, input dag.Ref[*frame.SearchFrame], spec frame.RerankSpec, build chainBuilder) dag.Node[*frame.SearchFrame] {
	return searchNode(id, frame.KindCompute, input, func(ctx context.Context, f *frame.SearchFrame) (*frame.SearchFrame, error) {
		ctx, sp := otel.Tracer(typeutil.ProxyRole).Start(ctx, "rerankOperator")
		defer sp.End()
		if len(f.Scores) != len(f.Results) {
			return nil, merr.WrapErrServiceInternalMsg("rerank operator: score info length (%d) does not match results length (%d)", len(f.Scores), len(f.Results))
		}
		metrics := make([]string, len(f.Scores))
		rewritten := make([]bool, len(f.Scores))
		for i, info := range f.Scores {
			metrics[i] = info.MetricType
			rewritten[i] = info.ScoreRewritten
		}
		p := chain.NewSearchParams(spec.NQ, spec.Limit, spec.Offset, spec.RoundDecimal)
		if spec.GroupByField != "" && spec.GroupSize > 0 {
			p = chain.NewSearchParamsWithGroupingAndScorer(spec.NQ, spec.Limit, spec.Offset, spec.RoundDecimal, spec.GroupByField, spec.GroupSize, chain.GroupScorer(spec.GroupScorer))
		}
		p.ModelExtraInfo = &models.ModelExtraInfo{ClusterID: paramtable.Get().CommonCfg.ClusterPrefix.GetValue(), DBName: spec.DBName}
		p.ScoresRewritten = rewritten
		alloc := memory.DefaultAllocator
		fc, err := build(metrics, p, alloc, f.IsAdvanced)
		if err != nil {
			return nil, err
		}
		// A boost-only FunctionScore has already run on the shard. The
		// protobuf builder returns no proxy chain for this case.
		if fc == nil {
			return f, nil
		}
		data, err := executeRerank(ctx, fc, f.Results, spec, alloc)
		if err != nil {
			return nil, err
		}
		data.AllSearchCount = f.AllSearchCount
		out := withResults(f, data)
		out.Mode = frame.SearchFused
		return out, nil
	})
}

func executeRerank(ctx context.Context, fc *chain.FuncChain, results []*schemapb.SearchResultData, spec frame.RerankSpec, alloc memory.Allocator) (*schemapb.SearchResultData, error) {
	inputs := make([]*chain.DataFrame, 0, len(results))
	defer func() {
		for _, df := range inputs {
			df.Release()
		}
	}()
	empty := true
	var elements *schemapb.LongArray
	for _, data := range results {
		df, err := chain.FromSearchResultData(data, alloc, spec.InputPlan)
		if err != nil {
			return nil, err
		}
		inputs = append(inputs, df)
		empty = empty && df.NumRows() == 0
		if df.HasColumn(chaintypes.ElementIndicesFieldName) {
			elements = &schemapb.LongArray{}
		}
	}
	if empty {
		// Catch deferred build errors without evaluating expressions on missing columns.
		if err := fc.Validate(); err != nil {
			return nil, err
		}
		return &schemapb.SearchResultData{
			NumQueries: spec.NQ, Topks: make([]int64, spec.NQ), Ids: &schemapb.IDs{},
			Scores: []float32{}, FieldsData: []*schemapb.FieldData{}, ElementIndices: elements,
		}, nil
	}
	opts := chain.ExecuteOptions{EnableColumnPruning: true, SystemColumnPolicy: chain.SystemColumnPolicy{KeepAllSystemColumns: true}}
	var export *chain.ExportOptions
	if spec.GroupByField != "" {
		// GroupBy reads the column without producing it. Keep it until export.
		opts.Downstream.RequiredColumns = []string{spec.GroupByField}
		export = &chain.ExportOptions{GroupByField: spec.GroupByField}
	}
	result, err := fc.ExecuteWithOptions(ctx, opts, inputs...)
	if err != nil {
		return nil, err
	}
	// An empty chain or an identity operator may return its original input.
	if !slices.Contains(inputs, result) {
		defer result.Release()
	}
	return chain.ToSearchResultDataWithOptions(result, export)
}

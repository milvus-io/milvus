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

	"go.opentelemetry.io/otel"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/reduce"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// searchNode binds a typed input. Computation owns its output envelope but can
// reuse any columns it leaves unchanged.
func searchNode[T any](id dag.NodeID, kind dag.NodeKind, input dag.Ref[T], run func(context.Context, T) (*frame.SearchFrame, error)) dag.Node[*frame.SearchFrame] {
	return dag.NewFuncNode(dag.NodeSpec{ID: id, Kind: kind}.WithDeps(input), func(ctx context.Context, _ *dag.ExecContext, in dag.Inputs) (dag.Result[*frame.SearchFrame], error) {
		v, err := dag.MustRead(in, input)
		if err != nil {
			return dag.Result[*frame.SearchFrame]{}, err
		}
		out, err := run(ctx, v)
		if err != nil {
			return dag.Result[*frame.SearchFrame]{}, err
		}
		return dag.Continue(out), nil
	})
}

func withResults(src *frame.SearchFrame, results ...*schemapb.SearchResultData) *frame.SearchFrame {
	out := *src
	out.Results = results
	return &out
}

// SearchReduceNode collects sub-results by request index, not shard order.
// A hybrid with only one sub-request still uses the advanced reducer.
func SearchReduceNode(id dag.NodeID, input dag.Ref[*frame.SearchBatch], spec frame.SearchReduceSpec) dag.Node[*frame.SearchFrame] {
	return searchNode(id, frame.KindCompute, input, func(ctx context.Context, b *frame.SearchBatch) (*frame.SearchFrame, error) {
		return reduceSearchBatch(ctx, b, spec)
	})
}

func reduceSearchBatch(ctx context.Context, b *frame.SearchBatch, spec frame.SearchReduceSpec) (*frame.SearchFrame, error) {
	advanced := len(b.SubReqs) > 0
	name := "searchReduceOperator"
	if advanced {
		name = "hybridSearchReduceOperator"
	}
	ctx, sp := otel.Tracer(typeutil.ProxyRole).Start(ctx, name)
	defer sp.End()
	paths := [][]*internalpb.SearchResults{b.Results}
	if advanced {
		paths = make([][]*internalpb.SearchResults, len(b.SubReqs))
		for _, shard := range b.Results {
			if !shard.GetIsAdvanced() {
				continue
			}
			for _, part := range shard.GetSubResults() {
				i := part.GetReqIndex()
				if i < 0 || int(i) >= len(paths) {
					return nil, merr.WrapErrServiceInternalMsg("invalid search sub-request index %d for %d paths", i, len(paths))
				}
				paths[i] = append(paths[i], &internalpb.SearchResults{
					MetricType: part.GetMetricType(), NumQueries: part.GetNumQueries(), TopK: part.GetTopK(),
					SlicedBlob: part.GetSlicedBlob(), ResultData: part.GetResultData(),
					SlicedNumCount: part.GetSlicedNumCount(), SlicedOffset: part.GetSlicedOffset(),
				})
			}
		}
	}
	if len(spec.QueryInfos) != len(paths) {
		return nil, merr.WrapErrServiceInternalMsg("search reduce: %d query infos for %d paths", len(spec.QueryInfos), len(paths))
	}
	out := &frame.SearchFrame{ExecutionMeta: b.ExecutionMeta, SearchLayout: b.SearchLayout, Results: make([]*schemapb.SearchResultData, len(paths))}
	out.IsAdvanced = advanced
	out.Scores = make([]frame.ScoreInfo, len(paths))
	for i, parts := range paths {
		nq, topK, offset := b.NQ, b.TopK, spec.ReduceOffset
		if advanced {
			req := b.SubReqs[i]
			nq, topK, offset = req.GetNq(), req.GetTopk(), req.GetOffset()
		}
		info := frame.ScoreInfo{MetricType: SearchMetric(parts), ScoreRewritten: i < len(b.Scores) && b.Scores[i].ScoreRewritten}
		query := spec.QueryInfos[i]
		params := reduce.NewReduceSearchResultInfo(nq, topK).
			WithMetricType(info.MetricType).WithPkType(spec.PKType).
			WithOffset(offset).WithGroupSize(query.GetGroupSize()).
			WithGroupByFieldIdsFromProto(query.GetGroupByFieldId(), query.GetGroupByFieldIds()).
			WithAdvance(advanced).WithSearchAggregation(spec.Aggregation)
		mlog.Debug(ctx, "reduce search results", mlog.Int64("collection", spec.CollectionID),
			mlog.Int64s("partitionIDs", spec.PartitionIDs), mlog.Int("shards", len(parts)))
		reduced, err := ReduceSearchPath(ctx, parts, params, info.ScoreRewritten)
		if err != nil {
			return nil, err
		}
		data := WithFieldNames(spec.Schema, reduced)
		out.Scores[i] = info
		out.Results[i] = data
		out.AllSearchCount += data.GetAllSearchCount()
	}
	return out, nil
}

func SearchMetric(toReduceResults []*internalpb.SearchResults) string {
	for _, r := range toReduceResults {
		if m := r.GetMetricType(); m != "" {
			return m
		}
	}
	return ""
}

// WithFieldNames resolves the field IDs emitted by shards before a chain
// looks up its inputs. Both batch and stream reductions can share columns
// with other consumers, so only replace metadata for unnamed fields.
func WithFieldNames(schema *schemapb.CollectionSchema, data *schemapb.SearchResultData) *schemapb.SearchResultData {
	if schema == nil || len(data.GetFieldsData())+len(data.GetGroupByFieldValues()) == 0 {
		return data
	}
	names := make(map[int64]string)
	for _, field := range typeutil.GetAllFieldSchemas(schema) {
		names[field.GetFieldID()] = field.GetName()
	}
	fill := func(fields []*schemapb.FieldData) []*schemapb.FieldData {
		var out []*schemapb.FieldData
		for i, field := range fields {
			if field == nil || field.GetFieldName() != "" {
				continue
			}
			if name, ok := names[field.GetFieldId()]; ok {
				if out == nil {
					out = typeutil.CopyFieldDataMetadata(fields)
				}
				out[i].FieldName = name
			}
		}
		if out == nil {
			return fields
		}
		return out
	}
	out := frame.CopySearchData(data)
	out.FieldsData = fill(data.FieldsData)
	out.GroupByFieldValues = fill(data.GroupByFieldValues)
	return out
}

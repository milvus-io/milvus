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
	"math"
	"slices"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type SearchWireFinalizeNode struct {
	ID    dag.NodeID
	Input dag.Ref[*frame.SearchFrame]
	Wire  frame.SearchWireSpec
}

func (n SearchWireFinalizeNode) Spec() dag.NodeSpec {
	return dag.NodeSpec{ID: n.ID, Kind: frame.KindShape}.WithDeps(n.Input)
}

func (n SearchWireFinalizeNode) Run(ctx context.Context, _ *dag.ExecContext, in dag.Inputs) (dag.Result[*frame.SearchResponse], error) {
	f, err := dag.MustRead(in, n.Input)
	if err != nil {
		return dag.Result[*frame.SearchResponse]{}, err
	}
	out, err := n.Finalize(ctx, f)
	if err != nil {
		return dag.Result[*frame.SearchResponse]{}, err
	}
	return dag.Continue(out), nil
}

// Finalize owns the response metadata and detaches only the payloads it changes.
func (n SearchWireFinalizeNode) Finalize(ctx context.Context, f *frame.SearchFrame) (*frame.SearchResponse, error) {
	if len(f.Results) != 1 || f.Results[0] == nil {
		return nil, merr.WrapErrServiceInternalMsg("expected one final search result")
	}
	w := n.Wire
	data := frame.CopySearchData(f.Results[0])
	data.FieldsData = typeutil.CopyFieldDataMetadata(data.FieldsData)
	data.GroupByFieldValues = typeutil.CopyFieldDataMetadata(data.GroupByFieldValues)
	result := &milvuspb.SearchResults{Status: merr.Success(), Results: data, CollectionName: f.CollectionName}
	if w.Raw {
		return &frame.SearchResponse{ExecutionMeta: f.ExecutionMeta, Result: result}, nil
	}
	if !f.IsAdvanced && len(f.Scores) > 0 && f.Scores[0].MetricType != "" {
		w.MetricType = f.Scores[0].MetricType
	}
	if f.Mode == frame.SearchAgg {
		// Aggregate buckets keep their full column layout.
		SetSearchOutputFields(ctx, data, f.Binding.ReadSchema, w.Output)
		result.CollectionName = w.Output.CollectionName
	}
	if w.IsIterator && len(w.QueryInfos) > 0 && w.QueryInfos[0] != nil {
		// A resumed page must compare the original distance, including ties.
		if iter := w.QueryInfos[0].GetSearchIteratorV2Info(); len(w.QueryInfos) == 1 && iter != nil {
			bound := lastBound(data, iter.LastBound, w.MetricType)
			hasPK, pk, elem := frame.LastPageCursorState(data)
			data.SearchIteratorV2Results = &schemapb.SearchIteratorV2Results{
				Token: iter.GetToken(), LastBound: bound,
				Cursor: frame.EncodeSearchIterCursor(bound, w.Output.PrimaryField.GetDataType(), hasPK, pk, elem),
			}
		}
	}
	if !f.IsAdvanced && f.Mode != frame.SearchAgg && len(w.QueryInfos) > 0 {
		RoundSearchScores(data, w.QueryInfos[0].GetRoundDecimal())
	}
	if err := convertGeometry(ctx, data.FieldsData); err != nil {
		return nil, err
	}
	if err := convertGeometry(ctx, data.GroupByFieldValues); err != nil {
		return nil, err
	}
	if w.IsIterator && w.GuaranteeTimestamp == 0 {
		result.SessionTs = w.SessionTs
	}
	if w.OnReduced != nil {
		w.OnReduced()
	}
	if err := FormatTimeFields(ctx, data.FieldsData, w.Timezone, w.TimeFields); err != nil {
		return nil, err
	}
	// All upstream operators and geometry conversion use plural columns.
	if w.LegacyGroupByWire && len(data.GroupByFieldValues) == 1 {
		data.GroupByFieldValue = data.GroupByFieldValues[0]
		data.GroupByFieldValues = nil
	}
	out := &frame.SearchResponse{ExecutionMeta: f.ExecutionMeta, Result: result}
	if w.MeasureReturnedBytes {
		size, err := storage.LogicalSearchResultBytes(data, f.Binding.ReadSchema)
		if err != nil {
			return nil, err
		}
		out.ReturnedBytes = size
	}
	return out, nil
}

func lastBound(data *schemapb.SearchResultData, incoming *float32, metricType string) float32 {
	if count := len(data.Scores); count > 0 && data.NumQueries == 1 {
		return data.Scores[count-1]
	}
	if incoming != nil {
		return *incoming
	}
	if metric.PositivelyRelated(metricType) {
		return math.MaxFloat32
	}
	return -math.MaxFloat32
}

// RoundSearchScores rounds an owned metadata shell without modifying shared scores.
func RoundSearchScores(result *schemapb.SearchResultData, roundDecimal int64) {
	if result == nil || roundDecimal < 0 {
		return
	}
	result.Scores = slices.Clone(result.Scores)
	for i, score := range result.Scores {
		result.Scores[i] = RoundScore(score, roundDecimal)
	}
}

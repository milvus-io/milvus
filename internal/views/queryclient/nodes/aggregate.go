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

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/agg"
	"github.com/milvus-io/milvus/internal/util/queryutil"
	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
)

type GroupSpec struct {
	Schema          *schemapb.CollectionSchema
	GroupByFieldIDs []int64
	Aggregates      []*planpb.Aggregate
	OutputMap       *agg.AggregationFieldMap
}

// QueryGroupAggNode always finalizes mergeable states at the proxy. With
// ORDER BY it keeps the [group keys, aggregate columns] layout until remap.
func QueryGroupAggNode(id dag.NodeID, input dag.Ref[*frame.QueryBatch], spec GroupSpec, raw bool) dag.Node[*frame.QueryFrame] {
	return queryNode(id, frame.KindCompute, input, func(ctx context.Context, b *frame.QueryBatch) (*frame.QueryFrame, error) {
		reducer := agg.NewGroupAggReducer(spec.GroupByFieldIDs, spec.Aggregates, -1, spec.Schema)
		partials, err := reducer.DecodeInternalResults(b.Results)
		if err != nil {
			return nil, err
		}
		merged, err := reducer.Merge(ctx, partials)
		if err != nil {
			return nil, err
		}
		final, err := reducer.Finalize(merged)
		if err != nil {
			return nil, err
		}
		fields, mode := final.GetFieldDatas(), frame.QueryGroupRaw
		if !raw {
			// Finalize above gives this invocation private column envelopes.
			fields, err = spec.OutputMap.Finalize(fields)
			if err != nil {
				return nil, err
			}
			mode = frame.QueryGroupFinal
		}
		return &frame.QueryFrame{QueryMeta: b.QueryMeta, Mode: mode, Result: &internalpb.RetrieveResults{FieldsData: fields}}, nil
	})
}

// PercentileRescan binds a candidate reader to the winning plans and a
// private copy of the first pass's counters.
type PercentileRescan func(*frame.QueryMeta) agg.PercentileRescan

// QueryPercentileAggNode selects whole groups and their transient state
// references together. Only the selected page may trigger a retained read.
func QueryPercentileAggNode(id dag.NodeID, input dag.Ref[*frame.QueryBatch], spec GroupSpec, order OrderSpec, limit, offset int64, rescan PercentileRescan) dag.Node[*frame.QueryFrame] {
	return queryNode(id, frame.KindRequery, input, func(ctx context.Context, b *frame.QueryBatch) (*frame.QueryFrame, error) {
		reducer := agg.NewGroupAggReducer(spec.GroupByFieldIDs, spec.Aggregates, -1, spec.Schema)
		partials, err := reducer.DecodeInternalResults(b.Results)
		if err != nil {
			return nil, err
		}
		reduced, err := reducer.ReduceForFinal(ctx, partials)
		if err != nil {
			return nil, err
		}
		selected, err := percentilePage(reduced, order, limit, offset)
		if err != nil {
			return nil, err
		}
		meta := b.QueryMeta
		var read agg.PercentileRescan
		if rescan != nil {
			read = rescan(&meta)
		}
		raw, err := spec.OutputMap.FinalizePercentiles(ctx, selected, len(spec.GroupByFieldIDs), read)
		if err != nil {
			return nil, err
		}
		fields, err := spec.OutputMap.Finalize(raw)
		if err != nil {
			return nil, err
		}
		return &frame.QueryFrame{QueryMeta: meta, Mode: frame.QueryPercentileFinal, Result: &internalpb.RetrieveResults{FieldsData: fields}}, nil
	})
}

func percentilePage(reduced *agg.FinalAggregationResult, order OrderSpec, limit, offset int64) (*agg.FinalAggregationResult, error) {
	rows, err := reduced.GetRowCount()
	if err != nil {
		return nil, err
	}
	var indices []int
	if len(order.Fields) > 0 {
		topK := limit
		if limit > 0 {
			topK += offset
		}
		indices, err = queryutil.SelectTopKRowIndices(&internalpb.RetrieveResults{FieldsData: reduced.GetFieldDatas()}, order.Fields, order.Positions, topK)
		if err != nil {
			return nil, err
		}
	} else {
		indices = make([]int, rows)
		for i := range indices {
			indices[i] = i
		}
	}
	end := int64(len(indices))
	start := min(offset, end)
	if limit >= 0 {
		end = min(end, start+limit)
	}
	return reduced.SelectRows(indices[start:end])
}

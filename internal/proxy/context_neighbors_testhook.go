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

//go:build test

package proxy

import (
	"context"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/util/queryutil/neighbors"
)

// NeighborReadStats measures Query responses at the Proxy boundary, not
// segment scans or gRPC wire sizes.
type NeighborReadStats struct{ Calls, Rows, Bytes int }

// ReadNeighborsForTest runs the internal reader without exposing a new RPC.
// Disable resolution to force the pre-pushdown bounded read on the same data.
func (node *Proxy) ReadNeighborsForTest(ctx context.Context, collection, pk string, ids []int64, push bool, afterAnchor func()) (*neighbors.Result[int64], *milvuspb.QueryResults, NeighborReadStats, error) {
	p := neighborPlan{db: "default", collection: collection, scope: pk + " >= 100", primary: pk, group: "topic",
		order: []neighborOrder{{"stamp", false}, {"priority", true}}, output: []string{pk, "stamp", "priority", "topic"},
		before: 7, after: 7, maxScan: 8192,
		limits: neighbors.Limits{MaxAnchors: 32, MaxPerSide: 7, MaxOccurrences: 448, MaxCandidates: 448, MaxBytes: 1 << 20}}
	r := node.neighborReader()
	if !push {
		r.resolve = nil
	}
	var stats NeighborReadStats
	query := r.query
	r.query = func(ctx context.Context, q *milvuspb.QueryRequest) (*milvuspb.QueryResults, error) {
		res, err := query(ctx, q)
		stats.Calls++
		if push && stats.Calls == 1 && err == nil && res.GetSessionTs() != 0 && afterAnchor != nil {
			afterAnchor()
		}
		if err == nil {
			stats.Bytes += proto.Size(res)
			for _, f := range res.GetFieldsData() {
				if f.GetFieldName() == pk {
					stats.Rows += len(f.GetScalars().GetLongData().GetData())
					break
				}
			}
		}
		return res, err
	}
	result, err := readNeighbors(ctx, r, p, ids, func(b neighborBatch[int64]) (int, error) { return proto.Size(b.projection), nil })
	if err != nil {
		return nil, nil, stats, err
	}
	return result.Result, result.projection, stats, nil
}

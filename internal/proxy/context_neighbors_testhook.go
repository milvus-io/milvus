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
	"sync"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/util/queryutil/neighbors"
)

// NeighborReadStats measures Query responses at the Proxy boundary, not
// segment scans or gRPC wire sizes.
type NeighborReadStats struct{ Calls, Rows, Bytes int }

func (node *Proxy) ReadNeighborsForTest(ctx context.Context, collection, pk string, ids []int64, afterAnchor func()) (*neighbors.Result[int64], *milvuspb.QueryResults, NeighborReadStats, error) {
	return node.readNeighborsForTest(ctx, collection, pk, ids, afterAnchor, false)
}

func (node *Proxy) ReadNativeNeighborsForTest(ctx context.Context, collection, pk string, ids []int64) (*neighbors.Result[int64], *milvuspb.QueryResults, NeighborReadStats, error) {
	return node.readNeighborsForTest(ctx, collection, pk, ids, nil, true)
}

func (node *Proxy) readNeighborsForTest(ctx context.Context, collection, pk string, ids []int64, afterAnchor func(), native bool) (*neighbors.Result[int64], *milvuspb.QueryResults, NeighborReadStats, error) {
	p := neighborPlan{
		db: "default", collection: collection, scope: pk + " >= 100", primary: pk, partitionBy: []string{"topic"},
		order: []neighborOrder{{"stamp", false}, {"priority", true}}, output: []string{pk, "stamp", "priority", "topic"},
		before: 7, after: 7, maxScan: 8192,
		limits: neighbors.Limits{MaxAnchors: 32, MaxPerSide: 7, MaxOccurrences: 448, MaxCandidates: 448, MaxBytes: 1 << 20},
	}
	if native {
		p.order = p.order[:1]
	}
	if err := p.limits.CheckRequest(len(ids), p.before, p.after); err != nil {
		return nil, nil, NeighborReadStats{}, err
	}
	info, err := node.GetMetaCache().GetCollectionInfo(ctx, p.db, p.collection, 0)
	if err != nil {
		return nil, nil, NeighborReadStats{}, err
	}
	p.collectionID = info.CollID
	p.schema = info.Schema.SchemaHelper
	r := node.neighborReader()
	var mu sync.Mutex
	var stats NeighborReadStats
	query := r.query
	r.query = func(ctx context.Context, q *milvuspb.QueryRequest) (*milvuspb.QueryResults, error) {
		res, err := query(ctx, q)
		mu.Lock()
		defer mu.Unlock()
		stats.Calls++
		if stats.Calls == 1 && err == nil && q.GetGuaranteeTimestamp() != 0 && afterAnchor != nil {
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
	result, err := readNeighbors(ctx, r, p, ids)
	if err != nil {
		return nil, nil, stats, err
	}
	return result.Result, result.projection, stats, nil
}

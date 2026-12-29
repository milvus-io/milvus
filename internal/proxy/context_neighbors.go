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

package proxy

import (
	"context"
	"math"
	"slices"
	"strconv"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/proxy/dql"
	"github.com/milvus-io/milvus/internal/util/queryutil/neighbors"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type neighborOrder struct {
	name string
	desc bool
}

type neighborPlan struct {
	collectionID           int64
	schema                 *typeutil.SchemaHelper
	partitionBy            []string
	bindings               map[string]*schemapb.TemplateValue
	db, collection, scope  string
	partitions, output     []string
	primary                string
	order                  []neighborOrder
	before, after, maxScan int
	limits                 neighbors.Limits
}

type neighborReader struct {
	snapshot    func(context.Context) (uint64, error)
	parallelism int // zero selects the default cap
	authorize   PrivilegeFunc
	query       func(context.Context, *milvuspb.QueryRequest) (*milvuspb.QueryResults, error)
}

func (node *Proxy) neighborReader() neighborReader {
	return neighborReader{snapshot: func(ctx context.Context) (uint64, error) { return node.TsoAllocator().AllocOne(ctx) }, authorize: PrivilegeInterceptorWithMetaCache(node.GetMetaCache), query: node.Query}
}

type neighborBatch[ID int64 | string] struct {
	*neighbors.Result[ID]
	projection *milvuspb.QueryResults
}

// Scope applies to every row, including the anchor lookup and projection.
func readNeighbors[ID int64 | string](ctx context.Context, r neighborReader, p neighborPlan, ids []ID) (*neighborBatch[ID], error) {
	// Public requests and the test entry point validate expansion before reading.
	if len(ids) == 0 || p.maxScan <= 0 || p.maxScan == math.MaxInt || p.primary == "" || len(p.partitionBy) == 0 || len(p.order) == 0 {
		return nil, neighbors.ErrInvalid
	}
	fields := append([]string{p.primary}, p.partitionBy...)
	for _, o := range p.order {
		fields = append(fields, o.name)
	}
	fields = append(fields, p.output...)
	for _, f := range fields {
		if f == "" || f == "*" {
			return nil, neighbors.ErrInvalid
		}
	}
	slices.Sort(fields)
	req := &milvuspb.QueryRequest{
		DbName:             p.db,
		CollectionName:     p.collection,
		PartitionNames:     slices.Clone(p.partitions),
		Expr:               p.scope,
		ExprTemplateValues: p.bindings,
		OutputFields:       slices.Compact(fields),
		ConsistencyLevel:   commonpb.ConsistencyLevel_Strong,
		QueryParams: []*commonpb.KeyValuePair{
			{Key: "limit", Value: strconv.Itoa(p.maxScan + 1)},
		},
	}
	ctx, err := r.authorize(ctx, req)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if p.collectionID <= 0 {
		return nil, neighbors.ErrInvalid
	}
	ts, err := r.snapshot(ctx)
	if err != nil {
		return nil, err
	}
	if ts == 0 {
		return nil, neighbors.ErrInvalid
	}
	req.GuaranteeTimestamp = ts
	return seekNeighbors(dql.WithQuerySnapshot(ctx, ts), r, req, p, ids)
}

func projectNeighbors[ID int64 | string](ctx context.Context, p neighborPlan, res *milvuspb.QueryResults, result *neighbors.Result[ID], offsets map[ID]int, ts uint64) (*neighborBatch[ID], error) {
	cols := make(map[string]*schemapb.FieldData)

	for _, f := range res.GetFieldsData() {
		if f == nil || f.GetField() == nil {
			return nil, neighbors.ErrInvalid
		}
		count, err := funcutil.GetNumRowOfFieldData(f)
		if err != nil {
			return nil, err
		}
		if count > uint64(p.maxScan) {
			return nil, neighbors.ErrLimit
		}
		if len(offsets) != int(count) || cols[f.GetFieldName()] != nil {
			return nil, neighbors.ErrInvalid
		}

		cols[f.GetFieldName()] = f
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var src []*schemapb.FieldData
	for _, name := range p.output {
		if cols[name] == nil {
			return nil, neighbors.ErrInvalid
		}
		src = append(src, cols[name])
	}
	dst := typeutil.PrepareResultFieldData(src, int64(len(result.Rows)))
	indices := typeutil.NewFieldDataIdxComputer(src)
	for _, id := range result.Rows {
		idx, ok := offsets[id]
		if !ok {
			return nil, neighbors.ErrInvalid
		}
		row := int64(idx)
		typeutil.AppendFieldData(dst, src, row, indices.Compute(row)...)
	}
	projection := &milvuspb.QueryResults{FieldsData: dst, OutputFields: slices.Clone(p.output), SessionTs: ts, CollectionName: p.collection}
	return &neighborBatch[ID]{result, projection}, nil
}

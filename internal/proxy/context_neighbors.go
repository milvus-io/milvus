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
	"cmp"
	"context"
	"errors"
	"math"
	"slices"
	"strconv"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/proxy/dql"
	"github.com/milvus-io/milvus/internal/util/queryutil/neighbors"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type neighborOrder struct {
	name string
	desc bool
}

type neighborPlan struct {
	db, collection, scope  string
	partitions, output     []string
	primary, group         string
	order                  []neighborOrder
	before, after, maxScan int
	limits                 neighbors.Limits
}

type neighborReader struct {
	groupThreshold int // nonzero forces a fixed crossover for comparison
	groups         *neighborGroupHistory
	parallelism    int // zero selects the default cap
	rangesOnly     bool
	resolve        func(context.Context, neighborPlan) (int64, error)
	authorize      PrivilegeFunc
	query          func(context.Context, *milvuspb.QueryRequest) (*milvuspb.QueryResults, error)
}

func (node *Proxy) neighborReader() neighborReader {
	return neighborReader{groups: &node.neighborGroups, resolve: node.neighborCollection, authorize: PrivilegeInterceptorWithMetaCache(node.GetMetaCache), query: node.Query}
}

type neighborBatch[ID int64 | string] struct {
	*neighbors.Result[ID]
	projection *milvuspb.QueryResults
}

// readNeighbors prefers batched groups or ordered ranges for supported keys.
// Other schemas use one bounded, strongly consistent distributed Query.
// The iterator barrier covers the anchors, candidates and projected values.
// Scope applies to every row. Never push an anchor-only predicate into it.
// The extra row detects truncation before any window is computed.
func readNeighbors[ID int64 | string](ctx context.Context, r neighborReader, p neighborPlan, ids []ID,
	measure func(neighborBatch[ID]) (int, error)) (*neighborBatch[ID], error) {
	if err := p.limits.CheckRequest(len(ids), p.before, p.after); err != nil {
		return nil, err
	}
	if len(ids) == 0 || p.maxScan <= 0 || p.maxScan == math.MaxInt || p.primary == "" || p.group == "" || len(p.order) == 0 || measure == nil {
		return nil, neighbors.ErrInvalid
	}
	fields := []string{p.primary, p.group}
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
		DbName:           p.db,
		CollectionName:   p.collection,
		PartitionNames:   slices.Clone(p.partitions),
		Expr:             p.scope,
		OutputFields:     slices.Compact(fields),
		ConsistencyLevel: commonpb.ConsistencyLevel_Strong,
		QueryParams: []*commonpb.KeyValuePair{
			{Key: IteratorField, Value: "true"},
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
	var res *milvuspb.QueryResults
	var collectionID int64
	if r.resolve != nil {
		collectionID, err = r.resolve(ctx, p)
		if err != nil {
			return nil, err
		}
	}
	if collectionID > 0 {
		res, err = seekNeighbors(ctx, r, req, p, ids, collectionID)
	} else {
		res, err = r.query(dql.WithCompleteShardRead(ctx), req)
	}
	if err = merr.CheckRPCCall(res, err); err != nil {
		return nil, err
	}
	if res.GetSessionTs() == 0 || res.GetPrimaryFieldName() != p.primary {
		return nil, errors.New("neighbor query missing snapshot or unexpected primary field")
	}
	cols := make(map[string]*schemapb.FieldData)
	n := -1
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
		if n >= 0 && n != int(count) || cols[f.GetFieldName()] != nil {
			return nil, neighbors.ErrInvalid
		}
		n = int(count)
		cols[f.GetFieldName()] = f
	}
	for _, name := range req.OutputFields {
		if cols[name] == nil {
			return nil, neighbors.ErrInvalid
		}
	}
	pk := cols[p.primary]
	var keys []ID
	var ok bool
	switch pk.GetType() {
	case schemapb.DataType_Int64:
		keys, ok = any(pk.GetScalars().GetLongData().GetData()).([]ID)
	case schemapb.DataType_VarChar:
		keys, ok = any(pk.GetScalars().GetStringData().GetData()).([]ID)
	default:
		return nil, neighbors.ErrInvalid
	}
	if !ok || len(keys) != n || slices.Contains(pk.GetValidData(), false) {
		return nil, neighbors.ErrInvalid
	}
	return assembleNeighbors(ctx, p, ids, keys, cols, res.SessionTs, measure)
}

// Only non-null Int64 and VarChar columns are valid grouping and ordering keys.
func neighborColumn(f *schemapb.FieldData, n int) (func(int) string, func(int, int) int, error) {
	if slices.Contains(f.GetValidData(), false) {
		return nil, nil, neighbors.ErrInvalid
	}
	switch f.GetType() {
	case schemapb.DataType_Int64:
		v := f.GetScalars().GetLongData().GetData()
		if len(v) == n {
			return func(i int) string { return strconv.FormatInt(v[i], 10) }, func(i, j int) int { return cmp.Compare(v[i], v[j]) }, nil
		}
	case schemapb.DataType_VarChar:
		v := f.GetScalars().GetStringData().GetData()
		if len(v) == n {
			return func(i int) string { return v[i] }, func(i, j int) int { return cmp.Compare(v[i], v[j]) }, nil
		}
	}
	return nil, nil, neighbors.ErrInvalid
}

func assembleNeighbors[ID int64 | string](ctx context.Context, p neighborPlan, ids, keys []ID, cols map[string]*schemapb.FieldData, ts uint64,
	measure func(neighborBatch[ID]) (int, error)) (*neighborBatch[ID], error) {
	group, _, err := neighborColumn(cols[p.group], len(keys))
	if err != nil {
		return nil, err
	}
	var compareFields []func(int, int) int
	for _, o := range p.order {
		_, compare, err := neighborColumn(cols[o.name], len(keys))
		if err != nil {
			return nil, err
		}
		compareFields = append(compareFields, compare)
	}
	offsets := make(map[ID]int, len(keys))
	groups := make([][]ID, 0)
	buckets := make(map[string]int)
	for i, id := range keys {
		if _, exists := offsets[id]; exists {
			return nil, neighbors.ErrInvalid
		}
		offsets[id] = i
		name := group(i)
		g, ok := buckets[name]
		if !ok {
			g = len(groups)
			buckets[name] = g
			groups = append(groups, nil)
		}
		groups[g] = append(groups[g], id)
	}
	compare := func(a, b ID) int {
		for k, fn := range compareFields {
			if c := fn(offsets[a], offsets[b]); c != 0 {
				if p.order[k].desc {
					return -c
				}
				return c
			}
		}
		return cmp.Compare(a, b)
	}
	for _, rows := range groups {
		slices.SortFunc(rows, compare)
	}
	windows, err := neighbors.Locate(groups, ids, p.before, p.after)
	if err != nil {
		return nil, err
	}
	// Query has already merged all shards. The sorted group is one complete run.
	type candidate = neighbors.Candidate[ID, int]
	sources := make(map[ID]neighbors.Source[ID, int])
	remaining := p.limits.MaxCandidates
	for i, w := range windows {
		if !w.Found {
			continue
		}
		if _, ok := sources[ids[i]]; ok {
			continue
		}
		if w.End-w.Start-1 > remaining {
			return nil, neighbors.ErrLimit
		}
		remaining -= w.End - w.Start - 1
		rows := groups[w.Anchor.Group]
		at := func(j int) candidate {
			id := rows[j]
			return candidate{ID: id, Group: group(offsets[id]), Key: j}
		}
		var part neighbors.Partial[ID, int]
		for j := w.Anchor.Row - 1; j >= w.Start; j-- {
			part.Before = append(part.Before, at(j))
		}
		for j := w.Anchor.Row + 1; j < w.End; j++ {
			part.After = append(part.After, at(j))
		}
		sources[ids[i]] = neighbors.Source[ID, int]{Anchor: at(w.Anchor.Row), Shards: []neighbors.Partial[ID, int]{part}}
	}
	var projection *milvuspb.QueryResults
	project := func(result neighbors.Result[ID]) (int, error) {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		var src []*schemapb.FieldData
		for _, name := range p.output {
			src = append(src, cols[name])
		}
		dst := typeutil.PrepareResultFieldData(src, int64(len(result.Rows)))
		indices := typeutil.NewFieldDataIdxComputer(src)
		for _, id := range result.Rows {
			row := int64(offsets[id])
			typeutil.AppendFieldData(dst, src, row, indices.Compute(row)...)
		}
		projection = &milvuspb.QueryResults{FieldsData: dst, OutputFields: slices.Clone(p.output), SessionTs: ts, CollectionName: p.collection}
		if proto.Size(projection) > p.limits.MaxBytes {
			return 0, neighbors.ErrLimit
		}
		return measure(neighborBatch[ID]{&result, projection})
	}
	byPosition := func(a, b candidate) int { return cmp.Compare(a.Key, b.Key) }
	result, err := neighbors.Reduce(ids, sources, p.before, p.after, p.limits, byPosition, project)
	if err != nil {
		return nil, err
	}
	return &neighborBatch[ID]{result, projection}, nil
}

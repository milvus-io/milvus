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
	"slices"
	"strconv"
	"strings"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/proxy/dql"
	"github.com/milvus-io/milvus/internal/util/queryutil/neighbors"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// Only push comparisons whose semantics agree with the local comparator.
// Bind all subsequent reads to the same collection even if an alias moves.
func (node *Proxy) neighborCollection(ctx context.Context, p neighborPlan) (int64, error) {
	info, err := node.GetMetaCache().GetCollectionInfo(ctx, p.db, p.collection, 0)
	if err != nil {
		return 0, err
	}
	eligible := map[string]bool{}
	for _, f := range info.Schema.GetFields() {
		eligible[f.Name] = f.DataType == schemapb.DataType_Int64 && !f.Nullable
		if f.IsPrimaryKey && f.Name != p.primary {
			return 0, neighbors.ErrInvalid
		}
	}
	if !eligible[p.primary] || !eligible[p.group] {
		return 0, nil
	}
	seen := map[string]bool{p.primary: true}
	for _, o := range p.order {
		if !eligible[o.name] || seen[o.name] {
			return 0, nil
		}
		seen[o.name] = true
	}
	return info.CollID, nil
}

func neighborIDFilter(p neighborPlan, ids []int64) string {
	values := make([]string, len(ids))
	for i, id := range ids {
		values[i] = strconv.FormatInt(id, 10)
	}
	filter := p.primary + " in [" + strings.Join(values, ",") + "]"
	if p.scope != "" {
		filter = "(" + p.scope + ") and " + filter
	}
	return filter
}

func neighborLongs(res *milvuspb.QueryResults, name string) ([]int64, error) {
	for _, f := range res.GetFieldsData() {
		if f.GetFieldName() == name && f.GetType() == schemapb.DataType_Int64 && !slices.Contains(f.GetValidData(), false) && f.GetScalars().GetLongData() != nil {
			return f.GetScalars().GetLongData().GetData(), nil
		}
	}
	return nil, neighbors.ErrInvalid
}

// seekNeighbors reads the distinct anchors once, then sends strict ordered
// ranges to QueryNode through normal Query plans. Only keys cross the network
// for the ranges. Fetch the union once so overlapping windows share payloads.
func (r neighborReader) seekNeighbors(ctx context.Context, base *milvuspb.QueryRequest, p neighborPlan, ids []int64, collectionID int64) (*milvuspb.QueryResults, error) {
	bound := &commonpb.KeyValuePair{Key: "collection_id", Value: strconv.FormatInt(collectionID, 10)}
	read := func(ctx context.Context, q *milvuspb.QueryRequest) (*milvuspb.QueryResults, error) {
		q.QueryParams = append(q.QueryParams, proto.Clone(bound).(*commonpb.KeyValuePair))
		authorized, err := r.authorize(ctx, q)
		if err != nil {
			return nil, err
		}
		res, err := r.query(authorized, q)
		if err := merr.CheckRPCCall(res, err); err != nil {
			return nil, err
		}
		if res.GetPrimaryFieldName() != p.primary {
			return nil, neighbors.ErrInvalid
		}
		return res, nil
	}
	unique := slices.Clone(ids)
	slices.Sort(unique)
	unique = slices.Compact(unique)
	if len(unique) > p.maxScan {
		return nil, neighbors.ErrLimit
	}
	anchorReq := proto.Clone(base).(*milvuspb.QueryRequest)
	anchorReq.Expr = neighborIDFilter(p, unique)
	anchorReq.OutputFields = []string{p.primary, p.group}
	for _, o := range p.order {
		anchorReq.OutputFields = append(anchorReq.OutputFields, o.name)
	}
	slices.Sort(anchorReq.OutputFields)
	anchorReq.OutputFields = slices.Compact(anchorReq.OutputFields)
	anchors, err := read(dql.WithCompleteShardRead(ctx), anchorReq)
	if err != nil {
		return nil, err
	}
	ts := anchors.GetSessionTs()
	if ts == 0 {
		return nil, neighbors.ErrInvalid
	}
	keys, err := neighborLongs(anchors, p.primary)
	if err != nil {
		return nil, err
	}
	fields := map[string][]int64{}
	for _, name := range anchorReq.OutputFields {
		v, err := neighborLongs(anchors, name)
		if err != nil || len(v) != len(keys) {
			return nil, neighbors.ErrInvalid
		}
		fields[name] = v
	}
	selected := make(map[int64]bool)
	for _, id := range keys {
		if _, ok := slices.BinarySearch(unique, id); !ok || selected[id] {
			return nil, neighbors.ErrInvalid
		}
		selected[id] = true
	}
	remaining := p.limits.MaxCandidates
	for i, id := range keys {
		group := neighbors.SeekKey{Field: p.group, Value: fields[p.group][i]}
		tuple := make([]neighbors.SeekKey, 0, len(p.order)+1)
		for _, o := range p.order {
			tuple = append(tuple, neighbors.SeekKey{Field: o.name, Value: fields[o.name][i], Desc: o.desc})
		}
		tuple = append(tuple, neighbors.SeekKey{Field: p.primary, Value: id})
		for side, k := range []int{p.before, p.after} {
			if k == 0 {
				continue
			}
			expr, order, err := neighbors.Seek(p.scope, group, tuple, side == 0)
			if err != nil {
				return nil, err
			}
			q := proto.Clone(base).(*milvuspb.QueryRequest)
			q.Expr = expr
			q.OutputFields = []string{p.primary}
			q.GuaranteeTimestamp = ts
			q.QueryParams = []*commonpb.KeyValuePair{{Key: dql.OrderByFieldsKey, Value: order}, {Key: "limit", Value: strconv.Itoa(k)}}
			res, err := read(dql.WithOrderedSnapshot(ctx, ts), q)
			if err != nil {
				return nil, err
			}
			rows, err := neighborLongs(res, p.primary)
			if err != nil {
				return nil, err
			}
			if len(rows) > k || len(rows) > remaining {
				return nil, neighbors.ErrLimit
			}
			remaining -= len(rows)
			seen := make(map[int64]bool, len(rows))
			for _, pk := range rows {
				if pk == id || seen[pk] {
					return nil, neighbors.ErrInvalid
				}
				seen[pk] = true
				selected[pk] = true
			}
			if len(selected) > p.maxScan {
				return nil, neighbors.ErrLimit
			}
		}
	}
	// The union contains each anchor's entire top K. Adding rows from another
	// anchor cannot displace one of those K rows in the same total order.
	fetch := proto.Clone(base).(*milvuspb.QueryRequest)
	union := make([]int64, 0, len(selected))
	for id := range selected {
		union = append(union, id)
	}
	if len(union) == 0 {
		union = unique
	}
	slices.Sort(union)
	fetch.Expr = neighborIDFilter(p, union)
	fetch.GuaranteeTimestamp = ts
	res, err := read(dql.WithCompleteShardRead(ctx), fetch)
	if err != nil {
		return nil, err
	}
	actual, err := neighborLongs(res, p.primary)
	if err != nil || len(actual) != len(selected) {
		return nil, neighbors.ErrInvalid
	}
	for _, id := range actual {
		if !selected[id] {
			return nil, neighbors.ErrInvalid
		}
		delete(selected, id)
	}
	res.SessionTs = ts
	return res, nil
}

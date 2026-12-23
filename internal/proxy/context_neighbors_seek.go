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
	"sync"

	"golang.org/x/sync/errgroup"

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
		eligible[f.Name] = (f.DataType == schemapb.DataType_Int64 || f.DataType == schemapb.DataType_VarChar) && !f.Nullable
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

func setNeighborFilter[ID int64 | string](q *milvuspb.QueryRequest, p neighborPlan, ids []ID) {
	filter := p.primary + " in "
	switch keys := any(ids).(type) {
	case []int64:
		values := make([]string, len(keys))
		for i, id := range keys {
			values[i] = strconv.FormatInt(id, 10)
		}
		filter += "[" + strings.Join(values, ",") + "]"
	case []string:
		filter += "{neighborIDs}"
		q.ExprTemplateValues = map[string]*schemapb.TemplateValue{"neighborIDs": {Val: &schemapb.TemplateValue_ArrayVal{ArrayVal: &schemapb.TemplateArrayValue{Data: &schemapb.TemplateArrayValue_StringData{StringData: &schemapb.StringArray{Data: keys}}}}}}
	}
	if p.scope != "" {
		filter = "(" + p.scope + ") and " + filter
	}
	q.Expr = filter
}

func neighborValues(res *milvuspb.QueryResults, name string) any {
	for _, f := range res.GetFieldsData() {
		if f.GetFieldName() != name || slices.Contains(f.GetValidData(), false) {
			continue
		}
		if f.GetType() == schemapb.DataType_Int64 && f.GetScalars().GetLongData() != nil {
			return f.GetScalars().GetLongData().GetData()
		}
		if f.GetType() == schemapb.DataType_VarChar && f.GetScalars().GetStringData() != nil {
			return f.GetScalars().GetStringData().GetData()
		}
	}
	return nil
}

func neighborIDs[ID int64 | string](res *milvuspb.QueryResults, name string) ([]ID, error) {
	keys, ok := neighborValues(res, name).([]ID)
	if !ok {
		return nil, neighbors.ErrInvalid
	}
	return keys, nil
}

type neighborColumnKeys struct {
	keys    []neighbors.SeekKey
	strings []string
}

type neighborAnchorFields map[string]neighborColumnKeys

func anchorKeys(res *milvuspb.QueryResults, fields []string, n int) (neighborAnchorFields, error) {
	byName := make(neighborAnchorFields)
	for _, name := range fields {
		col := neighborColumnKeys{keys: make([]neighbors.SeekKey, n)}
		switch values := neighborValues(res, name).(type) {
		case []int64:
			if len(values) != n {
				return nil, neighbors.ErrInvalid
			}
			for i, v := range values {
				col.keys[i] = neighbors.SeekKey{Field: name, Value: v}
			}
		case []string:
			if len(values) != n {
				return nil, neighbors.ErrInvalid
			}
			col.strings = values
			for i := range values {
				col.keys[i] = neighbors.SeekKey{Field: name, Parameter: "neighbor_" + name}
			}
		default:
			return nil, neighbors.ErrInvalid
		}
		byName[name] = col
	}
	return byName, nil
}

func (fields neighborAnchorFields) rangeRequest(base *milvuspb.QueryRequest, p neighborPlan, ts uint64, i, k int, before bool) (*milvuspb.QueryRequest, error) {
	group := fields[p.group].keys[i]
	tuple := make([]neighbors.SeekKey, 0, len(p.order)+1)
	for _, o := range p.order {
		key := fields[o.name].keys[i]
		key.Desc = o.desc
		tuple = append(tuple, key)
	}
	tuple = append(tuple, fields[p.primary].keys[i])
	expr, order, err := neighbors.Seek(p.scope, group, tuple, before)
	if err != nil {
		return nil, err
	}
	q := proto.Clone(base).(*milvuspb.QueryRequest)
	for _, col := range fields {
		if param := col.keys[i].Parameter; param != "" {
			if q.ExprTemplateValues == nil {
				q.ExprTemplateValues = make(map[string]*schemapb.TemplateValue)
			}
			value := col.strings[i]
			q.ExprTemplateValues[param] = &schemapb.TemplateValue{Val: &schemapb.TemplateValue_StringVal{StringVal: value}}
		}
	}
	q.Expr = expr
	q.OutputFields = []string{p.primary}
	q.GuaranteeTimestamp = ts
	q.QueryParams = []*commonpb.KeyValuePair{{Key: dql.OrderByFieldsKey, Value: order}, {Key: "limit", Value: strconv.Itoa(k)}}
	return q, nil
}

type neighborRead func(context.Context, *milvuspb.QueryRequest) (*milvuspb.QueryResults, error)

// Prefer one narrow read when several windows share a group. Keep wide
// projections on the key-only path to avoid materializing unused payloads.
func (r neighborReader) tryNeighborGroup(ctx context.Context, read neighborRead, base *milvuspb.QueryRequest, p neighborPlan, fields neighborAnchorFields, ts uint64, collectionID int64) (*milvuspb.QueryResults, error) {
	groups := fields[p.group].keys
	if len(groups) == 0 {
		return nil, nil
	}
	for _, name := range base.OutputFields {
		if len(fields[name].keys) == 0 || fields[name].strings != nil {
			return nil, nil
		}
	}
	for _, group := range groups[1:] {
		if group.Value != groups[0].Value {
			return nil, nil
		}
	}
	key := neighborGroupKey(collectionID, p, groups[0].Value)
	if r.groupThreshold != 0 {
		if len(groups) < r.groupThreshold {
			return nil, nil
		}
	} else if !r.groups.preferGroup(key, len(groups), p.before, p.after) {
		return nil, nil
	}
	q := proto.Clone(base).(*milvuspb.QueryRequest)
	q.GuaranteeTimestamp = ts
	q.Expr = p.group + " == " + strconv.FormatInt(groups[0].Value, 10)
	if p.scope != "" {
		q.Expr = "(" + p.scope + ") and " + q.Expr
	}
	tracked, truncated := dql.TrackShardTruncation(ctx)
	res, err := read(tracked, q)
	if err != nil {
		return nil, err
	}
	keys, err := neighborIDs[int64](res, p.primary)
	if err != nil {
		return nil, err
	}
	overflow := truncated() || len(keys) > p.maxScan
	if r.groupThreshold == 0 && (overflow || len(keys) >= len(groups)) {
		r.groups.observe(key, len(keys), overflow)
	}
	if overflow {
		return nil, nil
	}
	if len(keys) < len(groups) {
		return nil, neighbors.ErrInvalid
	}
	res.SessionTs = ts
	return res, nil
}

// seekNeighbors reads the distinct anchors once, then sends strict ordered
// ranges to QueryNode through normal Query plans. Only keys cross the network
// for the ranges. Fetch the union once so overlapping windows share payloads.
func seekNeighbors[ID int64 | string](ctx context.Context, r neighborReader, base *milvuspb.QueryRequest, p neighborPlan, ids []ID, collectionID int64) (*milvuspb.QueryResults, error) {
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
	setNeighborFilter(anchorReq, p, unique)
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
	keys, err := neighborIDs[ID](anchors, p.primary)
	if err != nil {
		return nil, err
	}
	fields, err := anchorKeys(anchors, anchorReq.OutputFields, len(keys))
	if err != nil {
		return nil, err
	}
	selected := make(map[ID]bool)
	for _, id := range keys {
		if _, ok := slices.BinarySearch(unique, id); !ok || selected[id] {
			return nil, neighbors.ErrInvalid
		}
		selected[id] = true
	}
	if !r.rangesOnly {
		group, err := r.tryNeighborGroup(ctx, read, base, p, fields, ts, collectionID)
		if err != nil || group != nil {
			return group, err
		}
	}
	if err := collectNeighborRanges(ctx, read, base, p, fields, ts, keys, selected, r.parallelism); err != nil {
		return nil, err
	}
	// The union contains each anchor's entire top K. Adding rows from another
	// anchor cannot displace one of those K rows in the same total order.
	fetch := proto.Clone(base).(*milvuspb.QueryRequest)
	union := make([]ID, 0, len(selected))
	for id := range selected {
		union = append(union, id)
	}
	if len(union) == 0 {
		union = unique
	}
	slices.Sort(union)
	setNeighborFilter(fetch, p, union)
	fetch.GuaranteeTimestamp = ts
	res, err := read(dql.WithCompleteShardRead(ctx), fetch)
	if err != nil {
		return nil, err
	}
	actual, err := neighborIDs[ID](res, p.primary)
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

// Each request owns its expression and bindings. Only the candidate budget
// and the selected ID set are shared between range workers.
func collectNeighborRanges[ID int64 | string](ctx context.Context, read neighborRead, base *milvuspb.QueryRequest, p neighborPlan, fields neighborAnchorFields, ts uint64, keys []ID, selected map[ID]bool, limit int) error {
	remaining := p.limits.MaxCandidates
	var mu sync.Mutex
	tasks, taskCtx := errgroup.WithContext(ctx)

	if limit <= 0 || limit > 4 {
		limit = 4
	}
	tasks.SetLimit(limit)
	for i, id := range keys {
		for side, k := range []int{p.before, p.after} {
			if k == 0 || taskCtx.Err() != nil {
				continue
			}
			tasks.Go(func() error {
				if err := taskCtx.Err(); err != nil {
					return err
				}
				q, err := fields.rangeRequest(base, p, ts, i, k, side == 0)
				if err != nil {
					return err
				}
				res, err := read(dql.WithOrderedSnapshot(taskCtx, ts), q)
				if err != nil {
					return err
				}
				rows, err := neighborIDs[ID](res, p.primary)
				if err != nil {
					return err
				}
				mu.Lock()
				defer mu.Unlock()
				if len(rows) > k || len(rows) > remaining {
					return neighbors.ErrLimit
				}
				remaining -= len(rows)
				seen := make(map[ID]bool, len(rows))
				for _, pk := range rows {
					if pk == id || seen[pk] {
						return neighbors.ErrInvalid
					}
					seen[pk] = true
					selected[pk] = true
				}
				if len(selected) > p.maxScan {
					return neighbors.ErrLimit
				}
				return nil
			})
		}
	}
	if err := tasks.Wait(); err != nil {
		return err
	}
	return ctx.Err()
}

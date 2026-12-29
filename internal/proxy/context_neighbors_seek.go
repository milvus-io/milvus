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
	"slices"
	"strconv"
	"sync"

	"github.com/cockroachdb/errors"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/proxy/dql"
	"github.com/milvus-io/milvus/internal/util/queryutil/neighbors"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func uniqueTemplateParam(existing map[string]*schemapb.TemplateValue, base string) string {
	name := base
	for i := 0; existing[name] != nil; i++ {
		name = base + "_" + strconv.Itoa(i)
	}
	return name
}

func setNeighborFilter[ID int64 | string](q *milvuspb.QueryRequest, p neighborPlan, ids []ID) {
	values := &schemapb.TemplateArrayValue{}
	switch keys := any(ids).(type) {
	case []int64:
		values.Data = &schemapb.TemplateArrayValue_LongData{LongData: &schemapb.LongArray{Data: keys}}
	case []string:
		values.Data = &schemapb.TemplateArrayValue_StringData{StringData: &schemapb.StringArray{Data: keys}}
	}
	if q.ExprTemplateValues == nil {
		q.ExprTemplateValues = make(map[string]*schemapb.TemplateValue)
	}
	param := uniqueTemplateParam(q.ExprTemplateValues, "neighborIDs")
	q.ExprTemplateValues[param] = &schemapb.TemplateValue{Val: &schemapb.TemplateValue_ArrayVal{ArrayVal: values}}
	filter := p.primary + " in {" + param + "}"
	if p.scope != "" {
		filter = "(" + p.scope + ") and " + filter
	}
	q.Expr = filter
}

func neighborValues(res *milvuspb.QueryResults, name string) any {
	for _, f := range res.GetFieldsData() {
		if f.GetFieldName() != name || slices.Contains(typeutil.GetFieldDataValidData(f), false) {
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
	q := proto.Clone(base).(*milvuspb.QueryRequest)
	paramNames := make(map[string]string, len(fields))
	for name, col := range fields {
		if param := col.keys[i].Parameter; param != "" {
			if q.ExprTemplateValues == nil {
				q.ExprTemplateValues = make(map[string]*schemapb.TemplateValue)
			}
			unique := uniqueTemplateParam(q.ExprTemplateValues, param)
			paramNames[name] = unique
			q.ExprTemplateValues[unique] = &schemapb.TemplateValue{Val: &schemapb.TemplateValue_StringVal{StringVal: col.strings[i]}}
		}
	}
	keyFor := func(name string) neighbors.SeekKey {
		key := fields[name].keys[i]
		if unique, ok := paramNames[name]; ok {
			key.Parameter = unique
		}
		return key
	}
	group := make([]neighbors.SeekKey, len(p.partitionBy))
	for j, name := range p.partitionBy {
		group[j] = keyFor(name)
	}
	tuple := make([]neighbors.SeekKey, 0, len(p.order)+1)
	for _, o := range p.order {
		key := keyFor(o.name)
		key.Desc = o.desc
		tuple = append(tuple, key)
	}
	tuple = append(tuple, keyFor(p.primary))
	expr, order, err := neighbors.Seek(p.scope, group, tuple, before)
	if err != nil {
		return nil, err
	}
	q.Expr = expr
	q.OutputFields = make([]string, 0, len(fields))
	for name := range fields {
		q.OutputFields = append(q.OutputFields, name)
	}
	slices.Sort(q.OutputFields)
	q.GuaranteeTimestamp = ts
	q.QueryParams = []*commonpb.KeyValuePair{{Key: dql.OrderByFieldsKey, Value: order}, {Key: "limit", Value: strconv.Itoa(k)}}
	return q, nil
}

type neighborRead func(context.Context, *milvuspb.QueryRequest) (*milvuspb.QueryResults, error)

// Keep references to narrow key columns until the projected rows have been verified.
type neighborIdentity struct {
	fields neighborAnchorFields
	row    int
}

func (a neighborIdentity) matches(b neighborIdentity) bool {
	for name, x := range a.fields {
		y, ok := b.fields[name]
		if !ok || x.keys[a.row] != y.keys[b.row] {
			return false
		}
		if x.keys[a.row].Parameter != "" && x.strings[a.row] != y.strings[b.row] {
			return false
		}
	}
	return true
}

// Resolve distinct anchors once, then collect only keys at the same snapshot.
func seekNeighbors[ID int64 | string](ctx context.Context, r neighborReader, base *milvuspb.QueryRequest, p neighborPlan, ids []ID) (*neighborBatch[ID], error) {
	windows := make(map[ID]neighbors.Sides[ID], len(ids))
	bound := &commonpb.KeyValuePair{Key: "collection_id", Value: strconv.FormatInt(p.collectionID, 10)}
	read := func(ctx context.Context, q *milvuspb.QueryRequest) (*milvuspb.QueryResults, error) {
		q.QueryParams = append(q.QueryParams, proto.Clone(bound).(*commonpb.KeyValuePair))
		authorized, err := r.authorize(ctx, q)
		if err != nil {
			return nil, err
		}
		if err := authorized.Err(); err != nil {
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
	anchorReq.OutputFields = append([]string{p.primary}, p.partitionBy...)
	for _, o := range p.order {
		anchorReq.OutputFields = append(anchorReq.OutputFields, o.name)
	}
	slices.Sort(anchorReq.OutputFields)
	anchorReq.OutputFields = slices.Compact(anchorReq.OutputFields)
	anchors, err := read(dql.WithCompleteShardRead(ctx), anchorReq)
	if err != nil {
		return nil, err
	}
	ts := base.GetGuaranteeTimestamp()
	keys, err := neighborIDs[ID](anchors, p.primary)
	if err != nil {
		return nil, err
	}
	fields, err := anchorKeys(anchors, anchorReq.OutputFields, len(keys))
	if err != nil {
		return nil, err
	}
	selected := make(map[ID]neighborIdentity)
	for i, id := range keys {
		_, exists := selected[id]
		if _, ok := slices.BinarySearch(unique, id); !ok || exists {
			return nil, neighbors.ErrInvalid
		}
		selected[id] = neighborIdentity{fields, i}
		windows[id] = neighbors.Sides[ID]{}
	}

	limit := r.parallelism
	if limit <= 0 || limit > 4 {
		limit = 4
	}
	native := p.useContextTopK(len(keys), limit, fields)
	if native {
		err = collectNativeWindows(ctx, read, base, p, anchors, keys, selected, windows)
	}
	// An old worker rejects the dedicated RPC before any candidate rows are
	// consumed. Retry only the candidate phase at the original barrier.
	if !native || (errors.Is(err, merr.ErrServiceUnimplemented) && ctx.Err() == nil) {
		err = collectNeighborRanges(ctx, read, base, p, fields, ts, keys, selected, windows, limit)
	}
	if err != nil {
		return nil, err
	}
	result, err := neighbors.AssembleRanges(ids, windows, p.limits)
	if err != nil {
		return nil, err
	}
	// No visible anchors means there are no identities to recheck. The
	// anchor lookup omitted payload columns, so build them from the schema.
	if len(keys) == 0 {
		empty := &milvuspb.QueryResults{}
		for _, name := range p.output {
			field, err := p.schema.GetUserFieldFromName(name)
			if err != nil {
				return nil, err
			}
			column, err := typeutil.GenEmptyFieldData(field)
			if err != nil {
				return nil, err
			}
			empty.FieldsData = append(empty.FieldsData, column)
		}
		return projectNeighbors(ctx, p, empty, result, nil, ts)
	}
	// Fetch each identity once, including anchors for consistency checks.
	fetch := proto.Clone(base).(*milvuspb.QueryRequest)
	union := make([]ID, 0, len(selected))
	for id := range selected {
		union = append(union, id)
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
	projected, err := anchorKeys(res, anchorReq.OutputFields, len(actual))
	if err != nil {
		return nil, err
	}
	offsets := make(map[ID]int, len(actual))
	for i, id := range actual {
		if expected, ok := selected[id]; !ok || !expected.matches(neighborIdentity{projected, i}) {
			return nil, neighbors.ErrInvalid
		}
		if _, dup := offsets[id]; dup {
			return nil, neighbors.ErrInvalid
		}
		offsets[id] = i
	}

	return projectNeighbors(ctx, p, res, result, offsets, ts)
}

// Each request owns its expression and bindings. The lock protects the candidate
// budget, identities and ordered windows shared between range workers.
func collectNeighborRanges[ID int64 | string](ctx context.Context, read neighborRead, base *milvuspb.QueryRequest, p neighborPlan, fields neighborAnchorFields, ts uint64, keys []ID, selected map[ID]neighborIdentity, windows map[ID]neighbors.Sides[ID], limit int) error {
	remaining := p.limits.MaxCandidates
	var mu sync.Mutex
	tasks, taskCtx := errgroup.WithContext(ctx)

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
				res, err := read(taskCtx, q)
				if err != nil {
					return err
				}
				rows, err := neighborIDs[ID](res, p.primary)
				if err != nil {
					return err
				}
				if len(rows) > k {
					return neighbors.ErrLimit
				}
				candidates, err := anchorKeys(res, q.OutputFields, len(rows))
				if err != nil {
					return err
				}
				mu.Lock()
				defer mu.Unlock()
				if len(rows) > remaining {
					return neighbors.ErrLimit
				}
				remaining -= len(rows)
				seen := make(map[ID]bool, len(rows))
				for j, pk := range rows {
					if pk == id || seen[pk] {
						return neighbors.ErrInvalid
					}
					seen[pk] = true
					candidate := neighborIdentity{candidates, j}
					if prev, ok := selected[pk]; ok && !prev.matches(candidate) {
						return neighbors.ErrInvalid
					}
					selected[pk] = candidate
				}
				w := windows[id]
				if side == 0 {
					// The reverse range is nearest-first. Do not mutate the RPC response.
					w.Before = slices.Clone(rows)
					slices.Reverse(w.Before)
				} else {
					w.After = rows
				}
				windows[id] = w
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

// Two distinct two-sided windows already fan out to four range reads.
// Share their scan even when all four reads could start at once. For a
// one-sided request keep the cheaper range path within one parallel batch.
func (p neighborPlan) useContextTopK(anchors, limit int, fields neighborAnchorFields) bool {
	if anchors < 2 || (p.before == 0 && p.after == 0) {
		return false
	}
	if (p.before == 0 || p.after == 0) && anchors <= limit {
		return false
	}
	if len(p.partitionBy) > neighbors.MaxGroupFields || len(p.order) != 1 || p.order[0].desc {
		return false
	}
	for _, f := range fields {
		if f.strings != nil {
			return false
		}
	}
	return true
}

func collectNativeWindows[ID int64 | string](ctx context.Context, read neighborRead, base *milvuspb.QueryRequest, p neighborPlan, anchors *milvuspb.QueryResults, keys []ID, selected map[ID]neighborIdentity, windows map[ID]neighbors.Sides[ID]) error {
	if len(keys) == 0 || p.before+p.after == 0 {
		return nil
	}
	seq := p.order[0].name
	req := proto.Clone(base).(*milvuspb.QueryRequest)
	req.OutputFields = append(slices.Clone(p.partitionBy), seq, p.primary)
	fieldIDs := map[string]int64{}
	for _, f := range anchors.FieldsData {
		fieldIDs[f.FieldName] = f.FieldId
	}
	spec := &planpb.ContextTopK{SequenceFieldId: fieldIDs[seq], PkFieldId: fieldIDs[p.primary], Before: uint32(p.before), After: uint32(p.after)}
	for _, field := range p.partitionBy {
		spec.GroupFieldIds = append(spec.GroupFieldIds, fieldIDs[field])
	}
	groupOf := func(a neighborIdentity) [neighbors.MaxGroupFields]int64 {
		var group [neighbors.MaxGroupFields]int64
		for i, name := range p.partitionBy {
			group[i] = a.fields[name].keys[a.row].Value
		}
		return group
	}
	for _, id := range keys {
		a := selected[id]
		group := groupOf(a)
		spec.Anchors = append(spec.Anchors, &planpb.ContextTopK_Anchor{Group: group[:len(p.partitionBy)], Sequence: a.fields[seq].keys[a.row].Value, Pk: a.fields[p.primary].keys[a.row].Value})
	}
	res, err := read(dql.WithContextTopK(dql.WithCompleteShardRead(ctx), spec), req)
	if err != nil {
		return err
	}
	candidates, err := neighborIDs[ID](res, p.primary)
	if err != nil {
		return err
	}
	if len(candidates) > p.limits.MaxCandidates {
		return neighbors.ErrLimit
	}
	fields, err := anchorKeys(res, req.OutputFields, len(candidates))
	if err != nil {
		return err
	}
	for i, id := range candidates {
		row := neighborIdentity{fields, i}
		if prior, ok := selected[id]; ok && !prior.matches(row) {
			return neighbors.ErrInvalid
		}
		selected[id] = row
	}
	if len(selected) > p.maxScan {
		return neighbors.ErrLimit
	}
	// Only the final bounded union crosses this boundary. Insert each resolved
	// anchor once to locate strict boundaries even if it was not a neighbor.
	byGroup := map[[neighbors.MaxGroupFields]int64][]ID{}
	for id, a := range selected {
		g := groupOf(a)
		byGroup[g] = append(byGroup[g], id)
	}
	groups := make([][]ID, 0, len(byGroup))
	for _, rows := range byGroup {
		slices.SortFunc(rows, func(i, j ID) int {
			a, b := selected[i], selected[j]
			return cmp.Or(cmp.Compare(a.fields[seq].keys[a.row].Value, b.fields[seq].keys[b.row].Value), cmp.Compare(i, j))
		})
		groups = append(groups, rows)
	}
	slots, err := neighbors.Locate(groups, keys, p.before, p.after)
	if err != nil {
		return err
	}
	for i, w := range slots {
		if !w.Found {
			return neighbors.ErrInvalid
		}
		rows := groups[w.Anchor.Group]
		windows[keys[i]] = neighbors.Sides[ID]{Before: rows[w.Start:w.Anchor.Row], After: rows[w.Anchor.Row+1 : w.End]}
	}
	return nil
}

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

package neighbors

import (
	"cmp"
	"context"
	"slices"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type contextKey struct {
	group   [MaxGroupFields]int64
	seq, pk int64
}

func compareContextKey(a, b contextKey) int {
	return cmp.Or(slices.Compare(a.group[:], b.group[:]), cmp.Compare(a.seq, b.seq), cmp.Compare(a.pk, b.pk))
}

type contextRun interface {
	proto.Message
	GetIds() *schemapb.IDs
	GetFieldsData() []*schemapb.FieldData
	GetHasMoreResult() bool
	GetAllRetrieveCount() int64
}

// Keeping the union of local windows is sufficient under a unique visible PK:
// a discarded row already has K closer rows on that side in its own run.
// ReduceContextRuns merges complete local candidate unions within the byte budget.
func ReduceContextRuns[T contextRun](ctx context.Context, p *planpb.ContextTopK, runs []T, budget int64) (*schemapb.IDs, []*schemapb.FieldData, int64, error) {
	invalid := merr.WrapErrParameterInvalidMsg("invalid or incomplete context candidate run")
	n := len(p.GetAnchors())
	if n == 0 || n > MaxAnchors || p.Before > MaxPerSide || p.After > MaxPerSide || n*int(p.Before+p.After) > MaxOccurrences {
		return nil, nil, 0, invalid
	}
	g := len(p.GroupFieldIds)
	if g < 1 || g > MaxGroupFields {
		return nil, nil, 0, invalid
	}
	ids := append(slices.Clone(p.GroupFieldIds), p.SequenceFieldId, p.PkFieldId)
	for i, id := range ids {
		if slices.Contains(ids[:i], id) {
			return nil, nil, 0, invalid
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, 0, err
	}
	if budget <= 0 {
		return nil, nil, 0, invalid
	}
	anchors := make(map[int64]contextKey, n)
	for _, a := range p.Anchors {
		if a == nil || len(a.Group) != g {
			return nil, nil, 0, invalid
		}
		k := contextKey{seq: a.Sequence, pk: a.Pk}
		copy(k.group[:], a.Group)
		if prev, ok := anchors[a.Pk]; ok && prev != k {
			return nil, nil, 0, invalid
		}
		anchors[a.Pk] = k
	}
	retained := make(map[int64]contextKey)
	var count int64
	for _, run := range runs {
		if err := ctx.Err(); err != nil {
			return nil, nil, 0, err
		}
		if !run.ProtoReflect().IsValid() || run.GetHasMoreResult() {
			return nil, nil, 0, invalid
		}
		budget -= int64(proto.Size(run))
		if budget < 0 {
			return nil, nil, 0, merr.WrapErrParameterInvalidMsg("context intermediate byte limit exceeded")
		}
		count += run.GetAllRetrieveCount()
		pk := run.GetIds().GetIntId().GetData()
		if len(pk) > MaxOccurrences || run.GetIds().GetStrId() != nil {
			return nil, nil, 0, invalid
		}
		if len(pk) == 0 && len(run.GetFieldsData()) == 0 {
			continue
		}
		cols := [MaxGroupFields + 2][]int64{}
		if len(run.GetFieldsData()) != len(ids) {
			return nil, nil, 0, invalid
		}
		var seen [MaxGroupFields + 2]bool
		for _, f := range run.GetFieldsData() {
			i := slices.Index(ids, f.GetFieldId())
			if i < 0 || seen[i] || f.GetType() != schemapb.DataType_Int64 || slices.Contains(typeutil.GetFieldDataValidData(f), false) {
				return nil, nil, 0, invalid
			}
			seen[i] = true
			cols[i] = f.GetScalars().GetLongData().GetData()
			if len(cols[i]) != len(pk) {
				return nil, nil, 0, invalid
			}
		}
		if !slices.Equal(pk, cols[g+1]) {
			return nil, nil, 0, invalid
		}
		for i, id := range pk {
			key := contextKey{seq: cols[g][i], pk: id}
			for j := 0; j < g; j++ {
				key.group[j] = cols[j][i]
			}
			if prev, ok := retained[id]; ok && prev != key {
				return nil, nil, 0, invalid
			}
			if a, ok := anchors[id]; ok && a != key {
				return nil, nil, 0, invalid
			}
			retained[id] = key
		}
		rows := make([]contextKey, 0, len(retained))
		for _, key := range retained {
			rows = append(rows, key)
		}
		slices.SortFunc(rows, compareContextKey)
		clear(retained)
		for _, a := range anchors {
			pos, found := slices.BinarySearchFunc(rows, a, compareContextKey)
			start := pos
			if found {
				start++
			}
			for _, row := range rows[max(0, pos-int(p.Before)):pos] {
				if row.group == a.group {
					retained[row.pk] = row
				}
			}
			for _, row := range rows[start:min(len(rows), start+int(p.After))] {
				if row.group == a.group {
					retained[row.pk] = row
				}
			}
		}
	}
	keys := make([]int64, 0, len(retained))
	for id := range retained {
		keys = append(keys, id)
	}
	slices.Sort(keys)
	fields := make([]*schemapb.FieldData, len(ids))
	for i, id := range ids {
		v := make([]int64, len(keys))
		for j, pk := range keys {
			k := retained[pk]
			switch i {
			case g:
				v[j] = k.seq
			case g + 1:
				v[j] = k.pk
			default:
				v[j] = k.group[i]
			}
		}
		fields[i] = &schemapb.FieldData{FieldId: id, Type: schemapb.DataType_Int64, Field: &schemapb.FieldData_Scalars{Scalars: &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: v}}}}}
	}
	return &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: keys}}}, fields, count, nil
}

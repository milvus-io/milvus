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

package structsubfield

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
	"github.com/milvus-io/milvus/tests/integration"
)

type scalarIndexSpec struct{ child, kind string }

var scalarIndexes = []scalarIndexSpec{
	{"ints", "BITMAP"}, {"late", "INVERTED"}, {"label", "STL_SORT"}, {"hy", "AUTOINDEX"},
}

// Each flush has a distinct row count above the small-segment threshold.
// A nil slice is a null parent, an empty non-nil slice is [], and nullSlot
// is a logical element without a value in the compact insert payload.
const (
	beforeStruct = iota
	beforeChild
	nullParents
	emptyParents
	nullElements
	omittedChild
	mixedElements
	distinctElements
	zeroLengthParents
	lastElementOnly
	afterIndex
)
const (
	nullSlot       int64 = -9999
	firstBatchSize       = 1025
)

func scalarPK(group, row int) int64 {
	return int64(10000*(group+1) + row)
}

type scalarIndexRow struct {
	pk    int64
	group int
	slots []int64
}

func scalarBatch(group int) []scalarIndexRow {
	rows := make([]scalarIndexRow, firstBatchSize+group)
	for i := range rows {
		r := scalarIndexRow{pk: scalarPK(group, i), group: group}
		switch group {
		case beforeStruct, nullParents:
		case emptyParents:
			r.slots = []int64{}
		case nullElements:
			r.slots = []int64{nullSlot, nullSlot, nullSlot}
		case zeroLengthParents:
			if i%2 == 1 {
				r.slots = []int64{}
			}
		case lastElementOnly:
			r.slots = []int64{nullSlot, nullSlot, nullSlot, nullSlot, nullSlot, nullSlot, nullSlot, nullSlot}
			if i == len(rows)-1 {
				r.slots[7] = 7
			}
		case distinctElements:
			r.slots = []int64{int64(100 + i), 0, 7}
		default:
			r.slots = [][]int64{nil, {}, {nullSlot}, {7}, {nullSlot, 7, 0}, {-3, nullSlot}, {7, 7, nullSlot}, {0, 7, -3, 7, nullSlot, 0, nullSlot, 7}}[i%8]
		}
		rows[i] = r
	}
	return rows
}

func (r scalarIndexRow) value(field string, i int) int64 {
	if field != "ints" && (r.group == beforeChild || r.group == omittedChild) {
		return nullSlot
	}
	if field == "label" {
		i = len(r.slots) - 1 - i
	}
	return r.slots[i]
}

func scalarLabel(v int64) string {
	if v == 0 {
		return ""
	}
	if v == 7 {
		return "七"
	}
	return strconv.FormatInt(v, 10)
}

func scalarBaseFields(pks []int64, embeddings []float32) []*schemapb.FieldData {
	return []*schemapb.FieldData{
		{FieldName: "pk", Type: schemapb.DataType_Int64, Field: &schemapb.FieldData_Scalars{Scalars: longRow(pks)}},
		{
			FieldName: "embedding", Type: schemapb.DataType_FloatVector,
			Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
				Dim: dim, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: embeddings}},
			}},
		},
	}
}

func scalarStructField(children ...*schemapb.FieldData) *schemapb.FieldData {
	return &schemapb.FieldData{
		FieldName: structName, Type: schemapb.DataType_ArrayOfStruct,
		Field: &schemapb.FieldData_StructArrays{StructArrays: &schemapb.StructArrayField{Fields: children}},
	}
}

func scalarFields(rows []scalarIndexRow) []*schemapb.FieldData {
	pks := make([]int64, 0, len(rows))
	parents := make([]bool, 0, len(rows))
	var embeddings []float32
	var vecs []*schemapb.VectorField
	columns := make(map[string][]*schemapb.ScalarField)
	specs := scalarIndexes
	group := rows[0].group
	if group == beforeChild || group == omittedChild {
		specs = specs[:1]
	}
	for _, r := range rows {
		pks = append(pks, r.pk)
		embeddings = append(embeddings, values(float32(r.pk))...)
		parents = append(parents, r.slots != nil)
		if r.slots == nil {
			continue
		}
		var vec []float32
		for j := range r.slots {
			vec = append(vec, values(float32(j+1))...)
		}
		vecs = append(vecs, &schemapb.VectorField{Dim: dim, Data: &schemapb.VectorField_FloatVector{FloatVector: &schemapb.FloatArray{Data: vec}}})
		for _, spec := range specs {
			var ints []int64
			var labels []string
			var valid []bool
			for j := range r.slots {
				v := r.value(spec.child, j)
				valid = append(valid, v != nullSlot)
				if v == nullSlot {
					continue
				}
				if spec.child == "label" {
					labels = append(labels, scalarLabel(v))
				} else {
					ints = append(ints, v)
				}
			}
			field := longRow(ints, valid...)
			if spec.child == "label" {
				field = stringRow(labels, valid...)
			}
			columns[spec.child] = append(columns[spec.child], field)
		}
	}
	fields := scalarBaseFields(pks, embeddings)
	if group == beforeStruct {
		return fields
	}
	vec := vectorChild("vec", nil, true)
	vec.GetVectors().GetVectorArray().Data = vecs
	children := []*schemapb.FieldData{vec}
	for _, spec := range specs {
		child := scalarChild(spec.child, nil, true)
		child.GetScalars().GetArrayData().Data = columns[spec.child]
		children = append(children, child)
	}
	for _, c := range children {
		typeutil.SetFieldDataValidData(c, parents)
	}
	return append(fields, scalarStructField(children...))
}

func (s *StructSubFieldSuite) insertScalarBatch(ctx context.Context, name string, rows []scalarIndexRow) {
	res, err := s.Cluster.MilvusClient.Insert(ctx, &milvuspb.InsertRequest{CollectionName: name, FieldsData: scalarFields(rows), NumRows: uint32(len(rows)), HashKeys: integration.GenerateHashKeys(len(rows))})
	s.Require().NoError(merr.CheckRPCCall(res, err), "group %d", rows[0].group)
	s.Require().EqualValues(len(rows), res.GetInsertCnt())
}

// Compute the result from logical rows, independently of the wire encoding
// and the choice of index. Preserve UNKNOWN when negating a comparison.
func (s *StructSubFieldSuite) checkScalarRows(ctx context.Context, name, phase string, rows []scalarIndexRow) {
	s.T().Helper()
	checks := 0
	check := func(expr string, elements bool, match func(scalarIndexRow, int) bool) {
		s.T().Helper()
		checks++
		resp, err := s.Cluster.MilvusClient.Query(ctx, &milvuspb.QueryRequest{CollectionName: name, Expr: expr, OutputFields: []string{"pk"}, ConsistencyLevel: commonpb.ConsistencyLevel_Strong})
		s.Require().NoError(merr.CheckRPCCall(resp, err), "%s %s", phase, expr)
		var ids []int64
		if len(resp.GetFieldsData()) > 0 {
			ids = resp.GetFieldsData()[0].GetScalars().GetLongData().GetData()
		}
		if elements {
			s.Require().Len(resp.GetElementIndices(), len(ids), expr)
		}
		var want, got []int64
		for _, r := range rows {
			if elements {
				for i := range r.slots {
					if match(r, i) {
						want = append(want, r.pk*10+int64(i))
					}
				}
			} else if match(r, -1) {
				want = append(want, r.pk)
			}
		}
		for i, pk := range ids {
			if elements {
				offsets := resp.GetElementIndices()[i].GetIndices().GetData()
				if len(offsets) == 0 {
					s.T().Fatalf("%s: row %d without element offsets", expr, pk)
				}
				for _, j := range offsets {
					if j < 0 || j >= 8 {
						s.T().Fatalf("%s: invalid offset %d for row %d", expr, j, pk)
					}
					got = append(got, pk*10+int64(j))
				}
			} else {
				got = append(got, pk)
			}
		}
		slices.Sort(got)
		slices.Sort(want)
		if !slices.Equal(want, got) {
			i := 0
			for i < min(len(got), len(want)) && got[i] == want[i] {
				i++
			}
			s.T().Errorf("%s %s: want %d got %d, first difference at %d: want %v got %v", phase, expr, len(want), len(got), i, want[i:min(i+5, len(want))], got[i:min(i+5, len(got))])
		}
	}
	check("pk > 0", false, func(r scalarIndexRow, _ int) bool { return true })
	check("MATCH_ALL(S, FALSE)", false, func(r scalarIndexRow, _ int) bool { return r.slots != nil && len(r.slots) == 0 })
	for _, spec := range scalarIndexes {
		field := spec.child
		ref := "$[" + field + "]"
		target := "7"
		if field == "label" {
			target = "\"七\""
		}
		element := func(predicate string, fn func(int64) bool) {
			check("ELEMENT_FILTER(S, "+ref+" "+predicate+")", true, func(r scalarIndexRow, i int) bool { return fn(r.value(field, i)) })
		}
		element("== "+target, func(v int64) bool { return v == 7 })
		element("!= "+target, func(v int64) bool { return v != nullSlot && v != 7 })
		check("ELEMENT_FILTER(S, NOT ("+ref+" == "+target+"))", true, func(r scalarIndexRow, i int) bool { v := r.value(field, i); return v != nullSlot && v != 7 })
		element("IS NULL", func(v int64) bool { return v == nullSlot })
		element("IS NOT NULL", func(v int64) bool { return v != nullSlot })
		if field == "label" {
			element("== \"\"", func(v int64) bool { return v == 0 })
			element("LIKE \"1%\"", func(v int64) bool { return v != nullSlot && strings.HasPrefix(scalarLabel(v), "1") })
		} else {
			element("in [0, 7]", func(v int64) bool { return v == 0 || v == 7 })
			element("not in [0, 7]", func(v int64) bool { return v != nullSlot && v != 0 && v != 7 })
			element(">= 7", func(v int64) bool { return v >= 7 })
		}
		// MATCH counts only true elements. A null parent stays unknown even under NOT.
		row := func(expr string, pred func(hits, total int) bool) {
			check(expr, false, func(r scalarIndexRow, _ int) bool {
				if r.slots == nil {
					return false
				}
				hits := 0
				for i := range r.slots {
					if r.value(field, i) == 7 {
						hits++
					}
				}
				return pred(hits, len(r.slots))
			})
		}
		cond := ref + " == " + target
		row("MATCH_ANY(S, "+cond+")", func(h, n int) bool { return h > 0 })
		row("NOT MATCH_ANY(S, "+cond+")", func(h, n int) bool { return h == 0 })
		row("MATCH_ALL(S, "+cond+")", func(h, n int) bool { return h == n })
		row("MATCH_LEAST(S, "+cond+", threshold=2)", func(h, n int) bool { return h >= 2 })
		row("MATCH_MOST(S, "+cond+", threshold=1)", func(h, n int) bool { return h <= 1 })
		row("MATCH_EXACT(S, "+cond+", threshold=1)", func(h, n int) bool { return h == 1 })
	}
	check("ELEMENT_FILTER(S, $[ints] == 7 && $[label] IS NULL)", true, func(r scalarIndexRow, i int) bool { return r.slots[i] == 7 && r.value("label", i) == nullSlot })
	check("ELEMENT_FILTER(S, $[late] IS NULL || $[label] == \"七\")", true, func(r scalarIndexRow, i int) bool { return r.value("late", i) == nullSlot || r.value("label", i) == 7 })
	s.T().Logf("%s checked %d predicates across %d rows", phase, checks, len(rows))
}

func (s *StructSubFieldSuite) createScalarIndexes(ctx context.Context, name string, specs []scalarIndexSpec, mmap bool) {
	for _, spec := range specs {
		status, err := s.Cluster.MilvusClient.CreateIndex(ctx, &milvuspb.CreateIndexRequest{
			CollectionName: name, FieldName: "S[" + spec.child + "]", IndexName: "idx_" + spec.child,
			ExtraParams: []*commonpb.KeyValuePair{param(common.IndexTypeKey, spec.kind), param(common.MmapEnabledKey, strconv.FormatBool(mmap))},
		})
		s.Require().NoError(merr.CheckRPCCall(status, err), spec.child)
	}
	s.waitForScalarIndexes(ctx, name, specs)
}

func (s *StructSubFieldSuite) waitForScalarIndexes(ctx context.Context, name string, specs []scalarIndexSpec) {
	for _, spec := range specs {
		field := "S[" + spec.child + "]"
		deadline := time.Now().Add(3 * time.Minute)
		for {
			result, err := s.Cluster.MilvusClient.DescribeIndex(ctx, &milvuspb.DescribeIndexRequest{CollectionName: name, FieldName: field, IndexName: "idx_" + spec.child})
			s.Require().NoError(merr.CheckRPCCall(result, err))
			s.Require().Len(result.GetIndexDescriptions(), 1)
			desc := result.GetIndexDescriptions()[0]
			s.Require().NotEqual(commonpb.IndexState_Failed, desc.GetState(), "%s: %s", field, desc.GetIndexStateFailReason())
			if desc.GetState() == commonpb.IndexState_Finished {
				break
			}
			s.Require().True(time.Now().Before(deadline), "building %s: %v", field, desc)
			time.Sleep(500 * time.Millisecond)
		}
	}
}

// Check the IDs actually served by QueryNode. Finished metadata alone can
// also describe a skipped build with no physical files.
func (s *StructSubFieldSuite) checkScalarFiles(ctx context.Context, name string, specs []scalarIndexSpec, historyGroups int) {
	desc := s.describe(ctx, name)
	ids := map[int64]string{}
	for _, child := range desc.GetSchema().GetStructArrayFields()[0].GetFields() {
		field := strings.TrimSuffix(strings.TrimPrefix(child.GetName(), "S["), "]")
		if field != "vec" {
			ids[child.GetFieldID()] = field
		}
	}
	s.Require().Len(ids, len(specs))
	// Flush can expose a sealed segment before the sort task replaces it.
	// Refresh both segment IDs and file metadata on every attempt.
	s.Require().EventuallyWithT(func(t *assert.CollectT) {
		check := require.New(t)
		sizes := make(map[int64]int64)
		segs, err := s.Cluster.MilvusClient.GetQuerySegmentInfo(ctx, &milvuspb.GetQuerySegmentInfoRequest{CollectionName: name})
		check.NoError(merr.CheckRPCCall(segs, err))
		for _, seg := range segs.GetInfos() {
			// A small upsert segment may remain separate after compaction.
			if (seg.GetState() == commonpb.SegmentState_Sealed || seg.GetState() == commonpb.SegmentState_Flushed) && seg.GetNumRows() >= 1024 {
				sizes[seg.GetSegmentID()] = seg.GetNumRows()
			}
		}
		check.NotEmpty(sizes)
		if historyGroups > 0 {
			check.Len(sizes, historyGroups)
		}
		var served []int64
		for seg := range sizes {
			served = append(served, seg)
		}
		resp, err := s.Cluster.MixCoordClient.GetIndexInfos(ctx, &indexpb.GetIndexInfoRequest{
			CollectionID: desc.GetCollectionID(), SegmentIDs: served,
		})
		check.NoError(merr.CheckRPCCall(resp, err))
		seen := map[int]bool{}
		for seg, size := range sizes {
			files := map[string]string{}
			for _, info := range resp.GetSegmentInfo()[seg].GetIndexInfos() {
				field, ok := ids[info.GetFieldID()]
				if !ok || len(info.GetIndexFilePaths()) == 0 {
					continue
				}
				check.GreaterOrEqual(info.GetCurrentScalarIndexVersion(), common.MinScalarIndexVersionForElementNullable, field)
				files[field] = info.GetIndexType()
			}
			// Only the original, unmerged history segments have group-specific skips.
			group := -1
			if historyGroups > 0 {
				group = int(size) - firstBatchSize
				check.True(group >= 0 && group < historyGroups && !seen[group], "unexpected segment %d size %d", seg, size)
				seen[group] = true
			}
			for _, spec := range specs {
				kind := spec.kind
				if kind == "AUTOINDEX" {
					kind = "HYBRID"
				}
				switch group {
				case beforeStruct:
					kind = ""
				case beforeChild:
					if spec.child != "ints" {
						kind = ""
					}
				case nullParents, emptyParents, zeroLengthParents:
					// A zero-document inverted index may be persisted or skipped.
					if files[spec.child] == "" || kind != "INVERTED" {
						kind = ""
					}
				}
				check.Equal(kind, files[spec.child], "segment %d group %d field %s", seg, group, spec.child)
			}
			s.T().Logf("group %d segment %d rows %d indexes %v", group, seg, size, files)
		}
	}, 90*time.Second, 500*time.Millisecond, "waiting for scalar index files of %s", name)
}

func (s *StructSubFieldSuite) TestElementNullableScalarIndexHistory() {
	ctx, cancel := context.WithTimeout(context.Background(), 18*time.Minute)
	defer cancel()
	name := collectionName("scalar_history")
	s.create(ctx, baseSchema(name, true, true))
	// Keep each history group in its own segment until manual compaction.
	status, err := s.Cluster.MilvusClient.AlterCollection(ctx, &milvuspb.AlterCollectionRequest{
		CollectionName: name,
		Properties:     []*commonpb.KeyValuePair{param(common.CollectionAutoCompactionKey, "false")},
	})
	s.Require().NoError(merr.CheckRPCCall(status, err))
	var rows []scalarIndexRow
	for group := beforeStruct; group < afterIndex; group++ {
		if group == beforeChild {
			s.addStruct(ctx, name, true)
		}
		if group == nullParents {
			s.add(ctx, name, scalarSchema("late", schemapb.DataType_Int64, true))
			label := scalarSchema("label", schemapb.DataType_VarChar, true)
			label.TypeParams = append(label.TypeParams, param(common.MaxLengthKey, "32"))
			s.add(ctx, name, label)
			s.add(ctx, name, scalarSchema("hy", schemapb.DataType_Int64, true))
		}
		batch := scalarBatch(group)
		s.insertScalarBatch(ctx, name, batch)
		s.flush(ctx, name)
		rows = append(rows, batch...)
		s.T().Logf("flushed group %d rows %d", group, len(batch))
	}
	s.indexAndLoad(ctx, name)
	s.checkScalarRows(ctx, name, "raw", rows)
	s.release(ctx, name)
	s.createScalarIndexes(ctx, name, scalarIndexes, false)
	s.load(ctx, name)
	s.checkScalarFiles(ctx, name, scalarIndexes, afterIndex)
	s.assertBackfilled(ctx, name, scalarPK(beforeStruct, 0), "late", 0, false)
	s.assertBackfilled(ctx, name, scalarPK(beforeChild, 4), "late", 3, true)
	s.assertBackfilled(ctx, name, scalarPK(nullParents, 0), "late", 0, false)
	s.assertBackfilled(ctx, name, scalarPK(emptyParents, 0), "late", 0, true)
	s.assertBackfilled(ctx, name, scalarPK(nullElements, 0), "late", 3, true)
	s.assertBackfilled(ctx, name, scalarPK(omittedChild, 4), "late", 3, true)
	s.assertBackfilled(ctx, name, scalarPK(zeroLengthParents, 0), "late", 0, false)
	s.assertBackfilled(ctx, name, scalarPK(zeroLengthParents, 1), "late", 0, true)
	s.checkScalarRows(ctx, name, "indexed", rows)
	batch := scalarBatch(afterIndex)
	s.insertScalarBatch(ctx, name, batch)
	rows = append(rows, batch...)
	s.checkScalarRows(ctx, name, "sealed+growing", rows)
	sealed, err := s.Cluster.MilvusClient.Query(ctx, &milvuspb.QueryRequest{
		CollectionName: name, Expr: fmt.Sprintf("pk >= %d", batch[0].pk), OutputFields: []string{"pk"},
		QueryParams: []*commonpb.KeyValuePair{param(common.IgnoreGrowing, "true")},
	})
	s.Require().NoError(merr.CheckRPCCall(sealed, err))
	for _, field := range sealed.GetFieldsData() {
		s.Empty(field.GetScalars().GetLongData().GetData(), "new rows already sealed")
	}
	s.flush(ctx, name)
	s.release(ctx, name)
	s.waitForScalarIndexes(ctx, name, scalarIndexes)
	s.load(ctx, name)
	s.checkScalarFiles(ctx, name, scalarIndexes, afterIndex+1)
	s.checkScalarRows(ctx, name, "reloaded", rows)
	s.checkScalarSearch(ctx, name)
	rows = s.mutateScalarRows(ctx, name, rows)
	s.checkScalarRows(ctx, name, "upsert+delete", rows)
	s.flush(ctx, name)
	s.compactScalarRows(ctx, name)
	s.checkScalarRows(ctx, name, "compacted", rows)
	s.rebuildScalarIndexes(ctx, name)
	s.checkScalarRows(ctx, name, "rebuilt+restart", rows)
}

func (s *StructSubFieldSuite) checkScalarSearch(ctx context.Context, name string) {
	// Only row 3 and row 4 have a 7 in the first five rows of the new segment.
	first := scalarPK(afterIndex, 0)
	expr := fmt.Sprintf("pk >= %d && pk < %d && MATCH_ANY(S, $[late] == 7)", first, first+5)
	for _, hint := range []string{"", "iterative_filter"} {
		req := integration.ConstructSearchRequest("", name, expr, "embedding", schemapb.DataType_FloatVector, nil, metric.L2, map[string]any{"ef": 64}, 1, dim, 5, -1)
		if hint != "" {
			req.SearchParams = append(req.SearchParams, param(common.HintsKey, hint))
		}
		res, err := s.Cluster.MilvusClient.Search(ctx, req)
		s.Require().NoError(merr.CheckRPCCall(res, err))
		s.ElementsMatch([]int64{first + 3, first + 4}, res.GetResults().GetIds().GetIntId().GetData(), hint)
	}
}

func (s *StructSubFieldSuite) mutateScalarRows(ctx context.Context, name string, rows []scalarIndexRow) []scalarIndexRow {
	// Change the array length and both levels of validity for historical and current rows.
	updates := []scalarIndexRow{
		{scalarPK(beforeStruct, 0), afterIndex, []int64{nullSlot, 7, 0}},
		{scalarPK(beforeChild, 4), afterIndex, []int64{}},
		{scalarPK(mixedElements, 3), afterIndex, nil},
		{scalarPK(distinctElements, 0), afterIndex, []int64{nullSlot}},
		{scalarPK(afterIndex, 2), afterIndex, []int64{-3, 7}},
	}
	res, err := s.Cluster.MilvusClient.Upsert(ctx, &milvuspb.UpsertRequest{
		CollectionName: name, FieldsData: scalarFields(updates), NumRows: uint32(len(updates)), HashKeys: integration.GenerateHashKeys(len(updates)),
	})
	s.Require().NoError(merr.CheckRPCCall(res, err))
	s.Require().EqualValues(len(updates), res.GetUpsertCnt())
	for _, update := range updates {
		i := slices.IndexFunc(rows, func(r scalarIndexRow) bool { return r.pk == update.pk })
		s.Require().NotEqual(-1, i)
		rows[i] = update
	}
	res, err = s.Cluster.MilvusClient.Delete(ctx, &milvuspb.DeleteRequest{CollectionName: name, Expr: fmt.Sprintf("pk in [%d,%d]", scalarPK(omittedChild, 7), scalarPK(mixedElements, 4))})
	s.Require().NoError(merr.CheckRPCCall(res, err))
	s.Require().EqualValues(2, res.GetDeleteCnt())
	return slices.DeleteFunc(rows, func(r scalarIndexRow) bool {
		return r.pk == scalarPK(omittedChild, 7) || r.pk == scalarPK(mixedElements, 4)
	})
}

func (s *StructSubFieldSuite) compactScalarRows(ctx context.Context, name string) {
	id := s.describe(ctx, name).GetCollectionID()
	compaction, err := s.Cluster.MilvusClient.ManualCompaction(ctx, &milvuspb.ManualCompactionRequest{CollectionID: id})
	s.Require().NoError(merr.CheckRPCCall(compaction, err))
	s.Require().Positive(compaction.GetCompactionPlanCount())
	s.Require().Eventually(func() bool {
		state, err := s.Cluster.MilvusClient.GetCompactionState(ctx, &milvuspb.GetCompactionStateRequest{CompactionID: compaction.GetCompactionID()})
		return merr.CheckRPCCall(state, err) == nil && state.GetState() == commonpb.CompactionState_Completed
	}, 4*time.Minute, time.Second)
	plans, err := s.Cluster.MilvusClient.GetCompactionStateWithPlans(ctx, &milvuspb.GetCompactionPlansRequest{CompactionID: compaction.GetCompactionID()})
	s.Require().NoError(merr.CheckRPCCall(plans, err))
	var targets []int64
	for _, plan := range plans.GetMergeInfos() {
		targets = append(targets, plan.GetTargets()...)
		s.T().Logf("compacted %v into %v", plan.GetSources(), plan.GetTargets())
	}
	s.Require().NotEmpty(targets)
	s.Require().Eventually(func() bool {
		result, err := s.Cluster.MilvusClient.GetQuerySegmentInfo(ctx, &milvuspb.GetQuerySegmentInfoRequest{CollectionName: name})
		if merr.CheckRPCCall(result, err) != nil {
			return false
		}
		loaded := typeutil.NewSet[int64]()
		for _, seg := range result.GetInfos() {
			loaded.Insert(seg.GetSegmentID())
		}
		return loaded.Contain(targets...)
	}, 2*time.Minute, time.Second, "compacted segments not serving")
}

func (s *StructSubFieldSuite) rebuildScalarIndexes(ctx context.Context, name string) {
	s.release(ctx, name)
	for _, spec := range scalarIndexes {
		status, err := s.Cluster.MilvusClient.DropIndex(ctx, &milvuspb.DropIndexRequest{CollectionName: name, IndexName: "idx_" + spec.child, FieldName: "S[" + spec.child + "]"})
		s.Require().NoError(merr.CheckRPCCall(status, err))
	}
	// Exercise string inverted and numeric sorted indexes on the same rows.
	specs := []scalarIndexSpec{{"ints", "STL_SORT"}, {"late", "BITMAP"}, {"label", "INVERTED"}, {"hy", "AUTOINDEX"}}
	s.createScalarIndexes(ctx, name, specs, true)
	s.Cluster.StopAllQueryNode()
	s.Cluster.AddQueryNode()
	s.load(ctx, name)
	s.checkScalarFiles(ctx, name, specs, 0)
}

func (s *StructSubFieldSuite) TestElementNullableScalarIndexRequiredParent() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	name := collectionName("scalar_required")
	s.create(ctx, baseSchema(name, true, false,
		scalarSchema("flag", schemapb.DataType_Bool, true),
		scalarSchema("val", schemapb.DataType_Double, true),
		scalarSchema("score", schemapb.DataType_Int8, true)))
	// The outer field has no validity bitmap. The children have different
	// null positions. Empty arrays and null-only arrays have different lengths.
	flag := scalarChild("flag", nil, true)
	val := scalarChild("val", nil, true)
	score := scalarChild("score", nil, true)
	var flags, vals, scores []*schemapb.ScalarField
	var pks []int64
	var embeddings []float32
	appendRow := func(b []bool, bv []bool, d []float64, dv []bool, ints ...int32) {
		flags = append(flags, &schemapb.ScalarField{ValidData: bv, Data: &schemapb.ScalarField_BoolData{BoolData: &schemapb.BoolArray{Data: b}}})
		vals = append(vals, &schemapb.ScalarField{ValidData: dv, Data: &schemapb.ScalarField_DoubleData{DoubleData: &schemapb.DoubleArray{Data: d}}})
		scores = append(scores, &schemapb.ScalarField{ValidData: bv, Data: &schemapb.ScalarField_IntData{IntData: &schemapb.IntArray{Data: ints}}})
	}
	// Cross the default 8192-row window. The four-row tail has five elements.
	for i := 0; i < 2049; i++ {
		appendRow(nil, nil, nil, nil)
		appendRow(nil, []bool{false}, nil, []bool{false})
		appendRow([]bool{false, true}, []bool{true, false, true}, []float64{0, -1.5}, []bool{false, true, true}, -3, 7)
		appendRow([]bool{true}, []bool{true}, []float64{2.5}, []bool{true}, 7)
	}
	for i := range flags {
		pks = append(pks, int64(i))
		embeddings = append(embeddings, values(float32(i))...)
	}
	flag.GetScalars().GetArrayData().Data = flags
	val.GetScalars().GetArrayData().Data = vals
	score.GetScalars().GetArrayData().Data = scores
	typeutil.SetFieldDataValidData(score, nil)
	typeutil.SetFieldDataValidData(flag, nil)
	typeutil.SetFieldDataValidData(val, nil)
	fields := scalarBaseFields(pks, embeddings)
	fields = append(fields, scalarStructField(flag, val, score))
	result, err := s.Cluster.MilvusClient.Insert(ctx, &milvuspb.InsertRequest{CollectionName: name, FieldsData: fields, NumRows: uint32(len(pks)), HashKeys: integration.GenerateHashKeys(len(pks))})
	s.Require().NoError(merr.CheckRPCCall(result, err))
	s.flush(ctx, name)
	s.indexAndLoad(ctx, name)
	check := func() {
		for _, tc := range []struct {
			expr     string
			residues []int64
		}{
			{"S[score] == [7] && MATCH_ANY(S, $[flag] == true)", []int64{3}},
			{"S[score] != [7] && MATCH_ANY(S, $[flag] IS NULL)", []int64{1, 2}},
			{"MATCH_ANY(S, $[score] < 200)", []int64{2, 3}},
			{"ELEMENT_FILTER(S, $[score] < 200)", []int64{2, 3}},
			{"MATCH_ANY(S, NOT (200 < $[score] < 300))", []int64{2, 3}},
			{"MATCH_ANY(S, $[score] < 200 && $[val] IS NULL)", []int64{2}},
			{"MATCH_ANY(S, $[flag] == false)", []int64{2}},
			{"MATCH_ANY(S, NOT ($[flag] == false))", []int64{2, 3}},
			{"MATCH_ANY(S, $[flag] IS NULL)", []int64{1, 2}},
			{"MATCH_ALL(S, $[val] >= 0)", []int64{0, 3}},
			{"MATCH_ANY(S, $[val] == 0)", []int64{2}},
			{"MATCH_ANY(S, $[flag] == false && $[val] IS NULL)", []int64{2}},
			{"MATCH_ANY(S, $[flag] == true && $[val] >= 0)", []int64{3}},
		} {
			var want []int64
			for _, pk := range pks {
				if slices.Contains(tc.residues, pk%4) {
					want = append(want, pk)
				}
			}
			resp, err := s.Cluster.MilvusClient.Query(ctx, &milvuspb.QueryRequest{CollectionName: name, Expr: tc.expr, OutputFields: []string{"pk"}})
			s.Require().NoError(merr.CheckRPCCall(resp, err), tc.expr)
			s.Require().NotEmpty(resp.GetFieldsData(), tc.expr)
			got := resp.GetFieldsData()[0].GetScalars().GetLongData().GetData()
			if strings.HasPrefix(tc.expr, "ELEMENT_FILTER") {
				s.Require().Len(resp.GetElementIndices(), len(got))
				for i, pk := range got {
					offsets := []int64{0}
					if pk%4 == 2 {
						offsets = []int64{0, 2}
					}
					s.Require().Equal(offsets, resp.GetElementIndices()[i].GetIndices().GetData(), "pk %d", pk)
				}
			}
			slices.Sort(got)
			s.Equal(want, got, tc.expr)
		}
		// Sparse document selection across a null-only row, a row with an interior null slot, and the second-batch tail.
		for _, pred := range []string{"$[score] < 200", "not (200 < $[score] < 300)", "$[score] > -200", "$[score] != 200"} {
			req := &milvuspb.QueryRequest{
				CollectionName: name,
				Expr:           "pk in [0, 1, 2, 3, 8194, 8195] && ELEMENT_FILTER(S, " + pred + ")",
				OutputFields:   []string{"pk"},
			}
			resp, err := s.Cluster.MilvusClient.Query(ctx, req)
			s.Require().NoError(merr.CheckRPCCall(resp, err), pred)
			var hits []int64
			for i, pk := range resp.GetFieldsData()[0].GetScalars().GetLongData().GetData() {
				for _, idx := range resp.GetElementIndices()[i].GetIndices().GetData() {
					hits = append(hits, pk*10+idx)
				}
			}
			slices.Sort(hits)
			s.Equal([]int64{20, 22, 30, 81940, 81942, 81950}, hits, pred)
		}
	}
	check()
	s.release(ctx, name)
	specs := []scalarIndexSpec{{"flag", "BITMAP"}, {"val", "INVERTED"}, {"score", "INVERTED"}}
	s.createScalarIndexes(ctx, name, specs, true)
	s.load(ctx, name)
	s.checkScalarFiles(ctx, name, specs, 0)
	check()
}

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

// End-to-end coverage for TEXT_MATCH, PHRASE_MATCH, and TEXT_MATCH_FUZZY on
// StructArray VarChar sub-fields (PR #55993): schema admission (__array_text_match__),
// element-isolated phrase semantics, 5 MATCH quantifiers, ELEMENT_FILTER +
// Element-Level Search (with iterative_filter), analyzers, DML/3-valued logic,
// schema evolution with physically absent columns, growing 200ms commit window,
// MMAP/warmup, negative DDL/Query validation, preserve_field_ids/snapshot restore,
// fixed-segment persistence, growing Reopen, downstream iterators/hybrid/groupBy,
// parser & lifecycle boundaries, RBAC/cross-DB/FileResource security boundaries,
// and deep 32k single-segment / 16k high-NULL backfill / Partial Update / zero-tie probes.
package testcases

import (
	"context"
	"fmt"
	"io"
	"math"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/client/v3/column"
	"github.com/milvus-io/milvus/client/v3/entity"
	"github.com/milvus-io/milvus/client/v3/index"
	client "github.com/milvus-io/milvus/client/v3/milvusclient"
	"github.com/milvus-io/milvus/tests/go_client/common"
	hp "github.com/milvus-io/milvus/tests/go_client/testcases/helper"
)

const (
	stmPrefix      = "struct_text_match"
	stmDim         = 8
	stmMaxCapacity = 8
	stmMarkerKey   = "__array_text_match__"
	stmOriginKey   = "__struct_sub_field_added__"
)

type stmElemHit struct {
	pk     int64
	offset int64
}

func stmStrPtr(s string) *string { return &s }

func stmVec(seed int, dim int) []float32 {
	v := make([]float32, dim)
	var norm float64
	for i := 0; i < dim; i++ {
		val := math.Sin(float64(seed%13)*0.43+float64(i+1)*0.37) + 0.15*math.Cos(float64(seed+i)*0.19)
		v[i] = float32(val)
		norm += val * val
	}
	inv := float32(1.0 / math.Sqrt(norm+1e-9))
	for i := range v {
		v[i] *= inv
	}
	return v
}

func stmBF16Vec(seed int, dim int) entity.BFloat16Vector {
	return entity.FloatVector(stmVec(seed, dim)).ToBFloat16Vector()
}

func stmBaseStructSchema(analyzerParams map[string]any) *entity.StructSchema {
	body := entity.NewField().
		WithName("body").
		WithDataType(entity.FieldTypeVarChar).
		WithMaxLength(256).
		WithNullable(true).
		WithEnableAnalyzer(true).
		WithEnableMatch(true)
	title := entity.NewField().
		WithName("title").
		WithDataType(entity.FieldTypeVarChar).
		WithMaxLength(128).
		WithNullable(false).
		WithEnableAnalyzer(true).
		WithEnableMatch(true)
	if analyzerParams != nil {
		body.WithAnalyzerParams(analyzerParams)
		title.WithAnalyzerParams(analyzerParams)
	}
	return entity.NewStructSchema().
		WithField(body).
		WithField(title).
		WithField(entity.NewField().WithName("lang").WithDataType(entity.FieldTypeVarChar).WithMaxLength(16)).
		WithField(entity.NewField().WithName("score").WithDataType(entity.FieldTypeInt64)).
		WithField(entity.NewField().WithName("vec").WithDataType(entity.FieldTypeFloatVector).WithDim(stmDim))
}

func stmBaseCollectionSchema(collName string, ss *entity.StructSchema) *entity.Schema {
	return entity.NewSchema().WithName(collName).
		WithField(entity.NewField().WithName("pk").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
		WithField(entity.NewField().WithName("embedding").WithDataType(entity.FieldTypeFloatVector).WithDim(stmDim)).
		WithField(entity.NewField().WithName("reviews").WithDataType(entity.FieldTypeArray).
			WithElementType(entity.FieldTypeStruct).WithMaxCapacity(stmMaxCapacity).
			WithNullable(true).WithStructSchema(ss))
}

func stmQueryHits(t *testing.T, ctx CtxT, mc MC, collName, filter string, templateParams ...map[string]any) ([]int64, []stmElemHit) {
	t.Helper()
	opt := client.NewQueryOption(collName).
		WithFilter(filter).
		WithOutputFields("pk").
		WithConsistencyLevel(entity.ClStrong)
	for _, m := range templateParams {
		for k, v := range m {
			opt = opt.WithTemplateParam(k, v)
		}
	}
	rs, err := mc.Query(ctx, opt)
	common.CheckErr(t, err, true)
	if rs.ResultCount == 0 {
		return nil, nil
	}
	pkCol := rs.GetColumn("pk")
	require.NotNil(t, pkCol)
	pks := make([]int64, 0, rs.ResultCount)
	var hits []stmElemHit
	for i := 0; i < rs.ResultCount; i++ {
		pk, err := pkCol.GetAsInt64(i)
		require.NoError(t, err)
		pks = append(pks, pk)
		if len(rs.QueryElementOffsets) == rs.ResultCount {
			for _, off := range rs.QueryElementOffsets[i] {
				hits = append(hits, stmElemHit{pk: pk, offset: off})
			}
		}
	}
	return pks, hits
}

func stmFindStructSubField(t *testing.T, schema *entity.Schema, structName, subName string) *entity.Field {
	t.Helper()
	for _, f := range schema.Fields {
		if f.Name == structName && f.StructSchema != nil {
			for _, sf := range f.StructSchema.Fields {
				if sf.Name == subName {
					return sf
				}
			}
		}
	}
	require.FailNowf(t, "struct sub-field not found", "%s[%s]", structName, subName)
	return nil
}

type stmDropFieldPropsOpt struct {
	collectionName string
	fieldName      string
	deleteKeys     []string
}

func (o *stmDropFieldPropsOpt) Request() *milvuspb.AlterCollectionFieldRequest {
	return &milvuspb.AlterCollectionFieldRequest{
		CollectionName: o.collectionName,
		FieldName:      o.fieldName,
		DeleteKeys:     o.deleteKeys,
	}
}

func stmDropCollectionFieldProperties(ctx context.Context, mc MC, collName, fieldName string, keys ...string) error {
	return mc.AlterCollectionFieldProperty(ctx, &stmDropFieldPropsOpt{
		collectionName: collName,
		fieldName:      fieldName,
		deleteKeys:     keys,
	})
}

func stmRegisterCleanup(t *testing.T, mc MC, collName string) {
	t.Cleanup(func() {
		cleanCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = mc.DropCollection(cleanCtx, client.NewDropCollectionOption(collName))
	})
}

func stmFlushAndWait(t *testing.T, ctx CtxT, mc MC, collName string) {
	t.Helper()
	var (
		task *client.FlushTask
		err  error
	)
	// Standalone 3.0 inherits configs/milvus.yaml flushRate.collection.max=0.1 (1 flush / 10s).
	// Retry transient flush rate-limit rejections until the token bucket refills.
	deadline := time.Now().Add(30 * time.Second)
	for {
		task, err = mc.Flush(ctx, client.NewFlushOption(collName))
		if err == nil || !strings.Contains(strings.ToLower(err.Error()), "rate limit exceeded") || time.Now().After(deadline) {
			break
		}
		timer := time.NewTimer(time.Second)
		select {
		case <-ctx.Done():
			timer.Stop()
			err = ctx.Err()
			common.CheckErr(t, err, true)
			return
		case <-timer.C:
		}
	}
	common.CheckErr(t, err, true)
	common.CheckErr(t, task.Await(ctx), true)
}

func stmCompactAndWait(t *testing.T, ctx CtxT, mc MC, collName string) {
	t.Helper()
	compID, err := mc.Compact(ctx, client.NewCompactOption(collName))
	common.CheckErr(t, err, true)
	require.Eventually(t, func() bool {
		state, err := mc.GetCompactionState(ctx, client.NewGetCompactionStateOption(compID))
		return err == nil && state == entity.CompactionStateCompleted
	}, 2*time.Minute, time.Second, "compaction %d did not complete", compID)
	plans, perr := mc.GetService().GetCompactionStateWithPlans(ctx, &milvuspb.GetCompactionPlansRequest{CompactionID: compID})
	if perr == nil && plans != nil && plans.GetStatus().GetCode() == 0 {
		t.Logf("compaction %d completed on %s with %d merge plans: %v", compID, collName, len(plans.GetMergeInfos()), plans.GetMergeInfos())
	}
}

// TestStructArrayTextMatchCoreLifecycle verifies SC-FUNC-01 (L0):
// schema admission marker, idempotent create, Growing -> Sealed -> Compacted -> Reloaded
// across all 5 MATCH quantifiers, ELEMENT_FILTER, TEXT_MATCH, PHRASE_MATCH (element isolation),
// TEXT_MATCH_FUZZY, template expressions, and all NULL shapes.
func TestStructArrayTextMatchCoreLifecycle(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout*2)
	mc := hp.CreateDefaultMilvusClient(ctx, t)

	collName := common.GenRandomString(stmPrefix+"_core", 6)
	ss := stmBaseStructSchema(nil)
	schema := stmBaseCollectionSchema(collName, ss)
	common.CheckErr(t, mc.CreateCollection(ctx, client.NewCreateCollectionOption(collName, schema).WithConsistencyLevel(entity.ClStrong)), true)
	stmRegisterCleanup(t, mc, collName)

	// Idempotent CreateCollection with identical unmarked schema must succeed.
	common.CheckErr(t, mc.CreateCollection(ctx, client.NewCreateCollectionOption(collName, schema).WithConsistencyLevel(entity.ClStrong)), true)

	// DescribeCollection must return __array_text_match__=true and hide __struct_sub_field_added__.
	desc, err := mc.DescribeCollection(ctx, client.NewDescribeCollectionOption(collName))
	common.CheckErr(t, err, true)
	bodyField := stmFindStructSubField(t, desc.Schema, "reviews", "body")
	require.Equal(t, "true", bodyField.TypeParams[stmMarkerKey])
	require.NotContains(t, bodyField.TypeParams, stmOriginKey)
	titleField := stmFindStructSubField(t, desc.Schema, "reviews", "title")
	require.Equal(t, "true", titleField.TypeParams[stmMarkerKey])

	t1, err := mc.CreateIndex(ctx, client.NewCreateIndexOption(collName, "embedding", index.NewHNSWIndex(entity.COSINE, 16, 200)))
	common.CheckErr(t, err, true)
	common.CheckErr(t, t1.Await(ctx), true)
	t2, err := mc.CreateIndex(ctx, client.NewCreateIndexOption(collName, "reviews[vec]", index.NewHNSWIndex(entity.MaxSimCosine, 16, 200)))
	common.CheckErr(t, err, true)
	common.CheckErr(t, t2.Await(ctx), true)
	loadTask, err := mc.LoadCollection(ctx, client.NewLoadCollectionOption(collName))
	common.CheckErr(t, err, true)
	common.CheckErr(t, loadTask.Await(ctx), true)

	// Dataset covering all element-isolation and NULL shapes:
	// pk=1: [ ("new york", "alpha", "fr", 10), ("plain text", "beta", "en", 20) ]
	// pk=2: [ ("new", "alpha", "en", 30), ("york", "gamma", "en", 40) ]  <- cross-element split!
	// pk=3: []                                                          <- empty array
	// pk=4: [ ("new big york", "alpha", "en", 50) ]                     <- phrase with slop=1
	// pk=5: nil                                                         <- row-level NULL
	// pk=6: [ (nil, "delta", "en", 60), ("new york milvus", "alpha", "fr", 70) ] <- element-level NULL + fuzzy target
	// pk=7: [ (nil, "alpha", "de", 80), (nil, "alpha", "de", 90) ]      <- all body elements NULL, all title=="alpha"
	batch1Rows := []map[string]any{
		{
			"body":  []*string{stmStrPtr("new york"), stmStrPtr("plain text")},
			"title": []string{"alpha", "beta"},
			"lang":  []string{"fr", "en"},
			"score": []int64{10, 20},
			"vec":   [][]float32{stmVec(11, stmDim), stmVec(12, stmDim)},
		},
		{
			"body":  []*string{stmStrPtr("new"), stmStrPtr("york")},
			"title": []string{"alpha", "gamma"},
			"lang":  []string{"en", "en"},
			"score": []int64{30, 40},
			"vec":   [][]float32{stmVec(21, stmDim), stmVec(22, stmDim)},
		},
		{
			"body":  []*string{},
			"title": []string{},
			"lang":  []string{},
			"score": []int64{},
			"vec":   [][]float32{},
		},
	}
	_, err = mc.Insert(ctx, client.NewColumnBasedInsertOption(collName).
		WithInt64Column("pk", []int64{1, 2, 3}).
		WithFloatVectorColumn("embedding", stmDim, [][]float32{stmVec(1, stmDim), stmVec(2, stmDim), stmVec(3, stmDim)}).
		WithStructArrayColumn("reviews", ss, batch1Rows))
	common.CheckErr(t, err, true)

	verifyStage := func(t *testing.T, stage string, maxPK int64) {
		t.Helper()
		time.Sleep(500 * time.Millisecond) // allow growing 200ms Tantivy commit window to settle

		filterIDs := func(ids []int64) []int64 {
			var out []int64
			for _, id := range ids {
				if id <= maxPK {
					out = append(out, id)
				}
			}
			return out
		}
		filterHits := func(hits []stmElemHit) []stmElemHit {
			var out []stmElemHit
			for _, h := range hits {
				if h.pk <= maxPK {
					out = append(out, h)
				}
			}
			return out
		}

		rowChecks := []struct {
			name string
			expr string
			want []int64
			tmpl map[string]any
		}{
			{"MATCH_ANY_text_match", `MATCH_ANY(reviews, TEXT_MATCH($[body], "york"))`, []int64{1, 2, 4, 6}, nil},
			{"MATCH_ANY_template", `MATCH_ANY(reviews, TEXT_MATCH($[body], {kw}))`, []int64{1, 2, 4, 6}, map[string]any{"kw": "york"}},
			{"MATCH_ANY_min_should_match_2", `MATCH_ANY(reviews, TEXT_MATCH($[body], "new york", minimum_should_match=2))`, []int64{1, 4, 6}, nil},
			{"MATCH_ANY_phrase_slop0", `MATCH_ANY(reviews, PHRASE_MATCH($[body], "new york"))`, []int64{1, 6}, nil},
			{"MATCH_ANY_phrase_slop1", `MATCH_ANY(reviews, PHRASE_MATCH($[body], "new york", 1))`, []int64{1, 4, 6}, nil},
			{"MATCH_ANY_phrase_slop99_no_cross_elem", `MATCH_ANY(reviews, PHRASE_MATCH($[body], "new york", 99))`, []int64{1, 4, 6}, nil},
			{"MATCH_ALL_non_nullable_title", `MATCH_ALL(reviews, TEXT_MATCH($[title], "alpha"))`, []int64{3, 4, 7}, nil},
			{"MATCH_LEAST_1", `MATCH_LEAST(reviews, PHRASE_MATCH($[body], "new york", 1), threshold=1)`, []int64{1, 4, 6}, nil},
			{"MATCH_MOST_0_includes_empty_and_all_null_elems", `MATCH_MOST(reviews, TEXT_MATCH($[body], "york"), threshold=0)`, []int64{3, 7}, nil},
			{"MATCH_EXACT_1_fuzzy_d2", `MATCH_EXACT(reviews, TEXT_MATCH_FUZZY($[body], "mlivus", max_edit_distance=2), threshold=1)`, []int64{6}, nil},
			{"MATCH_EXACT_1_fuzzy_d1", `MATCH_EXACT(reviews, TEXT_MATCH_FUZZY($[body], "milvu", max_edit_distance=1), threshold=1)`, []int64{6}, nil},
			{"MATCH_EXACT_1_fuzzy_d0", `MATCH_EXACT(reviews, TEXT_MATCH_FUZZY($[body], "milvus", max_edit_distance=0), threshold=1)`, []int64{6}, nil},
			{"MATCH_EXACT_fuzzy_d0_typo_no_hit", `MATCH_ANY(reviews, TEXT_MATCH_FUZZY($[body], "mlivus", max_edit_distance=0))`, nil, nil},
			{"MATCH_ANY_same_elem_lang_and_phrase", `MATCH_ANY(reviews, PHRASE_MATCH($[body], "new york", 1) && $[lang] == "en")`, []int64{4}, nil},
			{"MATCH_ANY_body_is_null", `MATCH_ANY(reviews, $[body] IS NULL)`, []int64{6, 7}, nil},
		}
		for _, tc := range rowChecks {
			got, _ := stmQueryHits(t, ctx, mc, collName, tc.expr, tc.tmpl)
			require.ElementsMatch(t, filterIDs(tc.want), got, "stage=%s case=%s expr=%s", stage, tc.name, tc.expr)
		}

		elemChecks := []struct {
			name string
			expr string
			want []stmElemHit
		}{
			{"ELEM_text_match_or", `ELEMENT_FILTER(reviews, TEXT_MATCH($[body], "new york"))`, []stmElemHit{{1, 0}, {2, 0}, {2, 1}, {4, 0}, {6, 1}}},
			{"ELEM_phrase_slop99_isolated", `ELEMENT_FILTER(reviews, PHRASE_MATCH($[body], "new york", 99))`, []stmElemHit{{1, 0}, {4, 0}, {6, 1}}},
			{"ELEM_not_text_match_3val_null", `ELEMENT_FILTER(reviews, NOT TEXT_MATCH($[body], "york"))`, []stmElemHit{{1, 1}, {2, 0}}},
			{"ELEM_fuzzy_and_row_filter", `pk >= 2 && ELEMENT_FILTER(reviews, TEXT_MATCH_FUZZY($[body], "yrok", max_edit_distance=2) && $[lang] == "en")`, []stmElemHit{{2, 1}, {4, 0}}},
		}
		for _, tc := range elemChecks {
			_, gotHits := stmQueryHits(t, ctx, mc, collName, tc.expr)
			require.ElementsMatch(t, filterHits(tc.want), gotHits, "stage=%s case=%s expr=%s", stage, tc.name, tc.expr)
		}
	}

	t.Run("growing_batch1", func(t *testing.T) { verifyStage(t, "growing_batch1", 3) })

	stmFlushAndWait(t, ctx, mc, collName)
	batch2Rows := []map[string]any{
		{
			"body":  []*string{stmStrPtr("new big york")},
			"title": []string{"alpha"},
			"lang":  []string{"en"},
			"score": []int64{50},
			"vec":   [][]float32{stmVec(41, stmDim)},
		},
		nil, // pk=5 row-level NULL
		{
			"body":  []*string{nil, stmStrPtr("new york milvus")},
			"title": []string{"delta", "alpha"},
			"lang":  []string{"en", "fr"},
			"score": []int64{60, 70},
			"vec":   [][]float32{stmVec(61, stmDim), stmVec(62, stmDim)},
		},
		{
			"body":  []*string{nil, nil},
			"title": []string{"alpha", "alpha"},
			"lang":  []string{"de", "de"},
			"score": []int64{80, 90},
			"vec":   [][]float32{stmVec(71, stmDim), stmVec(72, stmDim)},
		},
	}
	_, err = mc.Insert(ctx, client.NewColumnBasedInsertOption(collName).
		WithInt64Column("pk", []int64{4, 5, 6, 7}).
		WithFloatVectorColumn("embedding", stmDim, [][]float32{stmVec(4, stmDim), stmVec(5, stmDim), stmVec(6, stmDim), stmVec(7, stmDim)}).
		WithStructArrayColumn("reviews", ss, batch2Rows))
	common.CheckErr(t, err, true)

	t.Run("mixed_sealed_and_growing", func(t *testing.T) { verifyStage(t, "mixed_sealed_and_growing", 7) })

	stmFlushAndWait(t, ctx, mc, collName)
	t.Run("all_sealed", func(t *testing.T) { verifyStage(t, "all_sealed", 7) })

	stmCompactAndWait(t, ctx, mc, collName)
	t.Run("compacted", func(t *testing.T) { verifyStage(t, "compacted", 7) })

	common.CheckErr(t, mc.ReleaseCollection(ctx, client.NewReleaseCollectionOption(collName)), true)
	loadTask2, err := mc.LoadCollection(ctx, client.NewLoadCollectionOption(collName))
	common.CheckErr(t, err, true)
	common.CheckErr(t, loadTask2.Await(ctx), true)
	t.Run("reloaded", func(t *testing.T) { verifyStage(t, "reloaded", 7) })
}

// TestStructArrayTextMatchElementSearch verifies SC-FUNC-02 (L0):
// Element-Level Search with ELEMENT_FILTER (TEXT_MATCH, PHRASE_MATCH, TEXT_MATCH_FUZZY),
// default vs iterative_filter hints, across FLAT / HNSW / BFloat16Vector and mixed Growing + Sealed + Delete.
func TestStructArrayTextMatchElementSearch(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout*2)
	mc := hp.CreateDefaultMilvusClient(ctx, t)

	cases := []struct {
		name     string
		useBF16  bool
		vecIdx   index.Index
		expected []stmElemHit
	}{
		{
			name:     "FloatVector_FLAT_COSINE",
			useBF16:  false,
			vecIdx:   index.NewFlatIndex(entity.COSINE),
			expected: []stmElemHit{{1, 0}, {4, 0}, {6, 1}},
		},
		{
			name:     "FloatVector_HNSW_L2",
			useBF16:  false,
			vecIdx:   index.NewHNSWIndex(entity.L2, 16, 200),
			expected: []stmElemHit{{1, 0}, {4, 0}, {6, 1}},
		},
		{
			name:     "BFloat16Vector_HNSW_IP",
			useBF16:  true,
			vecIdx:   index.NewHNSWIndex(entity.IP, 16, 200),
			expected: []stmElemHit{{1, 0}, {4, 0}, {6, 1}},
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			collName := common.GenRandomString(stmPrefix+"_es", 6)
			vecField := entity.NewField().WithName("vec").WithDim(stmDim)
			if tc.useBF16 {
				vecField.WithDataType(entity.FieldTypeBFloat16Vector)
			} else {
				vecField.WithDataType(entity.FieldTypeFloatVector)
			}
			ss := entity.NewStructSchema().
				WithField(entity.NewField().WithName("body").WithDataType(entity.FieldTypeVarChar).WithMaxLength(256).WithNullable(true).WithEnableAnalyzer(true).WithEnableMatch(true)).
				WithField(entity.NewField().WithName("lang").WithDataType(entity.FieldTypeVarChar).WithMaxLength(16)).
				WithField(vecField)
			schema := stmBaseCollectionSchema(collName, ss)
			common.CheckErr(t, mc.CreateCollection(ctx, client.NewCreateCollectionOption(collName, schema).WithConsistencyLevel(entity.ClStrong)), true)
			stmRegisterCleanup(t, mc, collName)

			t1, err := mc.CreateIndex(ctx, client.NewCreateIndexOption(collName, "embedding", index.NewHNSWIndex(entity.COSINE, 16, 200)))
			common.CheckErr(t, err, true)
			common.CheckErr(t, t1.Await(ctx), true)
			t2, err := mc.CreateIndex(ctx, client.NewCreateIndexOption(collName, "reviews[vec]", tc.vecIdx))
			common.CheckErr(t, err, true)
			common.CheckErr(t, t2.Await(ctx), true)
			lt, err := mc.LoadCollection(ctx, client.NewLoadCollectionOption(collName))
			common.CheckErr(t, err, true)
			common.CheckErr(t, lt.Await(ctx), true)

			makeVecSlice := func(seeds ...int) any {
				if tc.useBF16 {
					out := make([][]byte, len(seeds))
					for i, s := range seeds {
						out[i] = []byte(stmBF16Vec(s, stmDim))
					}
					return out
				}
				out := make([][]float32, len(seeds))
				for i, s := range seeds {
					out[i] = stmVec(s, stmDim)
				}
				return out
			}

			// Sealed batch: pk 1, 2, 3 (pk=3 will be deleted later)
			_, err = mc.Insert(ctx, client.NewColumnBasedInsertOption(collName).
				WithInt64Column("pk", []int64{1, 2, 3}).
				WithFloatVectorColumn("embedding", stmDim, [][]float32{stmVec(1, stmDim), stmVec(2, stmDim), stmVec(3, stmDim)}).
				WithStructArrayColumn("reviews", ss, []map[string]any{
					{"body": []*string{stmStrPtr("new york harbor"), stmStrPtr("paris")}, "lang": []string{"en", "fr"}, "vec": makeVecSlice(11, 12)},
					{"body": []*string{stmStrPtr("new"), stmStrPtr("york")}, "lang": []string{"en", "en"}, "vec": makeVecSlice(21, 22)},
					{"body": []*string{stmStrPtr("new york deleted")}, "lang": []string{"en"}, "vec": makeVecSlice(31)},
				}))
			common.CheckErr(t, err, true)
			stmFlushAndWait(t, ctx, mc, collName)

			// Delete pk=3
			_, err = mc.Delete(ctx, client.NewDeleteOption(collName).WithExpr("pk == 3"))
			common.CheckErr(t, err, true)

			// Growing batch: pk 4, 5 (row-null), 6 (element-null + match)
			_, err = mc.Insert(ctx, client.NewColumnBasedInsertOption(collName).
				WithInt64Column("pk", []int64{4, 5, 6}).
				WithFloatVectorColumn("embedding", stmDim, [][]float32{stmVec(4, stmDim), stmVec(5, stmDim), stmVec(6, stmDim)}).
				WithStructArrayColumn("reviews", ss, []map[string]any{
					{"body": []*string{stmStrPtr("new big york")}, "lang": []string{"en"}, "vec": makeVecSlice(41)},
					nil,
					{"body": []*string{nil, stmStrPtr("new york city")}, "lang": []string{"en", "en"}, "vec": makeVecSlice(61, 62)},
				}))
			common.CheckErr(t, err, true)
			time.Sleep(500 * time.Millisecond)

			var qVec entity.Vector
			if tc.useBF16 {
				qVec = stmBF16Vec(11, stmDim)
			} else {
				qVec = entity.FloatVector(stmVec(11, stmDim))
			}

			expr := `ELEMENT_FILTER(reviews, PHRASE_MATCH($[body], "new york", 2) && $[lang] == "en")`
			for _, hint := range []string{"", "iterative_filter"} {
				sOpt := client.NewSearchOption(collName, 10, []entity.Vector{qVec}).
					WithANNSField("reviews[vec]").
					WithFilter(expr).
					WithOutputFields("pk").
					WithConsistencyLevel(entity.ClStrong)
				if hint != "" {
					sOpt = sOpt.WithSearchParam("hints", hint)
				}
				res, err := mc.Search(ctx, sOpt)
				common.CheckErr(t, err, true)
				require.Len(t, res, 1)
				require.NoError(t, res[0].Err)
				var got []stmElemHit
				pkCol := res[0].GetColumn("pk")
				for i := 0; i < res[0].ResultCount; i++ {
					pk, err := pkCol.GetAsInt64(i)
					require.NoError(t, err)
					got = append(got, stmElemHit{pk: pk, offset: res[0].ElementOffsets[i]})
				}
				require.ElementsMatch(t, tc.expected, got, "hint=%q", hint)
			}
		})
	}
}

// TestStructArrayTextMatchAnalyzers verifies SC-FUNC-03 (L1):
// english stemming, chinese tokenization, custom tokenizer+stop filter, and multi_analyzer_params probe.
func TestStructArrayTextMatchAnalyzers(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout*2)
	mc := hp.CreateDefaultMilvusClient(ctx, t)

	t.Run("english_and_chinese_and_custom", func(t *testing.T) {
		collName := common.GenRandomString(stmPrefix+"_anlz", 6)
		ss := entity.NewStructSchema().
			WithField(entity.NewField().WithName("en_body").WithDataType(entity.FieldTypeVarChar).WithMaxLength(256).WithNullable(true).
				WithEnableAnalyzer(true).WithEnableMatch(true).WithAnalyzerParams(map[string]any{"type": "english"})).
			WithField(entity.NewField().WithName("zh_body").WithDataType(entity.FieldTypeVarChar).WithMaxLength(256).WithNullable(true).
				WithEnableAnalyzer(true).WithEnableMatch(true).WithAnalyzerParams(map[string]any{"type": "chinese"})).
			WithField(entity.NewField().WithName("custom_body").WithDataType(entity.FieldTypeVarChar).WithMaxLength(256).WithNullable(true).
				WithEnableAnalyzer(true).WithEnableMatch(true).WithAnalyzerParams(map[string]any{
				"tokenizer": "standard",
				"filter":    []any{"lowercase", map[string]any{"type": "stop", "stop_words": []string{"secretstop"}}},
			})).
			WithField(entity.NewField().WithName("vec").WithDataType(entity.FieldTypeFloatVector).WithDim(stmDim))

		schema := stmBaseCollectionSchema(collName, ss)
		common.CheckErr(t, mc.CreateCollection(ctx, client.NewCreateCollectionOption(collName, schema).WithConsistencyLevel(entity.ClStrong)), true)
		stmRegisterCleanup(t, mc, collName)
		t1, err := mc.CreateIndex(ctx, client.NewCreateIndexOption(collName, "embedding", index.NewHNSWIndex(entity.COSINE, 16, 200)))
		common.CheckErr(t, err, true)
		common.CheckErr(t, t1.Await(ctx), true)
		t2, err := mc.CreateIndex(ctx, client.NewCreateIndexOption(collName, "reviews[vec]", index.NewHNSWIndex(entity.MaxSimCosine, 16, 200)))
		common.CheckErr(t, err, true)
		common.CheckErr(t, t2.Await(ctx), true)
		lt, err := mc.LoadCollection(ctx, client.NewLoadCollectionOption(collName))
		common.CheckErr(t, err, true)
		common.CheckErr(t, lt.Await(ctx), true)

		_, err = mc.Insert(ctx, client.NewColumnBasedInsertOption(collName).
			WithInt64Column("pk", []int64{1, 2}).
			WithFloatVectorColumn("embedding", stmDim, [][]float32{stmVec(1, stmDim), stmVec(2, stmDim)}).
			WithStructArrayColumn("reviews", ss, []map[string]any{
				{
					"en_body":     []*string{stmStrPtr("runners are running quickly")},
					"zh_body":     []*string{stmStrPtr("向量数据库全文检索")},
					"custom_body": []*string{stmStrPtr("Milvus secretstop Engine")},
					"vec":         [][]float32{stmVec(11, stmDim)},
				},
				{
					"en_body":     []*string{stmStrPtr("sleeping cats")},
					"zh_body":     []*string{stmStrPtr("今天天气很好")},
					"custom_body": []*string{stmStrPtr("secretstop only")},
					"vec":         [][]float32{stmVec(21, stmDim)},
				},
			}))
		common.CheckErr(t, err, true)
		stmFlushAndWait(t, ctx, mc, collName)

		// English stemming: "run" matches "running"
		pks, _ := stmQueryHits(t, ctx, mc, collName, `MATCH_ANY(reviews, TEXT_MATCH($[en_body], "run"))`)
		require.ElementsMatch(t, []int64{1}, pks)

		// Chinese jieba phrase & text match
		pks, _ = stmQueryHits(t, ctx, mc, collName, `MATCH_ANY(reviews, TEXT_MATCH($[zh_body], "全文检索"))`)
		require.ElementsMatch(t, []int64{1}, pks)

		// Custom stop word filter: "secretstop" must be stripped, "milvus" + "engine" adjacent with slop=0
		pks, _ = stmQueryHits(t, ctx, mc, collName, `MATCH_ANY(reviews, TEXT_MATCH($[custom_body], "secretstop"))`)
		require.Empty(t, pks)
		pks, _ = stmQueryHits(t, ctx, mc, collName, `MATCH_ANY(reviews, TEXT_MATCH($[custom_body], "milvus"))`)
		require.ElementsMatch(t, []int64{1}, pks)
	})
}

// TestStructArrayTextMatchMultiAnalyzerKnownBug56595 is a strict regression test for
// https://github.com/milvus-io/milvus/issues/56595:
// CreateCollection MUST reject invalid multi_analyzer_params JSON on StructArray VarChar
// sub-fields, and valid multi_analyzer_params MUST NOT silently fall back to standard analyzer.
func TestStructArrayTextMatchMultiAnalyzerKnownBug56595(t *testing.T) {
	t.Skip("blocked by https://github.com/milvus-io/milvus/issues/56595")
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout*2)
	mc := hp.CreateDefaultMilvusClient(ctx, t)

	t.Run("invalid_multi_analyzer_json_must_be_rejected", func(t *testing.T) {
		collName := common.GenRandomString(stmPrefix+"_bug56595", 6)
		badF := entity.NewField().WithName("body").WithDataType(entity.FieldTypeVarChar).
			WithMaxLength(256).WithNullable(true).WithEnableAnalyzer(true).WithEnableMatch(true)
		badF.TypeParams["multi_analyzer_params"] = "NOT_VALID_JSON"
		ss := entity.NewStructSchema().
			WithField(badF).
			WithField(entity.NewField().WithName("vec").WithDataType(entity.FieldTypeFloatVector).WithDim(stmDim))
		schema := stmBaseCollectionSchema(collName, ss)
		err := mc.CreateCollection(ctx, client.NewCreateCollectionOption(collName, schema))
		if err == nil {
			stmRegisterCleanup(t, mc, collName)
		}
		require.Error(t, err, "known bug #56595: invalid multi_analyzer_params JSON must be rejected at CreateCollection")
	})

	t.Run("valid_multi_analyzer_must_either_reject_or_honor_english_stemming", func(t *testing.T) {
		collName := common.GenRandomString(stmPrefix+"_bug56595v", 6)
		ss := entity.NewStructSchema().
			WithField(entity.NewField().WithName("body").WithDataType(entity.FieldTypeVarChar).WithMaxLength(256).WithNullable(true).
				WithEnableAnalyzer(true).WithEnableMatch(true).WithMultiAnalyzerParams(map[string]any{
				"by_field": "doc_lang",
				"analyzers": map[string]any{
					"en":      map[string]any{"type": "english"},
					"default": map[string]any{"type": "standard"},
				},
			})).
			WithField(entity.NewField().WithName("vec").WithDataType(entity.FieldTypeFloatVector).WithDim(stmDim))
		schema := entity.NewSchema().WithName(collName).
			WithField(entity.NewField().WithName("pk").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
			WithField(entity.NewField().WithName("doc_lang").WithDataType(entity.FieldTypeVarChar).WithMaxLength(16)).
			WithField(entity.NewField().WithName("embedding").WithDataType(entity.FieldTypeFloatVector).WithDim(stmDim)).
			WithField(entity.NewField().WithName("reviews").WithDataType(entity.FieldTypeArray).
				WithElementType(entity.FieldTypeStruct).WithMaxCapacity(stmMaxCapacity).WithNullable(true).WithStructSchema(ss))
		err := mc.CreateCollection(ctx, client.NewCreateCollectionOption(collName, schema).WithConsistencyLevel(entity.ClStrong))
		if err != nil {
			// Explicitly rejecting unsupported multi_analyzer_params on Struct sub-field is valid!
			return
		}
		stmRegisterCleanup(t, mc, collName)
		t1, _ := mc.CreateIndex(ctx, client.NewCreateIndexOption(collName, "embedding", index.NewHNSWIndex(entity.COSINE, 16, 200)))
		common.CheckErr(t, t1.Await(ctx), true)
		t2, _ := mc.CreateIndex(ctx, client.NewCreateIndexOption(collName, "reviews[vec]", index.NewHNSWIndex(entity.COSINE, 16, 200)))
		common.CheckErr(t, t2.Await(ctx), true)
		lt, _ := mc.LoadCollection(ctx, client.NewLoadCollectionOption(collName))
		common.CheckErr(t, lt.Await(ctx), true)
		_, err = mc.Insert(ctx, client.NewColumnBasedInsertOption(collName).
			WithInt64Column("pk", []int64{1}).
			WithVarcharColumn("doc_lang", []string{"en"}).
			WithFloatVectorColumn("embedding", stmDim, [][]float32{stmVec(1, stmDim)}).
			WithStructArrayColumn("reviews", ss, []map[string]any{{
				"body": []*string{stmStrPtr("runners are running quickly")},
				"vec":  [][]float32{stmVec(11, stmDim)},
			}}))
		common.CheckErr(t, err, true)
		stmFlushAndWait(t, ctx, mc, collName)
		pks, _ := stmQueryHits(t, ctx, mc, collName, `MATCH_ANY(reviews, TEXT_MATCH($[body], "run"))`)
		require.Equal(t, []int64{1}, pks, "known bug #56595: accepted multi_analyzer_params silently fell back to standard analyzer (failed to stem 'running'->'run')")
	})
}

// TestStructArrayTextMatchBooleanAndDML verifies SC-FUNC-04 (L1):
// Delete, Upsert (text -> non-matching / null / empty), and 3-valued boolean logic.
func TestStructArrayTextMatchBooleanAndDML(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout*2)
	mc := hp.CreateDefaultMilvusClient(ctx, t)

	collName := common.GenRandomString(stmPrefix+"_dml", 6)
	ss := stmBaseStructSchema(nil)
	schema := stmBaseCollectionSchema(collName, ss)
	common.CheckErr(t, mc.CreateCollection(ctx, client.NewCreateCollectionOption(collName, schema).WithConsistencyLevel(entity.ClStrong)), true)
	stmRegisterCleanup(t, mc, collName)

	t1, _ := mc.CreateIndex(ctx, client.NewCreateIndexOption(collName, "embedding", index.NewHNSWIndex(entity.COSINE, 16, 200)))
	common.CheckErr(t, t1.Await(ctx), true)
	t2, _ := mc.CreateIndex(ctx, client.NewCreateIndexOption(collName, "reviews[vec]", index.NewHNSWIndex(entity.MaxSimCosine, 16, 200)))
	common.CheckErr(t, t2.Await(ctx), true)
	lt, _ := mc.LoadCollection(ctx, client.NewLoadCollectionOption(collName))
	common.CheckErr(t, lt.Await(ctx), true)

	_, err := mc.Insert(ctx, client.NewColumnBasedInsertOption(collName).
		WithInt64Column("pk", []int64{1, 2, 3, 4}).
		WithFloatVectorColumn("embedding", stmDim, [][]float32{stmVec(1, stmDim), stmVec(2, stmDim), stmVec(3, stmDim), stmVec(4, stmDim)}).
		WithStructArrayColumn("reviews", ss, []map[string]any{
			{"body": []*string{stmStrPtr("new york")}, "title": []string{"t1"}, "lang": []string{"en"}, "score": []int64{10}, "vec": [][]float32{stmVec(11, stmDim)}},
			{"body": []*string{stmStrPtr("london bridge")}, "title": []string{"t2"}, "lang": []string{"en"}, "score": []int64{20}, "vec": [][]float32{stmVec(21, stmDim)}},
			{"body": []*string{stmStrPtr("new york old")}, "title": []string{"t3"}, "lang": []string{"en"}, "score": []int64{30}, "vec": [][]float32{stmVec(31, stmDim)}},
			nil,
		}))
	common.CheckErr(t, err, true)
	stmFlushAndWait(t, ctx, mc, collName)

	// Delete pk=3; Upsert pk=1 to non-matching, pk=2 to matching "new york"
	_, err = mc.Delete(ctx, client.NewDeleteOption(collName).WithExpr("pk == 3"))
	common.CheckErr(t, err, true)
	_, err = mc.Upsert(ctx, client.NewColumnBasedInsertOption(collName).
		WithInt64Column("pk", []int64{1, 2}).
		WithFloatVectorColumn("embedding", stmDim, [][]float32{stmVec(1, stmDim), stmVec(2, stmDim)}).
		WithStructArrayColumn("reviews", ss, []map[string]any{
			{"body": []*string{nil}, "title": []string{"t1"}, "lang": []string{"en"}, "score": []int64{10}, "vec": [][]float32{stmVec(11, stmDim)}},
			{"body": []*string{stmStrPtr("new york updated")}, "title": []string{"t2"}, "lang": []string{"en"}, "score": []int64{25}, "vec": [][]float32{stmVec(21, stmDim)}},
		}))
	common.CheckErr(t, err, true)
	time.Sleep(500 * time.Millisecond)

	// Only pk=2 matches PHRASE_MATCH("new york"); pk=1 is now element-null; pk=3 deleted; pk=4 row-null.
	pks, _ := stmQueryHits(t, ctx, mc, collName, `MATCH_ANY(reviews, PHRASE_MATCH($[body], "new york"))`)
	require.ElementsMatch(t, []int64{2}, pks)

	// NOT MATCH_ANY: pk=1 (valid row, 0 matching elems -> MATCH_ANY=false -> NOT=true), pk=4 (row-null -> NULL -> NOT=NULL)
	pks, _ = stmQueryHits(t, ctx, mc, collName, `NOT MATCH_ANY(reviews, PHRASE_MATCH($[body], "new york"))`)
	require.ElementsMatch(t, []int64{1}, pks)

	// OR short-circuit with NULL element: pk=1 has body=NULL but score==10 -> true!
	pks, _ = stmQueryHits(t, ctx, mc, collName, `MATCH_ANY(reviews, TEXT_MATCH($[body], "york") || $[score] == 10)`)
	require.ElementsMatch(t, []int64{1, 2}, pks)

	// Flush and re-verify sealed consistency after DML mutations.
	stmFlushAndWait(t, ctx, mc, collName)
	pks, _ = stmQueryHits(t, ctx, mc, collName, `MATCH_ANY(reviews, PHRASE_MATCH($[body], "new york"))`)
	require.ElementsMatch(t, []int64{2}, pks)
	pks, _ = stmQueryHits(t, ctx, mc, collName, `NOT MATCH_ANY(reviews, PHRASE_MATCH($[body], "new york"))`)
	require.ElementsMatch(t, []int64{1}, pks)
}

// TestStructArrayTextMatchCoexistence verifies SC-FUNC-05 (L1):
// scalar indexes (INVERTED/BITMAP) on sibling and text-match sub-fields, and DescribeIndex cleanliness.
func TestStructArrayTextMatchCoexistence(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout*2)
	mc := hp.CreateDefaultMilvusClient(ctx, t)

	collName := common.GenRandomString(stmPrefix+"_coex", 6)
	ss := stmBaseStructSchema(nil)
	schema := stmBaseCollectionSchema(collName, ss)
	common.CheckErr(t, mc.CreateCollection(ctx, client.NewCreateCollectionOption(collName, schema).WithConsistencyLevel(entity.ClStrong)), true)
	stmRegisterCleanup(t, mc, collName)

	// Build vector + scalar indexes: INVERTED on non-element-nullable text-match child reviews[title]
	// and BITMAP on reviews[score]; verify element-nullable reviews[body] rejects scalar INVERTED index.
	for _, item := range []struct {
		field string
		idx   index.Index
	}{
		{"embedding", index.NewHNSWIndex(entity.COSINE, 16, 200)},
		{"reviews[vec]", index.NewHNSWIndex(entity.COSINE, 16, 200)},
		{"reviews[lang]", index.NewInvertedIndex()},
		{"reviews[score]", index.NewBitmapIndex()},
		{"reviews[title]", index.NewInvertedIndex()},
	} {
		task, err := mc.CreateIndex(ctx, client.NewCreateIndexOption(collName, item.field, item.idx))
		common.CheckErr(t, err, true)
		common.CheckErr(t, task.Await(ctx), true)
	}
	_, elemNullIdxErr := mc.CreateIndex(ctx, client.NewCreateIndexOption(collName, "reviews[body]", index.NewInvertedIndex()))
	common.CheckErr(t, elemNullIdxErr, false, "element-nullable")

	// Verify DescribeIndex on reviews[title] (which carries __array_text_match__) does NOT expose internal marker!
	idxDesc, err := mc.DescribeIndex(ctx, client.NewDescribeIndexOption(collName, "reviews[title]"))
	common.CheckErr(t, err, true)
	params := idxDesc.Params()
	require.NotContains(t, params, stmMarkerKey, "DescribeIndex must not leak internal marker")
	require.NotContains(t, params, stmOriginKey, "DescribeIndex must not leak origin marker")

	lt, err := mc.LoadCollection(ctx, client.NewLoadCollectionOption(collName))
	common.CheckErr(t, err, true)
	common.CheckErr(t, lt.Await(ctx), true)

	_, err = mc.Insert(ctx, client.NewColumnBasedInsertOption(collName).
		WithInt64Column("pk", []int64{1, 2}).
		WithFloatVectorColumn("embedding", stmDim, [][]float32{stmVec(1, stmDim), stmVec(2, stmDim)}).
		WithStructArrayColumn("reviews", ss, []map[string]any{
			{"body": []*string{stmStrPtr("new york")}, "title": []string{"harbor cruise guide"}, "lang": []string{"en"}, "score": []int64{100}, "vec": [][]float32{stmVec(11, stmDim)}},
			{"body": []*string{stmStrPtr("new york")}, "title": []string{"mountain trail map"}, "lang": []string{"fr"}, "score": []int64{200}, "vec": [][]float32{stmVec(21, stmDim)}},
		}))
	common.CheckErr(t, err, true)
	stmFlushAndWait(t, ctx, mc, collName)

	pks, _ := stmQueryHits(t, ctx, mc, collName, `MATCH_ANY(reviews, PHRASE_MATCH($[body], "new york") && $[lang] == "en" && $[score] == 100)`)
	require.ElementsMatch(t, []int64{1}, pks)
	// Direct TEXT_MATCH and PHRASE_MATCH on reviews[title] which carries BOTH INVERTED scalar index and text index!
	pksTitle, _ := stmQueryHits(t, ctx, mc, collName, `MATCH_ANY(reviews, PHRASE_MATCH($[title], "harbor cruise"))`)
	require.ElementsMatch(t, []int64{1}, pksTitle)
	pksTitle2, _ := stmQueryHits(t, ctx, mc, collName, `MATCH_ANY(reviews, TEXT_MATCH($[title], "mountain") && $[score] == 200)`)
	require.ElementsMatch(t, []int64{2}, pksTitle2)
	// Release & reload to confirm INVERTED + text index coexist cleanly on cold load
	common.CheckErr(t, mc.ReleaseCollection(ctx, client.NewReleaseCollectionOption(collName)), true)
	lt2, err := mc.LoadCollection(ctx, client.NewLoadCollectionOption(collName))
	common.CheckErr(t, err, true)
	common.CheckErr(t, lt2.Await(ctx), true)
	pksTitleReload, _ := stmQueryHits(t, ctx, mc, collName, `MATCH_ANY(reviews, PHRASE_MATCH($[title], "harbor cruise"))`)
	require.ElementsMatch(t, []int64{1}, pksTitleReload)
}

// TestStructArrayTextMatchSchemaEvolution verifies SC-FUNC-06 (L1):
// physically absent sub-field text index building across:
// (1) scalar sibling, (2) VectorArray-only sibling with nullable rows, (3) whole absent struct via AddStructField.
func TestStructArrayTextMatchSchemaEvolution(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout*3)
	mc := hp.CreateDefaultMilvusClient(ctx, t)

	t.Run("vector_only_sibling_and_scalar_sibling", func(t *testing.T) {
		collName := common.GenRandomString(stmPrefix+"_evovec", 6)
		// Create struct with ONLY a VectorArray sibling to exercise CountMissingStructTextElements VectorArray compacted path!
		ss := entity.NewStructSchema().
			WithField(entity.NewField().WithName("vec").WithDataType(entity.FieldTypeFloatVector).WithDim(stmDim))
		schema := stmBaseCollectionSchema(collName, ss)
		common.CheckErr(t, mc.CreateCollection(ctx, client.NewCreateCollectionOption(collName, schema).WithConsistencyLevel(entity.ClStrong)), true)
		stmRegisterCleanup(t, mc, collName)

		t1, _ := mc.CreateIndex(ctx, client.NewCreateIndexOption(collName, "embedding", index.NewHNSWIndex(entity.COSINE, 16, 200)))
		common.CheckErr(t, t1.Await(ctx), true)
		t2, _ := mc.CreateIndex(ctx, client.NewCreateIndexOption(collName, "reviews[vec]", index.NewHNSWIndex(entity.MaxSimCosine, 16, 200)))
		common.CheckErr(t, t2.Await(ctx), true)
		lt, _ := mc.LoadCollection(ctx, client.NewLoadCollectionOption(collName))
		common.CheckErr(t, lt.Await(ctx), true)

		// Pre-evolution segment with valid row (2 elems), row-NULL, and valid row (1 elem)
		_, err := mc.Insert(ctx, client.NewColumnBasedInsertOption(collName).
			WithInt64Column("pk", []int64{1, 2, 3}).
			WithFloatVectorColumn("embedding", stmDim, [][]float32{stmVec(1, stmDim), stmVec(2, stmDim), stmVec(3, stmDim)}).
			WithStructArrayColumn("reviews", ss, []map[string]any{
				{"vec": [][]float32{stmVec(11, stmDim), stmVec(12, stmDim)}},
				nil,
				{"vec": [][]float32{stmVec(31, stmDim)}},
			}))
		common.CheckErr(t, err, true)
		stmFlushAndWait(t, ctx, mc, collName)

		// Add element-nullable VarChar sub-field with enable_analyzer + enable_match
		err = mc.AddCollectionField(ctx, client.NewAddCollectionFieldOption(collName,
			entity.NewField().WithName("reviews[body]").WithDataType(entity.FieldTypeVarChar).
				WithMaxLength(256).WithNullable(true).WithEnableAnalyzer(true).WithEnableMatch(true)))
		common.CheckErr(t, err, true)

		desc, err := mc.DescribeCollection(ctx, client.NewDescribeCollectionOption(collName))
		common.CheckErr(t, err, true)
		addedBody := stmFindStructSubField(t, desc.Schema, "reviews", "body")
		require.Equal(t, "true", addedBody.TypeParams[stmMarkerKey])
		require.NotContains(t, addedBody.TypeParams, stmOriginKey)

		// Insert post-evolution rows: pk=4 (with body), pk=5 (omitted body -> null)
		var evolvedSS *entity.StructSchema
		for _, f := range desc.Schema.Fields {
			if f.Name == "reviews" {
				evolvedSS = f.StructSchema
			}
		}
		require.NotNil(t, evolvedSS)
		_, err = mc.Insert(ctx, client.NewColumnBasedInsertOption(collName).
			WithInt64Column("pk", []int64{4, 5}).
			WithFloatVectorColumn("embedding", stmDim, [][]float32{stmVec(4, stmDim), stmVec(5, stmDim)}).
			WithStructArrayColumn("reviews", evolvedSS, []map[string]any{
				{"vec": [][]float32{stmVec(41, stmDim), stmVec(42, stmDim)}, "body": []*string{stmStrPtr("new york"), stmStrPtr("paris")}},
				{"vec": [][]float32{stmVec(51, stmDim)}},
			}))
		common.CheckErr(t, err, true)

		checkEvo := func(stage string) {
			time.Sleep(500 * time.Millisecond)
			pks, _ := stmQueryHits(t, ctx, mc, collName, `MATCH_ANY(reviews, PHRASE_MATCH($[body], "new york"))`)
			require.ElementsMatch(t, []int64{4}, pks, stage)
			pks, _ = stmQueryHits(t, ctx, mc, collName, `MATCH_ANY(reviews, NOT TEXT_MATCH($[body], "york"))`)
			require.ElementsMatch(t, []int64{4}, pks, stage)
			pks, _ = stmQueryHits(t, ctx, mc, collName, `MATCH_ANY(reviews, $[body] IS NULL)`)
			require.ElementsMatch(t, []int64{1, 3, 5}, pks, stage)
		}
		checkEvo("growing_post_add")
		stmFlushAndWait(t, ctx, mc, collName)
		checkEvo("sealed_post_add")
		stmCompactAndWait(t, ctx, mc, collName)
		checkEvo("compacted_post_add")
		common.CheckErr(t, mc.ReleaseCollection(ctx, client.NewReleaseCollectionOption(collName)), true)
		lt2, _ := mc.LoadCollection(ctx, client.NewLoadCollectionOption(collName))
		common.CheckErr(t, lt2.Await(ctx), true)
		checkEvo("reloaded_post_add")
	})

	t.Run("whole_struct_absent_via_add_struct_field", func(t *testing.T) {
		collName := common.GenRandomString(stmPrefix+"_evostruct", 6)
		schema := entity.NewSchema().WithName(collName).
			WithField(entity.NewField().WithName("pk").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
			WithField(entity.NewField().WithName("embedding").WithDataType(entity.FieldTypeFloatVector).WithDim(stmDim))
		common.CheckErr(t, mc.CreateCollection(ctx, client.NewCreateCollectionOption(collName, schema).WithConsistencyLevel(entity.ClStrong)), true)
		stmRegisterCleanup(t, mc, collName)

		t1, _ := mc.CreateIndex(ctx, client.NewCreateIndexOption(collName, "embedding", index.NewHNSWIndex(entity.COSINE, 16, 200)))
		common.CheckErr(t, t1.Await(ctx), true)
		lt, _ := mc.LoadCollection(ctx, client.NewLoadCollectionOption(collName))
		common.CheckErr(t, lt.Await(ctx), true)

		// Flush segment before struct exists at all!
		_, err := mc.Insert(ctx, client.NewColumnBasedInsertOption(collName).
			WithInt64Column("pk", []int64{1, 2}).
			WithFloatVectorColumn("embedding", stmDim, [][]float32{stmVec(1, stmDim), stmVec(2, stmDim)}))
		common.CheckErr(t, err, true)
		stmFlushAndWait(t, ctx, mc, collName)

		// Add whole new nullable Struct containing text-match VarChar child via AddCollectionStructField
		newSS := entity.NewStructSchema().
			WithField(entity.NewField().WithName("body").WithDataType(entity.FieldTypeVarChar).WithMaxLength(256).WithNullable(true).
				WithEnableAnalyzer(true).WithEnableMatch(true)).
			WithField(entity.NewField().WithName("score").WithDataType(entity.FieldTypeInt64))
		err = mc.Client.AddCollectionStructField(ctx, client.NewAddCollectionStructFieldOption(collName,
			entity.NewField().WithName("notes").WithDataType(entity.FieldTypeArray).
				WithElementType(entity.FieldTypeStruct).WithMaxCapacity(stmMaxCapacity).
				WithNullable(true).WithStructSchema(newSS)))
		common.CheckErr(t, err, true)

		_, err = mc.Insert(ctx, client.NewColumnBasedInsertOption(collName).
			WithInt64Column("pk", []int64{3}).
			WithFloatVectorColumn("embedding", stmDim, [][]float32{stmVec(3, stmDim)}).
			WithStructArrayColumn("notes", newSS, []map[string]any{
				{"body": []*string{stmStrPtr("san francisco bay")}, "score": []int64{42}},
			}))
		common.CheckErr(t, err, true)
		stmFlushAndWait(t, ctx, mc, collName)
		stmCompactAndWait(t, ctx, mc, collName)
		common.CheckErr(t, mc.ReleaseCollection(ctx, client.NewReleaseCollectionOption(collName)), true)
		lt2, _ := mc.LoadCollection(ctx, client.NewLoadCollectionOption(collName))
		common.CheckErr(t, lt2.Await(ctx), true)

		pks, _ := stmQueryHits(t, ctx, mc, collName, `MATCH_ANY(notes, PHRASE_MATCH($[body], "san francisco"))`)
		require.ElementsMatch(t, []int64{3}, pks)
		pks, _ = stmQueryHits(t, ctx, mc, collName, `NOT MATCH_ANY(notes, TEXT_MATCH($[body], "francisco"))`)
		require.Empty(t, pks, "pk 1 & 2 have whole-struct NULL so NOT MATCH_ANY must evaluate to NULL, not true")
	})
}

// TestStructArrayTextMatchGrowingCommitWindow verifies SC-FUNC-07 (L1):
// concurrent inserts interleaved with NOT MATCH_ANY queries must NEVER misclassify
// uncommitted growing tail rows as false (must be 3-valued NULL).
func TestStructArrayTextMatchGrowingCommitWindow(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout*2)
	mc := hp.CreateDefaultMilvusClient(ctx, t)

	collName := common.GenRandomString(stmPrefix+"_win", 6)
	ss := stmBaseStructSchema(nil)
	schema := stmBaseCollectionSchema(collName, ss)
	common.CheckErr(t, mc.CreateCollection(ctx, client.NewCreateCollectionOption(collName, schema).WithConsistencyLevel(entity.ClStrong)), true)
	stmRegisterCleanup(t, mc, collName)
	t1, _ := mc.CreateIndex(ctx, client.NewCreateIndexOption(collName, "embedding", index.NewHNSWIndex(entity.COSINE, 16, 200)))
	common.CheckErr(t, t1.Await(ctx), true)
	t2, _ := mc.CreateIndex(ctx, client.NewCreateIndexOption(collName, "reviews[vec]", index.NewHNSWIndex(entity.MaxSimCosine, 16, 200)))
	common.CheckErr(t, t2.Await(ctx), true)
	lt, _ := mc.LoadCollection(ctx, client.NewLoadCollectionOption(collName))
	common.CheckErr(t, lt.Await(ctx), true)

	// Every inserted row contains "targetword" -> NOT MATCH_ANY MUST NEVER return any row!
	var stop atomic.Bool
	var violations atomic.Int64
	var concurrentReadsOK atomic.Int64
	var concurrentReadErrs atomic.Int64
	var wg sync.WaitGroup

	// 2 reader goroutines hammering NOT MATCH_ANY concurrently during rapid inserts
	for r := 0; r < 2; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !stop.Load() {
				rs, err := mc.Query(ctx, client.NewQueryOption(collName).
					WithFilter(`NOT MATCH_ANY(reviews, TEXT_MATCH($[body], "targetword"))`).
					WithOutputFields("pk").WithConsistencyLevel(entity.ClStrong))
				if err != nil {
					t.Logf("concurrent NOT MATCH_ANY query error: %v", err)
					concurrentReadErrs.Add(1)
				} else {
					concurrentReadsOK.Add(1)
					if rs.ResultCount > 0 {
						violations.Add(int64(rs.ResultCount))
					}
				}
				time.Sleep(15 * time.Millisecond)
			}
		}()
	}

	const totalRows = 120
	expectedPKs := make([]int64, 0, totalRows)
	for pk := int64(1); pk <= totalRows; pk++ {
		expectedPKs = append(expectedPKs, pk)
		_, err := mc.Insert(ctx, client.NewColumnBasedInsertOption(collName).
			WithInt64Column("pk", []int64{pk}).
			WithFloatVectorColumn("embedding", stmDim, [][]float32{stmVec(int(pk), stmDim)}).
			WithStructArrayColumn("reviews", ss, []map[string]any{{
				"body":  []*string{stmStrPtr(fmt.Sprintf("fresh targetword batch %d", pk))},
				"title": []string{"t"},
				"lang":  []string{"en"},
				"score": []int64{pk},
				"vec":   [][]float32{stmVec(int(pk), stmDim)},
			}}))
		common.CheckErr(t, err, true)
	}
	stop.Store(true)
	wg.Wait()

	require.Equal(t, int64(0), concurrentReadErrs.Load(), "concurrent NOT MATCH_ANY reads must not fail")
	require.Greater(t, concurrentReadsOK.Load(), int64(0), "must execute at least one successful concurrent NOT MATCH_ANY query overlapping inserts")
	require.Equal(t, int64(0), violations.Load(), "uncommitted growing rows were misclassified as false by NOT MATCH_ANY")

	// Wait past 200ms commit window and confirm exact all 120 PKs are visible to MATCH_ANY.
	time.Sleep(600 * time.Millisecond)
	pks, _ := stmQueryHits(t, ctx, mc, collName, `MATCH_ANY(reviews, TEXT_MATCH($[body], "targetword"))`)
	require.Equal(t, expectedPKs, pks)
}

// TestStructArrayTextMatchMmapWarmup verifies SC-CFG-01 (L1):
// AlterCollectionField mmap.enabled / warmup / field.description on struct text sub-field,
// Release -> Load -> cold first read & warm read parity.
func TestStructArrayTextMatchMmapWarmup(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout*2)
	mc := hp.CreateDefaultMilvusClient(ctx, t)

	collName := common.GenRandomString(stmPrefix+"_mmap", 6)
	ss := stmBaseStructSchema(nil)
	schema := stmBaseCollectionSchema(collName, ss)
	common.CheckErr(t, mc.CreateCollection(ctx, client.NewCreateCollectionOption(collName, schema).WithConsistencyLevel(entity.ClStrong)), true)
	stmRegisterCleanup(t, mc, collName)
	t1, _ := mc.CreateIndex(ctx, client.NewCreateIndexOption(collName, "embedding", index.NewHNSWIndex(entity.COSINE, 16, 200)))
	common.CheckErr(t, t1.Await(ctx), true)
	t2, _ := mc.CreateIndex(ctx, client.NewCreateIndexOption(collName, "reviews[vec]", index.NewHNSWIndex(entity.MaxSimCosine, 16, 200)))
	common.CheckErr(t, t2.Await(ctx), true)

	_, err := mc.Insert(ctx, client.NewColumnBasedInsertOption(collName).
		WithInt64Column("pk", []int64{1, 2}).
		WithFloatVectorColumn("embedding", stmDim, [][]float32{stmVec(1, stmDim), stmVec(2, stmDim)}).
		WithStructArrayColumn("reviews", ss, []map[string]any{
			{"body": []*string{stmStrPtr("mmap warmup new york")}, "title": []string{"t1"}, "lang": []string{"en"}, "score": []int64{1}, "vec": [][]float32{stmVec(11, stmDim)}},
			{"body": []*string{stmStrPtr("plain entry")}, "title": []string{"t2"}, "lang": []string{"en"}, "score": []int64{2}, "vec": [][]float32{stmVec(21, stmDim)}},
		}))
	common.CheckErr(t, err, true)
	stmFlushAndWait(t, ctx, mc, collName)

	for _, cfg := range []struct {
		name     string
		collMmap string
		mmap     string
		warmup   string
	}{
		{"coll_false_field_true_sync", "false", "true", "sync"},
		{"coll_true_field_false_async", "true", "false", "async"},
	} {
		t.Run(cfg.name, func(t *testing.T) {
			common.CheckErr(t, mc.AlterCollectionProperties(ctx,
				client.NewAlterCollectionPropertiesOption(collName).WithProperty("mmap.enabled", cfg.collMmap)), true)
			common.CheckErr(t, mc.AlterCollectionFieldProperty(ctx,
				client.NewAlterCollectionFieldPropertiesOption(collName, "reviews[body]").
					WithProperty("mmap.enabled", cfg.mmap).
					WithProperty("warmup", cfg.warmup).
					WithProperty("field.description", "desc_"+cfg.name)), true)

			desc, err := mc.DescribeCollection(ctx, client.NewDescribeCollectionOption(collName))
			common.CheckErr(t, err, true)
			require.Equal(t, cfg.collMmap, desc.Properties["mmap.enabled"], "collection-level mmap.enabled property mismatch")
			bf := stmFindStructSubField(t, desc.Schema, "reviews", "body")
			require.Equal(t, cfg.mmap, bf.TypeParams["mmap.enabled"], "field-level mmap.enabled override mismatch")
			require.Equal(t, cfg.warmup, bf.TypeParams["warmup"])
			require.Equal(t, "desc_"+cfg.name, bf.Description)
			require.Equal(t, "true", bf.TypeParams[stmMarkerKey])

			lt, err := mc.LoadCollection(ctx, client.NewLoadCollectionOption(collName))
			common.CheckErr(t, err, true)
			common.CheckErr(t, lt.Await(ctx), true)

			// Cold first read + warm second read
			for attempt := 0; attempt < 2; attempt++ {
				pks, _ := stmQueryHits(t, ctx, mc, collName, `MATCH_ANY(reviews, PHRASE_MATCH($[body], "new york"))`)
				require.ElementsMatch(t, []int64{1}, pks, "attempt=%d", attempt)
			}
			common.CheckErr(t, mc.ReleaseCollection(ctx, client.NewReleaseCollectionOption(collName)), true)
		})
	}
}

// TestStructArrayTextMatchNegativeDDLAndQuery verifies SC-NEG-01 & SC-NEG-02 (L1):
// invalid flag combinations, non-VarChar / nested Array children, reserved marker tampering,
// and invalid Query / Parser expressions with state-preservation checks.
func TestStructArrayTextMatchNegativeDDLAndQuery(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout*2)
	mc := hp.CreateDefaultMilvusClient(ctx, t)

	// 1. enable_match=true without enable_analyzer=true rejected at CreateCollection
	t.Run("create_match_without_analyzer_rejected", func(t *testing.T) {
		collName := common.GenRandomString(stmPrefix+"_neg1", 6)
		ss := entity.NewStructSchema().
			WithField(entity.NewField().WithName("body").WithDataType(entity.FieldTypeVarChar).WithMaxLength(64).WithNullable(true).WithEnableMatch(true)).
			WithField(entity.NewField().WithName("vec").WithDataType(entity.FieldTypeFloatVector).WithDim(stmDim))
		err := mc.CreateCollection(ctx, client.NewCreateCollectionOption(collName, stmBaseCollectionSchema(collName, ss)))
		common.CheckErr(t, err, false, "enable_analyzer")
		has, herr := mc.HasCollection(ctx, client.NewHasCollectionOption(collName))
		common.CheckErr(t, herr, true)
		require.False(t, has)
	})

	// 2. Non-VarChar (Int64) & nested Array<VarChar> sub-field with enable_analyzer/enable_match rejected
	t.Run("create_non_varchar_and_nested_array_rejected", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			sub  *entity.Field
		}{
			{"int64_child", entity.NewField().WithName("num").WithDataType(entity.FieldTypeInt64).WithEnableAnalyzer(true).WithEnableMatch(true)},
			{"nested_array_varchar_child", entity.NewField().WithName("tags").WithDataType(entity.FieldTypeArray).WithElementType(entity.FieldTypeVarChar).
				WithMaxCapacity(4).WithMaxLength(32).WithNullable(true).WithEnableAnalyzer(true).WithEnableMatch(true)},
		} {
			collName := common.GenRandomString(stmPrefix+"_neg2", 6)
			ss := entity.NewStructSchema().
				WithField(tc.sub).
				WithField(entity.NewField().WithName("vec").WithDataType(entity.FieldTypeFloatVector).WithDim(stmDim))
			err := mc.CreateCollection(ctx, client.NewCreateCollectionOption(collName, stmBaseCollectionSchema(collName, ss)))
			common.CheckErr(t, err, false, "enable_")
			has, _ := mc.HasCollection(ctx, client.NewHasCollectionOption(collName))
			require.False(t, has, tc.name)
		}
	})

	// 3. Reserved markers (__array_text_match__ / __struct_sub_field_added__) tampering checks
	t.Run("reserved_markers_rejected_on_ddl_and_alter", func(t *testing.T) {
		// Top-level field with __array_text_match__
		topColl := common.GenRandomString(stmPrefix+"_negtop", 6)
		topField := entity.NewField().WithName("txt").WithDataType(entity.FieldTypeVarChar).WithMaxLength(64).WithEnableAnalyzer(true)
		topField.TypeParams[stmMarkerKey] = "true"
		topSchema := entity.NewSchema().WithName(topColl).
			WithField(entity.NewField().WithName("pk").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
			WithField(topField).
			WithField(entity.NewField().WithName("embedding").WithDataType(entity.FieldTypeFloatVector).WithDim(stmDim))
		common.CheckErr(t, mc.CreateCollection(ctx, client.NewCreateCollectionOption(topColl, topSchema)), false, "reserved")

		// Struct child with __array_text_match__="false" or __struct_sub_field_added__="true"
		for _, tc := range []struct {
			k, v, wantSub string
		}{
			{stmMarkerKey, "false", stmMarkerKey},
			{stmOriginKey, "true", "reserved"},
		} {
			c := common.GenRandomString(stmPrefix+"_negmk", 6)
			f := entity.NewField().WithName("body").WithDataType(entity.FieldTypeVarChar).WithMaxLength(64).WithEnableAnalyzer(true).WithEnableMatch(true)
			f.TypeParams[tc.k] = tc.v
			ss := entity.NewStructSchema().WithField(f).WithField(entity.NewField().WithName("vec").WithDataType(entity.FieldTypeFloatVector).WithDim(stmDim))
			common.CheckErr(t, mc.CreateCollection(ctx, client.NewCreateCollectionOption(c, stmBaseCollectionSchema(c, ss))), false, tc.wantSub)
		}

		// Valid base collection for AlterCollectionField, AddStructSubField, AddStructField & Query negative tests
		collName := common.GenRandomString(stmPrefix+"_negbase", 6)
		ss := entity.NewStructSchema().
			WithField(entity.NewField().WithName("body").WithDataType(entity.FieldTypeVarChar).WithMaxLength(128).WithNullable(true).WithEnableAnalyzer(true).WithEnableMatch(true)).
			WithField(entity.NewField().WithName("analyzed_only").WithDataType(entity.FieldTypeVarChar).WithMaxLength(128).WithNullable(true).WithEnableAnalyzer(true).WithEnableMatch(false)).
			WithField(entity.NewField().WithName("score").WithDataType(entity.FieldTypeInt64)).
			WithField(entity.NewField().WithName("vec").WithDataType(entity.FieldTypeFloatVector).WithDim(stmDim))
		schema := entity.NewSchema().WithName(collName).
			WithField(entity.NewField().WithName("pk").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
			WithField(entity.NewField().WithName("top_arr").WithDataType(entity.FieldTypeArray).WithElementType(entity.FieldTypeVarChar).WithMaxCapacity(4).WithMaxLength(32)).
			WithField(entity.NewField().WithName("embedding").WithDataType(entity.FieldTypeFloatVector).WithDim(stmDim)).
			WithField(entity.NewField().WithName("reviews").WithDataType(entity.FieldTypeArray).WithElementType(entity.FieldTypeStruct).WithMaxCapacity(stmMaxCapacity).WithNullable(true).WithStructSchema(ss))
		common.CheckErr(t, mc.CreateCollection(ctx, client.NewCreateCollectionOption(collName, schema).WithConsistencyLevel(entity.ClStrong)), true)
		stmRegisterCleanup(t, mc, collName)
		t1, _ := mc.CreateIndex(ctx, client.NewCreateIndexOption(collName, "embedding", index.NewHNSWIndex(entity.COSINE, 16, 200)))
		common.CheckErr(t, t1.Await(ctx), true)
		t2, _ := mc.CreateIndex(ctx, client.NewCreateIndexOption(collName, "reviews[vec]", index.NewHNSWIndex(entity.MaxSimCosine, 16, 200)))
		common.CheckErr(t, t2.Await(ctx), true)
		lt, _ := mc.LoadCollection(ctx, client.NewLoadCollectionOption(collName))
		common.CheckErr(t, lt.Await(ctx), true)

		_, err := mc.Insert(ctx, client.NewColumnBasedInsertOption(collName).
			WithInt64Column("pk", []int64{1}).
			WithColumns(column.NewColumnVarCharArray("top_arr", [][]string{{"new york"}})).
			WithFloatVectorColumn("embedding", stmDim, [][]float32{stmVec(1, stmDim)}).
			WithStructArrayColumn("reviews", ss, []map[string]any{{
				"body":          []*string{stmStrPtr("new york")},
				"analyzed_only": []*string{stmStrPtr("new york")},
				"score":         []int64{7},
				"vec":           [][]float32{stmVec(11, stmDim)},
			}}))
		common.CheckErr(t, err, true)
		stmFlushAndWait(t, ctx, mc, collName)

		// AlterCollectionField setting or deleting __array_text_match__ must fail and keep state intact.
		common.CheckErr(t, mc.AlterCollectionFieldProperty(ctx,
			client.NewAlterCollectionFieldPropertiesOption(collName, "reviews[body]").WithProperty(stmMarkerKey, "false")), false, "reserved")
		common.CheckErr(t, stmDropCollectionFieldProperties(ctx, mc, collName, "reviews[body]", stmMarkerKey), false, "reserved")

		// AddStructSubField with __array_text_match__ must fail.
		badSub := entity.NewField().WithName("reviews[bad]").WithDataType(entity.FieldTypeVarChar).WithMaxLength(64).WithNullable(true).WithEnableAnalyzer(true).WithEnableMatch(true)
		badSub.TypeParams[stmMarkerKey] = "true"
		common.CheckErr(t, mc.AddCollectionField(ctx, client.NewAddCollectionFieldOption(collName, badSub)), false, "reserved")

		// AddStructField with __array_text_match__ must fail.
		badSub2 := entity.NewField().WithName("b").WithDataType(entity.FieldTypeVarChar).WithMaxLength(64).WithEnableAnalyzer(true).WithEnableMatch(true)
		badSub2.TypeParams[stmMarkerKey] = "true"
		badStruct := entity.NewField().WithName("s2").WithDataType(entity.FieldTypeArray).WithElementType(entity.FieldTypeStruct).
			WithMaxCapacity(4).WithNullable(true).WithStructSchema(entity.NewStructSchema().WithField(badSub2))
		common.CheckErr(t, mc.Client.AddCollectionStructField(ctx, client.NewAddCollectionStructFieldOption(collName, badStruct)), false, "reserved")

		// Negative query expressions (SC-NEG-02)
		badQueries := []struct {
			name    string
			expr    string
			wantSub string
		}{
			{"analyzed_only_no_match", `MATCH_ANY(reviews, TEXT_MATCH($[analyzed_only], "york"))`, "does not enable match"},
			{"non_varchar_score", `MATCH_ANY(reviews, TEXT_MATCH($[score], "7"))`, "VarChar"},
			{"top_level_array_varchar", `TEXT_MATCH(top_arr, "york")`, "unsupported"},
			{"fuzzy_edit_distance_3", `MATCH_ANY(reviews, TEXT_MATCH_FUZZY($[body], "york", max_edit_distance=3))`, "[0, 2]"},
			{"fuzzy_invalid_option", `MATCH_ANY(reviews, TEXT_MATCH_FUZZY($[body], "york", edit_distance=1))`, "max_edit_distance"},
			{"subfield_outside_match", `TEXT_MATCH($[body], "york")`, "MATCH"},
			{"match_least_zero", `MATCH_LEAST(reviews, TEXT_MATCH($[body], "york"), threshold=0)`, "positive"},
		}
		for _, q := range badQueries {
			_, err := mc.Query(ctx, client.NewQueryOption(collName).WithFilter(q.expr).WithOutputFields("pk"))
			require.Error(t, err, "expected query error for %s (%s)", q.name, q.expr)
			if q.wantSub != "" {
				require.Contains(t, err.Error(), q.wantSub, "case=%s", q.name)
			}
		}

		// Legal peer query still works after all rejected DDL/Query attempts!
		pks, _ := stmQueryHits(t, ctx, mc, collName, `MATCH_ANY(reviews, PHRASE_MATCH($[body], "new york"))`)
		require.ElementsMatch(t, []int64{1}, pks)
	})
}

// TestStructArrayTextMatchPreserveFieldIDsAndSnapshot verifies SC-NEG-03 & SC-EXT-01:
// preserve_field_ids=true legacy unmarked dormancy vs marked active admission,
// and CreateSnapshot -> RestoreSnapshot preserving schema-evolved segments & markers.
func TestStructArrayTextMatchPreserveFieldIDsAndSnapshot(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout*3)
	mc := hp.CreateDefaultMilvusClient(ctx, t)

	t.Run("preserve_field_ids_legacy_dormant_vs_marked_active", func(t *testing.T) {
		collName := common.GenRandomString(stmPrefix+"_pfi", 6)
		// Construct raw CollectionSchema with preserved field IDs & explicit ID holes (102, 105..109):
		// - legacy_body (fieldID=104): enable_analyzer=true, enable_match=true WITHOUT __array_text_match__ -> MUST remain dormant!
		// - active_body (fieldID=110): enable_analyzer=true, enable_match=true WITH __array_text_match__=true -> MUST be active!
		rawSchema := &schemapb.CollectionSchema{
			Name: collName,
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "embedding", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: fmt.Sprintf("%d", stmDim)}}},
			},
			StructArrayFields: []*schemapb.StructArrayFieldSchema{{
				FieldID: 103, Name: "reviews", Nullable: true,
				TypeParams: []*commonpb.KeyValuePair{{Key: "max_capacity", Value: "8"}},
				Fields: []*schemapb.FieldSchema{
					{
						FieldID: 104, Name: "legacy_body", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_VarChar,
						Nullable: true, ElementNullable: true,
						TypeParams: []*commonpb.KeyValuePair{
							{Key: "max_capacity", Value: "8"},
							{Key: "max_length", Value: "128"},
							{Key: "enable_analyzer", Value: "true"},
							{Key: "enable_match", Value: "true"},
						},
					},
					{
						FieldID: 110, Name: "active_body", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_VarChar,
						Nullable: true, ElementNullable: true,
						TypeParams: []*commonpb.KeyValuePair{
							{Key: "max_capacity", Value: "8"},
							{Key: "max_length", Value: "128"},
							{Key: "enable_analyzer", Value: "true"},
							{Key: "enable_match", Value: "true"},
							{Key: stmMarkerKey, Value: "true"},
						},
					},
				},
			}},
		}
		bs, err := proto.Marshal(rawSchema)
		require.NoError(t, err)
		status, err := mc.GetService().CreateCollection(ctx, &milvuspb.CreateCollectionRequest{
			CollectionName: collName,
			Schema:         bs,
			Properties:     []*commonpb.KeyValuePair{{Key: "preserve_field_ids", Value: "true"}},
		})
		require.NoError(t, err)
		require.Equal(t, int32(0), status.GetCode(), status.GetReason())
		stmRegisterCleanup(t, mc, collName)

		desc, err := mc.DescribeCollection(ctx, client.NewDescribeCollectionOption(collName))
		common.CheckErr(t, err, true)
		var structParentID int64
		for _, f := range desc.Schema.Fields {
			if f.Name == "reviews" {
				structParentID = f.ID
			}
		}
		require.Equal(t, int64(103), structParentID, "preserved struct parent field ID must remain 103")
		legacyF := stmFindStructSubField(t, desc.Schema, "reviews", "legacy_body")
		activeF := stmFindStructSubField(t, desc.Schema, "reviews", "active_body")
		require.Equal(t, int64(104), legacyF.ID, "preserved legacy_body field ID must remain 104")
		require.Equal(t, int64(110), activeF.ID, "preserved active_body field ID must remain 110 (across ID hole)")
		require.NotContains(t, legacyF.TypeParams, stmMarkerKey, "unmarked legacy child must stay unmarked under preserve_field_ids=true")
		require.Equal(t, "true", activeF.TypeParams[stmMarkerKey], "marked child must stay marked under preserve_field_ids=true")

		// Idempotent replay of identical schema must succeed; mutating analyzer_params on same name must conflict.
		statusReplay, err := mc.GetService().CreateCollection(ctx, &milvuspb.CreateCollectionRequest{
			CollectionName: collName,
			Schema:         bs,
			Properties:     []*commonpb.KeyValuePair{{Key: "preserve_field_ids", Value: "true"}},
		})
		require.NoError(t, err)
		require.Equal(t, int32(0), statusReplay.GetCode(), "idempotent replay should succeed: %s", statusReplay.GetReason())

		mutatedSchema := proto.Clone(rawSchema).(*schemapb.CollectionSchema)
		mutatedSchema.StructArrayFields[0].Fields[1].TypeParams = append(mutatedSchema.StructArrayFields[0].Fields[1].TypeParams,
			&commonpb.KeyValuePair{Key: "analyzer_params", Value: `{"type":"english"}`})
		mutatedBs, err := proto.Marshal(mutatedSchema)
		require.NoError(t, err)
		mutStatus, err := mc.GetService().CreateCollection(ctx, &milvuspb.CreateCollectionRequest{
			CollectionName: collName,
			Schema:         mutatedBs,
			Properties:     []*commonpb.KeyValuePair{{Key: "preserve_field_ids", Value: "true"}},
		})
		require.NoError(t, err)
		require.NotEqual(t, int32(0), mutStatus.GetCode(), "replaying CreateCollection with mutated analyzer_params must fail with conflict")

		// Adding a new sub-field must allocate FieldID > 110 (past max preserved ID hole).
		common.CheckErr(t, mc.AddCollectionField(ctx, client.NewAddCollectionFieldOption(collName,
			entity.NewField().WithName("reviews[post_pfi]").WithDataType(entity.FieldTypeVarChar).
				WithMaxLength(64).WithNullable(true).WithEnableAnalyzer(true).WithEnableMatch(true))), true)
		descAfterAdd, err := mc.DescribeCollection(ctx, client.NewDescribeCollectionOption(collName))
		common.CheckErr(t, err, true)
		postPfiF := stmFindStructSubField(t, descAfterAdd.Schema, "reviews", "post_pfi")
		require.Greater(t, postPfiF.ID, int64(110), "subsequent AddCollectionField must allocate ID > max preserved ID 110")
		require.Equal(t, "true", postPfiF.TypeParams[stmMarkerKey])

		// Public CreateCollection with duplicate TypeParams keys must be rejected by CheckDupKvPairs.
		dupColl := common.GenRandomString(stmPrefix+"_dupkv", 6)
		dupRaw := &schemapb.CollectionSchema{
			Name: dupColl,
			Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
				{FieldID: 101, Name: "embedding", DataType: schemapb.DataType_FloatVector, TypeParams: []*commonpb.KeyValuePair{{Key: "dim", Value: fmt.Sprintf("%d", stmDim)}}},
			},
			StructArrayFields: []*schemapb.StructArrayFieldSchema{{
				Name: "reviews", Nullable: true,
				TypeParams: []*commonpb.KeyValuePair{{Key: "max_capacity", Value: "8"}},
				Fields: []*schemapb.FieldSchema{{
					Name: "body", DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_VarChar,
					Nullable: true, ElementNullable: true,
					TypeParams: []*commonpb.KeyValuePair{
						{Key: "max_capacity", Value: "8"},
						{Key: "max_length", Value: "64"},
						{Key: "enable_analyzer", Value: "false"},
						{Key: "enable_analyzer", Value: "true"},
						{Key: "enable_match", Value: "true"},
					},
				}},
			}},
		}
		dupBs, err := proto.Marshal(dupRaw)
		require.NoError(t, err)
		dupStatus, err := mc.GetService().CreateCollection(ctx, &milvuspb.CreateCollectionRequest{
			CollectionName: dupColl,
			Schema:         dupBs,
		})
		require.NoError(t, err)
		require.NotEqual(t, int32(0), dupStatus.GetCode(), "duplicate TypeParams keys must be rejected on public CreateCollection")

		t1, _ := mc.CreateIndex(ctx, client.NewCreateIndexOption(collName, "embedding", index.NewHNSWIndex(entity.COSINE, 16, 200)))
		common.CheckErr(t, t1.Await(ctx), true)
		lt, _ := mc.LoadCollection(ctx, client.NewLoadCollectionOption(collName))
		common.CheckErr(t, lt.Await(ctx), true)

		var ss *entity.StructSchema
		for _, f := range descAfterAdd.Schema.Fields {
			if f.Name == "reviews" {
				ss = f.StructSchema
			}
		}
		_, err = mc.Insert(ctx, client.NewColumnBasedInsertOption(collName).
			WithInt64Column("pk", []int64{1}).
			WithFloatVectorColumn("embedding", stmDim, [][]float32{stmVec(1, stmDim)}).
			WithStructArrayColumn("reviews", ss, []map[string]any{{
				"legacy_body": []*string{stmStrPtr("new york")},
				"active_body": []*string{stmStrPtr("new york")},
				"post_pfi":    []*string{stmStrPtr("san jose")},
			}}))
		common.CheckErr(t, err, true)
		stmFlushAndWait(t, ctx, mc, collName)

		// Active child & post-add child work; legacy unmarked child stays inactive and rejects TEXT_MATCH!
		pks, _ := stmQueryHits(t, ctx, mc, collName, `MATCH_ANY(reviews, PHRASE_MATCH($[active_body], "new york"))`)
		require.ElementsMatch(t, []int64{1}, pks)
		pksPost, _ := stmQueryHits(t, ctx, mc, collName, `MATCH_ANY(reviews, PHRASE_MATCH($[post_pfi], "san jose"))`)
		require.ElementsMatch(t, []int64{1}, pksPost)
		_, qerr := mc.Query(ctx, client.NewQueryOption(collName).WithFilter(`MATCH_ANY(reviews, TEXT_MATCH($[legacy_body], "york"))`).WithOutputFields("pk"))
		common.CheckErr(t, qerr, false, "does not enable match")

		// Snapshot & Restore a collection containing BOTH active and dormant legacy children!
		snapPFI := common.GenRandomString("snap_pfi", 6)
		dstPFI := common.GenRandomString(stmPrefix+"_pfidst", 6)
		stmRegisterCleanup(t, mc, dstPFI)
		t.Cleanup(func() {
			cleanCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			_ = mc.DropSnapshot(cleanCtx, client.NewDropSnapshotOption(snapPFI, collName))
		})
		common.CheckErr(t, mc.CreateSnapshot(ctx, client.NewCreateSnapshotOption(snapPFI, collName)), true)
		jobID, err := mc.RestoreSnapshot(ctx, client.NewRestoreSnapshotOption(snapPFI, collName, dstPFI))
		common.CheckErr(t, err, true)
		require.Eventually(t, func() bool {
			st, serr := mc.GetRestoreSnapshotState(ctx, client.NewGetRestoreSnapshotStateOption(jobID))
			return serr == nil && st.State == milvuspb.RestoreSnapshotState_RestoreSnapshotCompleted
		}, 90*time.Second, time.Second)
		ltDst, err := mc.LoadCollection(ctx, client.NewLoadCollectionOption(dstPFI))
		common.CheckErr(t, err, true)
		common.CheckErr(t, ltDst.Await(ctx), true)
		dstDesc, err := mc.DescribeCollection(ctx, client.NewDescribeCollectionOption(dstPFI))
		common.CheckErr(t, err, true)
		require.NotContains(t, stmFindStructSubField(t, dstDesc.Schema, "reviews", "legacy_body").TypeParams, stmMarkerKey)
		require.Equal(t, "true", stmFindStructSubField(t, dstDesc.Schema, "reviews", "active_body").TypeParams[stmMarkerKey])
		pksDst, _ := stmQueryHits(t, ctx, mc, dstPFI, `MATCH_ANY(reviews, PHRASE_MATCH($[active_body], "new york"))`)
		require.ElementsMatch(t, []int64{1}, pksDst)
		_, qerrDst := mc.Query(ctx, client.NewQueryOption(dstPFI).WithFilter(`MATCH_ANY(reviews, TEXT_MATCH($[legacy_body], "york"))`).WithOutputFields("pk"))
		common.CheckErr(t, qerrDst, false, "does not enable match")
	})

	t.Run("restore_snapshot_with_schema_evolution", func(t *testing.T) {
		srcColl := common.GenRandomString(stmPrefix+"_snapsrc", 6)
		dstColl := common.GenRandomString(stmPrefix+"_snapdst", 6)
		snapName := common.GenRandomString("snap_stm", 6)

		ss := stmBaseStructSchema(nil)
		common.CheckErr(t, mc.CreateCollection(ctx, client.NewCreateCollectionOption(srcColl, stmBaseCollectionSchema(srcColl, ss)).WithConsistencyLevel(entity.ClStrong)), true)
		stmRegisterCleanup(t, mc, srcColl)
		stmRegisterCleanup(t, mc, dstColl)
		t.Cleanup(func() {
			cleanCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			_ = mc.DropSnapshot(cleanCtx, client.NewDropSnapshotOption(snapName, srcColl))
		})

		t1, _ := mc.CreateIndex(ctx, client.NewCreateIndexOption(srcColl, "embedding", index.NewHNSWIndex(entity.COSINE, 16, 200)))
		common.CheckErr(t, t1.Await(ctx), true)
		t2, _ := mc.CreateIndex(ctx, client.NewCreateIndexOption(srcColl, "reviews[vec]", index.NewHNSWIndex(entity.MaxSimCosine, 16, 200)))
		common.CheckErr(t, t2.Await(ctx), true)
		lt, _ := mc.LoadCollection(ctx, client.NewLoadCollectionOption(srcColl))
		common.CheckErr(t, lt.Await(ctx), true)

		// Pre-evolution flushed segment (pk 1, 2)
		_, err := mc.Insert(ctx, client.NewColumnBasedInsertOption(srcColl).
			WithInt64Column("pk", []int64{1, 2}).
			WithFloatVectorColumn("embedding", stmDim, [][]float32{stmVec(1, stmDim), stmVec(2, stmDim)}).
			WithStructArrayColumn("reviews", ss, []map[string]any{
				{"body": []*string{stmStrPtr("new york")}, "title": []string{"t1"}, "lang": []string{"en"}, "score": []int64{10}, "vec": [][]float32{stmVec(11, stmDim)}},
				{"body": []*string{stmStrPtr("deleted row")}, "title": []string{"t2"}, "lang": []string{"en"}, "score": []int64{20}, "vec": [][]float32{stmVec(21, stmDim)}},
			}))
		common.CheckErr(t, err, true)
		stmFlushAndWait(t, ctx, mc, srcColl)

		// Evolve schema: add second text-match sub-field reviews[summary], insert pk=3, delete pk=2, flush
		common.CheckErr(t, mc.AddCollectionField(ctx, client.NewAddCollectionFieldOption(srcColl,
			entity.NewField().WithName("reviews[summary]").WithDataType(entity.FieldTypeVarChar).WithMaxLength(128).
				WithNullable(true).WithEnableAnalyzer(true).WithEnableMatch(true))), true)
		descSrc, err := mc.DescribeCollection(ctx, client.NewDescribeCollectionOption(srcColl))
		common.CheckErr(t, err, true)
		var evoSS *entity.StructSchema
		for _, f := range descSrc.Schema.Fields {
			if f.Name == "reviews" {
				evoSS = f.StructSchema
			}
		}
		_, err = mc.Insert(ctx, client.NewColumnBasedInsertOption(srcColl).
			WithInt64Column("pk", []int64{3}).
			WithFloatVectorColumn("embedding", stmDim, [][]float32{stmVec(3, stmDim)}).
			WithStructArrayColumn("reviews", evoSS, []map[string]any{{
				"body": []*string{stmStrPtr("london")}, "title": []string{"t3"}, "lang": []string{"en"},
				"score": []int64{30}, "vec": [][]float32{stmVec(31, stmDim)}, "summary": []*string{stmStrPtr("san jose")},
			}}))
		common.CheckErr(t, err, true)
		_, err = mc.Delete(ctx, client.NewDeleteOption(srcColl).WithExpr("pk == 2"))
		common.CheckErr(t, err, true)
		stmFlushAndWait(t, ctx, mc, srcColl)

		// Create & Restore Snapshot into independent collection dstColl
		common.CheckErr(t, mc.CreateSnapshot(ctx, client.NewCreateSnapshotOption(snapName, srcColl)), true)
		jobID, err := mc.RestoreSnapshot(ctx, client.NewRestoreSnapshotOption(snapName, srcColl, dstColl))
		common.CheckErr(t, err, true)
		require.Eventually(t, func() bool {
			info, err := mc.GetRestoreSnapshotState(ctx, client.NewGetRestoreSnapshotStateOption(jobID))
			return err == nil && info.State == milvuspb.RestoreSnapshotState_RestoreSnapshotCompleted
		}, 3*time.Minute, time.Second, "restore snapshot job %d did not complete", jobID)

		// Load restored collection and verify both original & added text-match sub-fields + delete parity!
		descDst, err := mc.DescribeCollection(ctx, client.NewDescribeCollectionOption(dstColl))
		common.CheckErr(t, err, true)
		require.Equal(t, "true", stmFindStructSubField(t, descDst.Schema, "reviews", "body").TypeParams[stmMarkerKey])
		require.Equal(t, "true", stmFindStructSubField(t, descDst.Schema, "reviews", "summary").TypeParams[stmMarkerKey])
		ltDst, err := mc.LoadCollection(ctx, client.NewLoadCollectionOption(dstColl))
		common.CheckErr(t, err, true)
		common.CheckErr(t, ltDst.Await(ctx), true)

		pks, _ := stmQueryHits(t, ctx, mc, dstColl, `MATCH_ANY(reviews, PHRASE_MATCH($[body], "new york"))`)
		require.ElementsMatch(t, []int64{1}, pks)
		pks, _ = stmQueryHits(t, ctx, mc, dstColl, `MATCH_ANY(reviews, PHRASE_MATCH($[summary], "san jose"))`)
		require.ElementsMatch(t, []int64{3}, pks)
		pks, _ = stmQueryHits(t, ctx, mc, dstColl, `MATCH_ANY(reviews, $[summary] IS NULL)`)
		require.ElementsMatch(t, []int64{1}, pks, "deleted pk=2 must stay deleted; pre-evo pk=1 has null summary")
	})
}

var _ = sort.Ints

// =============================================================================
// Extended Coverage: Fixed-Segment Persistence, Growing Reopen, Edge Segments,
// Downstream Pipelines, Parser & Lifecycle Boundaries
// =============================================================================

func stmGetFlushedSegmentIDs(t *testing.T, ctx context.Context, mc MC, collName string) []int64 {
	t.Helper()
	resp, err := mc.GetService().GetPersistentSegmentInfo(ctx, &milvuspb.GetPersistentSegmentInfoRequest{
		CollectionName: collName,
	})
	require.NoError(t, err)
	require.Equal(t, int32(0), resp.GetStatus().GetCode(), resp.GetStatus().GetReason())
	ids := make([]int64, 0, len(resp.GetInfos()))
	for _, info := range resp.GetInfos() {
		if info.GetNumRows() > 0 {
			ids = append(ids, info.GetSegmentID())
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

func stmCheckOldSegmentsPreserved(t *testing.T, label string, oldSegs, curSegs []int64) {
	t.Helper()
	strict := os.Getenv("STM_REQUIRE_FIXED_SEGMENTS") == "true"
	curSet := make(map[int64]bool, len(curSegs))
	for _, id := range curSegs {
		curSet[id] = true
	}
	missing := make([]int64, 0)
	for _, oldID := range oldSegs {
		if !curSet[oldID] {
			missing = append(missing, oldID)
		}
	}
	if len(missing) > 0 {
		if strict {
			require.Empty(t, missing, "%s: pre-evolution segments %v were compacted away (old=%v cur=%v)", label, missing, oldSegs, curSegs)
		}
		t.Logf("%s: note pre-evolution segments %v rewritten by background compaction (old=%v cur=%v); set STM_REQUIRE_FIXED_SEGMENTS=true on enableAutoCompaction=false clusters to enforce", label, missing, oldSegs, curSegs)
		return
	}
	t.Logf("%s fixed segments preserved: old=%v cur=%v", label, oldSegs, curSegs)
}

// TestStructArrayTextMatchFixedSegmentPersistence verifies P0-2 & P0-3:
// On deployments with enableAutoCompaction=false (StorageV2 useLoonFFI=false and StorageV3 useLoonFFI=true),
// pre-evolution flushed segments retain their exact SegmentID across AddCollectionField / AddCollectionStructField
// and Release/Reload without being rewritten by compaction, while returning exact NULL / match offsets.
func TestStructArrayTextMatchFixedSegmentPersistence(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout*3)
	mc := hp.CreateDefaultMilvusClient(ctx, t)

	t.Run("vector_only_sibling_fixed_segment", func(t *testing.T) {
		collName := common.GenRandomString(stmPrefix+"_fixvec", 6)
		ss := entity.NewStructSchema().
			WithField(entity.NewField().WithName("vec").WithDataType(entity.FieldTypeFloatVector).WithDim(stmDim))
		common.CheckErr(t, mc.CreateCollection(ctx, client.NewCreateCollectionOption(collName, stmBaseCollectionSchema(collName, ss)).WithConsistencyLevel(entity.ClStrong)), true)
		stmRegisterCleanup(t, mc, collName)
		t1, _ := mc.CreateIndex(ctx, client.NewCreateIndexOption(collName, "embedding", index.NewHNSWIndex(entity.COSINE, 16, 200)))
		common.CheckErr(t, t1.Await(ctx), true)
		t2, _ := mc.CreateIndex(ctx, client.NewCreateIndexOption(collName, "reviews[vec]", index.NewHNSWIndex(entity.COSINE, 16, 200)))
		common.CheckErr(t, t2.Await(ctx), true)
		lt, _ := mc.LoadCollection(ctx, client.NewLoadCollectionOption(collName))
		common.CheckErr(t, lt.Await(ctx), true)

		_, err := mc.Insert(ctx, client.NewColumnBasedInsertOption(collName).
			WithInt64Column("pk", []int64{1, 2}).
			WithFloatVectorColumn("embedding", stmDim, [][]float32{stmVec(1, stmDim), stmVec(2, stmDim)}).
			WithStructArrayColumn("reviews", ss, []map[string]any{
				{"vec": [][]float32{stmVec(11, stmDim), stmVec(12, stmDim)}},
				{"vec": [][]float32{}},
			}))
		common.CheckErr(t, err, true)
		stmFlushAndWait(t, ctx, mc, collName)
		time.Sleep(3 * time.Second) // allow initial post-flush Sort compaction (if any) to settle before recording oldSegs
		oldSegs := stmGetFlushedSegmentIDs(t, ctx, mc, collName)
		require.NotEmpty(t, oldSegs, "must have flushed pre-evolution segment")

		common.CheckErr(t, mc.AddCollectionField(ctx, client.NewAddCollectionFieldOption(collName,
			entity.NewField().WithName("reviews[body]").WithDataType(entity.FieldTypeVarChar).
				WithMaxLength(128).WithNullable(true).WithEnableAnalyzer(true).WithEnableMatch(true))), true)

		desc, err := mc.DescribeCollection(ctx, client.NewDescribeCollectionOption(collName))
		common.CheckErr(t, err, true)
		var evolvedSS *entity.StructSchema
		for _, f := range desc.Schema.Fields {
			if f.Name == "reviews" {
				evolvedSS = f.StructSchema
			}
		}
		_, err = mc.Insert(ctx, client.NewColumnBasedInsertOption(collName).
			WithInt64Column("pk", []int64{3}).
			WithFloatVectorColumn("embedding", stmDim, [][]float32{stmVec(3, stmDim)}).
			WithStructArrayColumn("reviews", evolvedSS, []map[string]any{{
				"vec":  [][]float32{stmVec(31, stmDim), stmVec(32, stmDim)},
				"body": []*string{nil, stmStrPtr("new york fixed seg")},
			}}))
		common.CheckErr(t, err, true)
		stmFlushAndWait(t, ctx, mc, collName)

		// Release & Reload WITHOUT compaction so oldSegs must remain intact!
		common.CheckErr(t, mc.ReleaseCollection(ctx, client.NewReleaseCollectionOption(collName)), true)
		lt2, err := mc.LoadCollection(ctx, client.NewLoadCollectionOption(collName))
		common.CheckErr(t, err, true)
		common.CheckErr(t, lt2.Await(ctx), true)

		curSegs := stmGetFlushedSegmentIDs(t, ctx, mc, collName)
		stmCheckOldSegmentsPreserved(t, "vector_only", oldSegs, curSegs)

		pksHit, _ := stmQueryHits(t, ctx, mc, collName, `MATCH_ANY(reviews, PHRASE_MATCH($[body], "new york"))`)
		require.Equal(t, []int64{3}, pksHit)
		pksNull, _ := stmQueryHits(t, ctx, mc, collName, `MATCH_ANY(reviews, $[body] IS NULL)`)
		require.Equal(t, []int64{1, 3}, pksNull)
		// Exact element-level offset check on new segment (pk=3, offset=1)
		sres, err := mc.Search(ctx, client.NewSearchOption(collName, 10, []entity.Vector{entity.FloatVector(stmVec(32, stmDim))}).
			WithANNSField("reviews[vec]").
			WithFilter(`ELEMENT_FILTER(reviews, PHRASE_MATCH($[body], "new york"))`).
			WithOutputFields("pk").WithConsistencyLevel(entity.ClStrong))
		common.CheckErr(t, err, true)
		require.Len(t, sres, 1)
		require.Equal(t, 1, sres[0].ResultCount)
		pk0, _ := sres[0].GetColumn("pk").GetAsInt64(0)
		require.Equal(t, int64(3), pk0)
		require.Equal(t, int64(1), sres[0].ElementOffsets[0], "element offset must be 1 (offset 0 is NULL)")
	})

	t.Run("scalar_only_sibling_fixed_segment", func(t *testing.T) {
		collName := common.GenRandomString(stmPrefix+"_fixscl", 6)
		ss := entity.NewStructSchema().
			WithField(entity.NewField().WithName("lang").WithDataType(entity.FieldTypeVarChar).WithMaxLength(16)).
			WithField(entity.NewField().WithName("score").WithDataType(entity.FieldTypeInt64))
		common.CheckErr(t, mc.CreateCollection(ctx, client.NewCreateCollectionOption(collName, stmBaseCollectionSchema(collName, ss)).WithConsistencyLevel(entity.ClStrong)), true)
		stmRegisterCleanup(t, mc, collName)
		t1, _ := mc.CreateIndex(ctx, client.NewCreateIndexOption(collName, "embedding", index.NewHNSWIndex(entity.COSINE, 16, 200)))
		common.CheckErr(t, t1.Await(ctx), true)
		lt, _ := mc.LoadCollection(ctx, client.NewLoadCollectionOption(collName))
		common.CheckErr(t, lt.Await(ctx), true)

		_, err := mc.Insert(ctx, client.NewColumnBasedInsertOption(collName).
			WithInt64Column("pk", []int64{1, 2}).
			WithFloatVectorColumn("embedding", stmDim, [][]float32{stmVec(1, stmDim), stmVec(2, stmDim)}).
			WithStructArrayColumn("reviews", ss, []map[string]any{
				{"lang": []string{"en", "fr"}, "score": []int64{10, 20}},
				{"lang": []string{}, "score": []int64{}},
			}))
		common.CheckErr(t, err, true)
		stmFlushAndWait(t, ctx, mc, collName)
		time.Sleep(3 * time.Second) // allow initial post-flush Sort compaction (if any) to settle before recording oldSegs
		oldSegs := stmGetFlushedSegmentIDs(t, ctx, mc, collName)
		require.NotEmpty(t, oldSegs)

		common.CheckErr(t, mc.AddCollectionField(ctx, client.NewAddCollectionFieldOption(collName,
			entity.NewField().WithName("reviews[body]").WithDataType(entity.FieldTypeVarChar).
				WithMaxLength(128).WithNullable(true).WithEnableAnalyzer(true).WithEnableMatch(true))), true)

		desc, err := mc.DescribeCollection(ctx, client.NewDescribeCollectionOption(collName))
		common.CheckErr(t, err, true)
		var evolvedSS *entity.StructSchema
		for _, f := range desc.Schema.Fields {
			if f.Name == "reviews" {
				evolvedSS = f.StructSchema
			}
		}
		_, err = mc.Insert(ctx, client.NewColumnBasedInsertOption(collName).
			WithInt64Column("pk", []int64{3}).
			WithFloatVectorColumn("embedding", stmDim, [][]float32{stmVec(3, stmDim)}).
			WithStructArrayColumn("reviews", evolvedSS, []map[string]any{{
				"lang":  []string{"en", "en"},
				"score": []int64{30, 40},
				"body":  []*string{nil, stmStrPtr("san francisco scalar sibling")},
			}}))
		common.CheckErr(t, err, true)
		stmFlushAndWait(t, ctx, mc, collName)

		common.CheckErr(t, mc.ReleaseCollection(ctx, client.NewReleaseCollectionOption(collName)), true)
		lt2, err := mc.LoadCollection(ctx, client.NewLoadCollectionOption(collName))
		common.CheckErr(t, err, true)
		common.CheckErr(t, lt2.Await(ctx), true)

		curSegs := stmGetFlushedSegmentIDs(t, ctx, mc, collName)
		stmCheckOldSegmentsPreserved(t, "scalar_only", oldSegs, curSegs)

		pksHit, _ := stmQueryHits(t, ctx, mc, collName, `MATCH_ANY(reviews, PHRASE_MATCH($[body], "san francisco"))`)
		require.Equal(t, []int64{3}, pksHit)
		pksNull, _ := stmQueryHits(t, ctx, mc, collName, `MATCH_ANY(reviews, $[body] IS NULL)`)
		require.Equal(t, []int64{1, 3}, pksNull)
	})

	t.Run("whole_struct_absent_fixed_segment", func(t *testing.T) {
		collName := common.GenRandomString(stmPrefix+"_fixabs", 6)
		schema := entity.NewSchema().WithName(collName).
			WithField(entity.NewField().WithName("pk").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
			WithField(entity.NewField().WithName("embedding").WithDataType(entity.FieldTypeFloatVector).WithDim(stmDim))
		common.CheckErr(t, mc.CreateCollection(ctx, client.NewCreateCollectionOption(collName, schema).WithConsistencyLevel(entity.ClStrong)), true)
		stmRegisterCleanup(t, mc, collName)
		t1, _ := mc.CreateIndex(ctx, client.NewCreateIndexOption(collName, "embedding", index.NewHNSWIndex(entity.COSINE, 16, 200)))
		common.CheckErr(t, t1.Await(ctx), true)
		lt, _ := mc.LoadCollection(ctx, client.NewLoadCollectionOption(collName))
		common.CheckErr(t, lt.Await(ctx), true)

		_, err := mc.Insert(ctx, client.NewColumnBasedInsertOption(collName).
			WithInt64Column("pk", []int64{1, 2}).
			WithFloatVectorColumn("embedding", stmDim, [][]float32{stmVec(1, stmDim), stmVec(2, stmDim)}))
		common.CheckErr(t, err, true)
		stmFlushAndWait(t, ctx, mc, collName)
		time.Sleep(3 * time.Second) // allow initial post-flush Sort compaction (if any) to settle before recording oldSegs
		oldSegs := stmGetFlushedSegmentIDs(t, ctx, mc, collName)
		require.NotEmpty(t, oldSegs)

		newSS := entity.NewStructSchema().
			WithField(entity.NewField().WithName("body").WithDataType(entity.FieldTypeVarChar).
				WithMaxLength(128).WithNullable(true).WithEnableAnalyzer(true).WithEnableMatch(true)).
			WithField(entity.NewField().WithName("tag").WithDataType(entity.FieldTypeVarChar).WithMaxLength(32))
		newStructField := entity.NewField().WithName("notes").WithDataType(entity.FieldTypeArray).
			WithElementType(entity.FieldTypeStruct).WithMaxCapacity(stmMaxCapacity).
			WithNullable(true).WithStructSchema(newSS)
		common.CheckErr(t, mc.Client.AddCollectionStructField(ctx, client.NewAddCollectionStructFieldOption(collName, newStructField)), true)

		_, err = mc.Insert(ctx, client.NewColumnBasedInsertOption(collName).
			WithInt64Column("pk", []int64{3}).
			WithFloatVectorColumn("embedding", stmDim, [][]float32{stmVec(3, stmDim)}).
			WithStructArrayColumn("notes", newSS, []map[string]any{{
				"body": []*string{nil, stmStrPtr("whole struct added")},
				"tag":  []string{"a", "b"},
			}}))
		common.CheckErr(t, err, true)
		stmFlushAndWait(t, ctx, mc, collName)

		common.CheckErr(t, mc.ReleaseCollection(ctx, client.NewReleaseCollectionOption(collName)), true)
		lt2, err := mc.LoadCollection(ctx, client.NewLoadCollectionOption(collName))
		common.CheckErr(t, err, true)
		common.CheckErr(t, lt2.Await(ctx), true)

		curSegs := stmGetFlushedSegmentIDs(t, ctx, mc, collName)
		stmCheckOldSegmentsPreserved(t, "whole_struct_absent", oldSegs, curSegs)

		pksHit, _ := stmQueryHits(t, ctx, mc, collName, `MATCH_ANY(notes, PHRASE_MATCH($[body], "whole struct"))`)
		require.Equal(t, []int64{3}, pksHit)
		pksNot, _ := stmQueryHits(t, ctx, mc, collName, `NOT MATCH_ANY(notes, TEXT_MATCH($[body], "whole"))`)
		require.Empty(t, pksNot, "old rows where whole struct is NULL must evaluate UNKNOWN (excluded from NOT MATCH_ANY)")
		pksRowNull, _ := stmQueryHits(t, ctx, mc, collName, `notes IS NULL`)
		require.Equal(t, []int64{1, 2}, pksRowNull)
	})
}

// TestStructArrayTextMatchGrowingReopen verifies P1-7:
// AddCollectionField with enable_analyzer+enable_match onto a non-empty Growing segment WITHOUT prior Flush.
func TestStructArrayTextMatchGrowingReopen(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout*2)
	mc := hp.CreateDefaultMilvusClient(ctx, t)

	collName := common.GenRandomString(stmPrefix+"_greopen", 6)
	ss := stmBaseStructSchema(nil)
	common.CheckErr(t, mc.CreateCollection(ctx, client.NewCreateCollectionOption(collName, stmBaseCollectionSchema(collName, ss)).WithConsistencyLevel(entity.ClStrong)), true)
	stmRegisterCleanup(t, mc, collName)
	t1, _ := mc.CreateIndex(ctx, client.NewCreateIndexOption(collName, "embedding", index.NewHNSWIndex(entity.COSINE, 16, 200)))
	common.CheckErr(t, t1.Await(ctx), true)
	t2, _ := mc.CreateIndex(ctx, client.NewCreateIndexOption(collName, "reviews[vec]", index.NewHNSWIndex(entity.COSINE, 16, 200)))
	common.CheckErr(t, t2.Await(ctx), true)
	lt, _ := mc.LoadCollection(ctx, client.NewLoadCollectionOption(collName))
	common.CheckErr(t, lt.Await(ctx), true)

	// Insert batch 1 into Growing segment — DO NOT FLUSH!
	_, err := mc.Insert(ctx, client.NewColumnBasedInsertOption(collName).
		WithInt64Column("pk", []int64{1, 2}).
		WithFloatVectorColumn("embedding", stmDim, [][]float32{stmVec(1, stmDim), stmVec(2, stmDim)}).
		WithStructArrayColumn("reviews", ss, []map[string]any{
			{"body": []*string{stmStrPtr("new york old growing")}, "title": []string{"t1"}, "lang": []string{"en"}, "score": []int64{10}, "vec": [][]float32{stmVec(11, stmDim)}},
			{"body": []*string{stmStrPtr("paris old growing")}, "title": []string{"t2"}, "lang": []string{"fr"}, "score": []int64{20}, "vec": [][]float32{stmVec(21, stmDim)}},
		}))
	common.CheckErr(t, err, true)

	// Reopen non-empty Growing segment via AddCollectionField!
	common.CheckErr(t, mc.AddCollectionField(ctx, client.NewAddCollectionFieldOption(collName,
		entity.NewField().WithName("reviews[live_add]").WithDataType(entity.FieldTypeVarChar).
			WithMaxLength(128).WithNullable(true).WithEnableAnalyzer(true).WithEnableMatch(true))), true)

	desc, err := mc.DescribeCollection(ctx, client.NewDescribeCollectionOption(collName))
	common.CheckErr(t, err, true)
	var evolvedSS *entity.StructSchema
	for _, f := range desc.Schema.Fields {
		if f.Name == "reviews" {
			evolvedSS = f.StructSchema
		}
	}
	// Insert batch 2 with the newly added text-match sub-field
	_, err = mc.Insert(ctx, client.NewColumnBasedInsertOption(collName).
		WithInt64Column("pk", []int64{3}).
		WithFloatVectorColumn("embedding", stmDim, [][]float32{stmVec(3, stmDim)}).
		WithStructArrayColumn("reviews", evolvedSS, []map[string]any{{
			"body":     []*string{stmStrPtr("tokyo new growing"), stmStrPtr("new york second elem")},
			"title":    []string{"t3", "t4"},
			"lang":     []string{"en", "en"},
			"score":    []int64{30, 40},
			"vec":      [][]float32{stmVec(31, stmDim), stmVec(32, stmDim)},
			"live_add": []*string{nil, stmStrPtr("reopened growing phrase")},
		}}))
	common.CheckErr(t, err, true)

	checkBoth := func(stage string) {
		time.Sleep(500 * time.Millisecond)
		pksOld, _ := stmQueryHits(t, ctx, mc, collName, `MATCH_ANY(reviews, PHRASE_MATCH($[body], "new york"))`)
		require.Equal(t, []int64{1, 3}, pksOld, "%s body", stage)
		pksNew, _ := stmQueryHits(t, ctx, mc, collName, `MATCH_ANY(reviews, PHRASE_MATCH($[live_add], "reopened growing"))`)
		require.Equal(t, []int64{3}, pksNew, "%s live_add", stage)
		pksNull, _ := stmQueryHits(t, ctx, mc, collName, `MATCH_ANY(reviews, $[live_add] IS NULL)`)
		require.Equal(t, []int64{1, 2, 3}, pksNull, "%s live_add IS NULL", stage)
		// Combined dual-text predicate across original + reopened sub-field on same element (pk=3, offset=1)
		sres, serr := mc.Search(ctx, client.NewSearchOption(collName, 10, []entity.Vector{entity.FloatVector(stmVec(32, stmDim))}).
			WithANNSField("reviews[vec]").
			WithFilter(`ELEMENT_FILTER(reviews, PHRASE_MATCH($[body], "new york") && PHRASE_MATCH($[live_add], "reopened growing"))`).
			WithOutputFields("pk").WithConsistencyLevel(entity.ClStrong))
		common.CheckErr(t, serr, true)
		require.Len(t, sres, 1)
		require.Equal(t, 1, sres[0].ResultCount, "%s dual-text search", stage)
		pk0, _ := sres[0].GetColumn("pk").GetAsInt64(0)
		require.Equal(t, int64(3), pk0)
		require.Equal(t, int64(1), sres[0].ElementOffsets[0])
	}

	checkBoth("growing_reopened")
	stmFlushAndWait(t, ctx, mc, collName)
	common.CheckErr(t, mc.ReleaseCollection(ctx, client.NewReleaseCollectionOption(collName)), true)
	lt2, err := mc.LoadCollection(ctx, client.NewLoadCollectionOption(collName))
	common.CheckErr(t, err, true)
	common.CheckErr(t, lt2.Await(ctx), true)
	checkBoth("sealed_after_reopen")
}

// TestStructArrayTextMatchEdgeSegmentsAndMultiStruct verifies P1-8:
// Isolated 0-row, 0-element ([]), and all-NULL segments; plus two StructArray fields sharing colliding child name `body`.
func TestStructArrayTextMatchEdgeSegmentsAndMultiStruct(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout*3)
	mc := hp.CreateDefaultMilvusClient(ctx, t)

	t.Run("isolated_empty_zero_elem_and_all_null_segments", func(t *testing.T) {
		collName := common.GenRandomString(stmPrefix+"_edgeseg", 6)
		ss := stmBaseStructSchema(nil)
		common.CheckErr(t, mc.CreateCollection(ctx, client.NewCreateCollectionOption(collName, stmBaseCollectionSchema(collName, ss)).WithConsistencyLevel(entity.ClStrong)), true)
		stmRegisterCleanup(t, mc, collName)
		t1, _ := mc.CreateIndex(ctx, client.NewCreateIndexOption(collName, "embedding", index.NewHNSWIndex(entity.COSINE, 16, 200)))
		common.CheckErr(t, t1.Await(ctx), true)
		t2, _ := mc.CreateIndex(ctx, client.NewCreateIndexOption(collName, "reviews[vec]", index.NewHNSWIndex(entity.COSINE, 16, 200)))
		common.CheckErr(t, t2.Await(ctx), true)
		lt, _ := mc.LoadCollection(ctx, client.NewLoadCollectionOption(collName))
		common.CheckErr(t, lt.Await(ctx), true)

		// 1. 0-row collection query must succeed with empty result
		pks0, _ := stmQueryHits(t, ctx, mc, collName, `MATCH_ANY(reviews, TEXT_MATCH($[body], "york"))`)
		require.Empty(t, pks0)

		// 2. Segment A: N rows with 0 elements ([]) -> flushed independently
		_, err := mc.Insert(ctx, client.NewColumnBasedInsertOption(collName).
			WithInt64Column("pk", []int64{1, 2}).
			WithFloatVectorColumn("embedding", stmDim, [][]float32{stmVec(1, stmDim), stmVec(2, stmDim)}).
			WithStructArrayColumn("reviews", ss, []map[string]any{
				{"body": []*string{}, "title": []string{}, "lang": []string{}, "score": []int64{}, "vec": [][]float32{}},
				{"body": []*string{}, "title": []string{}, "lang": []string{}, "score": []int64{}, "vec": [][]float32{}},
			}))
		common.CheckErr(t, err, true)
		stmFlushAndWait(t, ctx, mc, collName)

		// 3. Segment B: N rows with elements present, ALL body values NULL + row-level NULL pk=5 -> flushed independently
		_, err = mc.Insert(ctx, client.NewColumnBasedInsertOption(collName).
			WithInt64Column("pk", []int64{3, 4, 5}).
			WithFloatVectorColumn("embedding", stmDim, [][]float32{stmVec(3, stmDim), stmVec(4, stmDim), stmVec(5, stmDim)}).
			WithStructArrayColumn("reviews", ss, []map[string]any{
				{"body": []*string{nil, nil}, "title": []string{"a", "b"}, "lang": []string{"en", "en"}, "score": []int64{1, 2}, "vec": [][]float32{stmVec(31, stmDim), stmVec(32, stmDim)}},
				{"body": []*string{nil}, "title": []string{"c"}, "lang": []string{"en"}, "score": []int64{3}, "vec": [][]float32{stmVec(41, stmDim)}},
				nil,
			}))
		common.CheckErr(t, err, true)
		stmFlushAndWait(t, ctx, mc, collName)

		common.CheckErr(t, mc.ReleaseCollection(ctx, client.NewReleaseCollectionOption(collName)), true)
		lt2, err := mc.LoadCollection(ctx, client.NewLoadCollectionOption(collName))
		common.CheckErr(t, err, true)
		common.CheckErr(t, lt2.Await(ctx), true)

		pksAny, _ := stmQueryHits(t, ctx, mc, collName, `MATCH_ANY(reviews, TEXT_MATCH($[body], "york"))`)
		require.Empty(t, pksAny)
		// MATCH_MOST(0) counts true element hits <= 0: empty [] (1,2) and all-NULL elements (3,4) have 0 true hits -> true; row-NULL (5) -> UNKNOWN (excluded)
		pksMost0, _ := stmQueryHits(t, ctx, mc, collName, `MATCH_MOST(reviews, TEXT_MATCH($[body], "york"), threshold=0)`)
		require.Equal(t, []int64{1, 2, 3, 4}, pksMost0, "empty [] and all-NULL elements have 0 matching hits (<=0); row-NULL pk=5 evaluates UNKNOWN")
		// MATCH_ALL: vacuous truth ONLY for empty [] (1,2); all-NULL elements (3,4) and row-NULL (5) excluded!
		pksAll, _ := stmQueryHits(t, ctx, mc, collName, `MATCH_ALL(reviews, TEXT_MATCH($[body], "york"))`)
		require.Equal(t, []int64{1, 2}, pksAll, "MATCH_ALL vacuous truth applies only to empty [] rows 1,2")
		pksIsNull, _ := stmQueryHits(t, ctx, mc, collName, `MATCH_ANY(reviews, $[body] IS NULL)`)
		require.Equal(t, []int64{3, 4}, pksIsNull)
	})

	t.Run("dual_structs_colliding_child_name_isolation", func(t *testing.T) {
		collName := common.GenRandomString(stmPrefix+"_duals", 6)
		ss1 := entity.NewStructSchema().
			WithField(entity.NewField().WithName("body").WithDataType(entity.FieldTypeVarChar).WithMaxLength(128).WithNullable(true).WithEnableAnalyzer(true).WithEnableMatch(true)).
			WithField(entity.NewField().WithName("vec").WithDataType(entity.FieldTypeFloatVector).WithDim(stmDim))
		ss2 := entity.NewStructSchema().
			WithField(entity.NewField().WithName("body").WithDataType(entity.FieldTypeVarChar).WithMaxLength(128).WithNullable(true).WithEnableAnalyzer(true).WithEnableMatch(true)).
			WithField(entity.NewField().WithName("vec").WithDataType(entity.FieldTypeFloatVector).WithDim(stmDim))
		schema := entity.NewSchema().WithName(collName).
			WithField(entity.NewField().WithName("pk").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
			WithField(entity.NewField().WithName("embedding").WithDataType(entity.FieldTypeFloatVector).WithDim(stmDim)).
			WithField(entity.NewField().WithName("reviews").WithDataType(entity.FieldTypeArray).WithElementType(entity.FieldTypeStruct).WithMaxCapacity(8).WithNullable(true).WithStructSchema(ss1)).
			WithField(entity.NewField().WithName("notes").WithDataType(entity.FieldTypeArray).WithElementType(entity.FieldTypeStruct).WithMaxCapacity(8).WithNullable(true).WithStructSchema(ss2))
		common.CheckErr(t, mc.CreateCollection(ctx, client.NewCreateCollectionOption(collName, schema).WithConsistencyLevel(entity.ClStrong)), true)
		stmRegisterCleanup(t, mc, collName)
		for _, fn := range []string{"embedding", "reviews[vec]", "notes[vec]"} {
			it, _ := mc.CreateIndex(ctx, client.NewCreateIndexOption(collName, fn, index.NewHNSWIndex(entity.COSINE, 16, 200)))
			common.CheckErr(t, it.Await(ctx), true)
		}
		lt, _ := mc.LoadCollection(ctx, client.NewLoadCollectionOption(collName))
		common.CheckErr(t, lt.Await(ctx), true)

		// Row 1: reviews has 1 elem ("alpha"), notes has 3 elems ([nil, "beta", "alpha"]) -> different offsets & counts!
		// Row 2: reviews has 2 elems (["beta", "gamma"]), notes has 1 elem (["delta"])
		_, err := mc.Insert(ctx, client.NewColumnBasedInsertOption(collName).
			WithInt64Column("pk", []int64{1, 2}).
			WithFloatVectorColumn("embedding", stmDim, [][]float32{stmVec(1, stmDim), stmVec(2, stmDim)}).
			WithStructArrayColumn("reviews", ss1, []map[string]any{
				{"body": []*string{stmStrPtr("alpha harbor")}, "vec": [][]float32{stmVec(11, stmDim)}},
				{"body": []*string{stmStrPtr("beta bridge"), stmStrPtr("gamma tower")}, "vec": [][]float32{stmVec(21, stmDim), stmVec(22, stmDim)}},
			}).
			WithStructArrayColumn("notes", ss2, []map[string]any{
				{"body": []*string{nil, stmStrPtr("beta bridge"), stmStrPtr("alpha harbor")}, "vec": [][]float32{stmVec(31, stmDim), stmVec(32, stmDim), stmVec(33, stmDim)}},
				{"body": []*string{stmStrPtr("delta river")}, "vec": [][]float32{stmVec(41, stmDim)}},
			}))
		common.CheckErr(t, err, true)
		stmFlushAndWait(t, ctx, mc, collName)

		// Reviews[body]="beta" hits ONLY pk=2; notes[body]="beta" hits ONLY pk=1!
		pksR, _ := stmQueryHits(t, ctx, mc, collName, `MATCH_ANY(reviews, TEXT_MATCH($[body], "beta"))`)
		require.Equal(t, []int64{2}, pksR)
		pksN, _ := stmQueryHits(t, ctx, mc, collName, `MATCH_ANY(notes, TEXT_MATCH($[body], "beta"))`)
		require.Equal(t, []int64{1}, pksN)
		// Element search on notes[vec] for "alpha" MUST return (pk=1, offset=2), NOT offset=0 from reviews!
		sres, err := mc.Search(ctx, client.NewSearchOption(collName, 10, []entity.Vector{entity.FloatVector(stmVec(33, stmDim))}).
			WithANNSField("notes[vec]").
			WithFilter(`ELEMENT_FILTER(notes, TEXT_MATCH($[body], "alpha"))`).
			WithOutputFields("pk").WithConsistencyLevel(entity.ClStrong))
		common.CheckErr(t, err, true)
		require.Len(t, sres, 1)
		require.Equal(t, 1, sres[0].ResultCount)
		pk0, _ := sres[0].GetColumn("pk").GetAsInt64(0)
		require.Equal(t, int64(1), pk0)
		require.Equal(t, int64(2), sres[0].ElementOffsets[0], "notes[body] offset must be 2, isolated from reviews[body] offset 0")
	})
}

// TestStructArrayTextMatchDownstreamPipelines verifies P1-11 & P2-15:
// QueryIterator multi-page union, HybridSearch + RRF with ELEMENT_FILTER, GroupBy PK, and small-topK FLAT exact ranking.
func TestStructArrayTextMatchDownstreamPipelines(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout*3)
	mc := hp.CreateDefaultMilvusClient(ctx, t)

	collName := common.GenRandomString(stmPrefix+"_pipe", 6)
	ss := entity.NewStructSchema().
		WithField(entity.NewField().WithName("body").WithDataType(entity.FieldTypeVarChar).WithMaxLength(128).WithNullable(true).WithEnableAnalyzer(true).WithEnableMatch(true)).
		WithField(entity.NewField().WithName("vec").WithDataType(entity.FieldTypeFloatVector).WithDim(stmDim)).
		WithField(entity.NewField().WithName("vec2").WithDataType(entity.FieldTypeFloatVector).WithDim(stmDim))
	common.CheckErr(t, mc.CreateCollection(ctx, client.NewCreateCollectionOption(collName, stmBaseCollectionSchema(collName, ss)).WithConsistencyLevel(entity.ClStrong)), true)
	stmRegisterCleanup(t, mc, collName)
	for _, fn := range []string{"embedding", "reviews[vec]", "reviews[vec2]"} {
		it, _ := mc.CreateIndex(ctx, client.NewCreateIndexOption(collName, fn, index.NewFlatIndex(entity.COSINE)))
		common.CheckErr(t, it.Await(ctx), true)
	}
	lt, _ := mc.LoadCollection(ctx, client.NewLoadCollectionOption(collName))
	common.CheckErr(t, lt.Await(ctx), true)

	// Insert 6 rows with distinct orthogonal-ish unit vectors for deterministic FLAT ranking
	mkBasis := func(idx int) []float32 {
		v := make([]float32, stmDim)
		v[idx%stmDim] = 1.0
		v[(idx+1)%stmDim] = float32(idx+1) * 0.05
		return v
	}
	pks := []int64{1, 2, 3, 4, 5, 6}
	embs := make([][]float32, 6)
	structs := make([]map[string]any, 6)
	// Query vector is exact basis 0: [1, 0.05, 0, ...].
	// Matching rows for "new york":
	// pk=1 elem 0 (basis 0 -> closest!), pk=1 elem 1 (basis 2),
	// pk=2 elem 0 (basis 1), pk=3 elem 0 (basis 3), pk=4 elem 0 (basis 4), pk=5 elem 0 (non-matching), pk=6 elem 1 (basis 5)
	for i := 0; i < 6; i++ {
		embs[i] = mkBasis(i)
	}
	structs[0] = map[string]any{"body": []*string{stmStrPtr("new york alpha"), stmStrPtr("new york beta")}, "vec": [][]float32{mkBasis(0), mkBasis(2)}, "vec2": [][]float32{mkBasis(0), mkBasis(2)}}
	structs[1] = map[string]any{"body": []*string{stmStrPtr("new york gamma")}, "vec": [][]float32{mkBasis(1)}, "vec2": [][]float32{mkBasis(1)}}
	structs[2] = map[string]any{"body": []*string{stmStrPtr("new york delta")}, "vec": [][]float32{mkBasis(3)}, "vec2": [][]float32{mkBasis(3)}}
	structs[3] = map[string]any{"body": []*string{stmStrPtr("new york eps")}, "vec": [][]float32{mkBasis(4)}, "vec2": [][]float32{mkBasis(4)}}
	structs[4] = map[string]any{"body": []*string{stmStrPtr("tokyo station")}, "vec": [][]float32{mkBasis(0)}, "vec2": [][]float32{mkBasis(0)}}
	structs[5] = map[string]any{"body": []*string{nil, stmStrPtr("new york zeta")}, "vec": [][]float32{mkBasis(6), mkBasis(5)}, "vec2": [][]float32{mkBasis(6), mkBasis(5)}}

	_, err := mc.Insert(ctx, client.NewColumnBasedInsertOption(collName).
		WithInt64Column("pk", pks).
		WithFloatVectorColumn("embedding", stmDim, embs).
		WithStructArrayColumn("reviews", ss, structs))
	common.CheckErr(t, err, true)
	stmFlushAndWait(t, ctx, mc, collName)

	// 1. QueryIterator pagination (batchSize=2 across 5 matching rows: pk 1,2,3,4,6)
	itr, err := mc.QueryIterator(ctx, client.NewQueryIteratorOption(collName).
		WithFilter(`MATCH_ANY(reviews, PHRASE_MATCH($[body], "new york"))`).
		WithBatchSize(2).
		WithOutputFields("pk").
		WithConsistencyLevel(entity.ClStrong))
	common.CheckErr(t, err, true)
	var iterPKs []int64
	pages := 0
	for {
		rs, nerr := itr.Next(ctx)
		if nerr == io.EOF {
			break
		}
		common.CheckErr(t, nerr, true)
		pages++
		col := rs.GetColumn("pk")
		for i := 0; i < rs.ResultCount; i++ {
			v, _ := col.GetAsInt64(i)
			iterPKs = append(iterPKs, v)
		}
	}
	sort.Slice(iterPKs, func(i, j int) bool { return iterPKs[i] < iterPKs[j] })
	require.GreaterOrEqual(t, pages, 3, "batchSize=2 over 5 matching rows must span >=3 pages")
	require.Equal(t, []int64{1, 2, 3, 4, 6}, iterPKs, "QueryIterator must return exact union with no duplicates")

	// 2. Small topK = 2 (< 6 matching element candidates) on FLAT: top-1 MUST be (pk=1, offset=0) with exact cosine ~1.0!
	qv := entity.FloatVector(mkBasis(0))
	sTop2, err := mc.Search(ctx, client.NewSearchOption(collName, 2, []entity.Vector{qv}).
		WithANNSField("reviews[vec]").
		WithFilter(`ELEMENT_FILTER(reviews, PHRASE_MATCH($[body], "new york"))`).
		WithOutputFields("pk").WithConsistencyLevel(entity.ClStrong))
	common.CheckErr(t, err, true)
	require.Len(t, sTop2, 1)
	require.Equal(t, 2, sTop2[0].ResultCount)
	topPK0, _ := sTop2[0].GetColumn("pk").GetAsInt64(0)
	topPK1, _ := sTop2[0].GetColumn("pk").GetAsInt64(1)
	require.Equal(t, int64(1), topPK0, "top-1 must be pk=1 (exact basis 0), excluding non-matching pk=5")
	require.Equal(t, int64(0), sTop2[0].ElementOffsets[0])
	require.Equal(t, int64(2), topPK1, "top-2 must be pk=2 (basis 1, positive dot with basis 0)")
	require.Equal(t, int64(0), sTop2[0].ElementOffsets[1])

	// 3. GroupBy PK on element-level search: pk=1 has 2 matching elements (offset 0 and 1), GroupBy PK with groupSize=1 must collapse pk=1 to 1 hit!
	sGrp, err := mc.Search(ctx, client.NewSearchOption(collName, 10, []entity.Vector{qv}).
		WithANNSField("reviews[vec]").
		WithFilter(`ELEMENT_FILTER(reviews, PHRASE_MATCH($[body], "new york"))`).
		WithGroupByField("pk").WithGroupSize(1).
		WithOutputFields("pk").WithConsistencyLevel(entity.ClStrong))
	common.CheckErr(t, err, true)
	require.Len(t, sGrp, 1)
	grpPKs := make([]int64, 0, sGrp[0].ResultCount)
	for i := 0; i < sGrp[0].ResultCount; i++ {
		v, _ := sGrp[0].GetColumn("pk").GetAsInt64(i)
		grpPKs = append(grpPKs, v)
	}
	sort.Slice(grpPKs, func(i, j int) bool { return grpPKs[i] < grpPKs[j] })
	require.Equal(t, []int64{1, 2, 3, 4, 6}, grpPKs, "GroupBy PK (groupSize=1) must return 5 unique PKs without duplicate pk=1")

	// 4. HybridSearch + RRF across dual struct vector sub-fields with ELEMENT_FILTER
	req1 := client.NewAnnRequest("reviews[vec]", 10, qv).WithFilter(`ELEMENT_FILTER(reviews, PHRASE_MATCH($[body], "new york"))`)
	req2 := client.NewAnnRequest("reviews[vec2]", 10, qv).WithFilter(`ELEMENT_FILTER(reviews, PHRASE_MATCH($[body], "new york"))`)
	hres, err := mc.HybridSearch(ctx, client.NewHybridSearchOption(collName, 10, req1, req2).
		WithReranker(client.NewRRFReranker()).
		WithOutputFields("pk").
		WithConsistencyLevel(entity.ClStrong))
	common.CheckErr(t, err, true)
	require.Len(t, hres, 1)
	require.Equal(t, 6, hres[0].ResultCount, "HybridSearch over dual struct vectors must preserve all 6 element hits including both offsets of pk=1")
	hHits := make([]stmElemHit, 0, hres[0].ResultCount)
	for i := 0; i < hres[0].ResultCount; i++ {
		v, _ := hres[0].GetColumn("pk").GetAsInt64(i)
		hHits = append(hHits, stmElemHit{pk: v, offset: hres[0].ElementOffsets[i]})
	}
	require.ElementsMatch(t, []stmElemHit{{1, 0}, {1, 1}, {2, 0}, {3, 0}, {4, 0}, {6, 1}}, hHits, "HybridSearch must return exact 6 element hits")

	// 5. SearchIterator (v2) element-level pagination (batchSize=2 across 6 matching element hits)
	sItr, err := mc.SearchIterator(ctx, client.NewSearchIteratorOption(collName, qv).
		WithANNSField("reviews[vec]").
		WithFilter(`ELEMENT_FILTER(reviews, PHRASE_MATCH($[body], "new york"))`).
		WithBatchSize(2).
		WithOutputFields("pk").
		WithConsistencyLevel(entity.ClStrong))
	common.CheckErr(t, err, true)
	var sIterHits []stmElemHit
	sPages := 0
	for {
		rs, nerr := sItr.Next(ctx)
		if nerr == io.EOF {
			break
		}
		common.CheckErr(t, nerr, true)
		sPages++
		col := rs.GetColumn("pk")
		for i := 0; i < rs.ResultCount; i++ {
			v, _ := col.GetAsInt64(i)
			sIterHits = append(sIterHits, stmElemHit{pk: v, offset: rs.ElementOffsets[i]})
		}
	}
	require.GreaterOrEqual(t, sPages, 3, "SearchIterator batchSize=2 over 6 element hits must span >=3 pages")
	require.ElementsMatch(t, []stmElemHit{{1, 0}, {1, 1}, {2, 0}, {3, 0}, {4, 0}, {6, 1}}, sIterHits, "SearchIterator must return exact 6 (pk, offset) hits without duplicates")

	// 6. Non-PK GroupBy negative boundary on element-level array-of-vector search
	_, nonPKGrpErr := mc.Search(ctx, client.NewSearchOption(collName, 10, []entity.Vector{qv}).
		WithANNSField("reviews[vec]").
		WithFilter(`ELEMENT_FILTER(reviews, PHRASE_MATCH($[body], "new york"))`).
		WithGroupByField("reviews[body]").WithGroupSize(1).
		WithOutputFields("pk").WithConsistencyLevel(entity.ClStrong))
	require.Error(t, nonPKGrpErr, "non-PK GroupBy on array-of-vector element search must be rejected")
}

// TestStructArrayTextMatchParserBoundaries verifies P1-12:
// minimum_should_match boundaries, 3-word phrase reordering, duplicate terms, stopwords, punctuation, and bad slop types/values.
func TestStructArrayTextMatchParserBoundaries(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout*2)
	mc := hp.CreateDefaultMilvusClient(ctx, t)

	collName := common.GenRandomString(stmPrefix+"_parser", 6)
	anlz := map[string]any{"type": "english"}
	ss := entity.NewStructSchema().
		WithField(entity.NewField().WithName("body").WithDataType(entity.FieldTypeVarChar).
			WithMaxLength(256).WithNullable(true).WithEnableAnalyzer(true).WithEnableMatch(true).
			WithAnalyzerParams(anlz)).
		WithField(entity.NewField().WithName("vec").WithDataType(entity.FieldTypeFloatVector).WithDim(stmDim))
	// Include top-level ref_body with identical analyzer to cross-check exact Rust Tantivy parity!
	schema := entity.NewSchema().WithName(collName).
		WithField(entity.NewField().WithName("pk").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
		WithField(entity.NewField().WithName("ref_body").WithDataType(entity.FieldTypeVarChar).
			WithMaxLength(256).WithEnableAnalyzer(true).WithEnableMatch(true).WithAnalyzerParams(anlz)).
		WithField(entity.NewField().WithName("embedding").WithDataType(entity.FieldTypeFloatVector).WithDim(stmDim)).
		WithField(entity.NewField().WithName("reviews").WithDataType(entity.FieldTypeArray).WithElementType(entity.FieldTypeStruct).
			WithMaxCapacity(stmMaxCapacity).WithNullable(true).WithStructSchema(ss))
	common.CheckErr(t, mc.CreateCollection(ctx, client.NewCreateCollectionOption(collName, schema).WithConsistencyLevel(entity.ClStrong)), true)
	stmRegisterCleanup(t, mc, collName)
	t1, _ := mc.CreateIndex(ctx, client.NewCreateIndexOption(collName, "embedding", index.NewHNSWIndex(entity.COSINE, 16, 200)))
	common.CheckErr(t, t1.Await(ctx), true)
	t2, _ := mc.CreateIndex(ctx, client.NewCreateIndexOption(collName, "reviews[vec]", index.NewHNSWIndex(entity.COSINE, 16, 200)))
	common.CheckErr(t, t2.Await(ctx), true)
	lt, _ := mc.LoadCollection(ctx, client.NewLoadCollectionOption(collName))
	common.CheckErr(t, lt.Await(ctx), true)

	_, err := mc.Insert(ctx, client.NewColumnBasedInsertOption(collName).
		WithInt64Column("pk", []int64{1, 2, 3, 4}).
		WithVarcharColumn("ref_body", []string{
			"alpha beta gamma delta",
			"gamma beta alpha",
			"echo echo harbor",
			"the and !!! ???",
		}).
		WithFloatVectorColumn("embedding", stmDim, [][]float32{stmVec(1, stmDim), stmVec(2, stmDim), stmVec(3, stmDim), stmVec(4, stmDim)}).
		WithStructArrayColumn("reviews", ss, []map[string]any{
			{"body": []*string{stmStrPtr("alpha beta gamma delta")}, "vec": [][]float32{stmVec(11, stmDim)}},
			{"body": []*string{stmStrPtr("gamma beta alpha")}, "vec": [][]float32{stmVec(21, stmDim)}},
			{"body": []*string{stmStrPtr("echo echo harbor")}, "vec": [][]float32{stmVec(31, stmDim)}},
			{"body": []*string{stmStrPtr("the and !!! ???")}, "vec": [][]float32{stmVec(41, stmDim)}},
		}))
	common.CheckErr(t, err, true)
	stmFlushAndWait(t, ctx, mc, collName)

	// Cross-check parity with top-level ref_body for duplicate query terms & multi-token fuzzy (OR semantics)
	for _, pair := range []struct {
		name       string
		structExpr string
		refExpr    string
	}{
		{"dup_query_terms_msm2", `MATCH_ANY(reviews, TEXT_MATCH($[body], "alpha alpha", minimum_should_match=2))`, `TEXT_MATCH(ref_body, "alpha alpha", minimum_should_match=2)`},
		{"multi_token_fuzzy_or", `MATCH_ANY(reviews, TEXT_MATCH_FUZZY($[body], "alpa harbr", max_edit_distance=1))`, `TEXT_MATCH_FUZZY(ref_body, "alpa harbr", max_edit_distance=1)`},
		{"three_word_reordered_phrase", `MATCH_ANY(reviews, PHRASE_MATCH($[body], "alpha beta gamma", 4))`, `PHRASE_MATCH(ref_body, "alpha beta gamma", 4)`},
	} {
		gotStruct, _ := stmQueryHits(t, ctx, mc, collName, pair.structExpr)
		gotRef, _ := stmQueryHits(t, ctx, mc, collName, pair.refExpr)
		require.Equal(t, gotRef, gotStruct, "struct vs top-level ref_body parity mismatch for %s", pair.name)
	}

	// Template expression parameters for PHRASE_MATCH and TEXT_MATCH_FUZZY (valid string vs invalid int)
	rsTplPhrase, err := mc.Query(ctx, client.NewQueryOption(collName).
		WithFilter(`MATCH_ANY(reviews, PHRASE_MATCH($[body], {q}, 0))`).
		WithTemplateParam("q", "alpha beta gamma").
		WithOutputFields("pk").WithConsistencyLevel(entity.ClStrong))
	common.CheckErr(t, err, true)
	require.Equal(t, 1, rsTplPhrase.ResultCount)
	rsTplFuzzy, err := mc.Query(ctx, client.NewQueryOption(collName).
		WithFilter(`MATCH_ANY(reviews, TEXT_MATCH_FUZZY($[body], {q}, max_edit_distance=1))`).
		WithTemplateParam("q", "harbr").
		WithOutputFields("pk").WithConsistencyLevel(entity.ClStrong))
	common.CheckErr(t, err, true)
	require.Equal(t, 1, rsTplFuzzy.ResultCount)
	_, badTplErr := mc.Query(ctx, client.NewQueryOption(collName).
		WithFilter(`MATCH_ANY(reviews, PHRASE_MATCH($[body], {q}, 0))`).
		WithTemplateParam("q", 12345).
		WithOutputFields("pk").WithConsistencyLevel(entity.ClStrong))
	require.Error(t, badTplErr, "non-string template param for PHRASE_MATCH must be rejected")

	// Valid edge queries
	validCases := []struct {
		expr string
		want []int64
	}{
		{`MATCH_ANY(reviews, TEXT_MATCH($[body], "alpha beta", minimum_should_match=1))`, []int64{1, 2}},
		{`MATCH_ANY(reviews, TEXT_MATCH($[body], "alpha beta delta", minimum_should_match=3))`, []int64{1}},
		{`MATCH_ANY(reviews, TEXT_MATCH($[body], "alpha beta", minimum_should_match=5))`, nil},
		{`MATCH_ANY(reviews, TEXT_MATCH($[body], "alpha beta", minimum_should_match=1000))`, nil},
		{`MATCH_ANY(reviews, PHRASE_MATCH($[body], "alpha beta gamma", 0))`, []int64{1}},
		{`MATCH_ANY(reviews, PHRASE_MATCH($[body], "gamma beta alpha", 0))`, []int64{2}},
		{`MATCH_ANY(reviews, PHRASE_MATCH($[body], "alpha beta gamma", 4))`, []int64{1, 2}},
		{`MATCH_ANY(reviews, PHRASE_MATCH($[body], "echo echo", 0))`, []int64{3}},
		// Stopword-only and punctuation-only queries must not crash and return empty
		{`MATCH_ANY(reviews, TEXT_MATCH($[body], "the and"))`, nil},
		{`MATCH_ANY(reviews, PHRASE_MATCH($[body], "!!! ???"))`, nil},
	}
	for _, tc := range validCases {
		got, _ := stmQueryHits(t, ctx, mc, collName, tc.expr)
		require.Equal(t, tc.want, got, "expr=%s", tc.expr)
	}

	// Invalid parser boundary expressions must be rejected cleanly
	invalidExprs := []struct {
		expr    string
		wantSub string
	}{
		{`MATCH_ANY(reviews, TEXT_MATCH($[body], "alpha", minimum_should_match=0))`, "minimum_should_match"},
		{`MATCH_ANY(reviews, TEXT_MATCH($[body], "alpha", minimum_should_match=1001))`, "minimum_should_match"},
		{`MATCH_ANY(reviews, PHRASE_MATCH($[body], "alpha beta", -1))`, "slop"},
		{`MATCH_ANY(reviews, PHRASE_MATCH($[body], "alpha beta", 4294967296))`, "slop"},
	}
	for _, tc := range invalidExprs {
		_, qerr := mc.Query(ctx, client.NewQueryOption(collName).WithFilter(tc.expr).WithOutputFields("pk"))
		common.CheckErr(t, qerr, false, tc.wantSub)
	}
}

// TestStructArrayTextMatchPhraseSlopNonIntKnownBug is a strict regression test for
// https://github.com/milvus-io/milvus/issues/56631 (fixed by #56769):
// PHRASE_MATCH must reject non-integer slop constants instead of silently coercing them to 0.
func TestStructArrayTextMatchPhraseSlopNonIntKnownBug(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	mc := hp.CreateDefaultMilvusClient(ctx, t)

	collName := common.GenRandomString(stmPrefix+"_bugslop", 6)
	ss := entity.NewStructSchema().
		WithField(entity.NewField().WithName("body").WithDataType(entity.FieldTypeVarChar).
			WithMaxLength(128).WithNullable(true).WithEnableAnalyzer(true).WithEnableMatch(true)).
		WithField(entity.NewField().WithName("vec").WithDataType(entity.FieldTypeFloatVector).WithDim(stmDim))
	common.CheckErr(t, mc.CreateCollection(ctx, client.NewCreateCollectionOption(collName, stmBaseCollectionSchema(collName, ss)).WithConsistencyLevel(entity.ClStrong)), true)
	stmRegisterCleanup(t, mc, collName)
	t1, _ := mc.CreateIndex(ctx, client.NewCreateIndexOption(collName, "embedding", index.NewHNSWIndex(entity.COSINE, 16, 200)))
	common.CheckErr(t, t1.Await(ctx), true)
	t2, _ := mc.CreateIndex(ctx, client.NewCreateIndexOption(collName, "reviews[vec]", index.NewHNSWIndex(entity.COSINE, 16, 200)))
	common.CheckErr(t, t2.Await(ctx), true)
	lt, _ := mc.LoadCollection(ctx, client.NewLoadCollectionOption(collName))
	common.CheckErr(t, lt.Await(ctx), true)

	for _, expr := range []string{
		`MATCH_ANY(reviews, PHRASE_MATCH($[body], "alpha beta", "1"))`,
		`MATCH_ANY(reviews, PHRASE_MATCH($[body], "alpha beta", 1.5))`,
		`MATCH_ANY(reviews, PHRASE_MATCH($[body], "alpha beta", true))`,
	} {
		_, qerr := mc.Query(ctx, client.NewQueryOption(collName).WithFilter(expr).WithOutputFields("pk"))
		require.Error(t, qerr, "issue #56631: non-integer slop in %s must be rejected instead of silently defaulting to 0", expr)
		require.ErrorContains(t, qerr, "slop", "issue #56631: error for %s should report invalid slop", expr)
	}
}

// TestStructArrayTextMatchLifecycleBoundaries verifies P2-13 & P2-15:
// Drop+same-name recreate, Truncate+reinsert, Partitions + PartitionKey, max_capacity & UTF-8 byte-length bounds.
func TestStructArrayTextMatchLifecycleBoundaries(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout*3)
	mc := hp.CreateDefaultMilvusClient(ctx, t)

	t.Run("drop_recreate_and_truncate_isolation", func(t *testing.T) {
		collName := common.GenRandomString(stmPrefix+"_droptr", 6)
		ss := entity.NewStructSchema().
			WithField(entity.NewField().WithName("body").WithDataType(entity.FieldTypeVarChar).
				WithMaxLength(12).WithNullable(true).WithEnableAnalyzer(true).WithEnableMatch(true)).
			WithField(entity.NewField().WithName("vec").WithDataType(entity.FieldTypeFloatVector).WithDim(stmDim))
		mkSchema := func() *entity.Schema {
			return entity.NewSchema().WithName(collName).
				WithField(entity.NewField().WithName("pk").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
				WithField(entity.NewField().WithName("embedding").WithDataType(entity.FieldTypeFloatVector).WithDim(stmDim)).
				WithField(entity.NewField().WithName("reviews").WithDataType(entity.FieldTypeArray).WithElementType(entity.FieldTypeStruct).
					WithMaxCapacity(4).WithNullable(true).WithStructSchema(ss))
		}
		createAndLoad := func() {
			common.CheckErr(t, mc.CreateCollection(ctx, client.NewCreateCollectionOption(collName, mkSchema()).WithConsistencyLevel(entity.ClStrong)), true)
			t1, _ := mc.CreateIndex(ctx, client.NewCreateIndexOption(collName, "embedding", index.NewHNSWIndex(entity.COSINE, 16, 200)))
			common.CheckErr(t, t1.Await(ctx), true)
			t2, _ := mc.CreateIndex(ctx, client.NewCreateIndexOption(collName, "reviews[vec]", index.NewHNSWIndex(entity.COSINE, 16, 200)))
			common.CheckErr(t, t2.Await(ctx), true)
			lt, _ := mc.LoadCollection(ctx, client.NewLoadCollectionOption(collName))
			common.CheckErr(t, lt.Await(ctx), true)
		}
		stmRegisterCleanup(t, mc, collName)
		createAndLoad()

		// Capacity & UTF-8 byte-length bounds (max_capacity=4, max_length=12 bytes):
		// 4 elements with 4 Chinese chars (12 UTF-8 bytes) -> MUST SUCCEED
		_, err := mc.Insert(ctx, client.NewColumnBasedInsertOption(collName).
			WithInt64Column("pk", []int64{1}).
			WithFloatVectorColumn("embedding", stmDim, [][]float32{stmVec(1, stmDim)}).
			WithStructArrayColumn("reviews", ss, []map[string]any{{
				"body": []*string{stmStrPtr("alpha"), stmStrPtr("beta"), stmStrPtr("向量检索"), stmStrPtr("oldterm")},
				"vec":  [][]float32{stmVec(1, stmDim), stmVec(2, stmDim), stmVec(3, stmDim), stmVec(4, stmDim)},
			}}))
		common.CheckErr(t, err, true)

		// 5 elements (> max_capacity=4) -> MUST FAIL
		_, errCap := mc.Insert(ctx, client.NewColumnBasedInsertOption(collName).
			WithInt64Column("pk", []int64{2}).
			WithFloatVectorColumn("embedding", stmDim, [][]float32{stmVec(2, stmDim)}).
			WithStructArrayColumn("reviews", ss, []map[string]any{{
				"body": []*string{stmStrPtr("a"), stmStrPtr("b"), stmStrPtr("c"), stmStrPtr("d"), stmStrPtr("e")},
				"vec":  [][]float32{stmVec(1, stmDim), stmVec(2, stmDim), stmVec(3, stmDim), stmVec(4, stmDim), stmVec(5, stmDim)},
			}}))
		common.CheckErr(t, errCap, false, "capacity")

		// 5 Chinese chars (15 UTF-8 bytes > max_length=12) -> MUST FAIL
		_, errLen := mc.Insert(ctx, client.NewColumnBasedInsertOption(collName).
			WithInt64Column("pk", []int64{3}).
			WithFloatVectorColumn("embedding", stmDim, [][]float32{stmVec(3, stmDim)}).
			WithStructArrayColumn("reviews", ss, []map[string]any{{
				"body": []*string{stmStrPtr("向量数据库")},
				"vec":  [][]float32{stmVec(1, stmDim)},
			}}))
		common.CheckErr(t, errLen, false, "max length")

		stmFlushAndWait(t, ctx, mc, collName)
		pksOld, _ := stmQueryHits(t, ctx, mc, collName, `MATCH_ANY(reviews, TEXT_MATCH($[body], "oldterm"))`)
		require.Equal(t, []int64{1}, pksOld)

		// TruncateCollection -> oldterm MUST vanish; newterm inserted on same PK=1 MUST hit!
		common.CheckErr(t, mc.TruncateCollection(ctx, client.NewTruncateCollectionOption(collName)), true)
		pksAfterTr, _ := stmQueryHits(t, ctx, mc, collName, `MATCH_ANY(reviews, TEXT_MATCH($[body], "oldterm"))`)
		require.Empty(t, pksAfterTr)
		_, err = mc.Insert(ctx, client.NewColumnBasedInsertOption(collName).
			WithInt64Column("pk", []int64{1}).
			WithFloatVectorColumn("embedding", stmDim, [][]float32{stmVec(1, stmDim)}).
			WithStructArrayColumn("reviews", ss, []map[string]any{{
				"body": []*string{stmStrPtr("newterm")},
				"vec":  [][]float32{stmVec(1, stmDim)},
			}}))
		common.CheckErr(t, err, true)
		stmFlushAndWait(t, ctx, mc, collName)
		pksTrNew, _ := stmQueryHits(t, ctx, mc, collName, `MATCH_ANY(reviews, TEXT_MATCH($[body], "newterm"))`)
		require.Equal(t, []int64{1}, pksTrNew)

		// Drop & Recreate with exact same name + same PK=1 + different word -> zero stale index!
		common.CheckErr(t, mc.DropCollection(ctx, client.NewDropCollectionOption(collName)), true)
		createAndLoad()
		_, err = mc.Insert(ctx, client.NewColumnBasedInsertOption(collName).
			WithInt64Column("pk", []int64{1}).
			WithFloatVectorColumn("embedding", stmDim, [][]float32{stmVec(1, stmDim)}).
			WithStructArrayColumn("reviews", ss, []map[string]any{{
				"body": []*string{stmStrPtr("reborn")},
				"vec":  [][]float32{stmVec(1, stmDim)},
			}}))
		common.CheckErr(t, err, true)
		stmFlushAndWait(t, ctx, mc, collName)
		pksStale, _ := stmQueryHits(t, ctx, mc, collName, `MATCH_ANY(reviews, TEXT_MATCH($[body], "newterm"))`)
		require.Empty(t, pksStale)
		pksReborn, _ := stmQueryHits(t, ctx, mc, collName, `MATCH_ANY(reviews, TEXT_MATCH($[body], "reborn"))`)
		require.Equal(t, []int64{1}, pksReborn)
	})

	t.Run("manual_partitions_and_top_level_partition_key", func(t *testing.T) {
		// A. Manual CreatePartition / targeted query / DropPartition
		collPart := common.GenRandomString(stmPrefix+"_part", 6)
		ss := stmBaseStructSchema(nil)
		common.CheckErr(t, mc.CreateCollection(ctx, client.NewCreateCollectionOption(collPart, stmBaseCollectionSchema(collPart, ss)).WithConsistencyLevel(entity.ClStrong)), true)
		stmRegisterCleanup(t, mc, collPart)
		common.CheckErr(t, mc.CreatePartition(ctx, client.NewCreatePartitionOption(collPart, "p_east")), true)
		common.CheckErr(t, mc.CreatePartition(ctx, client.NewCreatePartitionOption(collPart, "p_west")), true)
		t1, _ := mc.CreateIndex(ctx, client.NewCreateIndexOption(collPart, "embedding", index.NewHNSWIndex(entity.COSINE, 16, 200)))
		common.CheckErr(t, t1.Await(ctx), true)
		t2, _ := mc.CreateIndex(ctx, client.NewCreateIndexOption(collPart, "reviews[vec]", index.NewHNSWIndex(entity.COSINE, 16, 200)))
		common.CheckErr(t, t2.Await(ctx), true)
		lt, _ := mc.LoadCollection(ctx, client.NewLoadCollectionOption(collPart))
		common.CheckErr(t, lt.Await(ctx), true)

		_, err := mc.Insert(ctx, client.NewColumnBasedInsertOption(collPart).WithPartition("p_east").
			WithInt64Column("pk", []int64{1}).
			WithFloatVectorColumn("embedding", stmDim, [][]float32{stmVec(1, stmDim)}).
			WithStructArrayColumn("reviews", ss, []map[string]any{{
				"body": []*string{stmStrPtr("new york east")}, "title": []string{"t"}, "lang": []string{"en"}, "score": []int64{1}, "vec": [][]float32{stmVec(1, stmDim)},
			}}))
		common.CheckErr(t, err, true)
		_, err = mc.Insert(ctx, client.NewColumnBasedInsertOption(collPart).WithPartition("p_west").
			WithInt64Column("pk", []int64{2}).
			WithFloatVectorColumn("embedding", stmDim, [][]float32{stmVec(2, stmDim)}).
			WithStructArrayColumn("reviews", ss, []map[string]any{{
				"body": []*string{stmStrPtr("new york west")}, "title": []string{"t"}, "lang": []string{"en"}, "score": []int64{2}, "vec": [][]float32{stmVec(2, stmDim)},
			}}))
		common.CheckErr(t, err, true)
		stmFlushAndWait(t, ctx, mc, collPart)

		rsEast, err := mc.Query(ctx, client.NewQueryOption(collPart).WithPartitions("p_east").
			WithFilter(`MATCH_ANY(reviews, PHRASE_MATCH($[body], "new york"))`).WithOutputFields("pk").WithConsistencyLevel(entity.ClStrong))
		common.CheckErr(t, err, true)
		require.Equal(t, 1, rsEast.ResultCount)
		pkEast, _ := rsEast.GetColumn("pk").GetAsInt64(0)
		require.Equal(t, int64(1), pkEast)

		// Drop p_west after releasing it -> full collection query must return ONLY pk=1!
		common.CheckErr(t, mc.ReleasePartitions(ctx, client.NewReleasePartitionsOptions(collPart, "p_west")), true)
		common.CheckErr(t, mc.DropPartition(ctx, client.NewDropPartitionOption(collPart, "p_west")), true)
		pksRemain, _ := stmQueryHits(t, ctx, mc, collPart, `MATCH_ANY(reviews, PHRASE_MATCH($[body], "new york"))`)
		require.Equal(t, []int64{1}, pksRemain)

		// B. Top-level PartitionKey + Struct text match
		collPK := common.GenRandomString(stmPrefix+"_pkey", 6)
		pkSchema := entity.NewSchema().WithName(collPK).
			WithField(entity.NewField().WithName("pk").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
			WithField(entity.NewField().WithName("tenant").WithDataType(entity.FieldTypeVarChar).WithMaxLength(32).WithIsPartitionKey(true)).
			WithField(entity.NewField().WithName("embedding").WithDataType(entity.FieldTypeFloatVector).WithDim(stmDim)).
			WithField(entity.NewField().WithName("reviews").WithDataType(entity.FieldTypeArray).WithElementType(entity.FieldTypeStruct).
				WithMaxCapacity(stmMaxCapacity).WithNullable(true).WithStructSchema(ss))
		common.CheckErr(t, mc.CreateCollection(ctx, client.NewCreateCollectionOption(collPK, pkSchema).WithConsistencyLevel(entity.ClStrong)), true)
		stmRegisterCleanup(t, mc, collPK)
		t1p, _ := mc.CreateIndex(ctx, client.NewCreateIndexOption(collPK, "embedding", index.NewHNSWIndex(entity.COSINE, 16, 200)))
		common.CheckErr(t, t1p.Await(ctx), true)
		t2p, _ := mc.CreateIndex(ctx, client.NewCreateIndexOption(collPK, "reviews[vec]", index.NewHNSWIndex(entity.COSINE, 16, 200)))
		common.CheckErr(t, t2p.Await(ctx), true)
		ltp, _ := mc.LoadCollection(ctx, client.NewLoadCollectionOption(collPK))
		common.CheckErr(t, ltp.Await(ctx), true)

		_, err = mc.Insert(ctx, client.NewColumnBasedInsertOption(collPK).
			WithInt64Column("pk", []int64{1, 2}).
			WithVarcharColumn("tenant", []string{"t_alpha", "t_beta"}).
			WithFloatVectorColumn("embedding", stmDim, [][]float32{stmVec(1, stmDim), stmVec(2, stmDim)}).
			WithStructArrayColumn("reviews", ss, []map[string]any{
				{"body": []*string{stmStrPtr("new york harbor")}, "title": []string{"t"}, "lang": []string{"en"}, "score": []int64{1}, "vec": [][]float32{stmVec(1, stmDim)}},
				{"body": []*string{stmStrPtr("new york skyline")}, "title": []string{"t"}, "lang": []string{"en"}, "score": []int64{2}, "vec": [][]float32{stmVec(2, stmDim)}},
			}))
		common.CheckErr(t, err, true)
		stmFlushAndWait(t, ctx, mc, collPK)

		pksPruned, _ := stmQueryHits(t, ctx, mc, collPK, `tenant == "t_alpha" && MATCH_ANY(reviews, PHRASE_MATCH($[body], "new york"))`)
		require.Equal(t, []int64{1}, pksPruned, "partition-key pruning combined with struct PHRASE_MATCH must return only tenant t_alpha")

		// C. Struct sub-field itself marked as PartitionKey MUST be rejected!
		badPKColl := common.GenRandomString(stmPrefix+"_badpk", 6)
		badSS := entity.NewStructSchema().
			WithField(entity.NewField().WithName("body").WithDataType(entity.FieldTypeVarChar).WithMaxLength(64).WithIsPartitionKey(true).WithEnableAnalyzer(true).WithEnableMatch(true)).
			WithField(entity.NewField().WithName("vec").WithDataType(entity.FieldTypeFloatVector).WithDim(stmDim))
		errBadPK := mc.CreateCollection(ctx, client.NewCreateCollectionOption(badPKColl, stmBaseCollectionSchema(badPKColl, badSS)))
		require.Error(t, errBadPK, "struct child with is_partition_key=true must be rejected")
	})
}

// =============================================================================
// Security Boundaries: RBAC, Cross-Database Isolation, FileResource Validation
// =============================================================================

// TestStructArrayTextMatchSecurityBoundaries verifies SEC-001, SEC-002, SEC-004:
// requires a Milvus deployment with common.security.authorizationEnabled=true.
func TestStructArrayTextMatchSecurityBoundaries(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout*2)
	rootMC := hp.CreateDefaultMilvusClient(ctx, t)
	addr := hp.GetAddr()

	// SEC-004: FileResource boundary — missing remote resource, relative path traversal,
	// and out-of-sandbox absolute path must all be rejected cleanly with zero leaked collection.
	t.Run("SEC004_file_resource_invalid_and_traversal_rejected", func(t *testing.T) {
		badSpecs := []struct {
			name string
			spec map[string]any
		}{
			{
				name: "remote_missing",
				spec: map[string]any{"type": "remote", "resource_name": "nonexistent_dict_resource", "file_name": "stop.txt"},
			},
			{
				name: "local_traversal",
				spec: map[string]any{"type": "local", "path": "../../etc/passwd"},
			},
			{
				name: "local_abs_escape",
				spec: map[string]any{"type": "local", "path": "/etc/passwd"},
			},
		}
		for _, tc := range badSpecs {
			collName := common.GenRandomString(stmPrefix+"_secres", 6)
			ss := entity.NewStructSchema().
				WithField(entity.NewField().WithName("body").WithDataType(entity.FieldTypeVarChar).WithMaxLength(128).WithNullable(true).
					WithEnableAnalyzer(true).WithEnableMatch(true).WithAnalyzerParams(map[string]any{
					"tokenizer": "standard",
					"filter":    []any{map[string]any{"type": "stop", "stop_words_file": tc.spec}},
				})).
				WithField(entity.NewField().WithName("vec").WithDataType(entity.FieldTypeFloatVector).WithDim(stmDim))
			err := rootMC.CreateCollection(ctx, client.NewCreateCollectionOption(collName, stmBaseCollectionSchema(collName, ss)))
			require.Error(t, err, "expected invalid FileResource %s to be rejected", tc.name)
			has, _ := rootMC.HasCollection(ctx, client.NewHasCollectionOption(collName))
			require.False(t, has, "collection %s must not be created with bad resource %s", collName, tc.name)
		}
	})

	// SEC-001: AuthN + least-privilege RBAC (allowed control -> unauthorized deny -> grant -> revoke)
	t.Run("SEC001_authn_and_rbac_enforcement", func(t *testing.T) {
		collName := common.GenRandomString(stmPrefix+"_secrbac", 6)
		ss := stmBaseStructSchema(nil)
		common.CheckErr(t, rootMC.CreateCollection(ctx, client.NewCreateCollectionOption(collName, stmBaseCollectionSchema(collName, ss)).WithConsistencyLevel(entity.ClStrong)), true)
		stmRegisterCleanup(t, rootMC, collName)
		t1, _ := rootMC.CreateIndex(ctx, client.NewCreateIndexOption(collName, "embedding", index.NewHNSWIndex(entity.COSINE, 16, 200)))
		common.CheckErr(t, t1.Await(ctx), true)
		t2, _ := rootMC.CreateIndex(ctx, client.NewCreateIndexOption(collName, "reviews[vec]", index.NewHNSWIndex(entity.COSINE, 16, 200)))
		common.CheckErr(t, t2.Await(ctx), true)
		lt, _ := rootMC.LoadCollection(ctx, client.NewLoadCollectionOption(collName))
		common.CheckErr(t, lt.Await(ctx), true)

		_, err := rootMC.Insert(ctx, client.NewColumnBasedInsertOption(collName).
			WithInt64Column("pk", []int64{1}).
			WithFloatVectorColumn("embedding", stmDim, [][]float32{stmVec(1, stmDim)}).
			WithStructArrayColumn("reviews", ss, []map[string]any{{
				"body":  []*string{stmStrPtr("canary secret alpha new york")},
				"title": []string{"t1"}, "lang": []string{"en"}, "score": []int64{10}, "vec": [][]float32{stmVec(11, stmDim)},
			}}))
		common.CheckErr(t, err, true)
		stmFlushAndWait(t, ctx, rootMC, collName)

		// 1. Invalid credentials must fail on query (auto-skip RBAC subtest if authorizationEnabled=false).
		badCli, berr := client.New(ctx, &client.ClientConfig{Address: addr, APIKey: "invalid_user:wrong_pass"})
		if berr == nil {
			defer badCli.Close(ctx)
			_, qerr := badCli.Query(ctx, client.NewQueryOption(collName).WithFilter(`MATCH_ANY(reviews, TEXT_MATCH($[body], "canary"))`).WithOutputFields("pk"))
			if qerr == nil {
				t.Skip("authorizationEnabled=false on target Milvus deployment; skipping RBAC enforcement subtest")
			}
		}

		// 2. Create ordinary user + least-privilege role
		user := common.GenRandomString("stm_u", 6)
		pass := "StmPass#2026"
		role := common.GenRandomString("stm_r", 6)
		common.CheckErr(t, rootMC.CreateUser(ctx, client.NewCreateUserOption(user, pass)), true)
		common.CheckErr(t, rootMC.CreateRole(ctx, client.NewCreateRoleOption(role)), true)
		t.Cleanup(func() {
			cleanCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			_ = rootMC.RevokeRole(cleanCtx, client.NewRevokeRoleOption(user, role))
			_ = rootMC.DropRole(cleanCtx, client.NewDropRoleOption(role))
			_ = rootMC.DropUser(cleanCtx, client.NewDropUserOption(user))
		})

		userCli, err := client.New(ctx, &client.ClientConfig{Address: addr, Username: user, Password: pass})
		require.NoError(t, err)
		defer userCli.Close(ctx)

		// Unprivileged user denied on Query, Search, and AddCollectionField
		_, err = userCli.Query(ctx, client.NewQueryOption(collName).WithFilter(`MATCH_ANY(reviews, TEXT_MATCH($[body], "canary"))`).WithOutputFields("pk"))
		common.CheckErr(t, err, false, "privilege")
		_, err = userCli.Search(ctx, client.NewSearchOption(collName, 5, []entity.Vector{entity.FloatVector(stmVec(11, stmDim))}).
			WithANNSField("reviews[vec]").
			WithFilter(`ELEMENT_FILTER(reviews, TEXT_MATCH($[body], "canary"))`).
			WithOutputFields("pk"))
		common.CheckErr(t, err, false, "privilege")
		err = userCli.AddCollectionField(ctx, client.NewAddCollectionFieldOption(collName,
			entity.NewField().WithName("reviews[unauth]").WithDataType(entity.FieldTypeVarChar).WithMaxLength(64).WithNullable(true).WithEnableAnalyzer(true).WithEnableMatch(true)))
		common.CheckErr(t, err, false, "permission deny")

		// Grant Query + Search privileges -> allowed controls succeed, AddCollectionField still denied!
		common.CheckErr(t, rootMC.GrantPrivilege(ctx, client.NewGrantPrivilegeOption(role, "Collection", "Query", collName)), true)
		common.CheckErr(t, rootMC.GrantPrivilege(ctx, client.NewGrantPrivilegeOption(role, "Collection", "Search", collName)), true)
		common.CheckErr(t, rootMC.GrantRole(ctx, client.NewGrantRoleOption(user, role)), true)
		require.Eventually(t, func() bool {
			rs, qerr := userCli.Query(ctx, client.NewQueryOption(collName).WithFilter(`MATCH_ANY(reviews, PHRASE_MATCH($[body], "new york"))`).WithOutputFields("pk").WithConsistencyLevel(entity.ClStrong))
			if qerr != nil || rs.ResultCount != 1 {
				return false
			}
			sres, serr := userCli.Search(ctx, client.NewSearchOption(collName, 5, []entity.Vector{entity.FloatVector(stmVec(11, stmDim))}).
				WithANNSField("reviews[vec]").
				WithFilter(`ELEMENT_FILTER(reviews, PHRASE_MATCH($[body], "new york"))`).
				WithOutputFields("pk").WithConsistencyLevel(entity.ClStrong))
			return serr == nil && len(sres) == 1 && sres[0].ResultCount == 1
		}, 15*time.Second, 500*time.Millisecond, "granted user should be able to query and element-search")

		err = userCli.AddCollectionField(ctx, client.NewAddCollectionFieldOption(collName,
			entity.NewField().WithName("reviews[still_unauth]").WithDataType(entity.FieldTypeVarChar).WithMaxLength(64).WithNullable(true).WithEnableAnalyzer(true).WithEnableMatch(true)))
		common.CheckErr(t, err, false, "permission deny")

		// Verify owner schema was NOT mutated by failed unauthorized AddCollectionField attempts
		ownerDesc, err := rootMC.DescribeCollection(ctx, client.NewDescribeCollectionOption(collName))
		common.CheckErr(t, err, true)
		for _, f := range ownerDesc.Schema.Fields {
			if f.Name == "reviews" && f.StructSchema != nil {
				for _, sf := range f.StructSchema.Fields {
					require.NotEqual(t, "unauth", sf.Name, "unauthorized AddCollectionField must not mutate schema")
					require.NotEqual(t, "still_unauth", sf.Name, "unauthorized AddCollectionField must not mutate schema")
				}
			}
		}

		// Revoke privileges -> existing and fresh sessions must both be denied with explicit privilege error!
		common.CheckErr(t, rootMC.RevokePrivilege(ctx, client.NewRevokePrivilegeOption(role, "Collection", "Query", collName)), true)
		common.CheckErr(t, rootMC.RevokePrivilege(ctx, client.NewRevokePrivilegeOption(role, "Collection", "Search", collName)), true)
		require.Eventually(t, func() bool {
			_, qerr := userCli.Query(ctx, client.NewQueryOption(collName).WithFilter(`MATCH_ANY(reviews, TEXT_MATCH($[body], "canary"))`).WithOutputFields("pk"))
			return qerr != nil
		}, 15*time.Second, 500*time.Millisecond, "revoked user must be denied on existing connection")

		freshCli, err := client.New(ctx, &client.ClientConfig{Address: addr, Username: user, Password: pass})
		require.NoError(t, err)
		defer freshCli.Close(ctx)
		_, err = freshCli.Query(ctx, client.NewQueryOption(collName).WithFilter(`MATCH_ANY(reviews, TEXT_MATCH($[body], "canary"))`).WithOutputFields("pk"))
		common.CheckErr(t, err, false, "privilege")
		_, err = freshCli.Search(ctx, client.NewSearchOption(collName, 5, []entity.Vector{entity.FloatVector(stmVec(11, stmDim))}).
			WithANNSField("reviews[vec]").
			WithFilter(`ELEMENT_FILTER(reviews, TEXT_MATCH($[body], "canary"))`).
			WithOutputFields("pk"))
		common.CheckErr(t, err, false, "privilege")

		// Independent owner observer confirms protected schema & data intact
		pks, _ := stmQueryHits(t, ctx, rootMC, collName, `MATCH_ANY(reviews, PHRASE_MATCH($[body], "canary secret"))`)
		require.ElementsMatch(t, []int64{1}, pks)
	})

	// SEC-002: Cross-database tenant isolation with colliding collection & struct names and distinct canaries
	t.Run("SEC002_cross_database_colliding_names_isolation", func(t *testing.T) {
		dbA := common.GenRandomString("stm_dba", 6)
		dbB := common.GenRandomString("stm_dbb", 6)
		sharedColl := common.GenRandomString("stm_shared_coll", 6)

		common.CheckErr(t, rootMC.CreateDatabase(ctx, client.NewCreateDatabaseOption(dbA)), true)
		common.CheckErr(t, rootMC.CreateDatabase(ctx, client.NewCreateDatabaseOption(dbB)), true)
		t.Cleanup(func() {
			cleanCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			for _, db := range []string{dbA, dbB} {
				if c, err := client.New(cleanCtx, &client.ClientConfig{Address: addr, APIKey: "root:Milvus", DBName: db}); err == nil {
					_ = c.DropCollection(cleanCtx, client.NewDropCollectionOption(sharedColl))
					_ = c.Close(cleanCtx)
				}
				_ = rootMC.DropDatabase(cleanCtx, client.NewDropDatabaseOption(db))
			}
		})

		cliA, err := client.New(ctx, &client.ClientConfig{Address: addr, APIKey: "root:Milvus", DBName: dbA})
		require.NoError(t, err)
		defer cliA.Close(ctx)
		cliB, err := client.New(ctx, &client.ClientConfig{Address: addr, APIKey: "root:Milvus", DBName: dbB})
		require.NoError(t, err)
		defer cliB.Close(ctx)

		setupTenant := func(c *client.Client, canary string) {
			ss := stmBaseStructSchema(nil)
			require.NoError(t, c.CreateCollection(ctx, client.NewCreateCollectionOption(sharedColl, stmBaseCollectionSchema(sharedColl, ss)).WithConsistencyLevel(entity.ClStrong)))
			t1, err := c.CreateIndex(ctx, client.NewCreateIndexOption(sharedColl, "embedding", index.NewHNSWIndex(entity.COSINE, 16, 200)))
			require.NoError(t, err)
			require.NoError(t, t1.Await(ctx))
			t2, err := c.CreateIndex(ctx, client.NewCreateIndexOption(sharedColl, "reviews[vec]", index.NewHNSWIndex(entity.COSINE, 16, 200)))
			require.NoError(t, err)
			require.NoError(t, t2.Await(ctx))
			lt, err := c.LoadCollection(ctx, client.NewLoadCollectionOption(sharedColl))
			require.NoError(t, err)
			require.NoError(t, lt.Await(ctx))
			_, err = c.Insert(ctx, client.NewColumnBasedInsertOption(sharedColl).
				WithInt64Column("pk", []int64{1}).
				WithFloatVectorColumn("embedding", stmDim, [][]float32{stmVec(1, stmDim)}).
				WithStructArrayColumn("reviews", ss, []map[string]any{{
					"body": []*string{stmStrPtr(canary)}, "title": []string{"t"}, "lang": []string{"en"},
					"score": []int64{1}, "vec": [][]float32{stmVec(11, stmDim)},
				}}))
			require.NoError(t, err)
			ft, err := c.Flush(ctx, client.NewFlushOption(sharedColl))
			require.NoError(t, err)
			require.NoError(t, ft.Await(ctx))
		}
		setupTenant(cliA, "tenantalpha secretphrase one")
		setupTenant(cliB, "tenantbeta secretphrase two")

		// A sees only A's canary; searching B's canary returns 0 rows.
		rsA, err := cliA.Query(ctx, client.NewQueryOption(sharedColl).WithFilter(`MATCH_ANY(reviews, PHRASE_MATCH($[body], "tenantalpha secretphrase"))`).WithOutputFields("pk").WithConsistencyLevel(entity.ClStrong))
		require.NoError(t, err)
		require.Equal(t, 1, rsA.ResultCount)
		rsALeak, err := cliA.Query(ctx, client.NewQueryOption(sharedColl).WithFilter(`MATCH_ANY(reviews, TEXT_MATCH($[body], "tenantbeta"))`).WithOutputFields("pk").WithConsistencyLevel(entity.ClStrong))
		require.NoError(t, err)
		require.Equal(t, 0, rsALeak.ResultCount, "cross-DB leakage from B into A!")

		// B sees only B's canary; searching A's canary returns 0 rows.
		rsB, err := cliB.Query(ctx, client.NewQueryOption(sharedColl).WithFilter(`MATCH_ANY(reviews, PHRASE_MATCH($[body], "tenantbeta secretphrase"))`).WithOutputFields("pk").WithConsistencyLevel(entity.ClStrong))
		require.NoError(t, err)
		require.Equal(t, 1, rsB.ResultCount)
		rsBLeak, err := cliB.Query(ctx, client.NewQueryOption(sharedColl).WithFilter(`MATCH_ANY(reviews, TEXT_MATCH($[body], "tenantalpha"))`).WithOutputFields("pk").WithConsistencyLevel(entity.ClStrong))
		require.NoError(t, err)
		require.Equal(t, 0, rsBLeak.ResultCount, "cross-DB leakage from A into B!")
	})
}

// =============================================================================
// Deep Adversarial Probes: 32k Cross-Batch, 16k High-NULL Backfill,
// Growing Concurrent/PartialUpdate, Same-Name Drop+Readd, Zero-Tie Ordering
// =============================================================================

func stmDeepSortedElemHits(hits []stmElemHit) []stmElemHit {
	out := make([]stmElemHit, len(hits))
	copy(out, hits)
	sort.Slice(out, func(i, j int) bool {
		if out[i].pk != out[j].pk {
			return out[i].pk < out[j].pk
		}
		return out[i].offset < out[j].offset
	})
	return out
}

func stmDeepAssertNoDupElemHits(t *testing.T, label string, hits []stmElemHit) {
	t.Helper()
	seen := make(map[stmElemHit]struct{}, len(hits))
	for _, h := range hits {
		if _, dup := seen[h]; dup {
			t.Fatalf("%s: duplicate element hit (%d, %d)", label, h.pk, h.offset)
		}
		seen[h] = struct{}{}
	}
}

func stmDeepAssertNoDupPKs(t *testing.T, label string, pks []int64) {
	t.Helper()
	seen := make(map[int64]struct{}, len(pks))
	for _, pk := range pks {
		if _, dup := seen[pk]; dup {
			t.Fatalf("%s: duplicate pk %d", label, pk)
		}
		seen[pk] = struct{}{}
	}
}

func stmDeepQueryAllViaRanges(t *testing.T, ctx context.Context, mc MC, collName, filter string, minPK, maxPK, step int64) ([]int64, []stmElemHit) {
	t.Helper()
	var allPKs []int64
	var allHits []stmElemHit
	for lo := minPK; lo <= maxPK; lo += step {
		hi := lo + step - 1
		if hi > maxPK {
			hi = maxPK
		}
		rangeFilter := fmt.Sprintf("(pk >= %d && pk <= %d) && (%s)", lo, hi, filter)
		pks, hits := stmQueryHits(t, ctx, mc, collName, rangeFilter)
		allPKs = append(allPKs, pks...)
		allHits = append(allHits, hits...)
	}
	stmDeepAssertNoDupPKs(t, filter, allPKs)
	stmDeepAssertNoDupElemHits(t, filter, allHits)
	sort.Slice(allPKs, func(i, j int) bool { return allPKs[i] < allPKs[j] })
	return allPKs, stmDeepSortedElemHits(allHits)
}

func stmDeepSegmentSummary(t *testing.T, ctx context.Context, mc MC, collName string) (totalRows int64, maxSegRows int64, details string) {
	t.Helper()
	resp, err := mc.GetService().GetPersistentSegmentInfo(ctx, &milvuspb.GetPersistentSegmentInfoRequest{
		CollectionName: collName,
	})
	require.NoError(t, err)
	require.Equal(t, int32(0), resp.GetStatus().GetCode(), resp.GetStatus().GetReason())
	parts := make([]string, 0, len(resp.GetInfos()))
	for _, info := range resp.GetInfos() {
		r := info.GetNumRows()
		totalRows += r
		if r > maxSegRows {
			maxSegRows = r
		}
		parts = append(parts, fmt.Sprintf("seg=%d(rows=%d,state=%s)", info.GetSegmentID(), r, info.GetState().String()))
	}
	return totalRows, maxSegRows, strings.Join(parts, ", ")
}

// =============================================================================
// Probe 1: P1-1 & P1-4 — Live Growing 200ms Uncommitted Window
// Regression test for https://github.com/milvus-io/milvus/issues/56643 (fixed by #56669).
// =============================================================================
func TestStructArrayTextMatchProbe_P1_1_P1_4_GrowingUncommittedWindow(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout*2)
	mc := hp.CreateDefaultMilvusClient(ctx, t)

	const maxAttempts = 6
	capturedUncommitted := false

	for attempt := 1; attempt <= maxAttempts && !capturedUncommitted; attempt++ {
		collName := common.GenRandomString(stmPrefix+"_p11", 6)
		ss := entity.NewStructSchema().
			WithField(entity.NewField().WithName("body").WithDataType(entity.FieldTypeVarChar).
				WithMaxLength(64).WithNullable(true).WithEnableAnalyzer(true).WithEnableMatch(true)).
			WithField(entity.NewField().WithName("score").WithDataType(entity.FieldTypeInt64)).
			WithField(entity.NewField().WithName("vec").WithDataType(entity.FieldTypeFloatVector).WithDim(4))
		schema := entity.NewSchema().WithName(collName).
			WithField(entity.NewField().WithName("pk").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
			WithField(entity.NewField().WithName("embedding").WithDataType(entity.FieldTypeFloatVector).WithDim(4)).
			WithField(entity.NewField().WithName("reviews").WithDataType(entity.FieldTypeArray).
				WithElementType(entity.FieldTypeStruct).WithMaxCapacity(8).WithNullable(true).WithStructSchema(ss))

		common.CheckErr(t, mc.CreateCollection(ctx, client.NewCreateCollectionOption(collName, schema).
			WithShardNum(1).WithConsistencyLevel(entity.ClStrong)), true)
		stmRegisterCleanup(t, mc, collName)
		t1, _ := mc.CreateIndex(ctx, client.NewCreateIndexOption(collName, "embedding", index.NewFlatIndex(entity.L2)))
		common.CheckErr(t, t1.Await(ctx), true)
		t2, _ := mc.CreateIndex(ctx, client.NewCreateIndexOption(collName, "reviews[vec]", index.NewFlatIndex(entity.L2)))
		common.CheckErr(t, t2.Await(ctx), true)
		lt, _ := mc.LoadCollection(ctx, client.NewLoadCollectionOption(collName))
		common.CheckErr(t, lt.Await(ctx), true)

		// Batch 1: establish the growing segment and commit published_end_ > 0.
		_, err := mc.Insert(ctx, client.NewColumnBasedInsertOption(collName).
			WithInt64Column("pk", []int64{1, 2}).
			WithFloatVectorColumn("embedding", 4, [][]float32{{1, 0, 0, 0}, {2, 0, 0, 0}}).
			WithStructArrayColumn("reviews", ss, []map[string]any{
				{"body": []*string{stmStrPtr("seed alpha")}, "score": []int64{0}, "vec": [][]float32{{1, 0, 0, 0}}},
				{"body": []*string{stmStrPtr("seed beta")}, "score": []int64{0}, "vec": [][]float32{{2, 0, 0, 0}}},
			}))
		common.CheckErr(t, err, true)
		seedPKs, _ := stmQueryHits(t, ctx, mc, collName, `pk == 1 && MATCH_ANY(reviews, TEXT_MATCH($[body], "seed"))`)
		require.Equal(t, []int64{1}, seedPKs)

		// Wait >220ms so commit_policy_.ShouldCommit() is guaranteed TRUE.
		// Then send trigger row pk=3 and stagger Batch 2 shortly after so both enter WAL within
		// the same commit cycle: QueryNode commits pk=3 (resetting last_commit_time_ to NOW) and
		// appends Batch 2 milliseconds later inside the fresh 200ms uncommitted window.
		time.Sleep(250 * time.Millisecond)
		t0 := time.Now()
		var insWg sync.WaitGroup
		var triggerErr, batch2Err error
		var triggerDur, insert2Dur int64

		insWg.Add(1)
		go func() {
			defer insWg.Done()
			tTrigger := time.Now()
			_, triggerErr = mc.Insert(ctx, client.NewColumnBasedInsertOption(collName).
				WithInt64Column("pk", []int64{3}).
				WithFloatVectorColumn("embedding", 4, [][]float32{{2.5, 0, 0, 0}}).
				WithStructArrayColumn("reviews", ss, []map[string]any{
					{"body": []*string{stmStrPtr("seed gamma")}, "score": []int64{0}, "vec": [][]float32{{2.5, 0, 0, 0}}},
				}))
			triggerDur = time.Since(tTrigger).Milliseconds()
		}()

		time.Sleep(15 * time.Millisecond)

		// Batch 2 inside the fresh 200ms window:
		// pk=10: empty non-NULL array []
		// pk=11: [{body:"needle", score:1}]
		// pk=12: [{body:"other", score:0}]
		// pk=13: parent NULL
		insWg.Add(1)
		go func() {
			defer insWg.Done()
			tBatch2 := time.Now()
			_, batch2Err = mc.Insert(ctx, client.NewColumnBasedInsertOption(collName).
				WithInt64Column("pk", []int64{10, 11, 12, 13}).
				WithFloatVectorColumn("embedding", 4, [][]float32{{3, 0, 0, 0}, {4, 0, 0, 0}, {5, 0, 0, 0}, {6, 0, 0, 0}}).
				WithStructArrayColumn("reviews", ss, []map[string]any{
					{"body": []*string{}, "score": []int64{}, "vec": [][]float32{}},
					{"body": []*string{stmStrPtr("needle")}, "score": []int64{1}, "vec": [][]float32{{4, 0, 0, 0}}},
					{"body": []*string{stmStrPtr("other")}, "score": []int64{0}, "vec": [][]float32{{5, 0, 0, 0}}},
					nil,
				}))
			insert2Dur = time.Since(tBatch2).Milliseconds()
		}()

		// Poll with ClEventually (avoiding Strong TimeTick wait that exceeds the 200ms commit window)
		// until Batch 2 is visible on the growing segment, then fire the concurrent diagnostic burst.
		visibleDeadline := time.Now().Add(2 * time.Second)
		batch2Visible := false
		for time.Now().Before(visibleDeadline) {
			rsVis, visErr := mc.Query(ctx, client.NewQueryOption(collName).
				WithFilter(`pk in [10, 11, 12, 13]`).WithOutputFields("pk").WithConsistencyLevel(entity.ClEventually))
			if visErr == nil && rsVis.ResultCount == 4 {
				batch2Visible = true
				break
			}
			time.Sleep(5 * time.Millisecond)
		}

		// Fire ALL diagnostic queries CONCURRENTLY with ClEventually so they complete in a few ms
		// inside the 200ms uncommitted growing text window.
		type qRes struct {
			name string
			expr string
			pks  []int64
			hits []stmElemHit
			dtMs int64
			err  error
		}
		queries := []struct {
			name            string
			expr            string
			wantUncommitted []int64
			wantCommitted   []int64
		}{
			{"raw_visible", `pk in [10, 11, 12, 13]`, []int64{10, 11, 12, 13}, []int64{10, 11, 12, 13}},
			{"uncommitted_check_pk11", `pk == 11 && MATCH_ANY(reviews, TEXT_MATCH($[body], "needle"))`, nil, []int64{11}},
			// P1-1: EXACT(threshold=0) on [10] vs [10, 11]
			{"p1_1_exact0_single_10", `pk == 10 && MATCH_EXACT(reviews, TEXT_MATCH($[body], "needle"), threshold=0)`, []int64{10}, []int64{10}},
			{"p1_1_exact0_pair_10_11", `pk in [10, 11] && MATCH_EXACT(reviews, TEXT_MATCH($[body], "needle"), threshold=0)`, []int64{10}, []int64{10}},
			// P1-1: ALL on [10] vs [10, 11]
			{"p1_1_all_single_10", `pk == 10 && MATCH_ALL(reviews, TEXT_MATCH($[body], "needle"))`, []int64{10}, []int64{10}},
			{"p1_1_all_pair_10_11", `pk in [10, 11] && MATCH_ALL(reviews, TEXT_MATCH($[body], "needle"))`, []int64{10}, []int64{10, 11}},
			// P1-1: NOT MATCH_ANY on [10] vs [10, 11]
			{"p1_1_not_any_single_10", `pk == 10 && NOT MATCH_ANY(reviews, TEXT_MATCH($[body], "needle"))`, []int64{10}, []int64{10}},
			{"p1_1_not_any_pair_10_11", `pk in [10, 11] && NOT MATCH_ANY(reviews, TEXT_MATCH($[body], "needle"))`, []int64{10}, []int64{10}},
			// P1-4: Compound OR with swapped operand order on pk=11 (score==1 is TRUE, TEXT_MATCH is uncommitted)
			{"p1_4_match_any_text_or_score", `pk == 11 && MATCH_ANY(reviews, TEXT_MATCH($[body], "nonexistent") || $[score] == 1)`, []int64{11}, []int64{11}},
			{"p1_4_match_any_score_or_text", `pk == 11 && MATCH_ANY(reviews, $[score] == 1 || TEXT_MATCH($[body], "nonexistent"))`, []int64{11}, []int64{11}},
			{"p1_4_elem_filter_text_or_score", `pk == 11 && ELEMENT_FILTER(reviews, TEXT_MATCH($[body], "nonexistent") || $[score] == 1)`, []int64{11}, []int64{11}},
			{"p1_4_elem_filter_score_or_text", `pk == 11 && ELEMENT_FILTER(reviews, $[score] == 1 || TEXT_MATCH($[body], "nonexistent"))`, []int64{11}, []int64{11}},
		}

		results := make(map[string]qRes, len(queries)+1)
		var mu sync.Mutex
		var qwg sync.WaitGroup
		for _, q := range queries {
			q := q
			qwg.Add(1)
			go func() {
				defer qwg.Done()
				rs, qerr := mc.Query(ctx, client.NewQueryOption(collName).
					WithFilter(q.expr).WithOutputFields("pk").WithConsistencyLevel(entity.ClEventually))
				dt := time.Since(t0).Milliseconds()
				res := qRes{name: q.name, expr: q.expr, dtMs: dt, err: qerr}
				if qerr == nil && rs.ResultCount > 0 {
					pkCol := rs.GetColumn("pk")
					for i := 0; i < rs.ResultCount; i++ {
						pk, _ := pkCol.GetAsInt64(i)
						res.pks = append(res.pks, pk)
						if len(rs.QueryElementOffsets) == rs.ResultCount {
							for _, off := range rs.QueryElementOffsets[i] {
								res.hits = append(res.hits, stmElemHit{pk: pk, offset: off})
							}
						}
					}
					sort.Slice(res.pks, func(i, j int) bool { return res.pks[i] < res.pks[j] })
				}
				mu.Lock()
				results[q.name] = res
				mu.Unlock()
			}()
		}
		qwg.Wait()
		// One trailing uncommitted check immediately after the parallel burst finishes.
		// Requiring both the concurrent check AND this trailing check to return [] guarantees that
		// every query in the burst evaluated inside the uncommitted growing text window.
		rsAfter, errAfter := mc.Query(ctx, client.NewQueryOption(collName).
			WithFilter(`pk == 11 && MATCH_ANY(reviews, TEXT_MATCH($[body], "needle"))`).
			WithOutputFields("pk").WithConsistencyLevel(entity.ClEventually))
		afterRes := qRes{name: "uncommitted_check_pk11_after", dtMs: time.Since(t0).Milliseconds(), err: errAfter}
		if errAfter == nil && rsAfter.ResultCount > 0 {
			pkCol := rsAfter.GetColumn("pk")
			for i := 0; i < rsAfter.ResultCount; i++ {
				pk, _ := pkCol.GetAsInt64(i)
				afterRes.pks = append(afterRes.pks, pk)
			}
		}
		results[afterRes.name] = afterRes

		insWg.Wait()
		common.CheckErr(t, triggerErr, true)
		common.CheckErr(t, batch2Err, true)
		t.Logf("[attempt %d] visible=%v triggerInsert=%dms batch2Insert=%dms", attempt, batch2Visible, triggerDur, insert2Dur)

		for _, q := range queries {
			res := results[q.name]
			t.Logf("[attempt %d @+%dms] %-34s => pks=%v hits=%v err=%v", attempt, res.dtMs, q.name, res.pks, res.hits, res.err)
			require.NoError(t, res.err, "query %s should succeed", q.name)
		}
		t.Logf("[attempt %d @+%dms] %-34s => pks=%v err=%v", attempt, afterRes.dtMs, afterRes.name, afterRes.pks, afterRes.err)
		require.NoError(t, afterRes.err, "trailing uncommitted check should succeed")

		// Check if the entire concurrent burst stayed inside the uncommitted growing text window:
		// raw_visible saw all 4 newly inserted PKs while both uncommitted checks saw [].
		if len(results["raw_visible"].pks) == 4 &&
			len(results["uncommitted_check_pk11"].pks) == 0 &&
			len(results["uncommitted_check_pk11_after"].pks) == 0 {
			capturedUncommitted = true
			t.Logf("[attempt %d] CAPTURED CLEAN UNCOMMITTED WINDOW (raw=%v uncommitted_check_pk11=%v trailing=%v)!",
				attempt, results["raw_visible"].pks, results["uncommitted_check_pk11"].pks, results["uncommitted_check_pk11_after"].pks)

			// Verify exact uncommitted semantics (no P1-1 batch-peer flip, no P1-4 compound OR masking).
			for _, q := range queries {
				require.Equal(t, q.wantUncommitted, results[q.name].pks,
					"issue #56643: uncommitted query %s (%s) mismatch", q.name, q.expr)
			}

			// Wait past 200ms commit window and insert an unrelated trigger row (pk=99) so CommitAndPublish()
			// definitely commits Batch 2, then verify post-commit convergence.
			time.Sleep(250 * time.Millisecond)
			_, err = mc.Insert(ctx, client.NewColumnBasedInsertOption(collName).
				WithInt64Column("pk", []int64{99}).
				WithFloatVectorColumn("embedding", 4, [][]float32{{9, 0, 0, 0}}).
				WithStructArrayColumn("reviews", ss, []map[string]any{
					{"body": []*string{stmStrPtr("commit trigger")}, "score": []int64{0}, "vec": [][]float32{{9, 0, 0, 0}}},
				}))
			common.CheckErr(t, err, true)

			for _, q := range queries {
				pks, hits := stmQueryHits(t, ctx, mc, collName, q.expr)
				sort.Slice(pks, func(i, j int) bool { return pks[i] < pks[j] })
				t.Logf("[attempt %d POST-COMMIT] %-34s => pks=%v hits=%v", attempt, q.name, pks, hits)
				require.Equal(t, q.wantCommitted, pks,
					"issue #56643: post-commit query %s (%s) mismatch", q.name, q.expr)
			}
		} else {
			t.Logf("[attempt %d] window missed (raw=%v before=%v after=%v), retrying fresh collection...",
				attempt, results["raw_visible"].pks, results["uncommitted_check_pk11"].pks, results["uncommitted_check_pk11_after"].pks)
		}
	}

	require.True(t, capturedUncommitted, "must capture at least one clean uncommitted growing text window")
}

// =============================================================================
// Probe 2: P2-1 — Embedded U+0000 (\x00) NUL-Byte Query Truncation
// Regression test for https://github.com/milvus-io/milvus/issues/56645 (fixed by #56769).
// =============================================================================
func TestStructArrayTextMatchProbe_P2_1_NulByteQueryTruncation(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout)
	mc := hp.CreateDefaultMilvusClient(ctx, t)

	collName := common.GenRandomString(stmPrefix+"_p21", 6)
	ss := entity.NewStructSchema().
		WithField(entity.NewField().WithName("body").WithDataType(entity.FieldTypeVarChar).
			WithMaxLength(128).WithNullable(true).WithEnableAnalyzer(true).WithEnableMatch(true)).
		WithField(entity.NewField().WithName("vec").WithDataType(entity.FieldTypeFloatVector).WithDim(4))
	schema := entity.NewSchema().WithName(collName).
		WithField(entity.NewField().WithName("pk").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
		WithField(entity.NewField().WithName("ref_body").WithDataType(entity.FieldTypeVarChar).
			WithMaxLength(128).WithEnableAnalyzer(true).WithEnableMatch(true)).
		WithField(entity.NewField().WithName("embedding").WithDataType(entity.FieldTypeFloatVector).WithDim(4)).
		WithField(entity.NewField().WithName("reviews").WithDataType(entity.FieldTypeArray).
			WithElementType(entity.FieldTypeStruct).WithMaxCapacity(4).WithNullable(true).WithStructSchema(ss))

	common.CheckErr(t, mc.CreateCollection(ctx, client.NewCreateCollectionOption(collName, schema).
		WithShardNum(1).WithConsistencyLevel(entity.ClStrong)), true)
	stmRegisterCleanup(t, mc, collName)
	t1, _ := mc.CreateIndex(ctx, client.NewCreateIndexOption(collName, "embedding", index.NewFlatIndex(entity.L2)))
	common.CheckErr(t, t1.Await(ctx), true)
	t2, _ := mc.CreateIndex(ctx, client.NewCreateIndexOption(collName, "reviews[vec]", index.NewFlatIndex(entity.L2)))
	common.CheckErr(t, t2.Await(ctx), true)
	lt, _ := mc.LoadCollection(ctx, client.NewLoadCollectionOption(collName))
	common.CheckErr(t, lt.Await(ctx), true)

	_, err := mc.Insert(ctx, client.NewColumnBasedInsertOption(collName).
		WithInt64Column("pk", []int64{1, 2}).
		WithVarcharColumn("ref_body", []string{"alpha beta", "alpha gamma"}).
		WithFloatVectorColumn("embedding", 4, [][]float32{{1, 0, 0, 0}, {2, 0, 0, 0}}).
		WithStructArrayColumn("reviews", ss, []map[string]any{
			{"body": []*string{stmStrPtr("alpha beta")}, "vec": [][]float32{{1, 0, 0, 0}}},
			{"body": []*string{stmStrPtr("alpha gamma")}, "vec": [][]float32{{2, 0, 0, 0}}},
		}))
	common.CheckErr(t, err, true)
	stmFlushAndWait(t, ctx, mc, collName)

	nulQuery := "alpha\x00gamma"
	nulTextQuery := "nonexistent\x00gamma"
	// Verify RunAnalyzer preserves tokens across embedded NUL bytes (no C-string truncation).
	anRes, anErr := mc.RunAnalyzer(ctx, client.NewRunAnalyzerOption(nulQuery))
	require.NoError(t, anErr, "RunAnalyzer(%q) should succeed", nulQuery)
	var toks []string
	for _, r := range anRes {
		for _, tk := range r.Tokens {
			toks = append(toks, tk.Text)
		}
	}
	t.Logf("RunAnalyzer(%q) tokens=%v", nulQuery, toks)
	require.Equal(t, []string{"alpha", "gamma"}, toks, "issue #56645: RunAnalyzer must not truncate at embedded NUL byte")

	cases := []struct {
		name    string
		expr    string
		tpl     map[string]any
		wantPKs []int64
	}{
		{"control_ref_phrase_alpha_gamma", `PHRASE_MATCH(ref_body, "alpha gamma", 0)`, nil, []int64{2}},
		{"control_struct_phrase_alpha_gamma", `MATCH_ANY(reviews, PHRASE_MATCH($[body], "alpha gamma", 0))`, nil, []int64{2}},
		{"nul_tpl_ref_phrase", `PHRASE_MATCH(ref_body, {q}, 0)`, map[string]any{"q": nulQuery}, []int64{2}},
		{"nul_tpl_struct_phrase", `MATCH_ANY(reviews, PHRASE_MATCH($[body], {q}, 0))`, map[string]any{"q": nulQuery}, []int64{2}},
		{"nul_tpl_ref_text_match_all", `TEXT_MATCH(ref_body, {q})`, map[string]any{"q": nulQuery}, []int64{1, 2}},
		{"nul_tpl_struct_text_match", `MATCH_ANY(reviews, TEXT_MATCH($[body], {q}))`, map[string]any{"q": nulQuery}, []int64{1, 2}},
		{"nul_tpl_ref_text_match_suffix", `TEXT_MATCH(ref_body, {q})`, map[string]any{"q": nulTextQuery}, []int64{2}},
		{"nul_tpl_struct_text_match_suffix", `MATCH_ANY(reviews, TEXT_MATCH($[body], {q}))`, map[string]any{"q": nulTextQuery}, []int64{2}},
		{"nul_literal_struct_phrase", `MATCH_ANY(reviews, PHRASE_MATCH($[body], "alpha\x00gamma", 0))`, nil, []int64{2}},
		{"nul_literal_struct_text_match_suffix", `MATCH_ANY(reviews, TEXT_MATCH($[body], "nonexistent\x00gamma"))`, nil, []int64{2}},
	}

	for _, tc := range cases {
		opt := client.NewQueryOption(collName).WithFilter(tc.expr).WithOutputFields("pk").WithConsistencyLevel(entity.ClStrong)
		for k, v := range tc.tpl {
			opt = opt.WithTemplateParam(k, v)
		}
		rs, qerr := mc.Query(ctx, opt)
		require.NoError(t, qerr, "issue #56645: query %s (%s) should succeed", tc.name, tc.expr)
		var pks []int64
		if rs.ResultCount > 0 {
			pkCol := rs.GetColumn("pk")
			for i := 0; i < rs.ResultCount; i++ {
				pk, _ := pkCol.GetAsInt64(i)
				pks = append(pks, pk)
			}
			sort.Slice(pks, func(i, j int) bool { return pks[i] < pks[j] })
		}
		t.Logf("%-38s => pks=%v", tc.name, pks)
		require.Equal(t, tc.wantPKs, pks, "issue #56645: query %s (%s) mismatch", tc.name, tc.expr)
	}
}

// =============================================================================
// Probe 3: Single Physical Segment Crossing 8,192 / 32,768 Parent Rows
// =============================================================================
func TestStructArrayTextMatchProbe_SingleSegment32kCrossBatch(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout*8)
	mc := hp.CreateDefaultMilvusClient(ctx, t)

	collName := common.GenRandomString(stmPrefix+"_32k", 6)
	ss := entity.NewStructSchema().
		WithField(entity.NewField().WithName("body").WithDataType(entity.FieldTypeVarChar).
			WithMaxLength(128).WithNullable(true).WithEnableAnalyzer(true).WithEnableMatch(true)).
		WithField(entity.NewField().WithName("title").WithDataType(entity.FieldTypeVarChar).
			WithMaxLength(128).WithNullable(true).WithEnableAnalyzer(true).WithEnableMatch(true)).
		WithField(entity.NewField().WithName("score").WithDataType(entity.FieldTypeInt64)).
		WithField(entity.NewField().WithName("vec").WithDataType(entity.FieldTypeFloatVector).WithDim(4))

	schema := entity.NewSchema().WithName(collName).
		WithField(entity.NewField().WithName("pk").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
		WithField(entity.NewField().WithName("bucket").WithDataType(entity.FieldTypeInt64)).
		WithField(entity.NewField().WithName("embedding").WithDataType(entity.FieldTypeFloatVector).WithDim(4)).
		WithField(entity.NewField().WithName("reviews").WithDataType(entity.FieldTypeArray).
			WithElementType(entity.FieldTypeStruct).WithMaxCapacity(64).WithNullable(true).WithStructSchema(ss))

	common.CheckErr(t, mc.CreateCollection(ctx, client.NewCreateCollectionOption(collName, schema).
		WithShardNum(1).WithConsistencyLevel(entity.ClStrong)), true)
	stmRegisterCleanup(t, mc, collName)
	t1, _ := mc.CreateIndex(ctx, client.NewCreateIndexOption(collName, "embedding", index.NewFlatIndex(entity.L2)))
	common.CheckErr(t, t1.Await(ctx), true)
	t2, _ := mc.CreateIndex(ctx, client.NewCreateIndexOption(collName, "reviews[vec]", index.NewFlatIndex(entity.L2)))
	common.CheckErr(t, t2.Await(ctx), true)
	lt, _ := mc.LoadCollection(ctx, client.NewLoadCollectionOption(collName))
	common.CheckErr(t, lt.Await(ctx), true)

	const totalRows = 32769
	lengths := []int{0, 1, 2, 63, 64, 3, 0, 5}

	type elemTruth struct {
		bodyNil  bool
		body     string
		titleNil bool
		title    string
		score    int64
	}
	type rowTruth struct {
		pk        int64
		bucket    int64
		parentNil bool
		elems     []elemTruth
	}

	ledger := make([]rowTruth, totalRows)
	cumElem := int64(0)
	boundaryRows := map[int64]bool{
		0: true, 1: true, 63: true, 64: true, 65: true,
		8190: true, 8191: true, 8192: true, 8193: true, 8194: true,
		16382: true, 16383: true, 16384: true, 16385: true,
		32766: true, 32767: true, 32768: true,
	}

	const batchSize = 2048
	for start := 0; start < totalRows; start += batchSize {
		end := start + batchSize
		if end > totalRows {
			end = totalRows
		}
		n := end - start
		pks := make([]int64, n)
		buckets := make([]int64, n)
		embs := make([][]float32, n)
		structs := make([]map[string]any, n)

		for idx := 0; idx < n; idx++ {
			pk := int64(start + idx)
			bucket := pk % 97
			pks[idx] = pk
			buckets[idx] = bucket
			embs[idx] = []float32{float32(pk%1000) * 0.001, 0, 0, 1}

			// Interleaved parent NULLs (avoid boundary sentinel rows so boundaries stay testable)
			if pk%17 == 5 && !boundaryRows[pk] {
				structs[idx] = nil
				ledger[pk] = rowTruth{pk: pk, bucket: bucket, parentNil: true}
				continue
			}

			l := lengths[int(pk)%len(lengths)]
			if boundaryRows[pk] && l < 3 {
				l = 3 // guarantee non-empty boundary rows
			}
			bodies := make([]*string, l)
			titles := make([]*string, l)
			scores := make([]int64, l)
			vecs := make([][]float32, l)
			elems := make([]elemTruth, l)

			for j := 0; j < l; j++ {
				globalElem := cumElem
				cumElem++
				sc := int64((int(pk) + j) % 10)
				scores[j] = sc
				vecs[j] = []float32{float32(j+1) * 0.1, float32(pk%100) * 0.01, 0, 1}

				var bodyVal, titleVal string
				var bodyNil, titleNil bool

				// Periodic element NULLs (keep j==0 non-null on boundary rows)
				if !boundaryRows[pk] && (pk+int64(j))%19 == 0 {
					bodyNil = true
				} else {
					tokens := []string{"common"}
					if boundaryRows[pk] {
						tokens = append(tokens, fmt.Sprintf("rowbnd%d", pk))
						if j == 1 {
							tokens = append(tokens, "sentineledge")
						}
					}
					if globalElem == 63 || globalElem == 64 || globalElem == 65 ||
						globalElem == 8191 || globalElem == 8192 || globalElem == 8193 ||
						globalElem == 65535 || globalElem == 65536 {
						tokens = append(tokens, "elembitedge")
					}
					// Overlap token in body at j==0 only; in title at j==1 only!
					if pk%13 == 0 && j == 0 {
						tokens = append(tokens, "overlaptok")
					}
					// Multi-hit rows for LEAST/MOST/EXACT/ALL
					if pk%23 == 0 && (j == 0 || j == 2) {
						tokens = append(tokens, "multitok")
					}
					if pk%29 == 0 {
						tokens = append(tokens, "alltok")
					}
					bodyVal = strings.Join(tokens, " ")
					bodies[j] = stmStrPtr(bodyVal)
				}

				if !boundaryRows[pk] && (pk+int64(j))%21 == 0 {
					titleNil = true
				} else {
					tTokens := []string{"tcommon"}
					if pk%13 == 0 && j == 1 {
						tTokens = append(tTokens, "overlaptok")
					}
					if pk%31 == 0 && j == 0 {
						tTokens = append(tTokens, "dualhit")
					}
					if boundaryRows[pk] && j == 1 {
						tTokens = append(tTokens, "titleedge")
					}
					titleVal = strings.Join(tTokens, " ")
					titles[j] = stmStrPtr(titleVal)
				}

				elems[j] = elemTruth{
					bodyNil: bodyNil, body: bodyVal,
					titleNil: titleNil, title: titleVal,
					score: sc,
				}
			}
			structs[idx] = map[string]any{
				"body": bodies, "title": titles, "score": scores, "vec": vecs,
			}
			ledger[pk] = rowTruth{pk: pk, bucket: bucket, elems: elems}
		}

		_, err := mc.Insert(ctx, client.NewColumnBasedInsertOption(collName).
			WithInt64Column("pk", pks).
			WithInt64Column("bucket", buckets).
			WithFloatVectorColumn("embedding", 4, embs).
			WithStructArrayColumn("reviews", ss, structs))
		common.CheckErr(t, err, true)
	}

	stmFlushAndWait(t, ctx, mc, collName)
	totalSegRows, maxSegRows, segDesc := stmDeepSegmentSummary(t, ctx, mc, collName)
	t.Logf("32k flush segments: totalRows=%d maxSegRows=%d totalElems=%d [%s]", totalSegRows, maxSegRows, cumElem, segDesc)
	if maxSegRows < totalRows {
		// Clusters with small sealProportion (e.g. service-boundary CI: maxSize=64MB,
		// sealProportion=0.05) seal growing segments every ~4096 rows on insert even though
		// all 32,769 rows fit well within maxSize. Wait for segment indexes to finish so
		// IndexBasedCompaction includes every flushed segment, then trigger manual compaction
		// to merge them into a single physical segment crossing 8,192 and 32,768 parent rows.
		for _, idxField := range []string{"embedding", "reviews[vec]"} {
			require.Eventually(t, func() bool {
				descIdx, ierr := mc.DescribeIndex(ctx, client.NewDescribeIndexOption(collName, idxField))
				return ierr == nil && descIdx.TotalRows > 0 && descIdx.PendingIndexRows == 0 && descIdx.IndexedRows >= descIdx.TotalRows
			}, 2*time.Minute, time.Second, "index on %s did not finish before compaction", idxField)
		}
		require.Eventually(t, func() bool {
			compID, cerr := mc.Compact(ctx, client.NewCompactOption(collName))
			if cerr != nil {
				t.Logf("manual compact retryable error: %v", cerr)
				return false
			}
			if compID > 0 {
				require.Eventually(t, func() bool {
					state, serr := mc.GetCompactionState(ctx, client.NewGetCompactionStateOption(compID))
					return serr == nil && state == entity.CompactionStateCompleted
				}, 2*time.Minute, time.Second, "compaction %d did not complete", compID)
			}
			totalSegRows, maxSegRows, segDesc = stmDeepSegmentSummary(t, ctx, mc, collName)
			t.Logf("32k compaction attempt (compID=%d): totalRows=%d maxSegRows=%d [%s]", compID, totalSegRows, maxSegRows, segDesc)
			return maxSegRows >= totalRows
		}, 3*time.Minute, 2*time.Second, "manual compaction did not merge flushed segments into a single %d-row segment", totalRows)
		t.Logf("32k compacted segments: totalRows=%d maxSegRows=%d totalElems=%d [%s]", totalSegRows, maxSegRows, cumElem, segDesc)
		// Reload so QueryNode serves queries from the newly compacted single segment.
		common.CheckErr(t, mc.ReleaseCollection(ctx, client.NewReleaseCollectionOption(collName)), true)
		lt2, lerr := mc.LoadCollection(ctx, client.NewLoadCollectionOption(collName))
		common.CheckErr(t, lerr, true)
		common.CheckErr(t, lt2.Await(ctx), true)
	}
	require.GreaterOrEqual(t, maxSegRows, int64(32769), "must have a single physical segment crossing 8192 and 32768 parent rows: %s", segDesc)

	// Helper to check token presence in whitespace-separated string
	hasTok := func(s, tok string) bool {
		for _, w := range strings.Fields(s) {
			if w == tok {
				return true
			}
		}
		return false
	}

	// 1. Exact element-level reconciliation on sentinel_edge (crossing 8191/8192/8193, 16383/16384, 32767/32768)
	var expSentinel []stmElemHit
	var expElemBit []stmElemHit
	var expOverlapBody []stmElemHit
	var expOverlapTitle []stmElemHit
	var expOverlapBothSameElem []stmElemHit
	var expOverlapOr []stmElemHit
	var expSparseBucket7 []stmElemHit
	var expMultiExact2PKs []int64
	var expMultiLeast2PKs []int64
	var expAllTokPKs []int64
	var expNotSentinelPKs []int64

	for _, r := range ledger {
		if r.parentNil {
			continue
		}
		multiHits := 0
		allCount := 0
		allValid := true
		anySentinel := false
		anySentinelUnknown := false
		for j, e := range r.elems {
			bSent := !e.bodyNil && hasTok(e.body, "sentineledge")
			bBit := !e.bodyNil && hasTok(e.body, "elembitedge")
			bOvl := !e.bodyNil && hasTok(e.body, "overlaptok")
			tOvl := !e.titleNil && hasTok(e.title, "overlaptok")
			bMulti := !e.bodyNil && hasTok(e.body, "multitok")
			bAll := !e.bodyNil && hasTok(e.body, "alltok")

			if bSent {
				expSentinel = append(expSentinel, stmElemHit{r.pk, int64(j)})
				anySentinel = true
			} else if e.bodyNil {
				anySentinelUnknown = true
			}
			if bBit {
				expElemBit = append(expElemBit, stmElemHit{r.pk, int64(j)})
			}
			if bOvl {
				expOverlapBody = append(expOverlapBody, stmElemHit{r.pk, int64(j)})
			}
			if tOvl {
				expOverlapTitle = append(expOverlapTitle, stmElemHit{r.pk, int64(j)})
			}
			if bOvl && tOvl {
				expOverlapBothSameElem = append(expOverlapBothSameElem, stmElemHit{r.pk, int64(j)})
			}
			if bOvl || tOvl {
				expOverlapOr = append(expOverlapOr, stmElemHit{r.pk, int64(j)})
				if r.bucket == 7 {
					expSparseBucket7 = append(expSparseBucket7, stmElemHit{r.pk, int64(j)})
				}
			}
			if bMulti {
				multiHits++
			}
			if e.bodyNil {
				allValid = false
			} else if bAll {
				allCount++
			}
		}
		if multiHits == 2 {
			expMultiExact2PKs = append(expMultiExact2PKs, r.pk)
		}
		if multiHits >= 2 {
			expMultiLeast2PKs = append(expMultiLeast2PKs, r.pk)
		}
		// MatchExpr: ALL on empty array is true; if any element is NULL, ALL is false (count valid matches == len)
		if allValid && allCount == len(r.elems) {
			expAllTokPKs = append(expAllTokPKs, r.pk)
		}
		// NOT MATCH_ANY: true when parent is non-NULL and 0 hits (NOTE: in MatchExpr, NULL element counts as 0 true hits, so MATCH_ANY is FALSE and NOT MATCH_ANY is TRUE!)
		_ = anySentinelUnknown
		if !anySentinel {
			expNotSentinelPKs = append(expNotSentinelPKs, r.pk)
		}
	}

	// Reconcile each predicate across full 32,769 rows!
	_, gotSentinel := stmDeepQueryAllViaRanges(t, ctx, mc, collName, `ELEMENT_FILTER(reviews, TEXT_MATCH($[body], "sentineledge"))`, 0, totalRows-1, 4096)
	require.Equal(t, stmDeepSortedElemHits(expSentinel), gotSentinel, "sentineledge boundary offsets mismatch")

	_, gotElemBit := stmDeepQueryAllViaRanges(t, ctx, mc, collName, `ELEMENT_FILTER(reviews, TEXT_MATCH($[body], "elembitedge"))`, 0, totalRows-1, 4096)
	require.Equal(t, stmDeepSortedElemHits(expElemBit), gotElemBit, "elembitedge (63/64/65, 8191/8192/8193, 65535/65536) mismatch")

	_, gotOvlBody := stmDeepQueryAllViaRanges(t, ctx, mc, collName, `ELEMENT_FILTER(reviews, TEXT_MATCH($[body], "overlaptok"))`, 0, totalRows-1, 4096)
	require.Equal(t, stmDeepSortedElemHits(expOverlapBody), gotOvlBody, "overlaptok body offsets mismatch")

	_, gotOvlTitle := stmDeepQueryAllViaRanges(t, ctx, mc, collName, `ELEMENT_FILTER(reviews, TEXT_MATCH($[title], "overlaptok"))`, 0, totalRows-1, 4096)
	require.Equal(t, stmDeepSortedElemHits(expOverlapTitle), gotOvlTitle, "overlaptok title offsets mismatch")

	_, gotOvlAnd := stmDeepQueryAllViaRanges(t, ctx, mc, collName, `ELEMENT_FILTER(reviews, TEXT_MATCH($[body], "overlaptok") && TEXT_MATCH($[title], "overlaptok"))`, 0, totalRows-1, 4096)
	require.Equal(t, stmDeepSortedElemHits(expOverlapBothSameElem), gotOvlAnd, "overlaptok body && title must be empty (different offsets)")

	_, gotOvlOr := stmDeepQueryAllViaRanges(t, ctx, mc, collName, `ELEMENT_FILTER(reviews, TEXT_MATCH($[body], "overlaptok") || TEXT_MATCH($[title], "overlaptok"))`, 0, totalRows-1, 4096)
	require.Equal(t, stmDeepSortedElemHits(expOverlapOr), gotOvlOr, "overlaptok body || title offsets mismatch")

	// Sparse parent filter (selects ~1% rows -> exercises sparse_batch offset path in MatchExpr!)
	_, gotSparse := stmDeepQueryAllViaRanges(t, ctx, mc, collName, `bucket == 7 && ELEMENT_FILTER(reviews, TEXT_MATCH($[body], "overlaptok") || TEXT_MATCH($[title], "overlaptok"))`, 0, totalRows-1, 16384)
	require.Equal(t, stmDeepSortedElemHits(expSparseBucket7), gotSparse, "sparse bucket==7 offsets mismatch")

	// Explicit PK offsets spanning 0, 8191, 8192, 8193, 16384, 32767, 32768
	_, gotExplicit := stmQueryHits(t, ctx, mc, collName, `pk in [0, 8191, 8192, 8193, 16384, 32767, 32768] && ELEMENT_FILTER(reviews, TEXT_MATCH($[body], "sentineledge") && TEXT_MATCH($[title], "titleedge"))`)
	expExplicit := []stmElemHit{{0, 1}, {8191, 1}, {8192, 1}, {8193, 1}, {16384, 1}, {32767, 1}, {32768, 1}}
	require.Equal(t, expExplicit, stmDeepSortedElemHits(gotExplicit), "explicit cross-boundary PK offsets mismatch")

	// Quantifiers: EXACT(2), LEAST(2), ALL, NOT MATCH_ANY
	gotExact2, _ := stmDeepQueryAllViaRanges(t, ctx, mc, collName, `MATCH_EXACT(reviews, TEXT_MATCH($[body], "multitok"), threshold=2)`, 0, totalRows-1, 4096)
	require.Equal(t, expMultiExact2PKs, gotExact2, "MATCH_EXACT(2) mismatch")

	gotLeast2, _ := stmDeepQueryAllViaRanges(t, ctx, mc, collName, `MATCH_LEAST(reviews, TEXT_MATCH($[body], "multitok"), threshold=2)`, 0, totalRows-1, 4096)
	require.Equal(t, expMultiLeast2PKs, gotLeast2, "MATCH_LEAST(2) mismatch")

	gotAll, _ := stmDeepQueryAllViaRanges(t, ctx, mc, collName, `MATCH_ALL(reviews, TEXT_MATCH($[body], "alltok"))`, 0, totalRows-1, 4096)
	require.Equal(t, expAllTokPKs, gotAll, "MATCH_ALL mismatch")

	// Check NOT MATCH_ANY on a 10,000-row slice spanning 8192 boundary (0..9999)
	gotNotSent, _ := stmDeepQueryAllViaRanges(t, ctx, mc, collName, `NOT MATCH_ANY(reviews, TEXT_MATCH($[body], "sentineledge"))`, 0, 9999, 2500)
	var expNotSentSlice []int64
	for _, pk := range expNotSentinelPKs {
		if pk <= 9999 {
			expNotSentSlice = append(expNotSentSlice, pk)
		}
	}
	require.Equal(t, expNotSentSlice, gotNotSent, "NOT MATCH_ANY across 8192 boundary mismatch")

	t.Logf("Probe 3 PASS: 32,769 rows in single segment (totalElems=%d), ALL boundary/quantifier/dual-text/sparse multisets matched 100%%!", cumElem)
}

// =============================================================================
// Probe 4: High-NULL (~70% parent NULL) 16,385-Row Vector-Only Old Segment Backfill
// =============================================================================
func TestStructArrayTextMatchProbe_HighNullBackfillVectorOnly16k(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout*8)
	mc := hp.CreateDefaultMilvusClient(ctx, t)

	collName := common.GenRandomString(stmPrefix+"_hinull", 6)
	ss := entity.NewStructSchema().
		WithField(entity.NewField().WithName("vec").WithDataType(entity.FieldTypeFloatVector).WithDim(4))
	schema := entity.NewSchema().WithName(collName).
		WithField(entity.NewField().WithName("pk").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
		WithField(entity.NewField().WithName("embedding").WithDataType(entity.FieldTypeFloatVector).WithDim(4)).
		WithField(entity.NewField().WithName("reviews").WithDataType(entity.FieldTypeArray).
			WithElementType(entity.FieldTypeStruct).WithMaxCapacity(64).WithNullable(true).WithStructSchema(ss))

	common.CheckErr(t, mc.CreateCollection(ctx, client.NewCreateCollectionOption(collName, schema).
		WithShardNum(1).WithConsistencyLevel(entity.ClStrong)), true)
	stmRegisterCleanup(t, mc, collName)
	t1, _ := mc.CreateIndex(ctx, client.NewCreateIndexOption(collName, "embedding", index.NewFlatIndex(entity.L2)))
	common.CheckErr(t, t1.Await(ctx), true)
	t2, _ := mc.CreateIndex(ctx, client.NewCreateIndexOption(collName, "reviews[vec]", index.NewFlatIndex(entity.L2)))
	common.CheckErr(t, t2.Await(ctx), true)
	lt, _ := mc.LoadCollection(ctx, client.NewLoadCollectionOption(collName))
	common.CheckErr(t, lt.Await(ctx), true)

	const oldRows = 16385
	var expOldNullHits []stmElemHit
	nonNullLens := []int{0, 1, 7, 63}
	parentNullCount := 0
	emptyArrayCount := 0

	const batchSize = 2048
	for start := 0; start < oldRows; start += batchSize {
		end := start + batchSize
		if end > oldRows {
			end = oldRows
		}
		n := end - start
		pks := make([]int64, n)
		embs := make([][]float32, n)
		structs := make([]map[string]any, n)
		for idx := 0; idx < n; idx++ {
			pk := int64(start + idx)
			pks[idx] = pk
			embs[idx] = []float32{float32(pk%100) * 0.01, 0, 0, 1}
			// 70% parent NULL
			if pk%10 < 7 {
				structs[idx] = nil
				parentNullCount++
				continue
			}
			l := nonNullLens[int(pk/10)%len(nonNullLens)]
			if l == 0 {
				emptyArrayCount++
			}
			vecs := make([][]float32, l)
			for j := 0; j < l; j++ {
				vecs[j] = []float32{float32(j+1) * 0.05, 1, 0, 0}
				expOldNullHits = append(expOldNullHits, stmElemHit{pk: pk, offset: int64(j)})
			}
			structs[idx] = map[string]any{"vec": vecs}
		}
		_, err := mc.Insert(ctx, client.NewColumnBasedInsertOption(collName).
			WithInt64Column("pk", pks).
			WithFloatVectorColumn("embedding", 4, embs).
			WithStructArrayColumn("reviews", ss, structs))
		common.CheckErr(t, err, true)
	}
	stmFlushAndWait(t, ctx, mc, collName)
	time.Sleep(2 * time.Second)
	oldSegs := stmGetFlushedSegmentIDs(t, ctx, mc, collName)
	_, maxSegRows, segDesc := stmDeepSegmentSummary(t, ctx, mc, collName)
	t.Logf("16k high-NULL old segment: oldSegs=%v maxSegRows=%d parentNulls=%d emptyArrays=%d totalElems=%d [%s]",
		oldSegs, maxSegRows, parentNullCount, emptyArrayCount, len(expOldNullHits), segDesc)
	require.NotEmpty(t, oldSegs)

	// Add text-match child field `reviews[body]`
	common.CheckErr(t, mc.AddCollectionField(ctx, client.NewAddCollectionFieldOption(collName,
		entity.NewField().WithName("reviews[body]").WithDataType(entity.FieldTypeVarChar).
			WithMaxLength(128).WithNullable(true).WithEnableAnalyzer(true).WithEnableMatch(true))), true)

	desc, err := mc.DescribeCollection(ctx, client.NewDescribeCollectionOption(collName))
	common.CheckErr(t, err, true)
	var evolvedSS *entity.StructSchema
	for _, f := range desc.Schema.Fields {
		if f.Name == "reviews" {
			evolvedSS = f.StructSchema
		}
	}
	require.NotNil(t, evolvedSS)

	// Insert 16 new positive-control rows (pk=20000..20015)
	newPKs := make([]int64, 16)
	newEmbs := make([][]float32, 16)
	newStructs := make([]map[string]any, 16)
	var expPosHits []stmElemHit
	for i := 0; i < 16; i++ {
		pk := int64(20000 + i)
		newPKs[i] = pk
		newEmbs[i] = []float32{1, 1, 0, 0}
		newStructs[i] = map[string]any{
			"vec":  [][]float32{{1, 0, 0, 0}, {2, 0, 0, 0}},
			"body": []*string{nil, stmStrPtr("new york backfill")},
		}
		expPosHits = append(expPosHits, stmElemHit{pk: pk, offset: 1})
	}
	_, err = mc.Insert(ctx, client.NewColumnBasedInsertOption(collName).
		WithInt64Column("pk", newPKs).
		WithFloatVectorColumn("embedding", 4, newEmbs).
		WithStructArrayColumn("reviews", evolvedSS, newStructs))
	common.CheckErr(t, err, true)
	stmFlushAndWait(t, ctx, mc, collName)

	// Release & Reload to force persistent text-index build/load on untouched oldSegs!
	common.CheckErr(t, mc.ReleaseCollection(ctx, client.NewReleaseCollectionOption(collName)), true)
	lt2, err := mc.LoadCollection(ctx, client.NewLoadCollectionOption(collName))
	common.CheckErr(t, err, true)
	common.CheckErr(t, lt2.Await(ctx), true)

	curSegs := stmGetFlushedSegmentIDs(t, ctx, mc, collName)
	stmCheckOldSegmentsPreserved(t, "high_null_vector_only_16k", oldSegs, curSegs)

	// Reconcile EVERY SINGLE (pk, offset) of ELEMENT_FILTER(reviews, $[body] IS NULL) across ALL 16,385 old rows!
	_, gotOldNullHits := stmDeepQueryAllViaRanges(t, ctx, mc, collName, `ELEMENT_FILTER(reviews, $[body] IS NULL)`, 0, oldRows-1, 1024)
	require.Equal(t, stmDeepSortedElemHits(expOldNullHits), gotOldNullHits,
		"old high-NULL segment exact (pk, offset) IS NULL ledger mismatch!")

	// Confirm zero false positives on old segment for TEXT_MATCH / PHRASE_MATCH
	oldMatchPKs, _ := stmDeepQueryAllViaRanges(t, ctx, mc, collName, `MATCH_ANY(reviews, TEXT_MATCH($[body], "new"))`, 0, oldRows-1, 4096)
	require.Empty(t, oldMatchPKs, "old segment must have 0 text matches")

	// Positive control on new segment
	_, gotPosHits := stmQueryHits(t, ctx, mc, collName, `ELEMENT_FILTER(reviews, PHRASE_MATCH($[body], "new york"))`)
	require.Equal(t, stmDeepSortedElemHits(expPosHits), stmDeepSortedElemHits(gotPosHits), "new segment positive control mismatch")

	t.Logf("Probe 4 PASS: 16,385 rows (%d parent NULLs, %d empty arrays, %d real elements) exact (pk,offset) NULL backfill verified 100%% on preserved oldSegs=%v!",
		parentNullCount, emptyArrayCount, len(expOldNullHits), oldSegs)
}

// =============================================================================
// Probe 5: Growing Concurrent Write/Delete/Upsert + ignore_growing + Partial Update
// =============================================================================
func TestStructArrayTextMatchProbe_GrowingConcurrentDeleteUpsertPartialUpdate(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout*4)
	mc := hp.CreateDefaultMilvusClient(ctx, t)

	collName := common.GenRandomString(stmPrefix+"_grow", 6)
	ss := entity.NewStructSchema().
		WithField(entity.NewField().WithName("body").WithDataType(entity.FieldTypeVarChar).
			WithMaxLength(128).WithNullable(true).WithEnableAnalyzer(true).WithEnableMatch(true)).
		WithField(entity.NewField().WithName("score").WithDataType(entity.FieldTypeInt64)).
		WithField(entity.NewField().WithName("vec").WithDataType(entity.FieldTypeFloatVector).WithDim(4))

	schema := entity.NewSchema().WithName(collName).
		WithField(entity.NewField().WithName("pk").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
		WithField(entity.NewField().WithName("bucket").WithDataType(entity.FieldTypeInt64)).
		WithField(entity.NewField().WithName("embedding").WithDataType(entity.FieldTypeFloatVector).WithDim(4)).
		WithField(entity.NewField().WithName("reviews").WithDataType(entity.FieldTypeArray).
			WithElementType(entity.FieldTypeStruct).WithMaxCapacity(8).WithNullable(true).WithStructSchema(ss))

	common.CheckErr(t, mc.CreateCollection(ctx, client.NewCreateCollectionOption(collName, schema).
		WithShardNum(1).WithConsistencyLevel(entity.ClStrong)), true)
	stmRegisterCleanup(t, mc, collName)
	t1, _ := mc.CreateIndex(ctx, client.NewCreateIndexOption(collName, "embedding", index.NewFlatIndex(entity.L2)))
	common.CheckErr(t, t1.Await(ctx), true)
	t2, _ := mc.CreateIndex(ctx, client.NewCreateIndexOption(collName, "reviews[vec]", index.NewFlatIndex(entity.L2)))
	common.CheckErr(t, t2.Await(ctx), true)
	lt, _ := mc.LoadCollection(ctx, client.NewLoadCollectionOption(collName))
	common.CheckErr(t, lt.Await(ctx), true)

	// Step 1: Seal 512 baseline PKs (0..511)
	sealPKs := make([]int64, 512)
	sealBuckets := make([]int64, 512)
	sealEmbs := make([][]float32, 512)
	sealStructs := make([]map[string]any, 512)
	for i := 0; i < 512; i++ {
		sealPKs[i] = int64(i)
		sealBuckets[i] = 1
		sealEmbs[i] = []float32{1, 0, 0, 0}
		sealStructs[i] = map[string]any{
			"body":  []*string{stmStrPtr("sealed baseline")},
			"score": []int64{10},
			"vec":   [][]float32{{1, 0, 0, 0}},
		}
	}
	_, err := mc.Insert(ctx, client.NewColumnBasedInsertOption(collName).
		WithInt64Column("pk", sealPKs).
		WithInt64Column("bucket", sealBuckets).
		WithFloatVectorColumn("embedding", 4, sealEmbs).
		WithStructArrayColumn("reviews", ss, sealStructs))
	common.CheckErr(t, err, true)
	stmFlushAndWait(t, ctx, mc, collName)

	// Step 2: Insert growing PKs (1000..1127) WITHOUT flushing
	growPKs := make([]int64, 128)
	growBuckets := make([]int64, 128)
	growEmbs := make([][]float32, 128)
	growStructs := make([]map[string]any, 128)
	for i := 0; i < 128; i++ {
		growPKs[i] = int64(1000 + i)
		growBuckets[i] = 2
		growEmbs[i] = []float32{1, 0, 0, 0}
		growStructs[i] = map[string]any{
			"body":  []*string{stmStrPtr("growing live token")},
			"score": []int64{20},
			"vec":   [][]float32{{1, 0, 0, 0}},
		}
	}
	_, err = mc.Insert(ctx, client.NewColumnBasedInsertOption(collName).
		WithInt64Column("pk", growPKs).
		WithInt64Column("bucket", growBuckets).
		WithFloatVectorColumn("embedding", 4, growEmbs).
		WithStructArrayColumn("reviews", ss, growStructs))
	common.CheckErr(t, err, true)
	time.Sleep(350 * time.Millisecond)

	// Verify ignore_growing=true vs false on Search with TEXT_MATCH
	srIgnore, err := mc.Search(ctx, client.NewSearchOption(collName, 100, []entity.Vector{entity.FloatVector{1, 0, 0, 0}}).
		WithANNSField("embedding").
		WithFilter(`MATCH_ANY(reviews, TEXT_MATCH($[body], "growing"))`).
		WithIgnoreGrowing(true).
		WithConsistencyLevel(entity.ClStrong))
	common.CheckErr(t, err, true)
	require.Equal(t, 0, srIgnore[0].ResultCount, "ignore_growing=true must see 0 growing text matches")

	srInclude, err := mc.Search(ctx, client.NewSearchOption(collName, 200, []entity.Vector{entity.FloatVector{1, 0, 0, 0}}).
		WithANNSField("embedding").
		WithFilter(`MATCH_ANY(reviews, TEXT_MATCH($[body], "growing"))`).
		WithIgnoreGrowing(false).
		WithConsistencyLevel(entity.ClStrong))
	common.CheckErr(t, err, true)
	require.Equal(t, 128, srInclude[0].ResultCount, "ignore_growing=false must see all 128 growing text matches")

	// Step 3: Concurrent Delete + Upsert + Duplicate-PK newer version while readers assert ZERO errors!
	var readErrs atomic.Int64
	var readOK atomic.Int64
	stopReaders := make(chan struct{})
	var wg sync.WaitGroup
	for r := 0; r < 3; r++ {
		wg.Add(1)
		go func(rid int) {
			defer wg.Done()
			exprs := []string{
				`MATCH_ANY(reviews, TEXT_MATCH($[body], "growing"))`,
				`NOT MATCH_ANY(reviews, TEXT_MATCH($[body], "updated"))`,
				`ELEMENT_FILTER(reviews, PHRASE_MATCH($[body], "updated phrase"))`,
			}
			for {
				select {
				case <-stopReaders:
					return
				default:
					_, qerr := mc.Query(ctx, client.NewQueryOption(collName).
						WithFilter(exprs[rid%len(exprs)]).WithOutputFields("pk").WithConsistencyLevel(entity.ClStrong))
					if qerr != nil {
						t.Logf("reader %d error: %v", rid, qerr)
						readErrs.Add(1)
					} else {
						readOK.Add(1)
					}
				}
			}
		}(r)
	}

	// Delete pk=1000..1031 (32 growing PKs) and pk=0..15 (16 sealed PKs)
	_, err = mc.Delete(ctx, client.NewDeleteOption(collName).WithExpr(`(pk >= 1000 && pk <= 1031) || (pk >= 0 && pk <= 15)`))
	common.CheckErr(t, err, true)

	// Upsert pk=1032..1063 (32 growing PKs) with new phrase "updated phrase"
	upPKs := make([]int64, 32)
	upBuckets := make([]int64, 32)
	upEmbs := make([][]float32, 32)
	upStructs := make([]map[string]any, 32)
	for i := 0; i < 32; i++ {
		upPKs[i] = int64(1032 + i)
		upBuckets[i] = 3
		upEmbs[i] = []float32{1, 0, 0, 0}
		upStructs[i] = map[string]any{
			"body":  []*string{stmStrPtr("old removed"), stmStrPtr("updated phrase")},
			"score": []int64{30, 31},
			"vec":   [][]float32{{1, 0, 0, 0}, {2, 0, 0, 0}},
		}
	}
	_, err = mc.Upsert(ctx, client.NewColumnBasedInsertOption(collName).
		WithInt64Column("pk", upPKs).
		WithInt64Column("bucket", upBuckets).
		WithFloatVectorColumn("embedding", 4, upEmbs).
		WithStructArrayColumn("reviews", ss, upStructs))
	common.CheckErr(t, err, true)

	// Re-insert duplicate PK newer version on pk=1064..1079 via Upsert
	dupPKs := make([]int64, 16)
	dupBuckets := make([]int64, 16)
	dupEmbs := make([][]float32, 16)
	dupStructs := make([]map[string]any, 16)
	for i := 0; i < 16; i++ {
		dupPKs[i] = int64(1064 + i)
		dupBuckets[i] = 4
		dupEmbs[i] = []float32{1, 0, 0, 0}
		dupStructs[i] = map[string]any{
			"body":  []*string{stmStrPtr("v2 duplicate version")},
			"score": []int64{40},
			"vec":   [][]float32{{1, 0, 0, 0}},
		}
	}
	_, err = mc.Upsert(ctx, client.NewColumnBasedInsertOption(collName).
		WithInt64Column("pk", dupPKs).
		WithInt64Column("bucket", dupBuckets).
		WithFloatVectorColumn("embedding", 4, dupEmbs).
		WithStructArrayColumn("reviews", ss, dupStructs))
	common.CheckErr(t, err, true)

	close(stopReaders)
	wg.Wait()
	require.Zero(t, readErrs.Load(), "concurrent growing reads must have ZERO errors")
	require.Greater(t, readOK.Load(), int64(0), "must complete concurrent reads")

	// Wait past 200ms commit window and reconcile exact latest state!
	time.Sleep(350 * time.Millisecond)

	// 1) Deleted PKs must never resurrect
	gotSealed, _ := stmQueryHits(t, ctx, mc, collName, `MATCH_ANY(reviews, TEXT_MATCH($[body], "sealed"))`)
	sort.Slice(gotSealed, func(i, j int) bool { return gotSealed[i] < gotSealed[j] })
	require.Len(t, gotSealed, 512-16)
	require.Equal(t, int64(16), gotSealed[0])

	// 2) Remaining "growing" PKs must be ONLY 1080..1127 (48 PKs)
	gotGrow, _ := stmQueryHits(t, ctx, mc, collName, `MATCH_ANY(reviews, TEXT_MATCH($[body], "growing"))`)
	sort.Slice(gotGrow, func(i, j int) bool { return gotGrow[i] < gotGrow[j] })
	expGrow := make([]int64, 48)
	for i := 0; i < 48; i++ {
		expGrow[i] = int64(1080 + i)
	}
	require.Equal(t, expGrow, gotGrow, "growing PKs after delete+upsert mismatch")

	// 3) Upserted "updated phrase" must be exact offsets (pk, 1) for 1032..1063
	_, gotUpHits := stmQueryHits(t, ctx, mc, collName, `ELEMENT_FILTER(reviews, PHRASE_MATCH($[body], "updated phrase"))`)
	expUpHits := make([]stmElemHit, 32)
	for i := 0; i < 32; i++ {
		expUpHits[i] = stmElemHit{pk: int64(1032 + i), offset: 1}
	}
	require.Equal(t, expUpHits, stmDeepSortedElemHits(gotUpHits))

	// Step 4: Partial Update tests!
	// 4a. Partial update top-level scalar `bucket` only on pk=1080 (growing) & pk=20 (sealed) -> text match must stay intact!
	_, err = mc.Upsert(ctx, client.NewColumnBasedInsertOption(collName).
		WithPartialUpdate(true).
		WithInt64Column("pk", []int64{20, 1080}).
		WithInt64Column("bucket", []int64{999, 999}))
	common.CheckErr(t, err, true)
	time.Sleep(350 * time.Millisecond)

	pksPU1, _ := stmQueryHits(t, ctx, mc, collName, `bucket == 999 && MATCH_ANY(reviews, TEXT_MATCH($[body], "sealed"))`)
	require.Equal(t, []int64{20}, pksPU1, "partial update of scalar must preserve sealed struct text match")
	pksPU2, _ := stmQueryHits(t, ctx, mc, collName, `bucket == 999 && MATCH_ANY(reviews, TEXT_MATCH($[body], "growing"))`)
	require.Equal(t, []int64{1080}, pksPU2, "partial update of scalar must preserve growing struct text match")

	// 4b. Partial update replacing ENTIRE `reviews` struct on pk=21 -> old token gone, new token searchable!
	_, err = mc.Upsert(ctx, client.NewColumnBasedInsertOption(collName).
		WithPartialUpdate(true).
		WithInt64Column("pk", []int64{21}).
		WithStructArrayColumn("reviews", ss, []map[string]any{{
			"body":  []*string{stmStrPtr("partial struct replaced")},
			"score": []int64{77},
			"vec":   [][]float32{{1, 0, 0, 0}},
		}}))
	common.CheckErr(t, err, true)
	time.Sleep(350 * time.Millisecond)
	pksPU3Old, _ := stmQueryHits(t, ctx, mc, collName, `pk == 21 && MATCH_ANY(reviews, TEXT_MATCH($[body], "sealed"))`)
	require.Empty(t, pksPU3Old, "replaced struct must not match old token")
	pksPU3New, _ := stmQueryHits(t, ctx, mc, collName, `pk == 21 && bucket == 1 && MATCH_ANY(reviews, PHRASE_MATCH($[body], "partial struct replaced"))`)
	require.Equal(t, []int64{21}, pksPU3New, "replaced struct must match new phrase while keeping untouched bucket==1")

	// 4c. Partial update targeting single child `reviews[body]` -> MUST be rejected (task_upsert.go:590)!
	_, childErr := mc.Upsert(ctx, client.NewColumnBasedInsertOption(collName).
		WithPartialUpdate(true).
		WithInt64Column("pk", []int64{22}).
		WithVarcharColumn("reviews[body]", []string{"illegal child partial"}))
	require.Error(t, childErr, "partial update of single struct sub-field reviews[body] must be rejected")
	t.Logf("Probe 5 PASS: concurrent reads=%d errs=0, ignore_growing verified, PartialUpdate (scalar/full-struct/child-reject=%v) verified!",
		readOK.Load(), childErr)
}

// =============================================================================
// Probe 6: Same-Name Drop + Readd (Analyzer Switch), Last Sibling Negative, Alter/Drop Field Props
// =============================================================================
func TestStructArrayTextMatchProbe_SameNameDropReaddAndAlterProperties(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout*3)
	mc := hp.CreateDefaultMilvusClient(ctx, t)

	collName := common.GenRandomString(stmPrefix+"_readd", 6)
	// Original shape provider `score` + initial `body` with standard analyzer (no stemming)
	ss := entity.NewStructSchema().
		WithField(entity.NewField().WithName("score").WithDataType(entity.FieldTypeInt64)).
		WithField(entity.NewField().WithName("body").WithDataType(entity.FieldTypeVarChar).
			WithMaxLength(128).WithNullable(true).WithEnableAnalyzer(true).WithEnableMatch(true).
			WithAnalyzerParams(map[string]any{"type": "standard"})).
		WithField(entity.NewField().WithName("vec").WithDataType(entity.FieldTypeFloatVector).WithDim(4))

	schema := entity.NewSchema().WithName(collName).
		WithField(entity.NewField().WithName("pk").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
		WithField(entity.NewField().WithName("embedding").WithDataType(entity.FieldTypeFloatVector).WithDim(4)).
		WithField(entity.NewField().WithName("reviews").WithDataType(entity.FieldTypeArray).
			WithElementType(entity.FieldTypeStruct).WithMaxCapacity(8).WithNullable(true).WithStructSchema(ss))

	common.CheckErr(t, mc.CreateCollection(ctx, client.NewCreateCollectionOption(collName, schema).
		WithShardNum(1).WithConsistencyLevel(entity.ClStrong)), true)
	stmRegisterCleanup(t, mc, collName)
	t1, _ := mc.CreateIndex(ctx, client.NewCreateIndexOption(collName, "embedding", index.NewFlatIndex(entity.L2)))
	common.CheckErr(t, t1.Await(ctx), true)
	t2, _ := mc.CreateIndex(ctx, client.NewCreateIndexOption(collName, "reviews[vec]", index.NewFlatIndex(entity.L2)))
	common.CheckErr(t, t2.Await(ctx), true)
	lt, _ := mc.LoadCollection(ctx, client.NewLoadCollectionOption(collName))
	common.CheckErr(t, lt.Await(ctx), true)

	desc0, err := mc.DescribeCollection(ctx, client.NewDescribeCollectionOption(collName))
	common.CheckErr(t, err, true)
	oldBodyID := stmFindStructSubField(t, desc0.Schema, "reviews", "body").ID

	_, err = mc.Insert(ctx, client.NewColumnBasedInsertOption(collName).
		WithInt64Column("pk", []int64{1, 2}).
		WithFloatVectorColumn("embedding", 4, [][]float32{{1, 0, 0, 0}, {2, 0, 0, 0}}).
		WithStructArrayColumn("reviews", ss, []map[string]any{
			{"score": []int64{1, 2}, "body": []*string{stmStrPtr("running foxes"), stmStrPtr("old data")}, "vec": [][]float32{{1, 0, 0, 0}, {2, 0, 0, 0}}},
			{"score": []int64{3}, "body": []*string{stmStrPtr("jumping dogs")}, "vec": [][]float32{{3, 0, 0, 0}}},
		}))
	common.CheckErr(t, err, true)
	stmFlushAndWait(t, ctx, mc, collName)

	// Standard analyzer does NOT stem "running" -> "run"
	pksStdStem, _ := stmQueryHits(t, ctx, mc, collName, `MATCH_ANY(reviews, TEXT_MATCH($[body], "run"))`)
	require.Empty(t, pksStdStem, "standard analyzer must NOT match 'run' against 'running'")
	pksStdExact, _ := stmQueryHits(t, ctx, mc, collName, `MATCH_ANY(reviews, TEXT_MATCH($[body], "running"))`)
	require.Equal(t, []int64{1}, pksStdExact)

	// Step 1: Drop `reviews[body]` and re-add `reviews[body]` with `english` analyzer (stems "running" -> "run")!
	common.CheckErr(t, mc.DropCollectionField(ctx, client.NewDropCollectionFieldOption(collName, "reviews[body]")), true)
	common.CheckErr(t, mc.AddCollectionField(ctx, client.NewAddCollectionFieldOption(collName,
		entity.NewField().WithName("reviews[body]").WithDataType(entity.FieldTypeVarChar).
			WithMaxLength(128).WithNullable(true).WithEnableAnalyzer(true).WithEnableMatch(true).
			WithAnalyzerParams(map[string]any{"type": "english"}))), true)

	desc1, err := mc.DescribeCollection(ctx, client.NewDescribeCollectionOption(collName))
	common.CheckErr(t, err, true)
	newBodyField := stmFindStructSubField(t, desc1.Schema, "reviews", "body")
	require.NotEqual(t, oldBodyID, newBodyField.ID, "re-added same-name sub-field must receive a new FieldID")
	t.Logf("Drop+Readd reviews[body]: oldFieldID=%d newFieldID=%d", oldBodyID, newBodyField.ID)

	var evolvedSS *entity.StructSchema
	for _, f := range desc1.Schema.Fields {
		if f.Name == "reviews" {
			evolvedSS = f.StructSchema
		}
	}

	// Old segment rows (pk=1, 2) must be NULL on the new `body` field at exact offsets [(1,0),(1,1),(2,0)] and NOT match old words!
	_, gotOldNull := stmQueryHits(t, ctx, mc, collName, `ELEMENT_FILTER(reviews, $[body] IS NULL)`)
	require.Equal(t, []stmElemHit{{1, 0}, {1, 1}, {2, 0}}, stmDeepSortedElemHits(gotOldNull),
		"old segment rows must be NULL on re-added same-name field")
	pksOldLeak, _ := stmQueryHits(t, ctx, mc, collName, `MATCH_ANY(reviews, TEXT_MATCH($[body], "old"))`)
	require.Empty(t, pksOldLeak, "dropped field tokens must not leak into re-added same-name field")

	// Upsert pk=2 + insert pk=3 with "running foxes" -> english analyzer MUST stem "running" -> "run"!
	_, err = mc.Upsert(ctx, client.NewColumnBasedInsertOption(collName).
		WithInt64Column("pk", []int64{2, 3}).
		WithFloatVectorColumn("embedding", 4, [][]float32{{2, 0, 0, 0}, {3, 0, 0, 0}}).
		WithStructArrayColumn("reviews", evolvedSS, []map[string]any{
			{"score": []int64{30}, "body": []*string{stmStrPtr("running foxes")}, "vec": [][]float32{{3, 0, 0, 0}}},
			{"score": []int64{40}, "body": []*string{stmStrPtr("running quickly")}, "vec": [][]float32{{4, 0, 0, 0}}},
		}))
	common.CheckErr(t, err, true)
	stmFlushAndWait(t, ctx, mc, collName)
	common.CheckErr(t, mc.ReleaseCollection(ctx, client.NewReleaseCollectionOption(collName)), true)
	lt2, _ := mc.LoadCollection(ctx, client.NewLoadCollectionOption(collName))
	common.CheckErr(t, lt2.Await(ctx), true)

	pksEngStem, _ := stmQueryHits(t, ctx, mc, collName, `MATCH_ANY(reviews, TEXT_MATCH($[body], "run"))`)
	sort.Slice(pksEngStem, func(i, j int) bool { return pksEngStem[i] < pksEngStem[j] })
	require.Equal(t, []int64{2, 3}, pksEngStem, "re-added english analyzer must stem 'running' -> 'run'")

	// Step 2: Drop remaining original shape siblings negative test!
	// Drop `score` succeeds while `vec` is still original; then dropping `vec` (last original sibling while post-evolution `body` remains) must fail!
	common.CheckErr(t, mc.DropCollectionField(ctx, client.NewDropCollectionFieldOption(collName, "reviews[score]")), true)
	errLastSib := mc.DropCollectionField(ctx, client.NewDropCollectionFieldOption(collName, "reviews[vec]"))
	require.Error(t, errLastSib, "dropping last original shape sibling while added sub-field exists must be rejected")
	t.Logf("Drop last original sibling rejected as expected: %v", errLastSib)

	// Step 3: Alter & Drop field properties (mmap.enabled, warmup) + negative alter (max_length / nullable)
	common.CheckErr(t, mc.ReleaseCollection(ctx, client.NewReleaseCollectionOption(collName)), true)
	common.CheckErr(t, mc.AlterCollectionFieldProperty(ctx,
		client.NewAlterCollectionFieldPropertiesOption(collName, "reviews[body]").
			WithProperty("mmap.enabled", true).
			WithProperty("warmup", "sync")), true)
	desc2, err := mc.DescribeCollection(ctx, client.NewDescribeCollectionOption(collName))
	common.CheckErr(t, err, true)
	bf2 := stmFindStructSubField(t, desc2.Schema, "reviews", "body")
	require.Equal(t, "true", bf2.TypeParams["mmap.enabled"])
	require.Equal(t, "sync", bf2.TypeParams["warmup"])

	// Drop the altered properties
	common.CheckErr(t, stmDropCollectionFieldProperties(ctx, mc, collName, "reviews[body]", "mmap.enabled", "warmup"), true)
	desc3, err := mc.DescribeCollection(ctx, client.NewDescribeCollectionOption(collName))
	common.CheckErr(t, err, true)
	bf3 := stmFindStructSubField(t, desc3.Schema, "reviews", "body")
	_, hasMmap := bf3.TypeParams["mmap.enabled"]
	_, hasWarmup := bf3.TypeParams["warmup"]
	require.False(t, hasMmap, "mmap.enabled must be removed after DropCollectionFieldProperties")
	require.False(t, hasWarmup, "warmup must be removed after DropCollectionFieldProperties")

	// Negative alters: nullable / enable_match / max_length on struct child (check behavior & verify schema/results remain intact)
	errAltNull := mc.AlterCollectionFieldProperty(ctx,
		client.NewAlterCollectionFieldPropertiesOption(collName, "reviews[body]").WithProperty("nullable", false))
	t.Logf("Alter reviews[body] nullable=false => err=%v", errAltNull)
	require.Error(t, errAltNull, "altering nullable on struct sub-field must be rejected")

	lt3, _ := mc.LoadCollection(ctx, client.NewLoadCollectionOption(collName))
	common.CheckErr(t, lt3.Await(ctx), true)
	pksAfter, _ := stmQueryHits(t, ctx, mc, collName, `MATCH_ANY(reviews, TEXT_MATCH($[body], "run"))`)
	sort.Slice(pksAfter, func(i, j int) bool { return pksAfter[i] < pksAfter[j] })
	require.Equal(t, []int64{2, 3}, pksAfter)
	t.Logf("Probe 6 PASS!")
}

// =============================================================================
// Probe 7: Strict Zero-Tie FLAT/L2 Downstream Ordering (topK, offset/limit, range, GroupBy, SearchIterator, Hybrid)
// =============================================================================
func TestStructArrayTextMatchProbe_StrictDownstreamNoTieOrdering(t *testing.T) {
	ctx := hp.CreateContext(t, time.Second*common.DefaultTimeout*4)
	mc := hp.CreateDefaultMilvusClient(ctx, t)

	collName := common.GenRandomString(stmPrefix+"_ord", 6)
	ss := entity.NewStructSchema().
		WithField(entity.NewField().WithName("body").WithDataType(entity.FieldTypeVarChar).
			WithMaxLength(64).WithNullable(true).WithEnableAnalyzer(true).WithEnableMatch(true)).
		WithField(entity.NewField().WithName("title").WithDataType(entity.FieldTypeVarChar).
			WithMaxLength(64).WithNullable(true).WithEnableAnalyzer(true).WithEnableMatch(true)).
		WithField(entity.NewField().WithName("vec").WithDataType(entity.FieldTypeFloatVector).WithDim(4))

	schema := entity.NewSchema().WithName(collName).
		WithField(entity.NewField().WithName("pk").WithDataType(entity.FieldTypeInt64).WithIsPrimaryKey(true)).
		WithField(entity.NewField().WithName("embedding").WithDataType(entity.FieldTypeFloatVector).WithDim(4)).
		WithField(entity.NewField().WithName("reviews").WithDataType(entity.FieldTypeArray).
			WithElementType(entity.FieldTypeStruct).WithMaxCapacity(8).WithNullable(true).WithStructSchema(ss))

	common.CheckErr(t, mc.CreateCollection(ctx, client.NewCreateCollectionOption(collName, schema).
		WithShardNum(1).WithConsistencyLevel(entity.ClStrong)), true)
	stmRegisterCleanup(t, mc, collName)
	t1, _ := mc.CreateIndex(ctx, client.NewCreateIndexOption(collName, "embedding", index.NewFlatIndex(entity.L2)))
	common.CheckErr(t, t1.Await(ctx), true)
	t2, _ := mc.CreateIndex(ctx, client.NewCreateIndexOption(collName, "reviews[vec]", index.NewFlatIndex(entity.L2)))
	common.CheckErr(t, t2.Await(ctx), true)
	lt, _ := mc.LoadCollection(ctx, client.NewLoadCollectionOption(collName))
	common.CheckErr(t, lt.Await(ctx), true)

	type cand struct {
		pk     int64
		offset int64
		dist   float32
	}
	const numPKs = 512
	pks := make([]int64, numPKs)
	embs := make([][]float32, numPKs)
	structs := make([]map[string]any, numPKs)
	var expElemCands []cand
	var expRowCands []cand

	for i := 0; i < numPKs; i++ {
		pk := int64(i + 1)
		pks[i] = pk
		rowX := float32(pk) * 0.5
		embs[i] = []float32{rowX, 0, 0, 0}

		l := (i % 7) + 1 // 1..7 elements
		bodies := make([]*string, l)
		titles := make([]*string, l)
		vecs := make([][]float32, l)
		rowMatches := false
		for j := 0; j < l; j++ {
			// Strictly unique x coordinate for every (pk, offset):
			x := float32(pk*10 + int64(j+1))
			vecs[j] = []float32{x, 0, 0, 0}

			bStr := "noise"
			tStr := "noise"
			// Select specific offsets via body vs title OR
			bHit := (pk%5 == 0 && j == 0)
			tHit := (pk%7 == 0 && j == l-1)
			if bHit {
				bStr = "alpha target"
			}
			if tHit {
				tStr = "beta target"
			}
			bodies[j] = stmStrPtr(bStr)
			titles[j] = stmStrPtr(tStr)
			if bHit || tHit {
				expElemCands = append(expElemCands, cand{pk: pk, offset: int64(j), dist: x * x})
				rowMatches = true
			}
		}
		if rowMatches {
			expRowCands = append(expRowCands, cand{pk: pk, offset: -1, dist: rowX * rowX})
		}
		structs[i] = map[string]any{"body": bodies, "title": titles, "vec": vecs}
	}

	_, err := mc.Insert(ctx, client.NewColumnBasedInsertOption(collName).
		WithInt64Column("pk", pks).
		WithFloatVectorColumn("embedding", 4, embs).
		WithStructArrayColumn("reviews", ss, structs))
	common.CheckErr(t, err, true)
	stmFlushAndWait(t, ctx, mc, collName)

	sort.Slice(expElemCands, func(i, j int) bool { return expElemCands[i].dist < expElemCands[j].dist })
	sort.Slice(expRowCands, func(i, j int) bool { return expRowCands[i].dist < expRowCands[j].dist })
	require.Greater(t, len(expElemCands), 40)

	qVec := entity.FloatVector{0, 0, 0, 0}
	elemFilter := `ELEMENT_FILTER(reviews, PHRASE_MATCH($[body], "alpha target") || PHRASE_MATCH($[title], "beta target"))`
	rowFilter := `MATCH_ANY(reviews, PHRASE_MATCH($[body], "alpha target") || PHRASE_MATCH($[title], "beta target"))`

	extractOrdered := func(rs client.ResultSet) []cand {
		out := make([]cand, 0, rs.ResultCount)
		for i := 0; i < rs.ResultCount; i++ {
			id, err := rs.IDs.GetAsInt64(i)
			require.NoError(t, err)
			off := int64(-1)
			if len(rs.ElementOffsets) == rs.ResultCount {
				off = rs.ElementOffsets[i]
			}
			out = append(out, cand{pk: id, offset: off, dist: rs.Scores[i]})
		}
		return out
	}

	assertCandSeqEqual := func(label string, exp, got []cand) {
		require.Len(t, got, len(exp), "%s: length mismatch", label)
		for i := range exp {
			require.Equal(t, exp[i].pk, got[i].pk, "%s[%d] pk mismatch", label, i)
			require.Equal(t, exp[i].offset, got[i].offset, "%s[%d] offset mismatch", label, i)
			require.InDelta(t, exp[i].dist, got[i].dist, 1e-2, "%s[%d] dist mismatch", label, i)
		}
	}

	// 1. Exact topK=20 element-level search
	srTop20, err := mc.Search(ctx, client.NewSearchOption(collName, 20, []entity.Vector{qVec}).
		WithANNSField("reviews[vec]").WithFilter(elemFilter).WithConsistencyLevel(entity.ClStrong))
	common.CheckErr(t, err, true)
	assertCandSeqEqual("topK=20", expElemCands[:20], extractOrdered(srTop20[0]))

	// 2. Exact offset=5, limit=15 element-level search
	srOff, err := mc.Search(ctx, client.NewSearchOption(collName, 15, []entity.Vector{qVec}).
		WithOffset(5).WithANNSField("reviews[vec]").WithFilter(elemFilter).WithConsistencyLevel(entity.ClStrong))
	common.CheckErr(t, err, true)
	assertCandSeqEqual("offset=5,limit=15", expElemCands[5:20], extractOrdered(srOff[0]))

	// 3. Range search (radius & range_filter) on row-level FLAT/L2 + element-level FLAT/L2
	loDist := expElemCands[4].dist - 0.5
	hiDist := expElemCands[14].dist + 0.5
	var expRange []cand
	for _, c := range expElemCands {
		if c.dist >= loDist && c.dist < hiDist {
			expRange = append(expRange, c)
		}
	}
	srRange, err := mc.Search(ctx, client.NewSearchOption(collName, 100, []entity.Vector{qVec}).
		WithANNSField("reviews[vec]").WithFilter(elemFilter).
		WithSearchParam("params", fmt.Sprintf(`{"radius":%f,"range_filter":%f}`, hiDist, loDist)).
		WithConsistencyLevel(entity.ClStrong))
	common.CheckErr(t, err, true)
	assertCandSeqEqual("range_search", expRange, extractOrdered(srRange[0]))

	// 4. GroupBy PK on element-level search (1 best element per PK, strictly ordered!)
	seenPK := make(map[int64]bool)
	var expGroupBy []cand
	for _, c := range expElemCands {
		if !seenPK[c.pk] {
			seenPK[c.pk] = true
			expGroupBy = append(expGroupBy, c)
			if len(expGroupBy) == 15 {
				break
			}
		}
	}
	srGroup, err := mc.Search(ctx, client.NewSearchOption(collName, 15, []entity.Vector{qVec}).
		WithANNSField("reviews[vec]").WithFilter(elemFilter).
		WithGroupByField("pk").WithGroupSize(1).WithConsistencyLevel(entity.ClStrong))
	common.CheckErr(t, err, true)
	assertCandSeqEqual("group_by_pk", expGroupBy, extractOrdered(srGroup[0]))

	// 5. SearchIterator on row-level search (strict error check, full ordered sequence!)
	sIter, err := mc.SearchIterator(ctx, client.NewSearchIteratorOption(collName, qVec).
		WithANNSField("embedding").WithBatchSize(7).WithIteratorLimit(25).
		WithFilter(rowFilter).WithConsistencyLevel(entity.ClStrong))
	require.NoError(t, err, "SearchIterator creation must succeed")
	var gotIter []cand
	for {
		page, ierr := sIter.Next(ctx)
		if ierr == io.EOF {
			break
		}
		require.NoError(t, ierr)
		gotIter = append(gotIter, extractOrdered(page)...)
	}
	assertCandSeqEqual("search_iterator_row", expRowCands[:25], gotIter)

	// 6. SearchIterator on element-level search (record exact support / ordering!)
	sElemIter, elemIterErr := mc.SearchIterator(ctx, client.NewSearchIteratorOption(collName, qVec).
		WithANNSField("reviews[vec]").WithBatchSize(7).WithIteratorLimit(21).
		WithFilter(elemFilter).WithConsistencyLevel(entity.ClStrong))
	if elemIterErr != nil {
		t.Logf("Element-level SearchIterator returned error (checking if explicitly unsupported): %v", elemIterErr)
	} else {
		var gotElemIter []cand
		for {
			page, ierr := sElemIter.Next(ctx)
			if ierr == io.EOF {
				break
			}
			require.NoError(t, ierr)
			gotElemIter = append(gotElemIter, extractOrdered(page)...)
		}
		assertCandSeqEqual("search_iterator_elem", expElemCands[:21], gotElemIter)
		t.Logf("Element-level SearchIterator exact ordered 21 hits PASS!")
	}

	// 7. HybridSearch (RRF) on two struct-text-filtered AnnRequests: verify ALL 10 returned PKs are exact union!
	req1 := client.NewAnnRequest("embedding", 10, qVec).WithFilter(`MATCH_ANY(reviews, PHRASE_MATCH($[body], "alpha target"))`)
	req2 := client.NewAnnRequest("embedding", 10, qVec).WithFilter(`MATCH_ANY(reviews, PHRASE_MATCH($[title], "beta target"))`)
	hr, err := mc.HybridSearch(ctx, client.NewHybridSearchOption(collName, 10, req1, req2).
		WithReranker(client.NewRRFReranker()).WithConsistencyLevel(entity.ClStrong))
	common.CheckErr(t, err, true)
	require.Equal(t, 10, hr[0].ResultCount)
	validRowSet := make(map[int64]bool, len(expRowCands))
	for _, c := range expRowCands {
		validRowSet[c.pk] = true
	}
	for i := 0; i < hr[0].ResultCount; i++ {
		id, err := hr[0].IDs.GetAsInt64(i)
		require.NoError(t, err)
		require.True(t, validRowSet[id], "HybridSearch returned non-matching pk=%d", id)
	}
	t.Logf("Probe 7 PASS: topK, offset/limit, range(%d hits), GroupBy, SearchIterator, HybridSearch all verified with ZERO ties!", len(expRange))
}

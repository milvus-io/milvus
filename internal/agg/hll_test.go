package agg

import (
	"context"
	"encoding/hex"
	"fmt"
	"math"
	"testing"

	"github.com/apache/datasketches-go/hll"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func hllCell(t testing.TB, start, n int) *schemapb.ScalarField {
	t.Helper()
	sk, err := hll.NewHllSketch(hllLgK, hll.TgtHllTypeHll8)
	require.NoError(t, err)
	for i := range n {
		require.NoError(t, sk.UpdateInt64(int64(start+i)))
	}
	data, err := sk.ToCompactSlice()
	require.NoError(t, err)
	return encodeHLL(data)
}

func hllColumn(cells ...*schemapb.ScalarField) *schemapb.FieldData {
	field := newArrayFieldData()
	field.GetScalars().GetArrayData().Data = cells
	return field
}

func hllPlan(t testing.TB) *AggregationPlan {
	t.Helper()
	op, err := NewAggregate(kApproxCountDistinct, 2, "estimate", schemapb.DataType_Int64)
	require.NoError(t, err)
	plan, err := CompileAggregationPlan([]LogicalAggregate{op})
	require.NoError(t, err)
	return plan
}

func TestHLLExpressionAndPlan(t *testing.T) {
	require.Equal(t, "approx_count_distinct(Price)", CanonicalExpression("APPROX_COUNT_DISTINCT ( Price )"))
	ok, _, _ := MatchAggregationExpression("approx_count_distinct(a,b)")
	require.False(t, ok)
	for _, typ := range []schemapb.DataType{
		schemapb.DataType_None, schemapb.DataType_Bool, schemapb.DataType_Timestamptz, schemapb.DataType_String,
		schemapb.DataType_Array, schemapb.DataType_JSON, schemapb.DataType_FloatVector,
	} {
		_, err := NewAggregate(kApproxCountDistinct, 2, "x", typ)
		require.Error(t, err)
	}
	for _, typ := range []schemapb.DataType{schemapb.DataType_Int8, schemapb.DataType_Int16, schemapb.DataType_Int32, schemapb.DataType_Int64, schemapb.DataType_Float, schemapb.DataType_Double, schemapb.DataType_VarChar} {
		a, err := NewAggregate(kApproxCountDistinct, 2, "a", typ)
		require.NoError(t, err)
		b, err := NewAggregate(kApproxCountDistinct, 2, "b", typ)
		require.NoError(t, err)
		p, err := CompileAggregationPlan([]LogicalAggregate{a, b, &CountAggregate{fieldID: 2, originalName: "count"}})
		require.NoError(t, err)
		require.Len(t, p.Physical, 2)
		spec := p.Physical[0]
		require.Equal(t, planpb.AggregateOp_hll, spec.Op)
		require.Equal(t, typ, spec.InputType)
		require.Equal(t, planpb.AggregateMergeRule_HLL_UNION, spec.MergeRule.Function)
		require.Equal(t, []uint32{0}, spec.MergeRule.ReadRefs)
		require.Equal(t, []uint32{0}, spec.MergeRule.WriteRefs)
	}
	spec := hllPlan(t).Physical[0]
	spec.MergeRule = nil
	_, err := bindPhysicalAggregates([]*planpb.Aggregate{spec})
	require.Error(t, err)
}

func TestHLLSegcoreFieldData(t *testing.T) {
	// FieldData serialized by the C++ HllAggregate with DataSketches 5.3.1.
	// The VarChar fixture includes "", "a", "a\x00b" and a repeated "a".
	for _, tc := range []struct {
		wire string
		want int64
	}{
		{"08161a1842120a0e1a0c0a0a0882829ce0b08083800810058a010101", 0},
		{"08161a25421f0a1b1a190a171482829ce0b080c2810881f9f6b2a083afe805d9c99d5f10058a010101", 3},
		{"08161a21421b0a171a150a131082829ce0b080828108dfa5aaa5808edfd20610058a010101", 2},
		{"08161a25421f0a1b1a190a171482829ce0b080c28108b9b7a4d2f0c5e09d04fdfad93710058a010101", 3},
	} {
		data, err := hex.DecodeString(tc.wire)
		require.NoError(t, err)
		col := new(schemapb.FieldData)
		require.NoError(t, proto.Unmarshal(data, col))
		plan := hllPlan(t)
		r := NewGroupAggReducer(nil, plan.Physical, -1, makeTestSchema())
		p, err := r.DecodePartial([]*schemapb.FieldData{col}, 1)
		require.NoError(t, err)
		m, err := plan.FieldMap([]string{"estimate"}, nil)
		require.NoError(t, err)
		fields, err := r.ReduceAndFinalize(t.Context(), []*PartialAggregationResult{p, p}, m)
		require.NoError(t, err)
		require.Equal(t, []int64{tc.want}, fields[0].GetScalars().GetLongData().Data)
	}
}

func TestHLLGlobalUnion(t *testing.T) {
	plan := hllPlan(t)
	r := NewGroupAggReducer(nil, plan.Physical, -1, makeTestSchema())
	m, err := plan.FieldMap([]string{"estimate"}, nil)
	require.NoError(t, err)
	empty, err := r.ReduceAndFinalize(t.Context(), nil, m)
	require.NoError(t, err)
	require.Equal(t, []int64{0}, empty[0].GetScalars().GetLongData().Data)
	for _, n := range []int{0, 2, 50, 250, 10000} {
		part := func(start int) *PartialAggregationResult {
			p, err := r.DecodePartial([]*schemapb.FieldData{hllColumn(hllCell(t, start, n))}, int64(n))
			require.NoError(t, err)
			return p
		}
		a, b := part(0), part(n/2)
		before := proto.Clone(a.fieldDatas[0])
		merged, err := r.Merge(t.Context(), []*PartialAggregationResult{a, b})
		require.NoError(t, err)
		wire, err := r.EncodePartial(merged)
		require.NoError(t, err)
		next, err := r.DecodePartial(wire.FieldsData, wire.AllRetrieveCount)
		require.NoError(t, err)
		results, err := r.ReduceAndFinalize(t.Context(), []*PartialAggregationResult{b, next, a}, m)
		require.NoError(t, err)
		require.True(t, proto.Equal(before, a.fieldDatas[0]))
		got := results[0].GetScalars().GetLongData().Data[0]
		require.InDelta(t, n+n/2, got, float64(n)*0.09)
	}
}

func TestHLLReductionTree(t *testing.T) {
	plan := hllPlan(t)
	r := NewGroupAggReducer(nil, plan.Physical, -1, makeTestSchema())
	m, err := plan.FieldMap([]string{"estimate"}, nil)
	require.NoError(t, err)

	// Two 200-key SETs promote to a dense sketch. Combining two such
	// sketches loses HIP history, unlike adding the remaining SETs in order.
	parts := make([]*PartialAggregationResult, 4)
	for i := range parts {
		parts[i], err = r.DecodePartial([]*schemapb.FieldData{hllColumn(hllCell(t, i*200, 200))}, 200)
		require.NoError(t, err)
	}
	left, err := r.Merge(t.Context(), parts[:2])
	require.NoError(t, err)
	right, err := r.Merge(t.Context(), parts[2:])
	require.NoError(t, err)

	estimate := func(inputs ...*PartialAggregationResult) int64 {
		out, err := r.ReduceAndFinalize(t.Context(), inputs, m)
		require.NoError(t, err)
		return out[0].GetScalars().GetLongData().Data[0]
	}
	want := estimate(left, right)
	require.InDelta(t, 800, want, 40)
	require.Equal(t, want, estimate(parts...))
	require.Equal(t, want, estimate(right, left))

	// left is dense and parts[2] is a SET.
	mixed := estimate(left, parts[2])
	require.InDelta(t, 600, mixed, 30)
	require.Equal(t, mixed, estimate(parts[2], left))
}

func TestHLLMixedUnionAllocations(t *testing.T) {
	set := hllCell(t, 0, 200)
	checkHLLUnionAllocations(t, hllCell(t, 100, 1000), set, 1100)
	checkHLLUnionAllocations(t, set, hllCell(t, 200, 8), 208)
}

func checkHLLUnionAllocations(t *testing.T, larger, smaller *schemapb.ScalarField, distinct int) {
	t.Helper()
	// Compare both orders with the library seeded by the larger sketch.
	want := testing.AllocsPerRun(10, func() {
		var scratch [hllMaxBytes]byte
		u, err := hll.NewUnion(hllLgK)
		if err != nil {
			t.Fatal(err)
		}
		for _, cell := range []*schemapb.ScalarField{larger, smaller} {
			sk, err := decodeHLL(cell, &scratch)
			if err != nil {
				t.Fatal(err)
			}
			if err := u.UpdateSketch(sk); err != nil {
				t.Fatal(err)
			}
		}
	})
	state := &hllState{rows: make([]hllAccumulator, 1)}
	dst := stateWriter{states: []columnState{state}, rule: &compiledMerge{write: []uint32{0}}}
	for _, col := range []*schemapb.FieldData{hllColumn(larger, smaller), hllColumn(smaller, larger)} {
		view := BatchView{columns: []*schemapb.FieldData{col}, refs: []uint32{0}, groups: []int{0, 0}}
		got := testing.AllocsPerRun(10, func() {
			state.rows[0] = nil
			if err := mergeHLL(dst, view); err != nil {
				t.Fatal(err)
			}
		})
		require.LessOrEqual(t, got, want)
		estimate, err := state.rows[0].(hll.Union).GetCompositeEstimate()
		require.NoError(t, err)
		require.InDelta(t, distinct, estimate, float64(distinct)*0.03)
	}
}

func TestHLLPartialValidity(t *testing.T) {
	state := new(hllState)
	state.grow(2, 2)
	u, err := hll.NewUnion(hllLgK)
	require.NoError(t, err)
	state.rows[1] = u
	require.NoError(t, u.UpdateInt64(42))
	col, err := state.partial()
	require.NoError(t, err)
	require.Empty(t, col.GetValidData())
	require.Empty(t, col.GetScalars().GetValidData())
	require.NoError(t, validateHLL([]*schemapb.FieldData{col}))
	cells := col.GetScalars().GetArrayData().GetData()
	require.Len(t, cells, 2)
	var scratch [hllMaxBytes]byte
	for i, cell := range cells {
		sketch, err := decodeHLL(cell, &scratch)
		require.NoError(t, err)
		require.Equal(t, i == 0, sketch == nil)
	}
}

func TestHLLGroupedOrder(t *testing.T) {
	plan := hllPlan(t)
	r := NewGroupAggReducer([]int64{2}, plan.Physical, -1, makeTestSchema())
	m, err := plan.OrderedFieldMap([]string{"value", "estimate"}, []string{"value"}, 1)
	require.NoError(t, err)
	p := func(keys []int64, cells ...*schemapb.ScalarField) *PartialAggregationResult {
		part, err := r.DecodePartial([]*schemapb.FieldData{genEmptyLongFieldData(schemapb.DataType_Int64, keys), hllColumn(cells...)}, 3)
		require.NoError(t, err)
		return part
	}
	a := p([]int64{1, 2, 3}, hllCell(t, 0, 2), hllCell(t, 0, 6), hllCell(t, 0, 0))
	b := p([]int64{3, 1}, hllCell(t, 0, 0), hllCell(t, 1, 3))
	buf := r.NewBuffer()
	for _, part := range []*PartialAggregationResult{a, b} {
		require.NoError(t, buf.Merge(t.Context(), []*PartialAggregationResult{part}))
	}
	merged, err := buf.Drain()
	require.NoError(t, err)
	final, err := r.ReduceForFinal(t.Context(), []*PartialAggregationResult{merged})
	require.NoError(t, err)
	fields, err := m.FinalizeOrdered(t.Context(), final, m.OrderPositions, 1, 1, nil, func(_ context.Context, keys []*schemapb.FieldData, topK int64) ([]int, error) {
		require.Equal(t, []int64{4, 6, 0}, keys[0].GetScalars().GetLongData().Data)
		require.EqualValues(t, 2, topK)
		return []int{1, 0}, nil
	})
	require.NoError(t, err)
	require.Len(t, fields, 1)
	require.Equal(t, []int64{1}, fields[0].GetScalars().GetLongData().Data)
	visible, err := plan.FieldMap([]string{"estimate"}, []string{"value"})
	require.NoError(t, err)
	fields, err = r.ReduceAndFinalize(t.Context(), nil, visible)
	require.NoError(t, err)
	require.Empty(t, fields[0].GetScalars().GetLongData().Data)
}

func TestHLLMalformedPartial(t *testing.T) {
	plan := hllPlan(t)
	r := NewGroupAggReducer(nil, plan.Physical, -1, makeTestSchema())
	for _, words := range [][]int64{nil, {8}, {-1, 0}, {1 << 62, 1}, {8, 0}, {12, 0x080108030c070102, 0}, {8, 0x08000c030e070102}, {8, 0x08000c030c070202}, {8, 0x0a0008000c07010a}, {8, 0x090008050c070103}, {12, 0x080108030c070102, -1}} {
		_, err := r.DecodePartial([]*schemapb.FieldData{setColumn(words)}, 1)
		require.Error(t, err, "%v", words)
	}
	col := hllColumn(hllCell(t, 0, 2))
	typeutil.SetFieldDataValidData(col, []bool{false})
	_, err := r.DecodePartial([]*schemapb.FieldData{col}, 1)
	require.Error(t, err)
	plan.Physical[0].InputType = schemapb.DataType_VarChar
	_, err = NewGroupAggReducer(nil, plan.Physical, -1, makeTestSchema()).layout()
	require.Error(t, err)
}

func TestHLLWordValidity(t *testing.T) {
	r := NewGroupAggReducer(nil, hllPlan(t).Physical, -1, makeTestSchema())
	for _, tc := range []struct {
		name string
		mask []bool
		ok   bool
	}{
		{"absent", nil, true},
		{"valid", []bool{true, true, true}, true},
		{"null word", []bool{true, true, false}, false},
		{"short", []bool{true, true}, false},
		{"long", []bool{true, true, true, true}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cell := hllCell(t, 0, 1)
			require.Len(t, cell.GetLongData().Data, 3)
			typeutil.SetArrayElementValidData(cell, tc.mask)
			_, err := r.DecodePartial([]*schemapb.FieldData{hllColumn(cell)}, 1)
			if tc.ok {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
		})
	}
}

func TestHLLEmptyPartials(t *testing.T) {
	s := new(hllState)
	s.grow(3, 3)
	col, err := s.partial()
	require.NoError(t, err)
	cells := col.GetScalars().GetArrayData().GetData()
	require.Len(t, cells, 3)
	require.Same(t, cells[0], cells[2])
	require.True(t, proto.Equal(hllCell(t, 0, 0), cells[0]))
	// Do not share a mutable protobuf across output batches.
	next, err := s.partial()
	require.NoError(t, err)
	require.NotSame(t, cells[0], next.GetScalars().GetArrayData().GetData()[0])
}

func TestHLLEmptyConsumption(t *testing.T) {
	var scratch [hllMaxBytes]byte
	empty := hllCell(t, 0, 0)
	require.Zero(t, testing.AllocsPerRun(10, func() {
		if sk, err := decodeHLL(empty, &scratch); err != nil || sk != nil {
			t.Fatalf("expected an empty HLL without materialization, got %v, %v", sk, err)
		}
	}))

	// A short image is only empty if its LIST header is valid.
	bad := hllCell(t, 0, 0)
	bad.GetLongData().Data[1] |= 1 << 48 // One coupon but no payload.
	_, err := decodeHLL(bad, &scratch)
	require.Error(t, err)
	view := BatchView{
		columns: []*schemapb.FieldData{hllColumn(empty, hllCell(t, 0, 1), empty)},
		refs:    []uint32{0},
	}
	out, err := new(ApproxCountDistinctAggregate).Finalize(view)
	require.NoError(t, err)
	require.Equal(t, []int64{0, 1, 0}, out.GetScalars().GetLongData().Data)
}

func TestHLLSparseFinalize(t *testing.T) {
	// Different sketches with the same coupon count must agree with the library.
	var cells []*schemapb.ScalarField
	var want []int64
	for _, start := range []int{0, 10000} {
		sk, err := hll.NewHllSketch(hllLgK, hll.TgtHllTypeHll8)
		require.NoError(t, err)
		for n := 0; n <= 1000; n++ {
			if n > 0 {
				require.NoError(t, sk.UpdateInt64(int64(start+n)))
			}
			if n > 385 && n < 1000 {
				continue
			}
			data, err := sk.ToCompactSlice()
			require.NoError(t, err)
			cells = append(cells, encodeHLL(data))
			estimate, err := sk.GetCompositeEstimate()
			require.NoError(t, err)
			want = append(want, int64(math.Round(estimate)))
		}
	}
	op := new(ApproxCountDistinctAggregate)
	view := BatchView{columns: []*schemapb.FieldData{hllColumn(cells...)}, refs: []uint32{0}}
	require.NoError(t, validateHLL(view.columns))
	out, err := op.Finalize(view)
	require.NoError(t, err)
	require.Equal(t, want, out.GetScalars().GetLongData().Data)

	// A cache hit must still validate the compact header.
	for _, n := range []int{7, 8, 384} {
		bad := hllCell(t, 0, n)
		bad.GetLongData().Data[1] ^= 1 << 16 // Wrong family.
		view.columns[0] = hllColumn(cells[n], bad)
		_, err := op.Finalize(view)
		require.Error(t, err)
	}

	// More groups with the same sparse sizes should not allocate more sketches.
	allocs := func(repeats int) float64 {
		var input []*schemapb.ScalarField
		for range repeats {
			input = append(input, cells[7], cells[8], cells[384])
		}
		view.columns[0] = hllColumn(input...)
		return testing.AllocsPerRun(5, func() {
			if _, err := op.Finalize(view); err != nil {
				t.Fatal(err)
			}
		})
	}
	require.Equal(t, allocs(1), allocs(32))
}

func TestHLLLazyUnion(t *testing.T) {
	plan := hllPlan(t)
	r := NewGroupAggReducer([]int64{2}, plan.Physical, -1, makeTestSchema())
	m, err := plan.FieldMap([]string{"estimate"}, []string{"value"})
	require.NoError(t, err)
	buf := r.NewBuffer()
	merge := func(keys []int64, cells ...*schemapb.ScalarField) {
		t.Helper()
		p, err := r.DecodePartial([]*schemapb.FieldData{
			genEmptyLongFieldData(schemapb.DataType_Int64, keys), hllColumn(cells...),
		}, 2000)
		require.NoError(t, err)
		require.NoError(t, buf.Merge(t.Context(), []*PartialAggregationResult{p}))
	}
	counts := func(result *PartialAggregationResult) []int64 {
		t.Helper()
		fields, err := r.ReduceAndFinalize(t.Context(), []*PartialAggregationResult{result}, m)
		require.NoError(t, err)
		return fields[0].GetScalars().GetLongData().Data
	}

	first := hllCell(t, 0, 2)
	dense := hllCell(t, 0, 1000)
	merge([]int64{1, 2, 3, 4}, first, hllCell(t, 0, 0), dense, hllCell(t, 0, 200))
	// The caller may reuse the input immediately after Merge.
	clear(first.GetLongData().Data)
	clear(dense.GetLongData().Data)
	merge([]int64{2, 1}, hllCell(t, 0, 0), hllCell(t, 0, 0))
	rows := buf.exec.states[0].(*hllState).rows
	require.Implements(t, (*hll.HllSketch)(nil), rows[0])
	require.Nil(t, rows[1])
	require.Implements(t, (*hll.HllSketch)(nil), rows[2])
	snapshot, err := buf.Result()
	require.NoError(t, err)
	before := counts(snapshot)
	require.Equal(t, []int64{2, 0}, before[:2])
	require.InDelta(t, 1000, before[2], 50)
	require.EqualValues(t, 200, before[3])

	merge([]int64{3, 1}, hllCell(t, 500, 1000), hllCell(t, 1, 2))
	require.Implements(t, (*hll.Union)(nil), rows[0])
	require.Nil(t, rows[1])
	require.Implements(t, (*hll.Union)(nil), rows[2])
	merge([]int64{1, 2}, hllCell(t, 3, 1), hllCell(t, 7, 1))
	out, err := buf.Drain()
	require.NoError(t, err)
	got := counts(out)
	require.Equal(t, []int64{4, 1}, got[:2])
	require.InDelta(t, 1500, got[2], 75)
	require.EqualValues(t, 200, got[3])
	require.Equal(t, before, counts(snapshot))
}

func TestHLLPackedValidation(t *testing.T) {
	// LIST, SET and dense boundaries for consecutive integer keys.
	var cells []*schemapb.ScalarField
	for _, n := range []int{0, 1, 7, 8, 384, 385} {
		cells = append(cells, hllCell(t, 0, n))
	}
	cols := []*schemapb.FieldData{hllColumn(cells...)}
	require.NoError(t, validateHLL(cols))
	require.Zero(t, testing.AllocsPerRun(10, func() {
		if err := validateHLL(cols); err != nil {
			t.Fatal(err)
		}
	}))

	// DecodePartial must reject bad payloads even on the one-input shortcut.
	r := NewGroupAggReducer(nil, hllPlan(t).Physical, -1, makeTestSchema())
	for _, tc := range []struct {
		name    string
		n       int
		corrupt func([]int64)
	}{
		{"wrong family", 1, func(w []int64) { w[1] ^= 1 << 16 }},
		{"not compact", 8, func(w []int64) { w[1] &^= 8 << 40 }},
		{"duplicate coupon", 2, func(w []int64) { w[2] = int64(uint32(w[2])) | w[2]<<32 }},
		{"empty coupon", 1, func(w []int64) { w[2] = 0 }},
		{"zero list rank", 1, func(w []int64) { w[2] = 1 }},
		{"duplicate set coupon", 8, func(w []int64) { w[3] = w[3]&(-1<<32) | int64(uint64(w[2])>>32) }},
		{"zero set rank", 8, func(w []int64) { w[2] = w[2]&0xffffffff | 1<<32 }},
		{"empty set coupon", 384, func(w []int64) { w[len(w)-1] = 0 }},
		{"wrong set count", 9, func(w []int64) { w[2]-- }},
		{"oversized set", 384, func(w []int64) { w[1] -= 1 << 32 }},
		{"wrong minimum", 385, func(w []int64) { w[1] |= 1 << 48 }},
		{"wrong zero count", 1000, func(w []int64) { w[5] = 4096 }},
		{"invalid register", 385, func(w []int64) {
			w[1] |= 32 << 40 // Rebuilding derived counts still requires valid registers.
			w[len(w)-1] |= 1 << 62
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cell := hllCell(t, 0, tc.n)
			tc.corrupt(cell.GetLongData().Data)
			_, err := r.DecodePartial([]*schemapb.FieldData{hllColumn(cell)}, int64(tc.n))
			require.Error(t, err)
		})
	}
}

func TestHLLSetCollisions(t *testing.T) {
	// Distinct coupons can share a starting slot. Force wraparound and
	// then duplicate the last coupon in the probe chain.
	words := hllCell(t, 0, 8).GetLongData().Data
	for i := 1; i <= 8; i++ {
		coupon := int64(1<<26 | i<<9 | 511)
		shift := 32 * (i % 2)
		words[2+i/2] = words[2+i/2]&^(int64(0xffffffff)<<shift) | coupon<<shift
	}
	_, ok := checkHLLImage(words, true)
	require.True(t, ok)
	words[6] = int64(uint64(words[5]) >> 32)
	_, ok = checkHLLImage(words, true)
	require.False(t, ok)
}

func TestHLLDenseRebuild(t *testing.T) {
	plan := hllPlan(t)
	r := NewGroupAggReducer(nil, plan.Physical, -1, makeTestSchema())
	m, err := plan.FieldMap([]string{"estimate"}, nil)
	require.NoError(t, err)
	cell := hllCell(t, 0, 1000)
	// A union can mark its derived fields stale. DataSketches recomputes
	// these from the registers on decode, before they affect estimates.
	words := cell.GetLongData().Data
	words[1] |= 32 << 40
	words[5] = 4096
	p, err := r.DecodePartial([]*schemapb.FieldData{hllColumn(cell)}, 1000)
	require.NoError(t, err)
	for _, parts := range [][]*PartialAggregationResult{{p}, {p, p}} {
		fields, err := r.ReduceAndFinalize(t.Context(), parts, m)
		require.NoError(t, err)
		require.InDelta(t, 1000, fields[0].GetScalars().GetLongData().Data[0], 50)
	}
}

func TestHLLDecodeScratch(t *testing.T) {
	var scratch [hllMaxBytes]byte
	dense := hllCell(t, 0, 1000)
	sk, err := decodeHLL(dense, &scratch)
	require.NoError(t, err)
	wire, err := sk.ToCompactSlice()
	require.NoError(t, err)
	// Reusing the buffer must not mutate an already decoded sketch.
	_, err = decodeHLL(hllCell(t, 1000, 1000), &scratch)
	require.NoError(t, err)
	after, err := sk.ToCompactSlice()
	require.NoError(t, err)
	require.Equal(t, wire, after)

	// Compare with the library's own allocations instead of pinning their count.
	library := testing.AllocsPerRun(10, func() {
		if _, err := hll.NewHllSketchFromSlice(wire, true); err != nil {
			t.Fatal(err)
		}
	})
	unpack := testing.AllocsPerRun(10, func() {
		if _, err := decodeHLL(dense, &scratch); err != nil {
			t.Fatal(err)
		}
	})
	require.Equal(t, library, unpack)
}

func BenchmarkHLLValidation(b *testing.B) {
	for _, n := range []int{4, 200, 1000} {
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			cells := make([]*schemapb.ScalarField, 1000)
			for i := range cells {
				cells[i] = hllCell(b, i, n)
			}
			cols := []*schemapb.FieldData{hllColumn(cells...)}
			b.ReportAllocs()
			for b.Loop() {
				if err := validateHLL(cols); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkHLL(b *testing.B) {
	for _, tc := range []struct{ groups, values int }{{1000, 4}, {1, 60000}} {
		b.Run(fmt.Sprintf("groups=%d/n=%d", tc.groups, tc.values), func(b *testing.B) {
			p := hllPlan(b)
			r := NewGroupAggReducer([]int64{2}, p.Physical, -1, makeTestSchema())
			parts := make([]*PartialAggregationResult, 2)
			for j := range parts {
				keys := make([]int64, tc.groups)
				cells := make([]*schemapb.ScalarField, tc.groups)
				for i := range keys {
					keys[i] = int64(i)
					cells[i] = hllCell(b, i*tc.values+j*tc.values/2, tc.values)
				}
				var err error
				parts[j], err = r.DecodePartial([]*schemapb.FieldData{genEmptyLongFieldData(schemapb.DataType_Int64, keys), hllColumn(cells...)}, int64(tc.groups*tc.values))
				require.NoError(b, err)
			}
			m, err := p.FieldMap([]string{"estimate"}, []string{"value"})
			require.NoError(b, err)
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				merged, err := r.Merge(b.Context(), parts)
				require.NoError(b, err)
				_, err = r.ReduceAndFinalize(b.Context(), []*PartialAggregationResult{merged, parts[0]}, m)
				require.NoError(b, err)
			}
			b.ReportMetric(float64(proto.Size(parts[0].fieldDatas[1]))/float64(tc.groups), "wire-B/group")
		})
	}
}

func BenchmarkHLLGroupOverlap(b *testing.B) {
	const groups = 5000
	p := hllPlan(b)
	r := NewGroupAggReducer([]int64{2}, p.Physical, -1, makeTestSchema())
	for _, n := range []int{4, 200, 1000} {
		var inputs [2]*schemapb.FieldData
		for i := range inputs {
			cells := make([]*schemapb.ScalarField, groups)
			template := hllCell(b, i*n/2, n)
			for j := range cells {
				cells[j] = proto.Clone(template).(*schemapb.ScalarField)
			}
			inputs[i] = hllColumn(cells...)
		}
		for _, overlap := range []int{0, 50, 100} {
			b.Run(fmt.Sprintf("keys=%d/overlap=%d", n, overlap), func(b *testing.B) {
				parts := make([]*PartialAggregationResult, 2)
				shared := groups * overlap / 100
				for i, input := range inputs {
					keys := make([]int64, groups)
					for j := range keys {
						keys[j] = int64(j + i*(groups-shared))
					}
					var err error
					parts[i], err = r.DecodePartial([]*schemapb.FieldData{
						genEmptyLongFieldData(schemapb.DataType_Int64, keys), input,
					}, int64(groups*n))
					require.NoError(b, err)
				}
				b.ReportAllocs()
				for b.Loop() {
					out, err := r.Merge(b.Context(), parts)
					if err != nil {
						b.Fatal(err)
					}
					if len(out.fieldDatas[1].GetScalars().GetArrayData().Data) != 2*groups-shared {
						b.Fatal("unexpected group count")
					}
				}
			})
		}
	}
}

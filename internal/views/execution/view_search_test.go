package execution

import (
	"context"
	"strconv"
	"testing"

	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	mock_segcore "github.com/milvus-io/milvus/internal/mocks/util/mock_segcore"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/function/chain"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/execution/executiontest"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/testutils"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestMissingViewSearchResult(t *testing.T) {
	for _, empty := range []*segments.SearchResult{nil, {}} {
		require.Zero(t, empty.ScanFeatureBits())
		_, err := empty.SplitByNQ([]int64{1})
		require.Error(t, err)
	}
}

func TestViewSearchRawNQSlices(t *testing.T) {
	ts := executiontest.NewSegments(t, 1, 10, executiontest.Options{NQ: 3, TopK: 1})
	defer ts.Cleanup()
	raw := ts.SearchResults[0]
	for _, widths := range [][]int64{nil, {1, 0, 2}, {1, 1}, {2, 2}} {
		slices, err := raw.SplitByNQ(widths)
		require.Error(t, err)
		require.Empty(t, slices)
	}
	slices, err := raw.SplitByNQ([]int64{1, 2})
	require.NoError(t, err)
	// A slice remains independently usable after the original result is gone.
	raw.Release()
	ts.SearchResults = nil
	for _, r := range slices {
		r.GetMetadata()
		r.Release()
	}
}

func TestViewSearchFastEmptyAndReadUsage(t *testing.T) {
	ts := executiontest.NewSegments(t, 1, 10, executiontest.Options{SkipSearchReq: true})
	defer ts.Cleanup()
	coll := ts.Collection.GetCCollection()
	req, err := mock_segcore.GenQueryRequest(coll, ts.SegmentIDs, 2, 3, ts.Collection.ID())
	require.NoError(t, err)
	var plan planpb.PlanNode
	require.NoError(t, proto.Unmarshal(req.Req.SerializedExprPlan, &plan))
	plan.OutputFieldIds = []int64{106}
	anns := plan.GetVectorAnns()
	anns.Predicates = &planpb.Expr{Expr: &planpb.Expr_TermExpr{TermExpr: &planpb.TermExpr{
		ColumnInfo: &planpb.ColumnInfo{FieldId: 109, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		Values:     []*planpb.GenericValue{{Val: &planpb.GenericValue_Int64Val{Int64Val: 7}}},
	}}}
	req.Req.SerializedExprPlan, err = proto.Marshal(&plan)
	require.NoError(t, err)
	req.Req.CollectSearchReadUsage = true
	req.Req.SearchReadFieldIds = []int64{103}
	empty, err := segcore.CreateCSegment(&segcore.CreateCSegmentRequest{Collection: coll, SegmentID: 998, SegmentType: segcore.SegmentTypeGrowing})
	require.NoError(t, err)
	defer empty.Release()
	selected := []segments.Segment{segments.NewGrowingSegmentForViewQuery(segments.ViewQueryGrowingSegmentInfo{}, empty)}
	meter := mockey.Mock(segments.CollectPlannedReadUsage).To(func(_ context.Context, _ []segments.Segment, fields []int64) (*internalpb.QueryReadUsage, error) {
		require.ElementsMatch(t, []int64{109, anns.FieldId, 103}, fields)
		return &internalpb.QueryReadUsage{DataBytes: 13}, nil
	}).Build()
	defer meter.UnPatch()
	prepared, err := PrepareViewSearch(t.Context(), ts.Collection, req, selected, 1)
	require.NoError(t, err)
	defer prepared.Release()
	require.True(t, prepared.fastReduce)
	var part ViewSearchPart
	defer part.Release()
	require.NoError(t, part.Scan(t.Context(), prepared, selected, false))
	require.Nil(t, part.frame)
	hits, err := ReduceViewSearch(t.Context(), []*ViewSearchPart{&part})
	require.NoError(t, err)
	defer hits.Release()
	require.Zero(t, hits.FetchCount())
	require.NotNil(t, hits.outputs[0].Ids.GetIntId())
	require.Equal(t, []int64{0, 0}, hits.outputs[0].Topks)
	require.Len(t, hits.Fields(0), 1)
	require.Equal(t, schemapb.DataType_JSON, hits.Fields(0)[0].GetType())
	require.NotNil(t, hits.Fields(0)[0].GetScalars().GetJsonData())
	out, err := hits.Results(t.Context())
	require.NoError(t, err)
	require.EqualValues(t, 26, out[0].GetSearchReadUsage().GetDataBytes())

	meter.Return(nil, context.Canceled)
	_, err = PrepareViewSearch(t.Context(), ts.Collection, req, selected, 1)
	require.ErrorIs(t, err, context.Canceled)
	meter.Return(&internalpb.QueryReadUsage{DataBytes: ^uint64(0)}, nil)
	_, err = PrepareViewSearch(t.Context(), ts.Collection, req, selected, 1)
	require.Error(t, err)
}

func TestViewSearchPreparationErrors(t *testing.T) {
	ts := executiontest.NewSegments(t, 1, 10, executiontest.Options{SkipSearchReq: true})
	defer ts.Cleanup()
	req, err := mock_segcore.GenQueryRequest(ts.Collection.GetCCollection(), ts.SegmentIDs, 1, 3, ts.Collection.ID())
	require.NoError(t, err)
	task := NewSearch(t.Context(), ts.Collection, req, 1)
	task.AddMember(&Search{placeholderGroup: []byte{0xff}})
	_, err = task.prepareSegmentSearch(ts.Segments)
	require.Error(t, err)

	scan := mockey.Mock(scanSearchPlan).Return(nil, nil, context.Canceled).Build()
	defer scan.UnPatch()
	_, err = PrepareViewSearch(t.Context(), ts.Collection, req, ts.Segments, 1)
	require.ErrorContains(t, err, "failed to parse search plan")
	scan.Return(&planpb.PlanNode{QuerynodeFunctionChains: []*schemapb.FunctionChain{{}}}, nil, nil)
	_, err = PrepareViewSearch(t.Context(), ts.Collection, req, ts.Segments, 1)
	require.Error(t, err)
}

func TestViewSearchArrowReduceErrors(t *testing.T) {
	task := &Search{originNqs: []int64{1}, originTopks: []int64{1}}
	prepared := &PreparedViewSearch{search: task, chains: &preparedQueryNodeFunctionChains{}}
	run := func() error {
		part := &ViewSearchPart{PreparedViewSearch: prepared, frame: emptyDF(), segment: segments.NewGrowingSegmentForViewQuery(segments.ViewQueryGrowingSegmentInfo{}, nil)}
		defer part.Release()
		_, err := ReduceViewSearch(t.Context(), []*ViewSearchPart{part})
		return err
	}
	merge := mockey.Mock((*Search).executeGoReduce).Return(nil, context.Canceled).Build()
	defer merge.UnPatch()
	require.ErrorIs(t, run(), context.Canceled)
	merge.Return(&mergeResult{}, nil)
	require.ErrorContains(t, run(), "nil reduce result")
	prepared.chains.l1 = &preparedL1FunctionChain{}
	merge.Return(&mergeResult{DF: emptyDF()}, nil)
	inputs := mockey.Mock(newViewL1Inputs).Return(nil, context.Canceled).Build()
	defer inputs.UnPatch()
	require.ErrorIs(t, run(), context.Canceled)
}

func TestViewSearchRefineStaysInScan(t *testing.T) {
	ts := executiontest.NewSegments(t, 1, 10, executiontest.Options{SkipSearchReq: true})
	defer ts.Cleanup()
	req, err := mock_segcore.GenQueryRequestWithGlobalRefine(ts.Collection.GetCCollection(), ts.SegmentIDs, 1, 2, ts.Collection.ID(), 4, 2)
	require.NoError(t, err)
	prepared, err := PrepareViewSearch(t.Context(), ts.Collection, req, ts.Segments, 1)
	require.NoError(t, err)
	defer prepared.Release()
	require.True(t, prepared.Schedule.Refine)
	require.False(t, prepared.fastReduce)
	var part ViewSearchPart
	defer part.Release()
	require.NoError(t, part.Scan(t.Context(), prepared, ts.Segments, false))
	require.NotNil(t, part.frame)
	require.NotNil(t, finishViewSearchStages(t, t.Context(), []*ViewSearchPart{&part}))
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, part.finishScan(canceled, false), context.Canceled)
}

func TestViewSearchMergedScanErrors(t *testing.T) {
	ts := executiontest.NewSegments(t, 1, 10, executiontest.Options{NQ: 1, TopK: 1})
	defer ts.Cleanup()
	ctx := t.Context()
	members := make([]SegmentSearchMember, 2)
	for i := range members {
		req, err := mock_segcore.GenQueryRequest(ts.Collection.GetCCollection(), ts.SegmentIDs, 1, 1, ts.Collection.ID())
		require.NoError(t, err)
		prepared, err := PrepareViewSearch(ctx, ts.Collection, req, nil, 1)
		require.NoError(t, err)
		defer prepared.Release()
		members[i] = SegmentSearchMember{Context: ctx, Input: prepared, Part: &ViewSearchPart{}}
		defer members[i].Part.Release()
	}

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	memberErrs, err := ScanMergedViewSegment(canceled, ts.Segments[0], members)
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, memberErrs)
	for _, m := range members {
		require.Nil(t, m.Part.result)
	}

	// Simulate a member that canceled while the shared native scan was running.
	members[0].Context = canceled
	memberErrs, err = ScanMergedViewSegment(ctx, ts.Segments[0], members)
	require.NoError(t, err)
	require.Len(t, memberErrs, 2)
	require.ErrorIs(t, memberErrs[0], context.Canceled)
	require.NoError(t, memberErrs[1])
	require.NotNil(t, members[0].Part.result)
	require.Nil(t, members[0].Part.frame)
	require.True(t, members[1].Part.fastReduce)
	require.Nil(t, members[1].Part.frame)
	require.NotNil(t, finishViewSearchStages(t, ctx, []*ViewSearchPart{members[1].Part}))
}

func TestViewSearchMergedFeaturesBelongToPhysicalScan(t *testing.T) {
	ts := executiontest.NewSegments(t, 1, 10, executiontest.Options{NQ: 1, TopK: 1})
	defer ts.Cleanup()
	ctx := t.Context()
	coll := ts.Collection.GetCCollection()
	req, err := mock_segcore.GenQueryRequest(coll, ts.SegmentIDs, 1, 1, ts.Collection.ID())
	require.NoError(t, err)
	var plan planpb.PlanNode
	require.NoError(t, proto.Unmarshal(req.Req.SerializedExprPlan, &plan))
	pk, err := typeutil.GetPrimaryFieldSchema(ts.Collection.Schema())
	require.NoError(t, err)
	plan.PlanOptions = &planpb.PlanOption{CollectFeatureBits: true}
	plan.GetVectorAnns().Predicates = &planpb.Expr{Expr: &planpb.Expr_TermExpr{TermExpr: &planpb.TermExpr{
		ColumnInfo: &planpb.ColumnInfo{FieldId: pk.FieldID, DataType: pk.DataType, IsPrimaryKey: true},
		Values:     []*planpb.GenericValue{{Val: &planpb.GenericValue_Int64Val{Int64Val: 1}}},
	}}}
	req.Req.SerializedExprPlan, err = proto.Marshal(&plan)
	require.NoError(t, err)
	empty, err := segcore.CreateCSegment(&segcore.CreateCSegmentRequest{Collection: coll, SegmentID: 999, SegmentType: segcore.SegmentTypeGrowing})
	require.NoError(t, err)
	defer empty.Release()
	members := make([]SegmentSearchMember, 2)
	for i := range members {
		input, err := PrepareViewSearch(ctx, ts.Collection, req, nil, 1)
		require.NoError(t, err)
		defer input.Release()
		members[i] = SegmentSearchMember{Context: ctx, Input: input, Part: &ViewSearchPart{}}
		defer members[i].Part.Release()
	}
	// Only the representative executes the predicate on the populated segment.
	first := members[0].Input.request
	raw, err := ts.Segments[0].Search(ctx, first)
	require.NoError(t, err)
	defer raw.Release()
	require.NotZero(t, raw.ScanFeatureBits())
	require.Equal(t, raw.ScanFeatureBits(), first.FeatureBits())

	shared := segments.NewGrowingSegmentForViewQuery(segments.ViewQueryGrowingSegmentInfo{}, empty)
	errs, err := ScanMergedViewSegment(ctx, shared, members)
	require.NoError(t, err)
	require.Empty(t, errs)
	for _, m := range members {
		require.Zero(t, m.Part.result.ScanFeatureBits())
		hits, err := ReduceViewSearch(ctx, []*ViewSearchPart{m.Part})
		require.NoError(t, err)
		defer hits.Release()
		results, err := hits.Results(ctx)
		require.NoError(t, err)
		require.Zero(t, results[0].FeatureBits)
	}
	require.Zero(t, members[1].Input.request.FeatureBits())

	// A feature actually used by a shared scan reaches both slices.
	for i := range members {
		members[i].Part = &ViewSearchPart{}
		members[i].DeferExport = true
		defer members[i].Part.Release()
	}
	errs, err = ScanMergedViewSegment(ctx, ts.Segments[0], members)
	require.NoError(t, err)
	require.Empty(t, errs)
	for _, m := range members {
		require.NotZero(t, m.Part.result.ScanFeatureBits())
		require.Equal(t, members[0].Part.result.ScanFeatureBits(), m.Part.result.ScanFeatureBits())
	}
}

func TestViewSearchAssembleSparseDimension(t *testing.T) {
	field := func(coord uint32) *schemapb.FieldData {
		dim := int64(coord) + 1
		row := typeutil.CreateSparseFloatRow([]uint32{coord}, []float32{1})
		return &schemapb.FieldData{FieldId: 101, Type: schemapb.DataType_SparseFloatVector, Field: &schemapb.FieldData_Vectors{Vectors: &schemapb.VectorField{
			Dim: dim, Data: &schemapb.VectorField_SparseFloatVector{SparseFloatVector: &schemapb.SparseFloatArray{Dim: dim, Contents: [][]byte{row}}},
		}}}
	}
	out := &schemapb.SearchResultData{Ids: &schemapb.IDs{}}
	typeutil.AppendID(out.Ids, int64(10))
	typeutil.AppendID(out.Ids, int64(20))
	hits := &ViewSearchHits{
		outputs:  []*schemapb.SearchResultData{out},
		segments: []int{0, 1},
		rows:     [][]viewHit{{{row: 1}}, {{row: 0}}},
		fields:   [][]*schemapb.FieldData{{field(12)}, {field(7)}},
	}
	require.NoError(t, hits.AssembleFields(t.Context()))
	wire, err := proto.Marshal(out)
	require.NoError(t, err)
	var decoded schemapb.SearchResultData
	require.NoError(t, proto.Unmarshal(wire, &decoded))
	vec := decoded.FieldsData[0].GetVectors()
	require.EqualValues(t, 13, vec.Dim)
	require.Equal(t, vec.Dim, vec.GetSparseFloatVector().Dim)
	require.Equal(t, [][]byte{field(7).GetVectors().GetSparseFloatVector().Contents[0], field(12).GetVectors().GetSparseFloatVector().Contents[0]}, vec.GetSparseFloatVector().Contents)
}

func TestViewSearchAssembleNullableVectors(t *testing.T) {
	// The first segment supplies rows 10, 30 (null), and 40.
	// The other segment supplies row 20 between them in the RPC result.
	first := testutils.NewFloatVectorFieldDataWithValue("vec", []float32{10, 11, 40, 41}, 2)
	typeutil.SetFieldDataValidData(first, []bool{true, false, true})
	second := testutils.NewFloatVectorFieldDataWithValue("vec", []float32{20, 21}, 2)
	typeutil.SetFieldDataValidData(second, []bool{true})
	out := &schemapb.SearchResultData{Ids: &schemapb.IDs{}}
	for _, id := range []int64{10, 20, 30, 40} {
		typeutil.AppendID(out.Ids, id)
	}
	hits := &ViewSearchHits{
		outputs:  []*schemapb.SearchResultData{out},
		segments: []int{0, 1},
		rows:     [][]viewHit{{{row: 0}, {row: 2}, {row: 3}}, {{row: 1}}},
		fields:   [][]*schemapb.FieldData{{first}, {second}},
	}
	require.NoError(t, hits.AssembleFields(t.Context()))
	require.Len(t, out.FieldsData, 1)
	got := out.FieldsData[0]
	require.Equal(t, []bool{true, true, false, true}, typeutil.GetFieldDataValidData(got))
	require.Equal(t, []float32{10, 11, 20, 21, 40, 41}, got.GetVectors().GetFloatVector().GetData())
}

func TestViewSearchEmptyMemberOutputFields(t *testing.T) {
	const jsonFieldID int64 = 106
	ts := executiontest.NewSegments(t, 1, 10, executiontest.Options{NQ: 2, TopK: 1, OutputFieldIDs: []int64{jsonFieldID}})
	defer ts.Cleanup()
	ctx := t.Context()
	task := &Search{ctx: ctx, originTopks: []int64{1, 1}}
	hits := &ViewSearchHits{
		parts:   []*ViewSearchPart{{PreparedViewSearch: &PreparedViewSearch{search: task, request: ts.SearchReq}, result: ts.SearchResults[0]}},
		outputs: make([]*schemapb.SearchResultData, 2),
		rows:    make([][]viewHit, 1),
		fields:  make([][]*schemapb.FieldData, 1),
	}

	empty, err := chain.FromSearchResultData(&schemapb.SearchResultData{Topks: []int64{0}}, memory.DefaultAllocator, nil)
	require.NoError(t, err)
	require.NoError(t, hits.storeOutput(0, &mergeResult{DF: empty}))
	require.Zero(t, hits.FetchCount())

	nonempty, err := chain.FromSearchResultData(&schemapb.SearchResultData{
		Ids:   &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1}}}},
		Topks: []int64{1}, Scores: []float32{1},
	}, memory.DefaultAllocator, nil)
	require.NoError(t, err)
	require.NoError(t, hits.storeOutput(1, &mergeResult{DF: nonempty, Sources: [][]segmentSource{{{InputIdx: 0, SegOffset: 0}}}}))
	require.Equal(t, 1, hits.FetchCount())
	require.NoError(t, hits.Fetch(ctx, 0))
	require.NoError(t, hits.AssembleFields(ctx))
	for member, rows := range []int{0, 1} {
		fields := hits.Fields(member)
		require.Len(t, fields, 1)
		require.Equal(t, jsonFieldID, fields[0].GetFieldId())
		require.Equal(t, schemapb.DataType_JSON, fields[0].GetType())
		require.NotNil(t, fields[0].GetScalars().GetJsonData())
		require.Len(t, fields[0].GetScalars().GetJsonData().GetData(), rows)
	}
}

// Clear returned Arrow buffers so a string that still borrows one changes deterministically.
type clearOnFreeAllocator struct{ memory.Allocator }

func (a clearOnFreeAllocator) Free(buf []byte) {
	clear(buf)
	a.Allocator.Free(buf)
}

func TestFailedViewRerankReleasesInputs(t *testing.T) {
	alloc := memory.NewCheckedAllocator(memory.NewGoAllocator())
	frame, err := chain.FromSearchResultData(&schemapb.SearchResultData{
		Ids:   &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{42}}}},
		Topks: []int64{1}, Scores: []float32{1},
	}, alloc, nil)
	require.NoError(t, err)
	hits := &ViewSearchHits{
		parts: []*ViewSearchPart{{PreparedViewSearch: &PreparedViewSearch{search: &Search{}, chains: &preparedQueryNodeFunctionChains{}}}},
		l1:    &viewL1Inputs{reduced: &mergeResult{DF: frame}},
	}
	require.Positive(t, alloc.CurrentAlloc())
	require.Error(t, hits.Rerank(t.Context()))
	alloc.AssertSize(t, 0)
	hits.Release()
	alloc.AssertSize(t, 0)
}

func TestViewSearchStringIDsAfterReduceRelease(t *testing.T) {
	ts := executiontest.NewSegments(t, 1, 10, executiontest.Options{NQ: 1, TopK: 2})
	defer ts.Cleanup()
	want := []string{"worker-a", "worker-b"}
	input := &schemapb.SearchResultData{
		Ids:   &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: want}}},
		Topks: []int64{2}, Scores: []float32{1, 0.5},
	}
	task := &Search{originTopks: []int64{2}, originNqs: []int64{1}, tr: timerecord.NewTimeRecorder("search")}
	hits := &ViewSearchHits{
		parts:   []*ViewSearchPart{{PreparedViewSearch: &PreparedViewSearch{search: task, request: ts.SearchReq}, result: ts.SearchResults[0]}},
		outputs: make([]*schemapb.SearchResultData, 1),
	}
	alloc := memory.NewCheckedAllocator(clearOnFreeAllocator{memory.NewGoAllocator()})
	frame, err := chain.FromSearchResultData(input, alloc, nil)
	require.NoError(t, err)
	require.NoError(t, hits.storeOutput(0, &mergeResult{DF: frame}))
	alloc.AssertSize(t, 0)

	for _, zeroCopy := range []bool{false, true} {
		t.Run("zeroCopy="+strconv.FormatBool(zeroCopy), func(t *testing.T) {
			cfg := &paramtable.Get().QueryNodeCfg.EnableResultZeroCopy
			old := cfg.SwapTempValue(strconv.FormatBool(zeroCopy))
			defer cfg.SwapTempValue(old)
			results, err := hits.Results(t.Context())
			require.NoError(t, err)
			require.Equal(t, zeroCopy, results[0].ResultData != nil)
			data, err := segments.DecodeSearchResults(t.Context(), results)
			require.NoError(t, err)
			require.Len(t, data, 1)
			require.Equal(t, want, data[0].GetIds().GetStrId().GetData())
		})
	}
}

func TestViewSearchMergedFilterAndGroupBy(t *testing.T) {
	ts := executiontest.NewSegments(t, 1, 40, executiontest.Options{NQ: 1, TopK: 3})
	defer ts.Cleanup()
	for _, filter := range []bool{true, false} {
		t.Run("filterOnly="+strconv.FormatBool(filter), func(t *testing.T) {
			ctx := t.Context()
			var members []SegmentSearchMember
			for _, nq := range []int64{1, 2} {
				req, err := mock_segcore.GenQueryRequest(ts.Collection.GetCCollection(), ts.SegmentIDs, nq, 3, ts.Collection.ID())
				require.NoError(t, err)
				req.FilterOnly = filter
				if !filter {
					var plan planpb.PlanNode
					require.NoError(t, proto.Unmarshal(req.Req.SerializedExprPlan, &plan))
					plan.GetVectorAnns().QueryInfo.GroupByFieldId = 100
					plan.GetVectorAnns().QueryInfo.GroupSize = 2
					req.Req.SerializedExprPlan, err = proto.Marshal(&plan)
					require.NoError(t, err)
				}
				in, err := PrepareViewSearch(ctx, ts.Collection, req, nil, 1)
				require.NoError(t, err)
				defer in.Release()
				part := &ViewSearchPart{}
				defer part.Release()
				members = append(members, SegmentSearchMember{Context: ctx, Input: in, Part: part})
			}
			es, err := ScanMergedViewSegment(ctx, ts.Segments[0], members)
			require.NoError(t, err)
			require.Empty(t, es)
			for _, m := range members {
				var control ViewSearchPart
				defer control.Release()
				require.NoError(t, control.Scan(ctx, m.Input, ts.Segments, false))
				require.False(t, m.Input.fastReduce)
				if filter {
					require.Zero(t, m.Input.Schedule)
					want := ViewFilterResult([]*ViewSearchPart{&control})
					got := ViewFilterResult([]*ViewSearchPart{m.Part})
					require.Equal(t, want.FilterValidCounts, got.FilterValidCounts)
					require.Positive(t, got.FilterValidCounts[0])
					continue
				}
				data := func(p *ViewSearchPart) *schemapb.SearchResultData {
					h, err := ReduceViewSearch(ctx, []*ViewSearchPart{p})
					require.NoError(t, err)
					defer h.Release()
					out, err := h.Results(ctx)
					require.NoError(t, err)
					decoded, err := segments.DecodeSearchResults(ctx, out)
					require.NoError(t, err)
					return decoded[0]
				}
				want, got := data(&control), data(m.Part)
				require.NotEmpty(t, got.GetScores())
				require.True(t, proto.Equal(want, got), "want %v, got %v", want, got)
			}
		})
	}
}

func TestSearchHitLocationsFollowWinningSources(t *testing.T) {
	selected := []int64{100, 200}
	sources := [][]segmentSource{
		{{InputIdx: 1, SegOffset: 3}, {InputIdx: 0, SegOffset: 3}},
		{},
		{{InputIdx: 1, SegOffset: 3}},
	}
	got, err := searchPlacementColumns(sources, selected, 3)
	require.NoError(t, err)
	require.Equal(t, []int64{200, 100, 200}, got.segmentIDs)
	require.Equal(t, []int64{3, 3, 3}, got.segmentOffsets)
	_, err = searchPlacementColumns(sources, selected, 2)
	require.Error(t, err)
	_, err = searchPlacementColumns([][]segmentSource{{{InputIdx: 2}}}, selected, 1)
	require.Error(t, err)
}

func TestViewFastReduceMetadataAfterFetch(t *testing.T) {
	for _, fields := range []bool{false, true} {
		t.Run("fields="+strconv.FormatBool(fields), func(t *testing.T) {
			opts := executiontest.Options{NQ: 1, TopK: 1}
			if fields {
				opts.OutputFieldIDs = []int64{103}
			}
			ts := executiontest.NewSegments(t, 2, 10, opts)
			defer ts.Cleanup()
			ctx := t.Context()
			task := &Search{originNqs: []int64{1}, originTopks: []int64{1}, tr: timerecord.NewTimeRecorder("fast-metadata")}
			prepared := &PreparedViewSearch{search: task, request: ts.SearchReq, fastReduce: true}
			parts := make([]*ViewSearchPart, len(ts.Segments))
			for i, seg := range ts.Segments {
				parts[i] = &ViewSearchPart{PreparedViewSearch: prepared, segment: seg, result: ts.SearchResults[i]}
			}
			parts[1].sharedColdRead = segments.ColdReadFeatureBit(1)
			reduced := &segcore.FastReduceResult{
				Topks: []int64{1}, Scores: []float32{1}, Int64IDs: []int64{42},
				HasTargetEntries: fields, SegIndices: []int32{0}, SegOffsets: []int64{0},
				StorageCost: segcore.StorageCost{ScannedTotalBytes: 19}, ScanFeatureBits: 0x4000,
			}
			reduce := mockey.Mock(segcore.ReduceSearchResultsFast).Return(reduced, nil).Build()
			defer reduce.UnPatch()
			meta := mockey.Mock((*segcore.SearchResult).GetMetadata).Return(segcore.SearchResultMetadata{
				StorageCost: segcore.StorageCost{ScannedRemoteBytes: 3, ScannedTotalBytes: 17},
			}).Build()
			defer meta.UnPatch()
			scan := mockey.Mock((*segcore.SearchResult).ScanFeatureBits).Return(uint64(0x2000)).Build()
			defer scan.UnPatch()

			hits, err := ReduceViewSearch(ctx, parts)
			require.NoError(t, err)
			defer hits.Release()
			if fields {
				require.Nil(t, hits.fastStorageCost)
				require.Equal(t, 1, hits.FetchCount())
				require.NoError(t, hits.Fetch(ctx, 0))
				require.NoError(t, hits.AssembleFields(ctx))
				require.Len(t, hits.Fields(0), 1)
			} else {
				require.Zero(t, hits.FetchCount())
			}
			require.Zero(t, meta.Times())
			out, err := hits.Results(ctx)
			require.NoError(t, err)
			require.Zero(t, scan.Times())
			require.Equal(t, reduced.ScanFeatureBits|parts[1].sharedColdRead, out[0].FeatureBits)
			if fields {
				require.Equal(t, len(parts), meta.Times())
				require.EqualValues(t, 6, out[0].ScannedRemoteBytes)
				require.EqualValues(t, 34, out[0].ScannedTotalBytes)
			} else {
				require.Zero(t, meta.Times())
				require.Zero(t, out[0].ScannedRemoteBytes)
				require.EqualValues(t, 19, out[0].ScannedTotalBytes)
			}
		})
	}
}

func TestCollectHitLocationsUsesArrowWinningRows(t *testing.T) {
	ts := executiontest.NewSegments(t, 2, 8, executiontest.Options{
		SkipSearchReq: true,
		MutateInsertData: func(seg int, data *storage.InsertData) {
			keys := data.Data[109].(*storage.Int64FieldData).Data
			for i := range keys {
				keys[i] = int64((seg+1)*100 + i)
			}
		},
	})
	defer ts.Cleanup()
	ctx := t.Context()
	req, err := mock_segcore.GenQueryRequest(ts.Collection.GetCCollection(), ts.SegmentIDs, 2, 12, ts.Collection.ID())
	require.NoError(t, err)
	prepared, err := PrepareViewSearch(ctx, ts.Collection, req, ts.Segments, 1)
	require.NoError(t, err)
	defer prepared.Release()
	require.True(t, prepared.fastReduce)
	prepared.CollectHitLocations()
	require.False(t, prepared.fastReduce)

	parts := make([]*ViewSearchPart, len(ts.Segments))
	for i, seg := range ts.Segments {
		parts[i] = &ViewSearchPart{}
		defer parts[i].Release()
		require.NoError(t, parts[i].Scan(ctx, prepared, []segments.Segment{seg}, false))
		require.NotNil(t, parts[i].frame)
	}
	out := finishViewSearchStages(t, ctx, parts)
	decoded, err := segments.DecodeSearchResults(ctx, []*internalpb.SearchResults{out})
	require.NoError(t, err)
	ids := decoded[0].GetIds().GetIntId().GetData()
	require.Len(t, ids, 24)
	loc := out.GetHitLocations()
	require.Len(t, loc.GetSegmentIds(), len(ids))
	require.Len(t, loc.GetSegmentOffsets(), len(ids))
	for i, pk := range ids {
		require.Equal(t, pk/100, loc.SegmentIds[i])
		require.Equal(t, pk%100, loc.SegmentOffsets[i])
	}
}

package execution

import (
	"context"
	"strconv"
	"testing"

	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	mock_segcore "github.com/milvus-io/milvus/internal/mocks/util/mock_segcore"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/util/function/chain"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/internal/views/execution/executiontest"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/testutils"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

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

func TestViewSearchMergedScanErrors(t *testing.T) {
	ts := executiontest.NewSegments(t, 1, 10, executiontest.Options{NQ: 1, TopK: 1})
	defer ts.Cleanup()
	ctx := t.Context()
	members := make([]SegmentSearchMember, 2)
	for i := range members {
		req, err := mock_segcore.GenQueryRequest(ts.Collection.GetCCollection(), ts.SegmentIDs, 1, 1, ts.Collection.ID())
		require.NoError(t, err)
		prepared, err := PrepareViewSearch(ctx, ts.Collection, req, 1)
		require.NoError(t, err)
		defer prepared.Release()
		members[i] = SegmentSearchMember{Input: prepared, Part: &ViewSearchPart{}}
		defer members[i].Part.Release()
	}

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	require.ErrorIs(t, ScanMergedViewSegment(canceled, ts.Segments[0], members, false), context.Canceled)
	for _, m := range members {
		require.Nil(t, m.Part.result)
	}

	// Force the first export to fail after the split. Both member stages
	// must already own their result, including the member never exported.
	var slices []*segcore.SearchResult
	for _, m := range members {
		raw, err := ts.Segments[0].Search(ctx, m.Input.request)
		require.NoError(t, err)
		slices = append(slices, raw)
	}
	split := mockey.Mock((*segcore.SearchResult).SplitByNQ).Return(slices, nil).Build()
	defer split.UnPatch()
	export := mockey.Mock((*ViewSearchPart).prepareAndExport).Return(context.Canceled).Build()
	defer export.UnPatch()
	require.ErrorIs(t, ScanMergedViewSegment(ctx, ts.Segments[0], members, false), context.Canceled)
	for i, m := range members {
		require.Same(t, slices[i], m.Part.result)
	}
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

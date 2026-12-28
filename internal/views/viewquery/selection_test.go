//go:build test && dynamic

package viewquery

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestServerForwardsRegularSelectionsAndReleasesEmptyTasks(t *testing.T) {
	selection := &viewpb.SegmentSelection{Mode: viewpb.SegmentSelection_None}
	var selections []*viewpb.SegmentSelection
	released := 0
	server := newTestFramework(t, scopeProviderFunc(func(s ReadScope) (*OpenedReadScope, error) {
		selections = append(selections, s.Selection)
		return emptyReadScope(s, func() { released++ }), nil
	}))
	searchReq := validSearchRequest()
	searchReq.SegmentSelection = selection
	searchReq.LegacyReq.Nq = 2
	response, err := server.SearchOnView(t.Context(), searchReq)
	require.NoError(t, err)
	require.Equal(t, []int64{0, 0}, response.LegacyResults.ResultData.Topks)
	queryReq := validQueryRequest()
	queryReq.SegmentSelection = selection
	_, err = server.QueryOnView(t.Context(), queryReq)
	require.NoError(t, err)
	require.Len(t, selections, 2)
	for _, got := range selections {
		require.True(t, proto.Equal(selection, got))
	}
	require.Equal(t, 2, released)
}

func TestServerHybridSelectionPreservesSlots(t *testing.T) {
	for _, positional := range []bool{false, true} {
		name := "worker_fallback"
		if positional {
			name = "positional"
		}
		t.Run(name, func(t *testing.T) {
			req := advancedSearchOnViewRequest([]*internalpb.SubSearchRequest{
				{FieldId: 1, Nq: 2, Topk: 3},
				{FieldId: 2, Nq: 2, Topk: 4, Skip: true},
				{FieldId: 3, Nq: 2, Topk: 5},
			})
			req.SegmentSelection = &viewpb.SegmentSelection{Mode: viewpb.SegmentSelection_Exclude, SegmentIds: []int64{99}}
			if positional {
				req.SubSelections = []*viewpb.SegmentSelection{{}, {Mode: viewpb.SegmentSelection_Include, SegmentIds: []int64{22}}, {Mode: viewpb.SegmentSelection_None}}
			}
			// Exercise the wire: zero-byte All messages must retain their slot.
			data, err := proto.Marshal(req)
			require.NoError(t, err)
			decoded := &viewpb.SearchOnViewRequest{}
			require.NoError(t, proto.Unmarshal(data, decoded))
			var got []*viewpb.SegmentSelection
			released := 0
			server := newTestFramework(t, scopeProviderFunc(func(s ReadScope) (*OpenedReadScope, error) {
				got = append(got, s.Selection)
				return emptyReadScope(s, func() { released++ }), nil
			}))
			response, err := server.SearchOnView(t.Context(), decoded)
			require.NoError(t, err)
			require.Len(t, response.LegacyResults.SubResults, 3)
			require.Len(t, got, 2, "skipped middle request must not shift later selections")
			require.Equal(t, 2, released)
			for slot, index := range []int{0, 2} {
				expected := req.SegmentSelection
				if positional {
					expected = req.SubSelections[index]
				}
				require.True(t, proto.Equal(expected, got[slot]))
			}
			for index, result := range response.LegacyResults.SubResults {
				require.EqualValues(t, index, result.ReqIndex)
				require.Equal(t, []int64{0, 0}, result.ResultData.Topks)
			}
		})
	}
}

func TestServerRejectsMismatchedHybridSelectionsBeforeAcquiring(t *testing.T) {
	req := advancedSearchOnViewRequest([]*internalpb.SubSearchRequest{{FieldId: 1}, {FieldId: 2}})
	req.SubSelections = []*viewpb.SegmentSelection{{}}
	_, err := NewFramework(nil, nil, nil).SearchOnView(t.Context(), req)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	require.ErrorContains(t, err, "hybrid segment selections do not match subrequests")
}

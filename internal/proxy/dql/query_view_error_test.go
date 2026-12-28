package dql

import (
	"context"
	"io"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus/internal/mocks"
	searchreducestream "github.com/milvus-io/milvus/internal/util/searchutil/reduce_stream"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestQueryViewLoadError(t *testing.T) {
	for _, tc := range []struct {
		name     string
		response *querypb.GetQueryViewLoadInfoResponse
		want     error
	}{
		{"released", &querypb.GetQueryViewLoadInfoResponse{Status: merr.Status(merr.WrapErrAsInputError(merr.WrapErrCollectionNotLoaded(1)))}, merr.ErrCollectionNotLoaded},
		{"partition released", &querypb.GetQueryViewLoadInfoResponse{Status: merr.Success(), PartitionIDs: []int64{10}}, merr.ErrPartitionNotLoaded},
		{"still loaded", &querypb.GetQueryViewLoadInfoResponse{Status: merr.Success(), PartitionIDs: []int64{20}}, nil},
		{"coord unavailable", &querypb.GetQueryViewLoadInfoResponse{Status: merr.Status(merr.WrapErrServiceNotReadyMsg("recovering"))}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mockey.PatchConvey(tc.name, t, func() {
				mockey.Mock((*namespaceRequeryMockNode).MixCoord).Return(&mocks.MockMixCoordClient{}).Build()
				mockey.Mock((*mocks.MockMixCoordClient).GetQueryViewLoadInfo).Return(tc.response, nil).Build()
				original := merr.Wrap(merr.ErrQueryViewNotReady, "released or recovering")
				err := QueryViewLoadError(t.Context(), &namespaceRequeryMockNode{}, 1, []int64{20}, original)
				if tc.want != nil {
					require.ErrorIs(t, err, tc.want)
					require.Equal(t, merr.InputError, merr.GetErrorType(err))
					require.Equal(t, "true", merr.Status(err).GetExtraInfo()[merr.InputErrorFlagKey])
				} else {
					require.Same(t, original, err)
					require.Equal(t, merr.SystemError, merr.GetErrorType(err))
				}
			})
		})
	}
	for _, err := range []error{context.Canceled, context.DeadlineExceeded, merr.WrapErrServiceInternalMsg("unrelated")} {
		got := QueryViewLoadError(t.Context(), nil, 1, nil, err)
		require.True(t, errors.Is(got, err))
		require.Equal(t, merr.Status(err).GetCode(), merr.Status(got).GetCode())
	}
}

// A streaming node returns PartitionNotLoaded from its leased view. The current
// load configuration decides whether the request or the system is at fault.
func TestQueryViewLoadErrorConfirmsPartitionNotLoaded(t *testing.T) {
	for _, tc := range []struct {
		name     string
		response *querypb.GetQueryViewLoadInfoResponse
		want     error
		errType  merr.ErrorType
	}{
		{"never loaded", &querypb.GetQueryViewLoadInfoResponse{Status: merr.Success(), PartitionIDs: []int64{10}}, merr.ErrPartitionNotLoaded, merr.InputError},
		{"load has not reached the view", &querypb.GetQueryViewLoadInfoResponse{Status: merr.Success(), PartitionIDs: []int64{10, 20}}, merr.ErrPartitionNotLoaded, merr.SystemError},
		{"collection released meanwhile", &querypb.GetQueryViewLoadInfoResponse{Status: merr.Status(merr.WrapErrAsInputError(merr.WrapErrCollectionNotLoaded(1)))}, merr.ErrCollectionNotLoaded, merr.InputError},
		{"coord unavailable", &querypb.GetQueryViewLoadInfoResponse{Status: merr.Status(merr.WrapErrServiceNotReadyMsg("recovering"))}, merr.ErrPartitionNotLoaded, merr.SystemError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mockey.PatchConvey(tc.name, t, func() {
				mockey.Mock((*namespaceRequeryMockNode).MixCoord).Return(&mocks.MockMixCoordClient{}).Build()
				mockey.Mock((*mocks.MockMixCoordClient).GetQueryViewLoadInfo).Return(tc.response, nil).Build()
				// as received from the streaming node, over the wire
				remote := merr.Wrap(merr.Error(merr.Status(merr.WrapErrPartitionNotLoaded(20))), "fail to get query plan on StreamingNode 1")
				err := QueryViewLoadError(t.Context(), &namespaceRequeryMockNode{}, 1, []int64{20}, remote)
				require.ErrorIs(t, err, tc.want)
				require.Equal(t, tc.errType, merr.GetErrorType(err))
				if errors.Is(tc.want, merr.ErrPartitionNotLoaded) {
					// the streaming node's own error is kept, with or without the mark
					require.ErrorContains(t, err, "fail to get query plan on StreamingNode 1")
				}
			})
		})
	}
}

func TestQueryViewLoadErrorAfterStreamNormalization(t *testing.T) {
	for _, tc := range []struct {
		name     string
		response *querypb.GetQueryViewLoadInfoResponse
		want     error
	}{
		{"released", &querypb.GetQueryViewLoadInfoResponse{Status: merr.Status(merr.ErrCollectionNotLoaded)}, merr.ErrCollectionNotLoaded},
		{"dropped", &querypb.GetQueryViewLoadInfoResponse{Status: merr.Status(merr.ErrCollectionNotFound)}, merr.ErrCollectionNotFound},
		{"partition released", &querypb.GetQueryViewLoadInfoResponse{Status: merr.Success(), PartitionIDs: []int64{10}}, merr.ErrPartitionNotLoaded},
		{"loaded", &querypb.GetQueryViewLoadInfoResponse{Status: merr.Success(), PartitionIDs: []int64{20}}, merr.ErrQueryViewNotReady},
		{"coord unavailable", &querypb.GetQueryViewLoadInfoResponse{Status: merr.Status(merr.ErrServiceNotReady)}, merr.ErrQueryViewNotReady},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mockey.PatchConvey(tc.name, t, func() {
				mockey.Mock((*namespaceRequeryMockNode).MixCoord).Return(&mocks.MockMixCoordClient{}).Build()
				lookup := mockey.Mock((*mocks.MockMixCoordClient).GetQueryViewLoadInfo).Return(tc.response, nil).Build()
				source := viewerror.NewViewNotFound("worker view missing")
				wire := viewerror.NewGRPCStatusFromError(source).Err()
				for _, input := range []error{source, wire, viewerror.ConvertViewError("QueryOnViewStream", wire)} {
					got := QueryViewLoadError(t.Context(), &namespaceRequeryMockNode{}, 1, []int64{20}, queryclient.ToMilvusError(merr.Wrap(input, "child stream")))
					require.ErrorIs(t, got, tc.want)
					require.Equal(t, merr.Status(tc.want).GetCode(), merr.Status(got).GetCode())
					require.NotContains(t, got.Error(), "VIEW_CODE_")
				}
				require.EqualValues(t, 3, lookup.Times())
			})
		})
	}
}

func TestQueryViewStreamTerminalError(t *testing.T) {
	for _, mode := range []string{"Query", "Search", "Hybrid"} {
		for _, tc := range []struct {
			name     string
			failure  error
			want     error
			lookups  int
			closeErr error
		}{
			{"all excluded", viewerror.NewGRPCStatusFromError(viewerror.NewAllCandidatesExcluded()).Err(), merr.ErrServiceUnavailable, 0, nil},
			{"missing view", viewerror.NewGRPCStatusFromError(viewerror.NewViewNotFound("missing")).Err(), merr.ErrQueryViewNotReady, 1, nil},
			{"invalidated view", viewerror.NewGRPCStatusFromError(viewerror.NewViewInvalidated("retired")).Err(), merr.ErrQueryViewNotReady, 1, nil},
			{"shutdown", viewerror.NewGRPCStatusFromError(viewerror.NewOnShutdownError("closing")).Err(), merr.ErrServiceUnavailable, 1, nil},
			{"not primary", viewerror.NewGRPCStatusFromError(viewerror.NewNotPrimaryError("moved")).Err(), merr.ErrServiceUnavailable, 1, nil},
			{"unavailable", status.Error(codes.Unavailable, "disconnected"), merr.ErrServiceUnavailable, 1, nil},
			{"business error", viewerror.NewGRPCStatusFromError(merr.SegcoreError(2042, "invalid ef")).Err(), merr.SegcoreError(2042, "invalid ef"), 0, nil},
			{"unknown", viewerror.NewGRPCStatusFromError(viewerror.NewUnknownError("unexpected")).Err(), merr.ErrServiceInternal, 0, nil},
			{"canceled", status.Error(codes.Canceled, "canceled"), context.Canceled, 0, nil},
			{"deadline", status.Error(codes.DeadlineExceeded, "timeout"), context.DeadlineExceeded, 0, nil},
			{"missing view and close failure", viewerror.NewGRPCStatusFromError(viewerror.NewViewNotFound("missing")).Err(), merr.ErrQueryViewNotReady, 1, io.ErrClosedPipe},
			{"unavailable and close failure", status.Error(codes.Unavailable, "disconnected"), merr.ErrServiceUnavailable, 1, io.ErrClosedPipe},
		} {
			t.Run(mode+"/"+tc.name, func(t *testing.T) {
				mockey.PatchConvey("unattributed stream failures never restart", t, func() {
					mockey.Mock((*namespaceRequeryMockNode).MixCoord).Return(&mocks.MockMixCoordClient{}).Build()
					lookup := mockey.Mock((*mocks.MockMixCoordClient).GetQueryViewLoadInfo).Return(
						&querypb.GetQueryViewLoadInfoResponse{Status: merr.Success()}, nil).Build()
					failure := queryclient.ToMilvusError(merr.Wrap(viewerror.ConvertViewError("stream Recv", tc.failure), "child stream"))
					legacy := &fakeLegacyQueryClient{maxRetries: 2}
					var queryStreams []*fakeLegacyQueryStream
					var searchStreams []*fakeLegacySearchStream
					legacy.query = func(int) (*queryclient.LegacyQueryResult, error) {
						stream := &fakeLegacyQueryStream{closeErr: tc.closeErr, recv: []fakeLegacyQueryRecv{
							{chunk: newFinalQueryChunk([]int64{1}, 99)}, {err: failure},
						}}
						queryStreams = append(queryStreams, stream)
						return &queryclient.LegacyQueryResult{Stream: stream}, nil
					}
					legacy.search = func(int) (*queryclient.LegacySearchResult, error) {
						stream := &fakeLegacySearchStream{closeErr: tc.closeErr, recv: []fakeLegacySearchRecv{
							{chunk: newFinalSearchChunk([]int64{1}, []float32{1}, "failed")}, {err: failure},
						}}
						searchStreams = append(searchStreams, stream)
						if mode == "Hybrid" {
							sibling := &fakeLegacySearchStream{}
							searchStreams = append(searchStreams, sibling)
							return &queryclient.LegacySearchResult{SubStreams: []searchreducestream.ReduceStream{stream, sibling}}, nil
						}
						return &queryclient.LegacySearchResult{Stream: stream}, nil
					}
					var err error
					if mode == "Query" {
						task := newQueryViewQueryTask(t, legacy, 2)
						task.node = &namespaceRequeryMockNode{}
						err = task.Execute(t.Context())
						require.Empty(t, task.resultBuf.Collect())
					} else {
						task := newQueryViewSearchTask(t, legacy, 2)
						task.node = &namespaceRequeryMockNode{}
						if mode == "Hybrid" {
							task.IsIterator, task.IsAdvanced = false, true
							task.rerankMeta = &legacyRerankMeta{}
							task.SubReqs = []*internalpb.SubSearchRequest{
								{Nq: 1, Topk: 2, MetricType: "IP", SearchType: internalpb.SearchType_PURE_ANN_SEARCH_NO_FILTER},
								{Nq: 1, Topk: 2, MetricType: "IP", SearchType: internalpb.SearchType_PURE_ANN_SEARCH_NO_FILTER},
							}
						}
						err = task.Execute(t.Context())
						require.Nil(t, task.reducedResult)
						require.Empty(t, task.reducedSubResults)
						require.Empty(t, task.queryChannelsTs)
						require.Empty(t, task.queryViewPlans)
					}
					require.Error(t, err)
					require.Equal(t, merr.Status(tc.want).GetCode(), merr.Status(err).GetCode())
					require.Equal(t, merr.Status(tc.want).GetErrorCode(), merr.Status(err).GetErrorCode())
					require.Equal(t, merr.GetErrorType(tc.want), merr.GetErrorType(err))
					require.Equal(t, merr.IsRetryableErr(tc.want), merr.IsRetryableErr(err))
					if merr.IsCanceledOrTimeout(tc.want) {
						require.True(t, errors.Is(err, tc.want))
					}
					require.Equal(t, 1, legacy.queryCalled+legacy.searchCalled)
					require.EqualValues(t, tc.lookups, lookup.Times())
					for _, stream := range queryStreams {
						require.Equal(t, 1, stream.closeCalls)
					}
					for _, stream := range searchStreams {
						require.Equal(t, 1, stream.closeCalls)
					}
				})
			})
		}
	}
}

func TestExcludedCandidatesSkipLegacyRetryAndLoadInfo(t *testing.T) {
	mockey.PatchConvey("initial errors keep the routing decision", t, func() {
		lookup := mockey.Mock((*namespaceRequeryMockNode).MixCoord).Return(&mocks.MockMixCoordClient{}).Build()
		raw := viewerror.NewAllCandidatesExcluded()
		for _, failure := range []error{queryclient.ToMilvusError(raw), merr.Wrap(queryclient.ToMilvusError(raw), "routing")} {
			legacy := &fakeLegacyQueryClient{maxRetries: 3, err: failure}
			query := newQueryViewQueryTask(t, legacy, 2)
			query.node = &namespaceRequeryMockNode{}
			require.True(t, errors.Is(query.Execute(t.Context()), merr.ErrServiceUnavailable))
			require.Equal(t, 1, legacy.queryCalled)
			search := newQueryViewSearchTask(t, legacy, 2)
			search.node = &namespaceRequeryMockNode{}
			require.True(t, errors.Is(search.Execute(t.Context()), merr.ErrServiceUnavailable))
			require.Equal(t, 1, legacy.searchCalled)
		}
		require.Zero(t, lookup.Times())
	})
}

func TestStreamReceiveRetryAdmission(t *testing.T) {
	mockWorkerFailure(t)
	synctest.Test(t, func(t *testing.T) {
		r := queryclient.NewQueryRetryContext()
		ctx := queryclient.WithQueryRetryContext(t.Context(), r)
		start := time.Now()
		for _, err := range []error{merr.ErrServiceTooManyRequests, merr.WrapErrAsInputError(merr.ErrServiceUnavailable), queryclient.ToMilvusError(viewerror.NewAllCandidatesExcluded()), merr.ErrParameterInvalid} {
			require.False(t, retryStreamReceive(ctx, 1, err, nil))
		}
		require.Equal(t, time.Duration(0), time.Since(start))
		require.True(t, r.TryBeginWholeRetry(1, nil))
		require.True(t, retryStreamReceive(ctx, 1, merr.ErrQueryViewNotReady, nil))
		require.GreaterOrEqual(t, time.Since(start), 50*time.Millisecond)
		require.LessOrEqual(t, time.Since(start), 150*time.Millisecond)
		require.False(t, retryStreamReceive(ctx, 1, merr.ErrServiceUnavailable, nil))
		ctx, cancel := context.WithTimeout(queryclient.EnsureQueryRetryContext(t.Context()), 5*time.Millisecond)
		defer cancel()
		start = time.Now()
		require.False(t, retryStreamReceive(ctx, 1, merr.ErrServiceUnavailable, nil))
		require.Equal(t, 5*time.Millisecond, time.Since(start))
	})
}

func TestHybridReceiveAdmissionAfterClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		failed := &fakeLegacySearchStream{recv: []fakeLegacySearchRecv{{err: merr.ErrServiceTooManyRequests}}}
		sibling := &fakeLegacySearchStream{}
		first := &queryclient.LegacySearchResult{SubStreams: []searchreducestream.ReduceStream{failed, sibling}}
		legacy := &fakeLegacyQueryClient{maxRetries: 2}
		legacy.search = func(attempt int) (*queryclient.LegacySearchResult, error) {
			if attempt == 1 {
				return first, nil
			}
			return &queryclient.LegacySearchResult{SubStreams: []searchreducestream.ReduceStream{&fakeLegacySearchStream{}, &fakeLegacySearchStream{}}}, nil
		}
		task := newQueryViewSearchTask(t, legacy, 2)
		task.IsIterator, task.IsAdvanced = false, true
		task.rerankMeta = &legacyRerankMeta{}
		task.SubReqs = []*internalpb.SubSearchRequest{
			{Nq: 1, Topk: 2, MetricType: "IP", SearchType: internalpb.SearchType_PURE_ANN_SEARCH_NO_FILTER},
			{Nq: 1, Topk: 2, MetricType: "IP", SearchType: internalpb.SearchType_PURE_ANN_SEARCH_NO_FILTER},
		}
		admission := mockey.Mock((*queryclient.QueryRetryContext).AdmitStreamReceiveRetry).To(func(_ *queryclient.QueryRetryContext, id int64, result *queryclient.LegacySearchResult, err error) bool {
			require.Equal(t, task.GetCollectionID(), id)
			require.Same(t, first, result)
			require.ErrorIs(t, err, merr.ErrServiceTooManyRequests)
			require.Equal(t, 1, failed.closeCalls)
			require.Equal(t, 1, sibling.closeCalls)
			return true
		}).Build()
		defer admission.UnPatch()
		require.NoError(t, task.Execute(t.Context()))
		require.Equal(t, 1, admission.Times())
		require.Equal(t, 2, legacy.searchCalled)
	})
}

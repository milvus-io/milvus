package queryclient

import (
	"context"
	"io"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus/internal/util/streamingutil/service/balancer/picker"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/contextutil"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func testQNFailure(id int64, err error) *workNodeFailure {
	return &workNodeFailure{
		node: qviews.NewQueryNode(id), nodeID: id,
		shardID: qviews.ShardID{ReplicaID: 1, VChannel: "p_1v0"}, err: err,
	}
}

func TestClassifyQueryError(t *testing.T) {
	transient := merr.SegcoreError(int32(merr.CodeStorageTransientError), "connection reset")
	shutdown := viewerror.NewOnShutdownError("closing")
	overload := merr.ErrServiceTooManyRequests
	for _, tc := range []struct {
		name string
		err  error
		want queryErrorClass
	}{
		{"2042", merr.SegcoreError(int32(merr.CodeInvalidParameter), "bad dimension"), queryTerminal},
		{"2044", merr.SegcoreError(int32(merr.CodeStorageError), "permanent"), queryTerminal},
		{"2045", transient, queryTransient},
		{"unavailable", merr.ErrServiceUnavailable, queryTransient},
		{"overload", overload, queryQNOverload},
		{"service rate limit", merr.ErrServiceRateLimit, queryTerminal},
		{"io rate limit", merr.ErrIoTooManyRequests, queryTerminal},
		{"schema", merr.ErrQueryViewSchemaMismatch, querySchemaMismatch},
		{"load", merr.ErrCollectionNotLoaded, queryNotLoaded},
		{"input", merr.WrapErrParameterInvalidMsg("bad expression"), queryTerminal},
		{"wire canceled", context.Canceled, queryCanceled},
		{"wire deadline", context.DeadlineExceeded, queryCanceled},
		{"bare unknown", viewerror.NewUnknownError("no business details"), queryTerminal},
		{"remote shutdown", shutdown, queryNodeFailure},
		{"view invalidated", viewerror.NewViewInvalidated("closed"), queryViewFailure},
		{"view missing", viewerror.NewViewNotFound("dropped"), queryViewFailure},
		{"not primary", viewerror.NewNotPrimaryError("moved"), queryNodeFailure},
		{"stale schema", viewerror.NewSchemaMismatch("retired"), querySchemaMismatch},
		{"excluded", viewerror.NewAllCandidatesExcluded(), queryExcluded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := viewerror.NewGRPCStatusFromError(tc.err).Err()
			for _, err := range []error{tc.err, raw, viewerror.ConvertViewError("QueryOnView", raw)} {
				wrapped := merr.Wrap(testQNFailure(11, merr.Wrap(err, "response")), "reduction")
				require.Equal(t, tc.want, classifyQueryError(wrapped), "%+v", err)
			}
		})
	}
	for _, tc := range []struct {
		err  error
		want queryErrorClass
	}{
		{nil, queryOK},
		{io.EOF, queryOK},
		{context.Canceled, queryCanceled},
		{context.DeadlineExceeded, queryCanceled},
		{status.Error(codes.DeadlineExceeded, "deadline"), queryCanceled},
		{status.Error(codes.Canceled, "sibling canceled"), queryCanceled},
		{status.Error(codes.InvalidArgument, "invalid expression"), queryTerminal},
		{status.Error(codes.Unavailable, "reset"), queryNodeFailure},
		{picker.ErrSubConnNotReady, queryNodeFailure},
		{&viewerror.LocalClientError{Cause: shutdown}, queryLocalClient},
		{&viewerror.NodeSessionUnavailable{Cause: picker.ErrSubConnNotExist, Gone: true}, queryNodeFailure},
		{&viewerror.NodeSessionUnavailable{Cause: picker.ErrSubConnNotReady}, queryNodeFailure},
		{&viewerror.NodeSessionUnavailable{Cause: overload}, queryQNOverload},
		{merr.Wrap(contextutil.MarkWALGroupOverload(overload), "WAL exhausted"), queryWALOverload},
		{&workNodeFailure{node: qviews.NewStreamingNodeFromVChannel("p_1v0"), err: overload}, queryWALOverload},
		{transient, queryTerminal},
		{merr.ErrServiceUnavailable, queryTerminal},
	} {
		require.Equal(t, tc.want, classifyQueryError(tc.err), "%+v", tc.err)
	}
}

func TestSelectFailureOrderIndependence(t *testing.T) {
	q1 := testQNFailure(1, merr.WrapErrParameterInvalidMsg("bad dim"))
	wal := contextutil.MarkWALGroupOverload(merr.ErrServiceTooManyRequests)
	qn := testQNFailure(2, merr.ErrServiceTooManyRequests)
	q2 := testQNFailure(3, picker.ErrSubConnNotReady)
	q4 := testQNFailure(4, merr.ErrServiceUnavailable)
	priority := []error{q1, wal, merr.ErrQueryViewSchemaMismatch, merr.ErrCollectionNotLoaded, viewerror.NewAllCandidatesExcluded(), qn, q2, q4, context.Canceled}
	for i, want := range priority {
		for _, other := range priority[i+1:] {
			require.ErrorIs(t, selectFailure(t.Context(), []error{other, want}), want)
			require.ErrorIs(t, selectFailure(t.Context(), []error{want, other}), want)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, selectFailure(ctx, priority), context.Canceled)
	require.NoError(t, selectFailure(t.Context(), []error{nil, io.EOF}))
	require.ErrorIs(t, selectFailure(t.Context(), []error{nil, context.Canceled}), context.Canceled)
	sibling, stop := context.WithCancelCause(t.Context())
	stop(errSiblingFailed)
	require.ErrorIs(t, selectFailure(sibling, []error{context.Cause(sibling), q1}), q1)
	require.ErrorIs(t, selectFailure(sibling, []error{context.Cause(sibling)}), context.Canceled)
}

func TestSelectFailureStableWhenWorkerMessagesMatch(t *testing.T) {
	first := testQNFailure(11, merr.ErrServiceUnavailable)
	second := testQNFailure(12, merr.ErrServiceUnavailable)
	for _, other := range []*workNodeFailure{
		second,
		{node: first.node, nodeID: first.nodeID, shardID: qviews.ShardID{VChannel: "p_1v0", ReplicaID: 2}, err: first.err},
		{node: first.node, nodeID: first.nodeID, shardID: first.shardID, version: qviews.QueryViewVersion{QueryVersion: 1}, err: first.err},
	} {
		require.Same(t, first, selectFailure(t.Context(), []error{other, first}))
		require.Same(t, first, selectFailure(t.Context(), []error{first, other}))
	}
	qn := testQNFailure(11, merr.ErrServiceTooManyRequests)
	require.Same(t, qn, selectFailure(t.Context(), []error{qn, merr.ErrServiceTooManyRequests}))
	require.Same(t, qn, selectFailure(t.Context(), []error{merr.ErrServiceTooManyRequests, qn}))
	err := fanOut(t.Context(), 1, func(context.Context, int) error { return io.EOF })
	require.ErrorIs(t, err, merr.ErrServiceUnavailable, "unary EOF cannot complete a missing result")
}

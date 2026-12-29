package queryclient

import (
	"context"
	"io"
	"sync"
	"time"

	"github.com/cockroachdb/errors"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// workNodeFailure survives internal reduction and retains the full physical
// View identity. The WAL worker's actual server may differ from the plan owner.
type workNodeFailure struct {
	collectionID int64
	node         qviews.WorkNode
	nodeID       int64
	shardID      qviews.ShardID
	version      qviews.QueryViewVersion
	changed      <-chan struct{}
	started      time.Time
	err          error
}

func (e *workNodeFailure) Error() string { return e.err.Error() }
func (e *workNodeFailure) Unwrap() error { return e.err }

// Lower values win arbitration. Cancellation induced by a failing sibling
// never displaces an independent failure. Caller cancellation is checked first.
type queryErrorClass uint8

const (
	queryTerminal queryErrorClass = iota
	queryLocalClient
	queryWALOverload
	querySchemaMismatch
	queryNotLoaded
	queryExcluded
	queryQNOverload
	queryViewFailure
	queryNodeFailure
	queryTransient
	queryCanceled
	queryOK
)

// businessCause also accepts a plain status returned directly by a gRPC stub.
// ViewClientStatus already exposes the same commonpb.Status via Unwrap.
func businessCause(err error) error {
	if merr.IsMilvusError(err) {
		return err
	}
	if st, ok := status.FromError(err); ok {
		for _, detail := range st.Details() {
			if business, ok := detail.(*commonpb.Status); ok && !merr.Ok(business) {
				return restoreBusinessError(business)
			}
		}
	}
	return err
}

func classifyQueryError(err error) queryErrorClass {
	if err == nil || errors.Is(err, io.EOF) {
		return queryOK
	}
	cause := businessCause(err)
	code := status.Code(err)
	businessCode := merr.Code(cause)
	var local *viewerror.LocalClientError
	switch {
	case errors.IsAny(cause, context.Canceled, context.DeadlineExceeded, io.ErrClosedPipe, errSiblingFailed),
		code == codes.Canceled, code == codes.DeadlineExceeded,
		businessCode == merr.CanceledCode, businessCode == merr.TimeoutCode:
		return queryCanceled
	case errors.As(err, &local):
		return queryLocalClient
	case code == codes.InvalidArgument, merr.GetErrorType(err) == merr.InputError, merr.GetErrorType(cause) == merr.InputError:
		return queryTerminal
	}
	ve := viewerror.AsViewError(err)
	var worker *workNodeFailure
	attributed := errors.As(err, &worker)
	var missing *viewerror.NodeSessionUnavailable
	switch {
	case errors.Is(cause, merr.ErrServiceTooManyRequests):
		if isWALGroupOverload(err) || (attributed && worker.node.NodeType() == qviews.NodeTypeStreamingNode) {
			return queryWALOverload
		}
		return queryQNOverload
	case ve.IsSchemaMismatch(), errors.Is(cause, merr.ErrQueryViewSchemaMismatch):
		return querySchemaMismatch
	case errors.Is(cause, merr.ErrCollectionNotLoaded):
		return queryNotLoaded
	case ve.IsAllCandidatesExcluded(), errors.Is(err, errAllCandidatesExcluded):
		return queryExcluded
	case errors.IsAny(cause, merr.ErrServiceRateLimit, merr.ErrIoTooManyRequests):
		return queryTerminal
	case merr.IsMilvusError(cause) && !merr.IsRetryableErr(cause):
		return queryTerminal
	case ve.IsViewNotFound(), ve.IsViewInvalidated():
		return queryViewFailure
	case errors.As(err, &missing), ve.IsOnShutdown(), ve.IsNotPrimary(), code == codes.Unavailable:
		return queryNodeFailure
	case attributed && merr.GetErrorType(cause) == merr.SystemError && merr.IsRetryableErr(cause):
		return queryTransient
	default:
		return queryTerminal
	}
}

func isOverloadErr(err error) bool {
	class := classifyQueryError(err)
	return class == queryQNOverload || class == queryWALOverload
}

func canRestartStream(err error) bool {
	switch classifyQueryError(err) {
	case queryViewFailure, queryNodeFailure, queryTransient, queryQNOverload:
		return true
	}
	return false
}

func retryableQueryError(err error) bool {
	switch classifyQueryError(err) {
	case queryViewFailure, queryNodeFailure, queryTransient, queryExcluded:
		return true
	}
	return false
}

// Equal messages from two workers must still pick the same node to avoid.
func precedes(err, other error) bool {
	if err.Error() != other.Error() {
		return err.Error() < other.Error()
	}
	var a, b *workNodeFailure
	if !errors.As(err, &a) || !errors.As(other, &b) {
		return a != nil
	}
	if a.nodeID != b.nodeID {
		return a.nodeID < b.nodeID
	}
	if a.shardID != b.shardID {
		return a.shardID.String() < b.shardID.String()
	}
	return a.version.String() < b.version.String()
}

// Nested fanouts inherit the reason the parent canceled. A sibling can
// interrupt outstanding RPCs, but cannot override a completed response.
var errSiblingFailed = errors.New("query sibling failed")

func selectFailure(ctx context.Context, errs []error) error {
	if err := ctx.Err(); err != nil && !errors.Is(context.Cause(ctx), errSiblingFailed) {
		return err
	}
	var selected error
	best := queryOK
	for _, err := range errs {
		class := classifyQueryError(err)
		if class < best || (class == best && selected != nil && precedes(err, selected)) {
			selected, best = err, class
		}
	}
	if selected == nil {
		return ctx.Err()
	}
	if errors.Is(selected, errSiblingFailed) {
		return context.Canceled
	}
	return selected
}

// fanOut cancels outstanding work promptly, then joins all workers before
// reducing failures or releasing attempt-owned state.
func fanOut(ctx context.Context, count int, run func(context.Context, int) error) error {
	child, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	errs := make([]error, count)
	var workers sync.WaitGroup
	for i := range count {
		workers.Go(func() {
			if err := run(child, i); err != nil {
				// A clean EOF is valid on Recv only. Setup and unary calls
				// still owe a response and cannot publish an empty success.
				if errors.Is(err, io.EOF) {
					err = merr.WrapErrServiceUnavailableMsg("query connection closed before a response")
				}
				errs[i] = err
				cancel(errSiblingFailed)
			}
		})
	}
	workers.Wait()
	return selectFailure(ctx, errs)
}

type walGroupOverload struct{ error }

func (e *walGroupOverload) Unwrap() error { return e.error }

// markWALGroupOverload preserves the worker status while identifying backpressure
// shared by every QueryView replica on the same PChannel.
func markWALGroupOverload(err error) error {
	return &walGroupOverload{err}
}

func isWALGroupOverload(err error) bool {
	var overload *walGroupOverload
	return errors.As(err, &overload)
}

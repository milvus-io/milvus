package redo

import (
	"context"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/shard/shards"
	"github.com/milvus-io/milvus/internal/util/function"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/contextutil"
)

var (
	_       interceptors.Interceptor = (*redoAppendInterceptor)(nil)
	ErrRedo                          = errors.New("redo")
)

// WaitRequiredError signals that an append must wait outside the WAL locks
// (via the redo interceptor) before retrying admission.
type WaitRequiredError struct {
	Wait func(ctx context.Context) error
}

func (e *WaitRequiredError) Error() string {
	return "append requires waiting outside WAL locks"
}

// redoAppendInterceptor is an append interceptor to retry the append operation if needed.
// It's useful when the append operation want to refresh the append context (such as timetick belong to the message)
type redoAppendInterceptor struct {
	shardManager shards.ShardManager
	writerDone   <-chan struct{}
}

func (r *redoAppendInterceptor) DoAppend(ctx context.Context, msg message.MutableMessage, append interceptors.Append) (msgID message.MessageID, err error) {
	for {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if err := r.waitUntilGrowingSegmentReady(ctx, msg); err != nil {
			return nil, err
		}

		msgID, err = append(ctx, msg)
		// If the error is ErrRedo, we should redo the append operation.
		if errors.Is(err, ErrRedo) {
			continue
		}
		var pending *interceptors.WaitForWALResource
		if errors.As(err, &pending) {
			if err := interceptors.WaitOutsideAppend(ctx, func() error {
				select {
				case <-pending.Ready:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				case <-r.gracefulStop:
					return status.NewOnShutdownError("redo interceptor is on shutdown")
				}
			}); err != nil {
				return nil, err
			}
			continue
		}
		var preparation *function.PreparationRequiredError
		if errors.As(err, &preparation) {
			// The inner chain has released its locks, TimeTick acker and
			// transaction admission before joining preparation.
			if err := interceptors.WaitOutsideAppend(ctx, func() error { return prepareRunner(ctx, preparation) }); err != nil {
				return nil, err
			}
			continue
		}
		var waitReq *WaitRequiredError
		if errors.As(err, &waitReq) {
			// The inner chain has released its WAL locks before waiting.
			if err := interceptors.WaitOutsideAppend(ctx, func() error { return r.waitRequired(ctx, waitReq) }); err != nil {
				return nil, err
			}
			continue
		}
		return msgID, err
	}
}

func (r *redoAppendInterceptor) waitRequired(ctx context.Context, req *WaitRequiredError) error {
	select {
	case <-r.writerDone:
		return status.NewOnShutdownError("WAL writer stopped while waiting outside append")
	default:
	}
	if caller, ok := ctx.Value(callerContextKey{}).(context.Context); ok {
		var cancel context.CancelFunc
		ctx, cancel = contextutil.MergeContext(caller, ctx)
		defer cancel()
	}
	waitCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-r.writerDone:
			cancel()
		case <-done:
		}
	}()
	err := req.Wait(waitCtx)
	select {
	case <-r.writerDone:
		return status.NewOnShutdownError("WAL writer stopped while waiting outside append")
	default:
	}
	if err != nil {
		return err
	}
	return ctx.Err()
}

type callerContextKey struct{}

// WithCallerContext preserves the caller's cancellation before the WAL detaches
// it for mutation safety. Only preparation uses it; accepted writes still use
// the WAL-owned context.
func WithCallerContext(ctx context.Context) context.Context {
	return context.WithValue(ctx, callerContextKey{}, ctx)
}

func prepareRunner(ctx context.Context, preparation *function.PreparationRequiredError) error {
	if caller, ok := ctx.Value(callerContextKey{}).(context.Context); ok {
		var cancel context.CancelFunc
		ctx, cancel = contextutil.MergeContext(caller, ctx)
		defer cancel()
	}
	err := preparation.Prepare(ctx)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err != nil {
		// Transient resource failures retry inside Prepare. Preserve the
		// existing terminal append policy for permanent/native failures.
		return status.NewUnrecoverableError("failed to prepare function fields before WAL append: %s", err.Error())
	}
	return nil
}

// waitUntilGrowingSegmentReady waits for the target of a row-bearing write.
func (r *redoAppendInterceptor) waitUntilGrowingSegmentReady(ctx context.Context, msg message.MutableMessage) error {
	var collectionID int64
	var partitions []*message.PartitionSegmentAssignment
	switch msg.MessageType() {
	case message.MessageTypeInsert:
		switch msg.Version() {
		case message.VersionOld, message.VersionV1:
			h := message.MustAsMutableInsertMessageV1(msg).Header()
			if len(h.Partitions) != 1 {
				panic("insert message should only have one partition")
			}
			collectionID, partitions = h.CollectionId, h.Partitions
		case message.VersionV2:
			h := message.MustAsMutableInsertMessageV2(msg).Header()
			collectionID, partitions = h.GetCollectionId(), h.GetPartitions()
		default:
			panic("unexpected Insert message version")
		}
	case message.MessageTypeUpsert:
		h := message.MustAsMutableUpsertMessageV2(msg).Header()
		collectionID, partitions = h.GetCollectionId(), h.GetPartitions()

	default:
		return nil
	}
	for _, partition := range partitions {
		uniqueKey := shards.PartitionUniqueKey{CollectionID: collectionID, PartitionID: partition.PartitionId}
		ready, err := r.shardManager.WaitUntilGrowingSegmentReady(uniqueKey)
		if err != nil {
			if errors.IsAny(err, shards.ErrCollectionNotFound, shards.ErrPartitionNotFound) {
				return status.NewUnrecoverableError("fail to wait growing segment ready, %s", err.Error())
			}
			return err
		}
		select {
		case <-ready:
			continue
		default:
		}
		if err := interceptors.WaitOutsideAppend(ctx, func() error {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-ready:
				return nil
			case <-r.writerDone:
				return status.NewOnShutdownError("WAL writer stopped while waiting for a growing segment")
			}
		}); err != nil {
			return err
		}
	}
	return nil
}

func (r *redoAppendInterceptor) Close() {}

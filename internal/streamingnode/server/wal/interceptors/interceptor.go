package interceptors

import (
	"context"
	"sync"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/pkindex/dedup"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/replicate/replicates"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/shard/shards"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/timetick/mvcc"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/txn"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/wab"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/recovery"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
)

type (
	// Append is the common function to append a msg to the wal.
	Append = func(ctx context.Context, msg message.MutableMessage) (message.MessageID, error)
)

type appendWaitKey struct{}

// WithAppendWait lets an outer interceptor suspend its admission lock while
// an append is waiting outside the WAL mutation path.
func WithAppendWait(ctx context.Context, wait func(func() error) error) context.Context {
	return context.WithValue(ctx, appendWaitKey{}, wait)
}

// WaitOutsideAppend runs a blocking wait after downstream mutation locks have
// been released. It reports whether admission must be retried.
func WaitOutsideAppend(ctx context.Context, wait func() error) error {
	if suspend, ok := ctx.Value(appendWaitKey{}).(func(func() error) error); ok {
		return suspend(wait)
	}
	return wait()
}

type preShardWriteValidatorKey struct{}

// WithPreShardWriteValidator attaches a per-attempt validator that runs inside
// shard admission after schema-version matching and before materialization,
// PK-index rewrites, or irreversible segment/delete accounting.
func WithPreShardWriteValidator(ctx context.Context, validate func(message.MutableMessage) error) context.Context {
	return context.WithValue(ctx, preShardWriteValidatorKey{}, validate)
}

// ValidatePreShardWrite runs any pre-shard-write validator attached to ctx.
func ValidatePreShardWrite(ctx context.Context, msg message.MutableMessage) error {
	if validate, ok := ctx.Value(preShardWriteValidatorKey{}).(func(message.MutableMessage) error); ok {
		return validate(msg)
	}
	return nil
}

// WriteGuard coordinates writes under the shard lifecycle lock and before
// TimeTick allocates the write timestamp, while passing the final append error
// to its release callback so the guard can record the durable outcome.
type WriteGuard interface {
	Acquire(ctx context.Context, msg message.MutableMessage) (context.Context, func(err error), error)
}

// PKIndexTarget binds one vchannel's primary key index decider to its PK type.
//
// TODO(#54365): Remove PKIndexTarget and PKIndexLookup once RecoveryStorage
// owns and exposes per-vchannel primary key index lookup directly.
type PKIndexTarget struct {
	Decider    dedup.Decider
	PKDataType schemapb.DataType
}

// PKIndexLookup resolves the active primary key index target for a vchannel.
// When nil on InterceptorBuildParam, primary key index write-path admission is disabled.
//
// TODO(#54365): Remove once RecoveryStorage exposes per-vchannel primary key
// index lookup directly on InterceptorBuildParam.RecoveryStorage.
type PKIndexLookup interface {
	Lookup(vchannel string) (PKIndexTarget, bool)
}

// MessageRowLock coordinates writes before their visibility timestamp is
// allocated. The lock interceptor calls it under the shard lifecycle lock for
// every non-replicated message. The returned context may retain decoded write
// metadata for later interceptors. The release function runs after the
// downstream append returns: after transaction, acknowledgement and MVCC
// publication.
type MessageRowLock interface {
	Acquire(ctx context.Context, msg message.MutableMessage) (context.Context, func(), error)
}

// InterceptorBuildParam is the parameter to build a interceptor.
type InterceptorBuildParam struct {
	// TimeTickSyncMu orders complete Sync operations before the PChannel append lock.
	TimeTickSyncMu         sync.Mutex
	Context                context.Context     // WAL-open context for bounded startup recovery; optional in tests.
	WriterDone             <-chan struct{}     // Closed when the writer seals or shuts down.
	MaterializedViewSource func(string) string // Maps a target WAL channel to the source which admits its writes.
	ChannelInfo            types.PChannelInfo
	WAL                    *syncutil.Future[wal.WAL]    // The wal final object, can be used after interceptor is ready.
	LastTimeTickMessage    message.ImmutableMessage     // The last time tick message in wal.
	LastConfirmedMessageID message.MessageID            // The last confirmed message id in wal.
	WriteAheadBuffer       *wab.WriteAheadBuffer        // The write ahead buffer for the wal, used to erase the subscription of underlying wal.
	MVCCManager            *mvcc.MVCCManager            // The MVCC manager for the wal, can be used to get the latest mvcc timetick.
	InitialRecoverSnapshot *recovery.RecoverySnapshot   // The initial recover snapshot for the wal, used to recover the wal state.
	RecoveryStorage        recovery.RecoveryStorage     // The recovery storage owned by the wal lifecycle.
	TxnManager             *txn.TxnManager              // The transaction manager for the wal, used to manage the transactions.
	ShardManager           shards.ShardManager          // The shard manager for the wal, used to manage the shards, segment assignment, partition.
	ReplicateManager       replicates.ReplicatesManager // The replicates manager for the wal, used to manage the replicates.
	PKIndexLookup          PKIndexLookup                // Optional per-vchannel primary key index lookup supplied at WAL open.
	PKIndexGuard           WriteGuard                   // Optional primary-key-index write guard, installed by shard and taken by lock before RowLock.
	RowLock                MessageRowLock               // Optional per-write row lock, taken by the lock interceptor.
}

// Clear release the resources in the interceptor build param.
func (p *InterceptorBuildParam) Clear() {
	if p.WriteAheadBuffer != nil {
		p.WriteAheadBuffer.Close()
	}
	if p.ShardManager != nil {
		p.ShardManager.Close()
	}
	if p.RecoveryStorage != nil {
		p.RecoveryStorage.Close()
	}
}

// InterceptorBuilder is the interface to build a interceptor.
// 1. InterceptorBuilder is concurrent safe.
// 2. InterceptorBuilder can used to build a interceptor with cross-wal shared resources.
type InterceptorBuilder interface {
	// Build build a interceptor with wal that interceptor will work on.
	// the wal object will be sent to the interceptor builder when the wal is constructed with all interceptors.
	Build(param *InterceptorBuildParam) Interceptor
}

type Interceptor interface {
	// AppendInterceptor is the interceptor for Append functions.
	// All wal extra operations should be done by these function, such as
	// 1. time tick setup.
	// 2. unique primary key filter and build.
	// 3. index builder.
	// 4. cache sync up.
	// !!! AppendInterceptor should be lazy initialized and fast execution.
	// !!! the operation after append should never return error.
	// Execute the append operation with interceptor.
	DoAppend(ctx context.Context, msg message.MutableMessage, append Append) (message.MessageID, error)

	// Close the interceptor release all the resources.
	Close()
}

// Some interceptor may need to wait for some resource to be ready or recovery process.
type InterceptorWithReady interface {
	Interceptor

	// Ready check if interceptor is ready.
	// Close of Interceptor would not notify the ready (closed interceptor is not ready).
	// So always apply timeout when waiting for ready.
	// Some append interceptor may be stateful, such as index builder and unique primary key filter,
	// so it need to implement the recovery logic from crash by itself before notifying ready.
	// Append operation will block until ready or canceled.
	// Consumer do not blocked by it.
	Ready() <-chan struct{}
}

// InterceptorWithMetrics is the interceptor with metric collecting.
type InterceptorWithMetrics interface {
	Interceptor

	// Name returns the name of the interceptor.
	Name() string
}

// Some interceptor may need to perform a graceful close operation.
type InterceptorWithGracefulClose interface {
	Interceptor

	// GracefulClose will be called when the wal begin to close.
	// The interceptor can do some operations before the wal rejects all incoming append operations.
	GracefulClose()
}

// WaitForWALResource requests a retry after the inner append guards unwind.
type WaitForWALResource struct{ Ready <-chan struct{} }

func (*WaitForWALResource) Error() string { return "waiting for WAL resource" }

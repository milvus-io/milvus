package broadcaster

import (
	"context"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/types/known/anypb"

	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
)

var (
	ErrNotPrimary   = errors.New("cluster is not primary, cannot do any DDL/DCL")
	ErrNotSecondary = errors.New("cluster is not secondary, cannot perform force promote")

	// ErrBroadcastTaskNotCreated marks a Broadcast error returned before the task is registered in the manager.
	ErrBroadcastTaskNotCreated = errors.New("broadcast task not created")
)

func IsBroadcastTaskNotCreated(err error) bool {
	return errors.Is(err, ErrBroadcastTaskNotCreated)
}

// DataViewSource supplies local refs for business ACKs and exact recovery.
type DataViewSource struct {
	qviews.DataViewRefProvider
	Refresh func(context.Context, int64) (qviews.DataViewRef, error)
}

type Broadcaster interface {
	AttachDataViews(context.Context, DataViewSource) error

	// WithResourceKeys sets the resource keys of the broadcast operation.
	// It will acquire locks of the resource keys and return the broadcast api.
	// Once the broadcast api is returned, the Close() method of the broadcast api should be called to release the resource safely.
	// Return ErrNotPrimary if the cluster is not primary, so no DDL message can be broadcasted.
	WithResourceKeys(ctx context.Context, resourceKeys ...message.ResourceKey) (BroadcastAPI, error)

	// WithUnreplicableResourceKeys acquires the resource keys for a broadcast that stays in this cluster.
	// It is accepted on any replicate role, and the message passed to Broadcast must be unreplicable.
	WithUnreplicableResourceKeys(ctx context.Context, resourceKeys ...message.ResourceKey) (BroadcastAPI, error)

	// WithSecondaryClusterResourceKey acquires an exclusive cluster-level resource key
	// and verifies the cluster is secondary. Returns error if the cluster is primary.
	// This is used for force promote operations that should only be executed on secondary clusters.
	WithSecondaryClusterResourceKey(ctx context.Context) (BroadcastAPI, error)

	// LegacyAck is the legacy ack interface for the 2.6.0 import message.
	LegacyAck(ctx context.Context, broadcastID uint64, vchannel string) error

	// Ack acknowledges the message at the specified vchannel.
	// extra is the result that the consumer attached to the ack; nil if none.
	// The first ack of a vchannel decides its extra.
	Ack(ctx context.Context, msg message.ImmutableMessage, extra *anypb.Any) error

	// Observe records replicated WAL copies before ForcePromote without acknowledging consumption.
	Observe(ctx context.Context, msgs ...message.ImmutableMessage) error

	// HasPendingBroadcast reports whether a collection has an unfinished broadcast
	// of any requested type. Omitting the types matches all collection broadcasts.
	HasPendingBroadcast(collectionID int64, msgTypes ...message.MessageType) bool

	// PendingCommitImportAckTimeTick returns the earliest durable business-channel
	// ACK among unfinished commits of this job, or zero if none exists.
	PendingCommitImportAckTimeTick(collectionID, jobID int64, vchannel string) uint64

	// GetPendingSchemaFileResources returns collection ID -> file resource IDs
	// for all pending schema broadcast tasks that haven't completed their ack
	// callback yet. Used during recovery to rebuild file resource refCnt.
	GetPendingSchemaFileResources() map[int64][]int64

	// GetPendingSchemaTarget returns the earliest unfinished persisted schema
	// ALTER, or nil if none exists. It does not wait for WAL append or ACKs.
	GetPendingSchemaTarget(collectionID int64) (*SchemaTarget, error)

	// Close closes the broadcaster.
	Close()
}

// NonBlockingBroadcaster is an optional capability implemented by the primary
// task manager so background maintenance loops (such as automatic shard split)
// can probe resource-key locks without blocking shutdown or unrelated DDLs.
type NonBlockingBroadcaster interface {
	TryWithResourceKeys(ctx context.Context, resourceKeys ...message.ResourceKey) (BroadcastAPI, bool, error)
}

type BroadcastAPI interface {
	// Broadcast broadcasts the message to all channels.
	Broadcast(ctx context.Context, msg message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error)

	// Close releases the resource keys that broadcast api holds.
	Close()
}

// AppendOperator is used to append messages, there's only two implement of this interface:
// 1. streaming.WAL()
// 2. old msgstream interface [deprecated]
type AppendOperator interface {
	AppendMessages(ctx context.Context, msgs ...message.MutableMessage) types.AppendResponses
}

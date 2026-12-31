package recovery

import (
	"context"

	"google.golang.org/protobuf/proto"

	snpkindex "github.com/milvus-io/milvus/internal/streamingnode/server/pkindex"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/idempotencyview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/vchannel"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/ratelimit"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls"
)

type WALCheckpoint = utility.WALCheckpoint

// RecoverySnapshot is the snapshot of the recovery info.
type RecoverySnapshot struct {
	// RecoveryBarrier is the final physical leg's barrier, after all startup switches.
	RecoveryBarrier message.ImmutableMessage
	// TxnTombstones contains bounded successful Commit results observed in startup replay.
	TxnTombstones     *utility.TxnTombstones
	WritePathRecovery *moduleapi.WritePathRecoveryModuleSnapshot
	// Checkpoint is the in-memory completed frontier after bounded startup
	// replay. It fences write-path recovery, but is not catalog-published until
	// the background persistence transaction stores all required snapshots.
	Checkpoint      *WALCheckpoint
	PChannelControl *streamingpb.PChannelRecoveryControlMeta
	TxnBuffer       *utility.TxnBuffer // independent startup snapshot; never the live scanner buffer
	// SummarySnapshots restores the interceptor windows from retained summary
	// history and startup replay before the WAL accepts writes.
	SummarySnapshots map[string]*idempotencyview.Snapshot
	// SummaryRecovery preserves ordered chunk boundaries for the startup fast path.
	// SummarySnapshots remains the compatibility view of the same Records.
	SummaryRecovery *idempotencyview.RecoverySnapshot
	// PKIndex is the primary key index recovery module of the pchannel, nil
	// when the node has no index. RecoveryStorage owns it and closes it with
	// the WAL; the write path only borrows it through InterceptorBuildParam.PKIndexLookup.
	PKIndex *snpkindex.Recovery
}

type dirtyPersistSnapshot struct {
	Checkpoint             *WALCheckpoint
	LogicalEndOffset       uint64
	LogicalEndMessageCount uint64
	CheckpointDirty        bool
	FinishLegacyMigration  bool
	ModuleDirtySnaps       []moduleapi.DirtySnapshot
	SalvageCheckpoint      *utility.ReplicateCheckpoint
}

func clonePChannelControl(control *streamingpb.PChannelRecoveryControlMeta) *streamingpb.PChannelRecoveryControlMeta {
	if control == nil {
		return &streamingpb.PChannelRecoveryControlMeta{}
	}
	return proto.Clone(control).(*streamingpb.PChannelRecoveryControlMeta)
}

type BuildRecoveryStreamParam struct {
	StartCheckpoint      message.MessageID
	StartAfterCheckpoint bool
	StopAtWALSwitch      bool
	// RecoveryBarrier marks the startup snapshot boundary. The stream continues
	// after this message with the same ordering and transaction state.
	RecoveryBarrier message.ImmutableMessage
}

// RecoveryMetrics is the metrics of the recovery info.
type RecoveryMetrics struct {
	RecoveryTimeTick  uint64
	RecoveryTailBytes uint64
	BlockingBytes     uint64
	PublishLagBytes   uint64
}

// RecoveryTailRateLimiter is the WAL append-pressure surface used by
// RecoveryStorage. AdaptiveRateLimitController satisfies this interface.
type RecoveryTailRateLimiter interface {
	EnterSlowdownMode(ratelimit.SlowdownChecker)
	EnterRejectMode()
	EnterRecoveryMode()
}

// RecoveryStreamBuilder is an interface that is used to build a recovery stream from the WAL.
type RecoveryStreamBuilder interface {
	// WALName returns the name of the WAL.
	WALName() message.WALName

	// Channel returns the channel info of wal.
	Channel() types.PChannelInfo

	// Build builds a recovery stream from the given channel info.
	// The stream replays from StartCheckpoint and remains open after RecoveryBarrier.
	Build(param BuildRecoveryStreamParam) RecoveryStream

	// Return the underlying walimpls.WALImpls.
	RWWALImpls() walimpls.WALImpls
}

// RecoveryWALSwitcher is used by RecoveryStorage to advance a physical replay leg.
// It acquires the target writer and appends its barrier; it does not scan data.
type RecoveryWALSwitcher interface {
	SwitchWAL(context.Context, message.MessageID) (message.ImmutableMessage, error)
}

// RecoveryStream is an interface that is used to recover the recovery storage from the WAL.
type RecoveryStream interface {
	// Chan returns the channel of the recovery stream.
	// The channel is closed when the recovery stream is done.
	Chan() <-chan message.ImmutableMessage

	// Error waits for the stream to finish and returns its terminal error.
	// Reaching RecoveryBarrier does not finish the stream.
	Error() error

	// TxnBuffer returns an independent snapshot of unfinished transactions at
	// RecoveryBarrier. Call only after consuming that barrier from Chan().
	TxnBuffer() *utility.TxnBuffer

	// Close closes the recovery stream.
	Close() error
}

// ReplicaRecoveryStream follows WAL switches on the replica scanner and supplies
// the Commit results it retained before the logical buffer discarded the prefix.
type ReplicaRecoveryStream interface {
	RecoveryStream
	// TxnTombstones transfers the independent result window after RecoveryBarrier is consumed.
	TxnTombstones() *utility.TxnTombstones
}

// RecoveryStorage owns WAL recovery state for one pchannel.
type RecoveryStorage interface {
	// Metrics gets the metrics of the recovery storage.
	Metrics() RecoveryMetrics

	// GetCheckpoint returns the latest global checkpoint published to the
	// catalog. Every component snapshot required by this point is already
	// visible when it is returned.
	GetCheckpoint(ctx context.Context) *WALCheckpoint

	// VChannelManager returns the PChannel-local vchannel recovery manager.
	VChannelManager() *vchannel.PChannelRecoveryManager

	// PKIndex returns the primary key index recovery module of the pchannel,
	// nil when primary key indexing is disabled on this node.
	PKIndex() *snpkindex.Recovery

	// Close closes the recovery storage.
	Close()
}

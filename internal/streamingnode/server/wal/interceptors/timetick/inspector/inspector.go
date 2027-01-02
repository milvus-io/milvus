package inspector

import (
	"context"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/timetick/mvcc"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/wab"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
)

type TimeTickSyncOperator interface {
	// Channel returns the pchannel info.
	Channel() types.PChannelInfo

	// MVCCManager returns the related mvcc timestamp manager of current wal.
	MVCCManager() *mvcc.MVCCManager

	// WriteAheadBuffer get the related WriteAhead buffer.
	WriteAheadBuffer() wab.ROWriteAheadBuffer

	// Sync trigger a sync operation, try to send the timetick message into wal.
	// Sync operation is a blocking operation, and not thread-safe, will only call in one goroutine.
	Sync(ctx context.Context, forcePersisted bool)

	// SyncWithQueryBarriers returns the confirmed ACK prefix for each requested
	// VChannel. A replica can confirm a prefix beyond both data frontiers.
	// Use SnapshotAt to resolve the execution bounds for the original read.
	SyncWithQueryBarriers(ctx context.Context, forcePersisted bool, barriers map[string]uint64) (map[string]uint64, error)
}

// confirmedPrefixOperator reports when the outstanding appends let the next sync
// cover target, so barrier waiters need not poll the prefix.
type confirmedPrefixOperator interface {
	WaitConfirmed(ctx context.Context, target uint64) error
}

type recoveryBarrierSyncOperator interface {
	SyncRecoveryBarrier(context.Context, map[string]uint64) (map[string]uint64, bool, error)
}

// TimeTickSyncInspector is the inspector to sync time tick.
type TimeTickSyncInspector interface {
	// EnsureBarrier waits for a complete ACK prefix covering the target and
	// delivery of its confirmation to WAB. The caller resolves the execution
	// frontiers and waits for downstream visibility separately.
	// On a replica writer it first waits for the appends that hold the prefix
	// below the target, then syncs without relying on the periodic heartbeat.
	// Callers must first pass the target through TSOAllocator.BarrierUntil with
	// their request context, so unallocated targets cannot stall shared syncs.
	EnsureBarrier(ctx context.Context, channel types.PChannelInfo, vchannel string, timetick uint64) error

	// TriggerSync adds a pchannel info and notify the sync operation.
	// manually trigger the sync operation of pchannel.
	TriggerSync(pChannelInfo types.PChannelInfo, forcePersisted bool)

	// TriggerRecoveryBarrier requests a persisted PChannel baseline for new readers.
	TriggerRecoveryBarrier(channel types.PChannelInfo)

	// RegisterSyncOperator registers a sync operator.
	RegisterSyncOperator(operator TimeTickSyncOperator)

	// GetOperator gets the operator by pchannel info.
	GetOperator(types.PChannelInfo) (TimeTickSyncOperator, bool)

	// MustGetOperator gets the operator by pchannel info, otherwise panic.
	MustGetOperator(types.PChannelInfo) TimeTickSyncOperator

	// UnregisterSyncOperator unregisters a sync operator.
	UnregisterSyncOperator(operator TimeTickSyncOperator)

	// Close closes the inspector.
	Close()
}

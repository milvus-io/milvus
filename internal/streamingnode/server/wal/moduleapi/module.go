package moduleapi

import (
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
)

type CleanupContext struct {
	PhysicalTimeTick uint64
	// A replicated cleanup is committed separately from normal module progress.
	// ReplayFloor includes all member buffers and their active pins.
	Replicated  bool
	ReplayFloor uint64
	// SummaryRetired proves the persisted manifest no longer needs this
	// VChannel tombstone to recover its transform GC frontier.
	SummaryRetired func(vchannel string, through uint64) bool
}

type ModuleName string

const (
	ModuleNameVChannel     ModuleName = "vchannel"
	ModuleNameSegment      ModuleName = "segment"
	ModuleNameTransformLog ModuleName = "transformlog"
)

// WritePathRecoveryModuleSnapshot contains only the state needed to resume the WAL
// write path. It intentionally excludes persisted binlogs and historical schemas.
type WritePathRecoveryModuleSnapshot struct {
	VChannels       map[string]VChannelWritePathRecoveryState
	GrowingSegments map[int64]SegmentWritePathRecoveryState
}

// VChannelWritePathRecoveryState captures the state used for write admission.
// Schema is shared with recovery history; it and its nested values must remain
// immutable. Schema changes must use a new snapshot.
type VChannelWritePathRecoveryState struct {
	VChannel             string
	CollectionID         int64
	PartitionIDs         []int64
	Schema               *schemapb.CollectionSchema
	SchemaTimeTick       uint64
	State                streamingpb.VChannelState
	SplitGenesisTimeTick uint64
	Split                *streamingpb.VChannelSplitState
	Seed                 *streamingpb.IdempotencySeedRef
}

type SegmentWritePathRecoveryState struct {
	VChannel            string
	CollectionID        int64
	PartitionID         int64
	SegmentID           int64
	SplitTargetVchannel string
	Stat                *streamingpb.SegmentAssignmentStat
}

type SnapshotKey struct {
	PChannel  string
	VChannel  string
	SegmentID int64
}

type SnapshotOp int

const (
	SnapshotOpUpsert SnapshotOp = iota
	SnapshotOpUpsertBase
	SnapshotOpDelete
	// SnapshotOpDeleteSchemas removes persisted schema tombstones only.
	SnapshotOpDeleteSchemas
	SnapshotOpMarkSchemas
)

type DirtySnapshot interface {
	ModuleName() ModuleName
	Key() SnapshotKey
	Op() SnapshotOp
	Payload() proto.Message
	MarkPersisted()
}

type Runtime struct {
	Scheduler    AsyncTaskScheduler
	Notifier     ModuleNotifier
	FlushBarrier *FlushBarrier
}

type AsyncTaskScheduler interface {
	Submit(task nodescheduler.Task, opts ...nodescheduler.Option) nodescheduler.TaskHandle
}

type ModuleNotifier interface {
	NotifyModuleUpdated(module ModuleName)
}

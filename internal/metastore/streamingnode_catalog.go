package metastore

import (
	"context"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

// StreamingNodeCataLog is the interface for streamingnode catalog
type StreamingNodeCataLog interface {
	ClaimRecoveryWriter(ctx context.Context, channel string, term int64) (StreamingNodeCataLog, error)

	// WAL select the wal related recovery infos.
	// Which must give the pchannel name.

	// ListVChannel list all vchannels on current pchannel.
	ListVChannel(ctx context.Context, pchannelName string) ([]*streamingpb.VChannelMeta, error)

	// GetVChannelBase reads one durable VChannel record without its historical
	// schemas. Returns nil when the record does not exist.
	GetVChannelBase(ctx context.Context, pchannelName, vchannelName string) (*streamingpb.VChannelMeta, error)

	// GetVChannelBases returns the available bases. Missing or unreadable
	// channels are omitted so callers can defer them independently.
	GetVChannelBases(ctx context.Context, channels []string) (map[string]*streamingpb.VChannelMeta, error)

	// ListSegmentAssignment list all segment assignments for the wal.
	ListSegmentAssignment(ctx context.Context, pChannelName string) ([]*streamingpb.SegmentAssignmentMeta, error)

	// ListQueryViews lists persisted StreamingNode query views for the WAL.
	ListQueryViews(ctx context.Context, pChannelName string) ([]*viewpb.QueryViewOfShard, error)

	// SaveQueryViews persists Up views and removes non-Up recovery records.
	SaveQueryViews(ctx context.Context, pChannelName string, views []*viewpb.QueryViewOfShard) error

	// GetConsumeCheckpoint gets the consuming checkpoint of the wal.
	// Return nil, nil if the checkpoint is not exist.
	GetConsumeCheckpoint(ctx context.Context, pChannelName string) (*streamingpb.WALCheckpoint, error)

	// GetLegacyReplayAnchor reads the inclusive seek retained during a partial V1 migration.
	GetLegacyReplayAnchor(ctx context.Context, pChannelName string) (*streamingpb.WALCheckpoint, error)

	// GetSalvageCheckpoint gets all salvage checkpoints for a channel.
	// Returns an empty slice if none exist. One checkpoint per source cluster.
	GetSalvageCheckpoint(ctx context.Context, pChannelName string) ([]*commonpb.ReplicateCheckpoint, error)

	// SaveRecoverySnapshot applies a WAL recovery DELTA in one compound
	// operation. Despite the name it is not a full-state replacement: only the
	// entries present in the payload are touched, missing keys are left
	// unchanged, and deletion is expressed by the explicit Removed* sections,
	// never by omission. It therefore cannot express
	// "replace the persisted recovery state with this set" (in particular an
	// empty payload is a no-op, not a wipe); pruning stale keys is the caller's
	// responsibility.
	//
	// The etcd-based implementation stages the delta as a single composite
	// write via the shared txn.Builder/txn.Commit primitive - atomically when
	// the op count fits the etcd txn limit, else via an ordered chunked
	// fallback - with the consume checkpoint always the last/commit-marker op.
	// On the atomic path the whole delta becomes visible together. On the
	// fallback path non-commit parts may become visible before the checkpoint;
	// their component checkpoints make replay from the old global checkpoint
	// idempotent. Each transaction checks the claimed writer term.
	// Component-only updates may omit the checkpoint.
	SaveRecoverySnapshot(ctx context.Context, pChannelName string, snapshot *WALRecoverySnapshot) error
}

// ErrRecoveryWriterFenced ends catalog persistence for the superseded grant.
var ErrRecoveryWriterFenced = errors.New("recovery catalog writer fenced")

// ErrStaleCleanupRevision asks RecoveryStorage to rescan after adopting a newer topology.
var ErrStaleCleanupRevision = errors.New("WAL tombstone GC topology revision changed")

// WALRecoverySnapshot is the compound payload of
// StreamingNodeCataLog.SaveRecoverySnapshot. It is a delta, not a full
// snapshot: absent sections mean "unchanged", and deletion is carried by
// explicit Removed* sections, not by omission. See SaveRecoverySnapshot.
type WALRecoverySnapshot struct {
	// CreateOnly initializes the first published position with an absent-key CAS.
	CreateOnly bool
	// LegacyReplayAnchor pins the inclusive physical seek before migrating any components.
	LegacyReplayAnchor *streamingpb.WALCheckpoint
	// FinishLegacyMigration removes the anchor atomically with the first replayed checkpoint.
	FinishLegacyMigration bool
	// CleanupRevision guards physical tombstone removal on a replicated WAL.
	// A cleanup-only batch never advances the consume checkpoint.
	CleanupRevision int64
	// MarkedSchemas publishes only the captured schema tombstones during replica GC.
	MarkedSchemas map[string][]*streamingpb.CollectionSchemaOfVChannel
	// SegmentAssignments are the segment assignments to save; skipped if empty.
	SegmentAssignments map[int64]*streamingpb.SegmentAssignmentMeta
	// RemovedSegmentIDs are the segment assignments to remove; skipped if empty.
	RemovedSegmentIDs []int64
	// VChannels are the complete vchannel metas, including schemas, to save;
	// skipped if empty.
	VChannels map[string]*streamingpb.VChannelMeta
	// VChannelBaseMetas update only the vchannel base record without rewriting
	// separately stored schemas; skipped if empty.
	VChannelBaseMetas map[string]*streamingpb.VChannelMeta
	// RemovedVChannels are the vchannel base and schema records to remove;
	// skipped if empty.
	RemovedVChannels map[string]*streamingpb.VChannelMeta
	// RemovedVChannelSchemas identifies persisted schema tombstones by their original effective timeticks.
	RemovedVChannelSchemas map[string][]uint64
	// SalvageCheckpoint is the salvage checkpoint to save; skipped if nil.
	// It must be persisted before the consume checkpoint to guarantee ordering.
	SalvageCheckpoint *commonpb.ReplicateCheckpoint
	// ConsumeCheckpoint is the consume checkpoint to save; skipped if nil.
	// It is always written last as the commit point of the snapshot.
	ConsumeCheckpoint *streamingpb.WALCheckpoint
}

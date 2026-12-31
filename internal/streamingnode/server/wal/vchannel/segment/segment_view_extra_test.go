package segment

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

func testV2Storage(v2 *streamingpb.L1SegmentPersistedStorageV2) *streamingpb.L1SegmentPersistedStorage {
	return &streamingpb.L1SegmentPersistedStorage{Storage: &streamingpb.L1SegmentPersistedStorage_V2{V2: v2}}
}

func testV3Storage(v3 *streamingpb.L1SegmentPersistedStorageV3) *streamingpb.L1SegmentPersistedStorage {
	return &streamingpb.L1SegmentPersistedStorage{Storage: &streamingpb.L1SegmentPersistedStorage_V3{V3: v3}}
}

func TestCloneSegmentMetaStatePreservesEveryProtoField(t *testing.T) {
	assignment := &streamingpb.SegmentAssignmentMeta{}
	assignmentFields := assignment.ProtoReflect().Descriptor().Fields()
	for i := 0; i < assignmentFields.Len(); i++ {
		field := assignmentFields.Get(i)
		t.Run("assignment/"+string(field.Name()), func(t *testing.T) {
			meta := &streamingpb.SegmentAssignmentMeta{}
			setNonDefaultProtoField(t, meta.ProtoReflect(), field)
			require.True(t, proto.Equal(meta, cloneSegmentMetaState(meta)), "clone omits %s", field.FullName())
		})
	}

	for _, target := range []string{"storage", "v2", "v3", "group"} {
		t.Run(target, func(t *testing.T) {
			newTarget := func() (*streamingpb.SegmentAssignmentMeta, protoreflect.Message) {
				persisted := &streamingpb.L1SegmentPersistedStorage{}
				meta := &streamingpb.SegmentAssignmentMeta{PersistedStorage: persisted}
				switch target {
				case "v2":
					v2 := &streamingpb.L1SegmentPersistedStorageV2{}
					persisted.Storage = &streamingpb.L1SegmentPersistedStorage_V2{V2: v2}
					return meta, v2.ProtoReflect()
				case "v3", "group":
					v3 := &streamingpb.L1SegmentPersistedStorageV3{}
					persisted.Storage = &streamingpb.L1SegmentPersistedStorage_V3{V3: v3}
					if target == "group" {
						v3.ColumnGroups = []*streamingpb.ColumnGroupSplit{{}}
						return meta, v3.ColumnGroups[0].ProtoReflect()
					}
					return meta, v3.ProtoReflect()
				default:
					return meta, persisted.ProtoReflect()
				}
			}
			_, msg := newTarget()
			fields := msg.Descriptor().Fields()
			for i := 0; i < fields.Len(); i++ {
				meta, m := newTarget()
				field := fields.Get(i)
				setNonDefaultProtoField(t, m, field)
				m.SetUnknown([]byte{0x98, 0x06, 0x01})
				require.True(t, proto.Equal(meta, cloneSegmentMetaState(meta)), "clone omits %s", field.FullName())
			}
		})
	}
}

func setNonDefaultProtoField(t *testing.T, msg protoreflect.Message, field protoreflect.FieldDescriptor) {
	t.Helper()
	value := msg.NewField(field)
	switch {
	case field.IsMap():
		entries := value.Map()
		entry := entries.NewValue()
		if field.MapValue().Kind() != protoreflect.MessageKind && field.MapValue().Kind() != protoreflect.GroupKind {
			entry = nonDefaultProtoScalar(t, field.MapValue().Kind())
		}
		entries.Set(nonDefaultProtoScalar(t, field.MapKey().Kind()).MapKey(), entry)
	case field.IsList():
		items := value.List()
		item := items.NewElement()
		if field.Kind() != protoreflect.MessageKind && field.Kind() != protoreflect.GroupKind {
			item = nonDefaultProtoScalar(t, field.Kind())
		}
		items.Append(item)
	case field.Kind() != protoreflect.MessageKind && field.Kind() != protoreflect.GroupKind:
		value = nonDefaultProtoScalar(t, field.Kind())
	}
	msg.Set(field, value)
	require.True(t, msg.Has(field), "test field %s must be populated", field.FullName())
}

func nonDefaultProtoScalar(t *testing.T, kind protoreflect.Kind) protoreflect.Value {
	t.Helper()
	switch kind {
	case protoreflect.BoolKind:
		return protoreflect.ValueOfBool(true)
	case protoreflect.EnumKind:
		return protoreflect.ValueOfEnum(1)
	case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind:
		return protoreflect.ValueOfInt32(1)
	case protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
		return protoreflect.ValueOfInt64(1)
	case protoreflect.Uint32Kind, protoreflect.Fixed32Kind:
		return protoreflect.ValueOfUint32(1)
	case protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		return protoreflect.ValueOfUint64(1)
	case protoreflect.FloatKind:
		return protoreflect.ValueOfFloat32(1)
	case protoreflect.DoubleKind:
		return protoreflect.ValueOfFloat64(1)
	case protoreflect.StringKind:
		return protoreflect.ValueOfString("value")
	case protoreflect.BytesKind:
		return protoreflect.ValueOfBytes([]byte{1})
	default:
		t.Fatalf("unsupported protobuf kind %s", kind)
		return protoreflect.Value{}
	}
}

// TestSegmentViewMetaConstructors covers the meta-driven view constructors and
// the create-segment-message path that builds a view from WAL observations.
func TestSegmentViewMetaConstructors(t *testing.T) {
	meta := &streamingpb.SegmentAssignmentMeta{
		CollectionId:       1,
		PartitionId:        2,
		SegmentId:          3,
		Vchannel:           "v1",
		State:              streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING,
		StorageVersion:     3,
		SchemaVersion:      2,
		CheckpointTimeTick: 10,
		Stat:               &streamingpb.SegmentAssignmentStat{CreateSegmentTimeTick: 5, ModifiedRows: 1},
		PersistedStorage: testV3Storage(&streamingpb.L1SegmentPersistedStorageV3{
			ManifestPath: "manifest", Statistics: &datapb.Statistics{NullCounts: map[int64]int64{100: 1}},
			ColumnGroups: []*streamingpb.ColumnGroupSplit{{GroupId: 10, FieldIds: []int64{100}}},
		}),
	}
	meta.ProtoReflect().SetUnknown([]byte{0x98, 0x06, 0x01})
	meta.PersistedStorage.ProtoReflect().SetUnknown([]byte{0x98, 0x06, 0x02})
	schema := &schemapb.CollectionSchema{}

	view := NewSegmentViewFromMetaWithConfig(meta, schema, ViewConfig{})
	require.NotNil(t, view)
	require.True(t, proto.Equal(meta, view.meta), "recovery preserves all fields and unknown fields")
	require.True(t, proto.Equal(meta, view.durableMeta))
	liveStorage, durableStorage := view.meta.PersistedStorage.GetV3(), view.durableMeta.PersistedStorage.GetV3()
	require.NotSame(t, liveStorage, durableStorage)
	require.Same(t, liveStorage.Statistics, durableStorage.Statistics)
	require.Same(t, liveStorage.ColumnGroups[0], durableStorage.ColumnGroups[0])
	require.NotSame(t, view.meta.Stat, view.durableMeta.Stat)
	meta.PersistedStorage.GetV3().ColumnGroups[0].GroupId = 99
	meta.PersistedStorage.GetV3().Statistics.NullCounts[100] = 99
	require.EqualValues(t, 10, liveStorage.ColumnGroups[0].GroupId)
	require.Equal(t, int64(1), durableStorage.Statistics.GetNullCounts()[100])
	view.meta.CheckpointTimeTick = 20
	view.meta.Stat.ModifiedRows = 2
	liveStorage.ManifestPath = "live manifest"
	require.Equal(t, uint64(10), view.durableMeta.GetCheckpointTimeTick())
	require.Equal(t, uint64(1), view.durableMeta.GetStat().GetModifiedRows())
	require.Equal(t, "manifest", durableStorage.GetManifestPath())
	assert.Equal(t, int64(3), view.AssignmentMeta().GetSegmentId())
	assert.Equal(t, int64(1), view.CollectionID())
	assert.Equal(t, int64(2), view.PartitionID())
	assert.Equal(t, "v1", view.VChannel())
	id, vch := view.IDAndVChannel()
	assert.Equal(t, int64(3), id)
	assert.Equal(t, "v1", vch)
	assert.Equal(t, uint64(5), view.CreateTimeTick())
	assert.True(t, view.IsGrowing())
	assert.True(t, view.Registered(), "recovered snapshot proves growing registration")
	assert.Equal(t, uint64(10), view.PersistedCheckpointTimeTick(), "recovery restores the durable checkpoint as the persisted anchor")

	// shouldObserveLocked is the durable-checkpoint watermark.
	view.mu.Lock()
	assert.False(t, view.shouldObserveLocked(10), "equal to durable checkpoint is already persisted")
	assert.True(t, view.shouldObserveLocked(11), "beyond the durable checkpoint is not yet persisted")
	view.mu.Unlock()
}

// TestSegmentViewFromCreateSegmentMessage covers the create-segment-message
// constructor and the assignment-meta projection it builds.
func TestSegmentViewFromCreateSegmentMessage(t *testing.T) {
	raw := message.CreateTestCreateSegmentMessage(t, 1, 10, walimplstest.NewTestMessageID(10)).
		IntoImmutableMessage(walimplstest.NewTestMessageID(11))
	msg := message.MustAsImmutableCreateSegmentMessageV2(raw)

	meta := NewSegmentAssignmentMetaFromCreateSegmentMessage(msg)
	assert.Equal(t, int64(1), meta.GetCollectionId())
	assert.Equal(t, int64(1), meta.GetPartitionId())
	assert.Equal(t, int64(1), meta.GetSegmentId())
	assert.Equal(t, "v1", meta.GetVchannel())
	assert.Equal(t, streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING, meta.GetState())
	assert.Equal(t, uint64(10), meta.GetStat().GetCreateSegmentTimeTick())
	assert.Equal(t, uint64(1024), meta.GetStat().GetMaxBinarySize())

	view := NewSegmentViewFromCreateSegmentMessageWithConfig(msg, nil, ViewConfig{})
	require.NotNil(t, view)
	assert.Equal(t, int64(1), view.AssignmentMeta().GetSegmentId())
	assert.True(t, view.IsGrowing())
	assert.False(t, view.Registered(), "observation alone does not register in DataCoord")
}

// TestShouldRetryRecoveredFinalCommit covers the legacy recovered final-commit
// predicate across all assignment states.
func TestShouldRetryRecoveredFinalCommit(t *testing.T) {
	flushed := &streamingpb.SegmentAssignmentMeta{
		State:              streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_FLUSHED,
		CheckpointTimeTick: 10,
	}
	assert.True(t, shouldRetryRecoveredFinalCommit(flushed))

	flushedNoCheckpoint := &streamingpb.SegmentAssignmentMeta{
		State: streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_FLUSHED,
	}
	assert.False(t, shouldRetryRecoveredFinalCommit(flushedNoCheckpoint))

	done := &streamingpb.SegmentAssignmentMeta{
		State:               streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_FLUSHED,
		CheckpointTimeTick:  10,
		SealedAtDataVersion: &viewpb.DataVersion{StreamingVersion: 1},
	}
	assert.False(t, shouldRetryRecoveredFinalCommit(done))

	growing := &streamingpb.SegmentAssignmentMeta{
		State:              streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING,
		CheckpointTimeTick: 10,
	}
	assert.False(t, shouldRetryRecoveredFinalCommit(growing))

	tombstoned := &streamingpb.SegmentAssignmentMeta{
		State:              streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_TOMBSTONED,
		CheckpointTimeTick: 10,
	}
	assert.False(t, shouldRetryRecoveredFinalCommit(tombstoned), "tombstones record confirmed terminal work")
}

// TestSegmentViewObserveCreateSegmentMessageV2 covers observing a create
// segment message: the view retains the message handle as the durability
// anchor for the whole segment and schedules the ensure-growing task.
func TestSegmentViewObserveCreateSegmentMessageV2(t *testing.T) {
	scheduler := &recordingSegmentScheduler{}
	view := newSegmentView(
		&streamingpb.SegmentAssignmentMeta{
			SegmentId: 1,
			Vchannel:  "v1",
			State:     streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING,
		},
		0,
		false,
		writeOnlyInsertBuffer{},
		nil,
		runtimeConfig{runtime: moduleapi.Runtime{Scheduler: scheduler}},
	)

	raw := message.CreateTestCreateSegmentMessage(t, 1, 10, walimplstest.NewTestMessageID(10)).
		IntoImmutableMessage(walimplstest.NewTestMessageID(11))
	owner := message.NewOwnedImmutableMessage(raw, nil)
	owned := message.MustAsOwnedImmutableCreateSegmentMessageV2(owner)
	retained := owned.Clone()
	defer retained.Release()
	owner.Release()

	require.True(t, view.ObserveCreateSegmentMessageV2(context.Background(), retained))

	view.mu.Lock()
	assert.Len(t, view.pendingDataHandles, 1)
	assert.Equal(t, uint64(10), view.pendingDataHandles[0].timetick)
	view.mu.Unlock()
	require.Len(t, scheduler.tasks, 1, "create segment observation schedules the ensure-growing task")

	// A duplicate delivery at or below the observation watermark is rejected.
	require.False(t, view.ObserveCreateSegmentMessageV2(context.Background(), retained))

	view.mu.Lock()
	for _, h := range view.pendingDataHandles {
		h.message.Release()
	}
	view.pendingDataHandles = nil
	view.mu.Unlock()
}

// TestSegmentViewFlushClosesOnlyInMemory covers the Flush success path:
// observeFlushMeta sets a runtime close boundary, the flush handle is retained as
// pending data, and the final-commit task is scheduled.
func TestSegmentViewFlushClosesOnlyInMemory(t *testing.T) {
	scheduler := &recordingSegmentScheduler{}
	view := newSegmentView(
		&streamingpb.SegmentAssignmentMeta{
			SegmentId: 1,
			Vchannel:  "v1",
			State:     streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING,
		},
		0,
		false,
		writeOnlyInsertBuffer{},
		nil,
		runtimeConfig{runtime: moduleapi.Runtime{Scheduler: scheduler}},
	)

	flushRaw := message.NewFlushMessageBuilderV2().
		WithVChannel("v1").
		WithHeader(&message.FlushMessageHeader{}).
		WithBody(&message.FlushMessageBody{}).
		MustBuildMutable().
		WithTimeTick(10).
		IntoImmutableMessage(walimplstest.NewTestMessageID(11))
	flushOwner := message.NewOwnedImmutableMessage(flushRaw, nil)
	flushDispatch := flushOwner.Clone()
	require.True(t, view.Flush(context.Background(), flushDispatch))
	flushDispatch.Release()
	flushOwner.Release()

	require.Equal(t, streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING, view.AssignmentMeta().GetState())
	require.Zero(t, view.AssignmentMeta().GetCheckpointTimeTick())
	require.Equal(t, uint64(10), view.closingTimeTick)
	require.False(t, view.IsGrowing())
	_, writable := view.WritePathRecoveryState()
	require.False(t, writable)
	require.Nil(t, view.ConsumeDirtyAndGetSnapshot())
	require.Len(t, scheduler.tasks, 1, "flush schedules the final commit task")

	// observeFlushMeta is idempotent once closed.
	view.mu.Lock()
	closed, _, changed := view.observeFlushMeta(11)
	assert.True(t, closed)
	assert.False(t, changed)
	view.mu.Unlock()

	// A tombstoned segment rejects any flush observation.
	tombstoned := newSegmentView(
		&streamingpb.SegmentAssignmentMeta{
			SegmentId: 1,
			Vchannel:  "v1",
			State:     streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_TOMBSTONED,
		},
		0,
		false,
		writeOnlyInsertBuffer{},
		nil,
		runtimeConfig{runtime: moduleapi.Runtime{Scheduler: scheduler}},
	)
	tombstoned.mu.Lock()
	closed, _, changed = tombstoned.observeFlushMeta(10)
	assert.False(t, closed)
	assert.False(t, changed)
	tombstoned.mu.Unlock()

	// An at-or-below-durable flush is skipped (already persisted).
	durable := newSegmentView(
		&streamingpb.SegmentAssignmentMeta{
			SegmentId:          1,
			Vchannel:           "v1",
			State:              streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING,
			CheckpointTimeTick: 5,
		},
		0,
		false,
		writeOnlyInsertBuffer{},
		nil,
		runtimeConfig{runtime: moduleapi.Runtime{Scheduler: scheduler}},
	)
	durable.mu.Lock()
	durable.durableMeta.CheckpointTimeTick = 10
	closed, checkpoint, changed := durable.observeFlushMeta(10)
	assert.False(t, closed, "at-or-below durable checkpoint is already persisted")
	assert.Equal(t, uint64(10), checkpoint)
	assert.False(t, changed)
	durable.mu.Unlock()

	view.mu.Lock()
	for _, h := range view.pendingDataHandles {
		h.message.Release()
	}
	view.pendingDataHandles = nil
	view.mu.Unlock()
}

// TestSegmentViewTombstoneLifecycle covers the tombstone state transitions and
// the persistence/cleanup readiness predicates.
func TestSegmentViewTombstoneLifecycle(t *testing.T) {
	// A FLUSHED, finally-committed segment with a durable checkpoint at or past
	// its observation watermark can be finalized to TOMBSTONED.
	view := newSegmentView(
		&streamingpb.SegmentAssignmentMeta{
			SegmentId:           1,
			Vchannel:            "v1",
			State:               streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_FLUSHED,
			CheckpointTimeTick:  10,
			SealedAtDataVersion: &viewpb.DataVersion{StreamingVersion: 1},
		},
		10,
		false,
		writeOnlyInsertBuffer{},
		nil,
		runtimeConfig{runtime: moduleapi.Runtime{Scheduler: &recordingSegmentScheduler{}}},
	)
	require.True(t, view.TryFinalizeTombstone())
	require.Equal(t, streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_TOMBSTONED, view.AssignmentMeta().GetState())

	// Not dirty and persisted up to the checkpoint: tombstone is fully durable.
	view.mu.Lock()
	view.dirty = false
	view.persistedCheckpointTimeTick = 10
	view.mu.Unlock()
	assert.True(t, view.TombstonePersisted())
	assert.False(t, view.TombstonedCleanupReady(10), "cleanup needs physical time past the checkpoint")
	assert.True(t, view.TombstonedCleanupReady(11))

	// A dirty tombstoned segment is not persisted.
	view.mu.Lock()
	view.dirty = true
	view.mu.Unlock()
	assert.False(t, view.TombstonePersisted())
	assert.False(t, view.TombstonedCleanupReady(11))

	// A still-growing segment cannot be finalized.
	growing := newSegmentView(
		&streamingpb.SegmentAssignmentMeta{
			SegmentId: 1,
			Vchannel:  "v1",
			State:     streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING,
		},
		0,
		false,
		writeOnlyInsertBuffer{},
		nil,
		runtimeConfig{runtime: moduleapi.Runtime{Scheduler: &recordingSegmentScheduler{}}},
	)
	require.False(t, growing.TryFinalizeTombstone())

	// A flushed segment whose durable checkpoint trails its observation
	// watermark cannot be finalized either.
	pending := newSegmentView(
		&streamingpb.SegmentAssignmentMeta{
			SegmentId:           1,
			Vchannel:            "v1",
			State:               streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_FLUSHED,
			CheckpointTimeTick:  10,
			SealedAtDataVersion: &viewpb.DataVersion{StreamingVersion: 1},
		},
		10,
		false,
		writeOnlyInsertBuffer{},
		nil,
		runtimeConfig{runtime: moduleapi.Runtime{Scheduler: &recordingSegmentScheduler{}}},
	)
	pending.mu.Lock()
	pending.durableMeta.CheckpointTimeTick = 5
	pending.mu.Unlock()
	require.False(t, pending.TryFinalizeTombstone())
}

// TestSegmentViewResumePendingRecovery covers retrying legacy recovered
// final-commit work: a durable-but-uncommitted FLUSHED segment gets a recovered
// commit task scheduled.
func TestSegmentViewResumePendingRecovery(t *testing.T) {
	scheduler := &recordingSegmentScheduler{}
	view := newSegmentView(
		&streamingpb.SegmentAssignmentMeta{
			SegmentId:          1,
			Vchannel:           "v1",
			State:              streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_FLUSHED,
			CheckpointTimeTick: 10,
		},
		10,
		false,
		writeOnlyInsertBuffer{},
		nil,
		runtimeConfig{runtime: moduleapi.Runtime{Scheduler: scheduler}},
	)
	view.ResumePendingRecovery()
	require.Len(t, scheduler.tasks, 1, "durable uncommitted segment schedules a recovered final commit")
	view.mu.Lock()
	require.NotNil(t, view.pendingFinalCommit,
		"non-terminal recovered commit registers the task as the pending final commit")
	view.mu.Unlock()

	// A GROWING segment has nothing to resume.
	growing := newSegmentView(
		&streamingpb.SegmentAssignmentMeta{
			SegmentId: 1,
			Vchannel:  "v1",
			State:     streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING,
		},
		0,
		false,
		writeOnlyInsertBuffer{},
		nil,
		runtimeConfig{runtime: moduleapi.Runtime{Scheduler: &recordingSegmentScheduler{}}},
	)
	growing.ResumePendingRecovery()
	assert.Empty(t, growing.runtime.Scheduler.(*recordingSegmentScheduler).tasks)

	// A finally-committed segment has nothing to resume.
	done := newSegmentView(
		&streamingpb.SegmentAssignmentMeta{
			SegmentId:           1,
			Vchannel:            "v1",
			State:               streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_FLUSHED,
			CheckpointTimeTick:  10,
			SealedAtDataVersion: &viewpb.DataVersion{StreamingVersion: 1},
		},
		10,
		false,
		writeOnlyInsertBuffer{},
		nil,
		runtimeConfig{runtime: moduleapi.Runtime{Scheduler: &recordingSegmentScheduler{}}},
	)
	done.ResumePendingRecovery()
	assert.Empty(t, done.runtime.Scheduler.(*recordingSegmentScheduler).tasks)

	// A terminal segment has nothing to resume: its final commit can never be
	// accepted by the coordinator, and the explicit gate rejects before any
	// recovered commit task is enqueued.
	terminal := newSegmentView(
		&streamingpb.SegmentAssignmentMeta{
			SegmentId:          1,
			Vchannel:           "v1",
			State:              streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_FLUSHED,
			CheckpointTimeTick: 10,
		},
		10,
		false,
		writeOnlyInsertBuffer{},
		nil,
		runtimeConfig{runtime: moduleapi.Runtime{Scheduler: &recordingSegmentScheduler{}}},
	)
	terminal.markUnrecoverable(context.Background(), errors.New("terminal"))
	terminal.ResumePendingRecovery()
	assert.Empty(t, terminal.runtime.Scheduler.(*recordingSegmentScheduler).tasks,
		"terminal segment must not enqueue a recovered final commit")
	terminal.mu.Lock()
	assert.Nil(t, terminal.pendingFinalCommit,
		"terminal segment must not register a recovered final commit; contrast with the non-terminal case above")
	terminal.mu.Unlock()
}

// TestMarkUnrecoverablePoisonsIdempotent covers the idempotence of the
// terminal sweep: the first markUnrecoverable poisons and releases every
// pending handle and clears the structures; a second markUnrecoverable (today
// prevented by the serial-task invariant, but kept structural by the
// empty-structures no-op) collects nothing and re-reports the same terminal
// state. It goes through markUnrecoverable twice so the reentrant guard and
// the log branch are exercised through the production entry point rather than
// by calling the locked helper directly.
func TestMarkUnrecoverablePoisonsIdempotent(t *testing.T) {
	var released atomic.Int32
	h10, o10 := newTrackedRetained(t, 10, &released)
	defer o10.Release()

	view := newSegmentView(
		&streamingpb.SegmentAssignmentMeta{SegmentId: 1, Vchannel: "v1"},
		0,
		false,
		writeOnlyInsertBuffer{},
		nil,
		runtimeConfig{runtime: moduleapi.Runtime{Scheduler: &recordingSegmentScheduler{}}},
	)
	view.mu.Lock()
	view.pending.appendMessage(h10, 1, 1)
	view.mu.Unlock()

	view.markUnrecoverable(context.Background(), errors.New("terminal"))
	view.mu.Lock()
	assert.Empty(t, view.pending.entries)
	view.mu.Unlock()
	assert.Equal(t, int32(1), released.Load(), "the first sweep poisons and releases the pending handle")

	probe := o10.Clone()
	require.True(t, probe.IsPoisoned(), "the first sweep poisons the pending message")
	probe.Release()

	// A second markUnrecoverable collects nothing (the structures are already
	// empty) and releases nothing.
	view.markUnrecoverable(context.Background(), errors.New("terminal again"))
	assert.Equal(t, int32(1), released.Load(), "idempotent second markUnrecoverable releases nothing")
	probe = o10.Clone()
	require.True(t, probe.IsPoisoned(), "the poison mark survives across a second sweep")
	probe.Release()
}

// TestSegmentTaskBaseDone covers the Done getter on the task base.
func TestSegmentTaskBaseDone(t *testing.T) {
	task := &segmentTaskBase{}
	assert.False(t, task.Done())
	task.done.Store(true)
	assert.True(t, task.Done())
}

// TestRuntimeConfigFromViewConfig covers the ViewConfig -> runtimeConfig
// projection used by the exported constructors.
func TestRuntimeConfigFromViewConfig(t *testing.T) {
	owner := testSegmentOwner{}
	cfg := runtimeConfigFromViewConfig(ViewConfig{
		Lifecycle: &testSegmentLifecycle{},
		Runtime:   moduleapi.Runtime{Scheduler: &recordingSegmentScheduler{}},
		Owner:     owner,
	})
	assert.NotNil(t, cfg.lifecycle)
	assert.NotNil(t, cfg.runtime.Scheduler)
	assert.NotNil(t, cfg.owner)
}

// TestPublicConstructors covers the exported lifecycle and pack-writer
// constructors: they are pure wiring that binds the given collaborators, so
// construction alone is the whole contract to verify.
func TestPublicConstructors(t *testing.T) {
	lifecycle := NewSegmentLifecycleWriter(nil, 1)
	require.NotNil(t, lifecycle)

	writer := NewBulkPackWriter(nil, nil, nil)
	require.NotNil(t, writer)
}

// TestWriteOnlyFlushPolicy covers the static flush-policy constructor and its
// ShouldFlush thresholds.
func TestWriteOnlyFlushPolicy(t *testing.T) {
	policy := newWriteOnlyFlushPolicy(10, 100, time.Second)
	assert.False(t, policy.ShouldFlush(writeOnlyInsertBuffer{}, 20), "empty buffer never flushes")

	start := tsoutil.ComposeTSByTime(time.Now())
	raw := message.CreateTestInsertMessage(t, 1, 1, 10, walimplstest.NewTestMessageID(10)).
		IntoImmutableMessage(walimplstest.NewTestMessageID(11))
	owner := message.NewOwnedImmutableMessage(raw, nil)
	retained := owner.Clone()
	buffer := writeOnlyInsertBuffer{}
	buffer.appendMessage(retained, 10, 10)
	defer func() {
		retained.Release()
		owner.Release()
	}()
	assert.True(t, policy.ShouldFlush(buffer, start), "row threshold reached")
	assert.True(t, newWriteOnlyFlushPolicy(0, 10, 0).ShouldFlush(buffer, start), "byte threshold reached")
	assert.False(t, newWriteOnlyFlushPolicy(0, 0, 0).ShouldFlush(buffer, start), "no thresholds configured")

	old := writeOnlyInsertBuffer{}
	rawOld := message.CreateTestInsertMessage(t, 1, 1, 10, walimplstest.NewTestMessageID(10)).
		IntoImmutableMessage(walimplstest.NewTestMessageID(11))
	ownerOld := message.NewOwnedImmutableMessage(rawOld, nil)
	retainedOld := ownerOld.Clone()
	defer func() {
		retainedOld.Release()
		ownerOld.Release()
	}()
	old.appendMessage(retainedOld, 10, 10)
	old.fromTimeTick = tsoutil.ComposeTSByTime(time.Now().Add(-time.Hour))
	assert.True(t, newWriteOnlyFlushPolicy(0, 0, time.Millisecond).ShouldFlush(old, start), "age threshold reached")
}

func TestPublicationWaitEndsAtCatalogCommit(t *testing.T) {
	meta := &streamingpb.SegmentAssignmentMeta{SegmentId: 101, State: streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_GROWING}
	s := newSegmentView(meta, 0, false, writeOnlyInsertBuffer{}, nil, runtimeConfig{})
	wait, err := s.PublicationWait(10)
	require.NoError(t, err)
	require.Nil(t, wait)
	s.closingTimeTick = 20
	wait, err = s.PublicationWait(10)
	require.NoError(t, err)
	require.NotNil(t, wait)
	// An earlier in-flight save can finish after the final commit response.
	stale := proto.CloneOf(s.durableMeta)
	s.finalCommitDone.Store(true)
	s.meta.State = streamingpb.SegmentAssignmentState_SEGMENT_ASSIGNMENT_STATE_TOMBSTONED
	s.meta.SealedAtDataVersion = &viewpb.DataVersion{StreamingVersion: 8}
	s.durableMeta = proto.CloneOf(s.meta)
	s.dirty = true
	s.MarkSnapshotPersisted(stale)
	select {
	case <-wait:
		t.Fatal("nonterminal save released the writer")
	default:
	}
	older, err := s.PublicationWait(7)
	require.NoError(t, err)
	require.Nil(t, older)
	s.MarkSnapshotPersisted(s.ConsumeDirtyAndGetSnapshot())
	<-wait
	wait, err = s.PublicationWait(10)
	require.NoError(t, err)
	require.Nil(t, wait)
}

func TestPublicationWaitPermanentFailure(t *testing.T) {
	for _, order := range []string{"reject before wait", "reject after wait"} {
		t.Run(order, func(t *testing.T) {
			s := newSegmentView(&streamingpb.SegmentAssignmentMeta{SegmentId: 101}, 0, false, writeOnlyInsertBuffer{}, nil, runtimeConfig{})
			s.closingTimeTick = 20
			var wait <-chan struct{}
			if order == "reject after wait" {
				var err error
				wait, err = s.PublicationWait(10)
				require.NoError(t, err)
				require.NotNil(t, wait)
			}
			rejected := retry.Unrecoverable(errors.New("final commit rejected"))
			s.markUnrecoverable(t.Context(), rejected)
			if wait != nil {
				select {
				case <-wait:
				default:
					t.Fatal("permanent failure did not wake the waiter")
				}
			}
			wait, err := s.PublicationWait(10)
			require.ErrorIs(t, err, rejected)
			require.Nil(t, wait)
		})
	}
}

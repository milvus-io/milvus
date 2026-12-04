package splitseed

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walsummary"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/mocks/mock_kv"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

func TestLocalSeedRequiresCoverageAdoptionAndMatchingFence(t *testing.T) {
	ctx := t.Context()
	store := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	summary := walsummary.NewManager(walsummary.ManagerConfig{})
	id := walimplstest.NewTestMessageID(21)
	h := &message.InsertMessageHeader{CollectionId: 1, Partitions: []*message.PartitionSegmentAssignment{{PartitionId: 9, Rows: 2}}}
	result := &messagespb.IdempotentInsertResult{RowOffsets: []uint32{1, 4}, Ids: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{100, 101}}}}}
	message.SetInsertHeaderIdempotentInsertResult(h, result)
	insert := message.NewInsertMessageBuilderV1().WithVChannel("s").WithHeader(h).WithBody(&msgpb.InsertRequest{CollectionID: 1, PartitionID: 9, NumRows: 2}).WithIdempotencyKey("client").MustBuildMutable().WithTimeTick(21).WithLastConfirmed(id).IntoImmutableMessage(id)
	summary.ObserveMessage(ctx, insert)
	require.Error(t, Export(ctx, store, summary, 1, 2, "s", 25, time.Hour, nil))
	summary.InitLastAcked(25)
	require.NoError(t, Export(ctx, store, summary, 1, 2, "s", 25, time.Hour, nil))
	seed, err := Read(ctx, store, 1, 2)
	require.NoError(t, err)
	records := Records(seed)
	require.Len(t, records, 1)
	require.Equal(t, "client", records[0].IdempotencyKey)
	require.True(t, proto.Equal(result, records[0].InsertResult))
	// A successor keeps the parent's entries up to its physical expiry. The
	// allocator's logical component at that millisecond does not extend TTL.
	parent := &streamingpb.IdempotencySeedRef{TaskId: 2, ExpireTs: tsoutil.ComposeTS(1100, 90)}
	for _, tc := range []struct {
		id        int64
		fence     uint64
		inherited bool
	}{
		{4, tsoutil.ComposeTS(1099, 200), true}, {5, tsoutil.ComposeTS(1100, 1), false},
	} {
		summary.InitLastAcked(tc.fence)
		require.NoError(t, Export(ctx, store, summary, 1, tc.id, "a", tc.fence, time.Hour, parent))
		child, e := Read(ctx, store, 1, tc.id)
		require.NoError(t, e)
		require.Equal(t, tc.inherited, len(child.Entries) > 0)
	}

	require.NoError(t, Export(ctx, store, summary, 1, 3, "new", 25, time.Hour, nil))
	empty, err := Read(ctx, store, 1, 3)
	require.NoError(t, err)
	require.Equal(t, "new", empty.SourceVchannel)
	require.Empty(t, empty.Entries)
	kv := mock_kv.NewMockMetaKv(t)
	control := &messagespb.ActivateSplitMessageHeader{CollectionId: 1, SplitTaskId: 2, SourceVchannel: "s", TargetVchannels: []string{"a", "b"}}
	task := &datapb.ShardSplitTaskInfo{CollectionId: 1, TaskId: 2, SourceVchannel: "s", TargetVchannels: control.TargetVchannels, TargetDataviewVersion: &viewpb.DataVersion{}, FenceTimeTick: 25}
	key := metautil.ShardSplitTaskKey(1, 2)
	for _, tc := range []struct {
		state datapb.ShardSplitTaskState
		fence uint64
		ok    bool
	}{
		{datapb.ShardSplitTaskState_ShardSplitFencing, 25, false}, {datapb.ShardSplitTaskState_ShardSplitActivating, 27, false}, {datapb.ShardSplitTaskState_ShardSplitActivating, 25, true},
	} {
		task.State = tc.state
		task.FenceTimeTick = tc.fence
		bytes, e := proto.Marshal(task)
		require.NoError(t, e)
		kv.EXPECT().Load(ctx, key).Return(string(bytes), nil).Once()
		got, e := ForActivation(ctx, kv, store, control, "a")
		if tc.ok {
			require.NoError(t, e)
			require.True(t, proto.Equal(seed, got))
		} else {
			require.Error(t, e)
		}
	}
	require.NoError(t, store.Write(ctx, Key(store.RootPath(), 1, 2), []byte("corrupt")))
	_, err = Read(ctx, store, 1, 2)
	require.Error(t, err)
}

func TestActivationBackoffRequiresPendingLocalAdoption(t *testing.T) {
	ctx := t.Context()
	h := &messagespb.ActivateSplitMessageHeader{CollectionId: 1, SplitTaskId: 2, SourceVchannel: "s", TargetVchannels: []string{"a", "b"}}
	store := mock_kv.NewMockMetaKv(t)
	key := metautil.ShardSplitTaskKey(1, 2)
	load := func() *status.StreamingError {
		_, err := ForActivation(ctx, store, nil, h, "a")
		require.Error(t, err)
		return status.AsStreamingError(err)
	}
	store.EXPECT().Load(ctx, key).Return("", merr.WrapErrIoKeyNotFound(key)).Once()
	require.True(t, load().IsSplitAdoptionPending())
	for _, tc := range []struct {
		state             datapb.ShardSplitTaskState
		source            string
		dropping, pending bool
	}{
		{datapb.ShardSplitTaskState_ShardSplitPrewarming, "s", false, true},
		{datapb.ShardSplitTaskState_ShardSplitFencing, "s", false, true},
		{datapb.ShardSplitTaskState_ShardSplitFencing, "wrong", false, false},
		{datapb.ShardSplitTaskState_ShardSplitFencing, "s", true, false},
		{datapb.ShardSplitTaskState_ShardSplitAborted, "s", false, false},
		{datapb.ShardSplitTaskState_ShardSplitActivating, "s", false, false},
	} {
		task := &datapb.ShardSplitTaskInfo{CollectionId: 1, TaskId: 2, SourceVchannel: tc.source, TargetVchannels: h.TargetVchannels, State: tc.state, CollectionDropping: tc.dropping}
		value, err := proto.Marshal(task)
		require.NoError(t, err)
		store.EXPECT().Load(ctx, key).Return(string(value), nil).Once()
		errStatus := load()
		require.Equal(t, tc.pending, errStatus.IsSplitAdoptionPending())
		require.Equal(t, tc.dropping || tc.state == datapb.ShardSplitTaskState_ShardSplitAborted, errStatus.IsUnrecoverable())
	}
}

func TestActivationRejectsUnreadableEvidence(t *testing.T) {
	ctx := t.Context()
	kv := mock_kv.NewMockMetaKv(t)
	key := metautil.ShardSplitTaskKey(1, 2)
	h := &messagespb.ActivateSplitMessageHeader{CollectionId: 1, SplitTaskId: 2, SourceVchannel: "s", TargetVchannels: []string{"a", "b"}}
	kv.EXPECT().Load(ctx, key).Return("", context.DeadlineExceeded).Once()
	_, err := AdoptionFence(ctx, kv, h, "p_vcchan")
	require.ErrorIs(t, err, context.DeadlineExceeded)
	kv.EXPECT().Load(ctx, key).Return("\xff", nil).Once()
	_, err = AdoptionFence(ctx, kv, h, "s")
	require.Error(t, err)
	task := &datapb.ShardSplitTaskInfo{CollectionId: 1, TaskId: 2, SourceVchannel: "s", TargetVchannels: h.TargetVchannels, FenceTimeTick: 42, State: datapb.ShardSplitTaskState_ShardSplitActivating, TargetDataviewVersion: &viewpb.DataVersion{}}
	raw, err := proto.Marshal(task)
	require.NoError(t, err)
	kv.EXPECT().Load(ctx, key).Return(string(raw), nil).Twice()
	_, err = AdoptionFence(ctx, kv, h, "foreign")
	require.Error(t, err)
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	_, err = ForActivation(ctx, kv, cm, h, "a")
	require.Error(t, err)
}

package splitseed

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walsummary"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

func TestLocalSeedRequiresCoverageAndSwitch(t *testing.T) {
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

	// Before the source exports its seed, ForActivation returns a retriable error.
	control := &messagespb.SwitchShardSplitMessageHeader{CollectionId: 1, SplitTaskId: 2, SourceVchannel: "s", TargetVchannels: []string{"a", "b"}, SwitchTimeTick: 25}
	_, err := ForActivation(ctx, store, control, "a", false)
	require.Error(t, err)
	require.False(t, status.AsStreamingError(err).IsUnrecoverable())

	require.NoError(t, Export(ctx, store, summary, 1, 2, "s", 25, time.Hour, nil))
	seed, err := Read(ctx, store, 1, 2)
	require.NoError(t, err)
	require.EqualValues(t, 25, seed.SwitchTimeTick)
	records := Records(seed)
	require.Len(t, records, 1)
	require.Equal(t, "client", records[0].IdempotencyKey)
	require.True(t, proto.Equal(result, records[0].InsertResult))

	got, err := ForActivation(ctx, store, control, "a", false)
	require.NoError(t, err)
	require.True(t, proto.Equal(seed, got))

	// Primary rejects header switch tick preceding local seed, accepts redelivery >= local seed;
	// CDC secondary always uses local seed switch tick.
	earlier := proto.Clone(control).(*messagespb.SwitchShardSplitMessageHeader)
	earlier.SwitchTimeTick = 20
	_, err = ForActivation(ctx, store, earlier, "a", false)
	require.Error(t, err)
	gotReplicated, err := ForActivation(ctx, store, earlier, "a", true)
	require.NoError(t, err)
	require.EqualValues(t, 25, gotReplicated.SwitchTimeTick)
	later := proto.Clone(control).(*messagespb.SwitchShardSplitMessageHeader)
	later.SwitchTimeTick = 99
	gotRedelivered, err := ForActivation(ctx, store, later, "a", false)
	require.NoError(t, err)
	require.EqualValues(t, 25, gotRedelivered.SwitchTimeTick)

	// A mismatched source vchannel is rejected.
	wrongSource := proto.Clone(control).(*messagespb.SwitchShardSplitMessageHeader)
	wrongSource.SourceVchannel = "other"
	_, err = ForActivation(ctx, store, wrongSource, "a", false)
	require.Error(t, err)

	// A successor keeps the parent's entries up to its physical expiry. The
	// allocator's logical component at that millisecond does not extend TTL.
	parent := &streamingpb.IdempotencySeedRef{TaskId: 2, ExpireTs: tsoutil.ComposeTS(1100, 90)}
	for _, tc := range []struct {
		id        int64
		switchTs  uint64
		inherited bool
	}{
		{4, tsoutil.ComposeTS(1099, 200), true}, {5, tsoutil.ComposeTS(1100, 1), false},
	} {
		summary.InitLastAcked(tc.switchTs)
		require.NoError(t, Export(ctx, store, summary, 1, tc.id, "a", tc.switchTs, time.Hour, parent))
		child, e := Read(ctx, store, 1, tc.id)
		require.NoError(t, e)
		require.Equal(t, tc.inherited, len(child.Entries) > 0)
	}

	require.NoError(t, Export(ctx, store, summary, 1, 3, "new", 25, time.Hour, nil))
	empty, err := Read(ctx, store, 1, 3)
	require.NoError(t, err)
	require.Equal(t, "new", empty.SourceVchannel)
	require.Empty(t, empty.Entries)

	require.NoError(t, store.Write(ctx, Key(store.RootPath(), 1, 2), []byte("corrupt")))
	_, err = Read(ctx, store, 1, 2)
	require.Error(t, err)
}

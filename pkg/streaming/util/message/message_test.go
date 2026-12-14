package message

import (
	"context"
	"sort"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/mocks/github.com/milvus-io/milvus-proto/go-api/v3/mock_hook"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
)

func TestMessageType(t *testing.T) {
	s := MessageType(messagespb.MessageType_Unknown).marshal()
	assert.Equal(t, "0", s)
	typ := unmarshalMessageType("0")
	assert.Equal(t, MessageType(messagespb.MessageType_Unknown), typ)
	assert.False(t, MessageType(messagespb.MessageType_Unknown).Valid())

	typ = unmarshalMessageType("882s9")
	assert.Equal(t, MessageType(messagespb.MessageType_Unknown), typ)

	s = MessageTypeTimeTick.marshal()
	typ = unmarshalMessageType(s)
	assert.Equal(t, MessageTypeTimeTick, typ)
	assert.True(t, MessageTypeTimeTick.Valid())

	assert.True(t, MessageTypeTimeTick.IsSystem())
	assert.True(t, MessageTypeRecoveryBarrier.IsSystem())
	assert.True(t, MessageTypeTxn.IsSystem())
	assert.True(t, MessageTypeBeginTxn.IsSystem())
	assert.True(t, MessageTypeCommitTxn.IsSystem())
	assert.True(t, MessageTypeRollbackTxn.IsSystem())
	assert.False(t, MessageTypeImport.IsSystem())
	assert.False(t, MessageTypeInsert.IsSystem())
	assert.False(t, MessageTypeDelete.IsSystem())
	assert.False(t, MessageTypeCreateSegment.IsSystem())
	assert.False(t, MessageTypeFlush.IsSystem())
	assert.False(t, MessageTypeManualFlush.IsSystem())
	assert.False(t, MessageTypeCreateCollection.IsSystem())
	assert.False(t, MessageTypeDropCollection.IsSystem())
	assert.False(t, MessageTypeCreatePartition.IsSystem())
	assert.False(t, MessageTypeDropPartition.IsSystem())

	assert.True(t, MessageTypeTimeTick.IsSelfControlled())
	assert.True(t, MessageTypeRecoveryBarrier.IsSelfControlled())
	assert.False(t, MessageTypeTxn.IsSelfControlled())
	assert.False(t, MessageTypeBeginTxn.IsSelfControlled())
	assert.False(t, MessageTypeCommitTxn.IsSelfControlled())
	assert.False(t, MessageTypeRollbackTxn.IsSelfControlled())
	assert.False(t, MessageTypeImport.IsSelfControlled())
	assert.False(t, MessageTypeInsert.IsSelfControlled())
	assert.False(t, MessageTypeDelete.IsSelfControlled())
	assert.True(t, MessageTypeCreateSegment.IsSelfControlled())
	assert.True(t, MessageTypeFlush.IsSelfControlled())
	assert.False(t, MessageTypeManualFlush.IsSelfControlled())
	assert.False(t, MessageTypeCreateCollection.IsSelfControlled())
	assert.False(t, MessageTypeDropCollection.IsSelfControlled())
	assert.False(t, MessageTypeCreatePartition.IsSelfControlled())
	assert.False(t, MessageTypeDropPartition.IsSelfControlled())

	assert.True(t, MessageTypeInsert.IsDMLMessageType())
	assert.True(t, MessageTypeDelete.IsDMLMessageType())
	assert.False(t, MessageTypeBeginTxn.IsDMLMessageType())
	assert.False(t, MessageTypeCommitTxn.IsDMLMessageType())
	assert.False(t, MessageTypeRollbackTxn.IsDMLMessageType())
	assert.False(t, MessageTypeTimeTick.IsDMLMessageType())
	assert.Equal(t, mlog.InfoLevel, MessageTypeRecoveryBarrier.LogLevel())
}

func TestMessageUnreplicableProperty(t *testing.T) {
	insertMsg := NewInsertMessageBuilderV1().
		WithHeader(&InsertMessageHeader{}).
		WithBody(&msgpb.InsertRequest{ShardName: "v1"}).
		WithVChannel("v1").
		MustBuildMutable()
	assert.False(t, insertMsg.IsUnreplicable())

	createCollectionMsg := NewCreateCollectionMessageBuilderV1().
		WithHeader(&CreateCollectionMessageHeader{}).
		WithBody(&msgpb.CreateCollectionRequest{}).
		WithBroadcast([]string{"v1"}).
		MustBuildBroadcast()
	assert.False(t, createCollectionMsg.IsUnreplicable())

	assert.False(t, NewCreateSnapshotMessageBuilderV2().
		WithHeader(&CreateSnapshotMessageHeader{}).
		WithBody(&CreateSnapshotMessageBody{}).
		WithBroadcast([]string{"v1"}).
		MustBuildBroadcast().
		IsUnreplicable())
	assert.True(t, NewCreateSnapshotMessageBuilderV2().
		WithHeader(&CreateSnapshotMessageHeader{}).
		WithBody(&CreateSnapshotMessageBody{}).
		WithBroadcast([]string{"v1"}).
		WithUnreplicable().
		MustBuildBroadcast().
		IsUnreplicable())
	assert.True(t, NewDropSnapshotMessageBuilderV2().
		WithHeader(&DropSnapshotMessageHeader{}).
		WithBody(&DropSnapshotMessageBody{}).
		WithBroadcast([]string{"v1"}).
		WithUnreplicable().
		MustBuildBroadcast().
		IsUnreplicable())
	assert.True(t, NewRestoreSnapshotMessageBuilderV2().
		WithHeader(&RestoreSnapshotMessageHeader{}).
		WithBody(&RestoreSnapshotMessageBody{}).
		WithBroadcast([]string{"v1"}).
		WithUnreplicable().
		MustBuildBroadcast().
		IsUnreplicable())
	assert.True(t, NewBatchUpdateManifestMessageBuilderV2().
		WithHeader(&BatchUpdateManifestMessageHeader{}).
		WithBody(&BatchUpdateManifestMessageBody{}).
		WithBroadcast([]string{"v1"}).
		WithUnreplicable().
		MustBuildBroadcast().
		IsUnreplicable())
	assert.True(t, NewRefreshExternalCollectionMessageBuilderV2().
		WithHeader(&RefreshExternalCollectionMessageHeader{}).
		WithBody(&RefreshExternalCollectionMessageBody{}).
		WithBroadcast([]string{"v1"}).
		WithUnreplicable().
		MustBuildBroadcast().
		IsUnreplicable())

	legacySnapshotMsg := NewMutableMessageBeforeAppend(nil, map[string]string{
		messageTypeKey: MessageTypeCreateSnapshot.marshal(),
	})
	assert.False(t, legacySnapshotMsg.IsUnreplicable())
}

func TestVersion(t *testing.T) {
	v := newMessageVersionFromString("")
	assert.Equal(t, VersionOld, v)
	assert.Panics(t, func() {
		newMessageVersionFromString("s1")
	})
	v = newMessageVersionFromString("1")
	assert.Equal(t, VersionV1, v)

	assert.True(t, VersionV1.GT(VersionOld))
	assert.True(t, VersionV2.GT(VersionV1))
	assert.True(t, VersionV1.EQ(VersionV1))
	assert.True(t, VersionV2.EQ(VersionV2))
	assert.True(t, VersionOld.EQ(VersionOld))
}

func TestBroadcast(t *testing.T) {
	msg, err := NewCreateCollectionMessageBuilderV1().
		WithHeader(&CreateCollectionMessageHeader{}).
		WithBody(&msgpb.CreateCollectionRequest{}).
		WithBroadcast([]string{"v1", "v2"}, OptBuildBroadcastAckSyncUp()).
		BuildBroadcast()
	assert.NoError(t, err)
	assert.NotNil(t, msg)
	msg.OverwriteBroadcastHeader(1, NewSharedDBNameResourceKey("1"), NewExclusiveCollectionNameResourceKey("1", "2"))
	msgs := msg.SplitIntoMutableMessage()
	assert.NotNil(t, msgs)
	assert.Len(t, msgs, 2)
	assert.Equal(t, *msgs[1].BroadcastHeader(), *msgs[0].BroadcastHeader())
	assert.Equal(t, uint64(1), msgs[1].BroadcastHeader().BroadcastID)
	assert.Len(t, msgs[0].BroadcastHeader().ResourceKeys, 2)
	assert.ElementsMatch(t, []string{"v1", "v2"}, []string{msgs[0].VChannel(), msgs[1].VChannel()})
	assert.Equal(t, BroadcastAckModeSyncUp, msgs[0].BroadcastHeader().AckMode)
	assert.Equal(t, BroadcastAckModeSyncUp, msgs[1].BroadcastHeader().AckMode)

	MustAsBroadcastCreateCollectionMessageV1(msg)
}

func TestCiper(t *testing.T) {
	// Not broadcast.
	builder := NewInsertMessageBuilderV1().
		WithHeader(&InsertMessageHeader{}).
		WithBody(&msgpb.InsertRequest{
			ShardName: "123123",
		}).
		WithVChannel("v1").
		WithCipher(&CipherConfig{
			EzID: 1,
		})
	assert.Panics(t, func() {
		builder.BuildMutable()
	})
	c := mock_hook.NewMockCipher(t)
	e := mock_hook.NewMockEncryptor(t)
	e.EXPECT().Encrypt(mock.Anything).RunAndReturn(func(b []byte) ([]byte, error) {
		return []byte("123" + string(b)), nil
	})
	d := mock_hook.NewMockDecryptor(t)
	d.EXPECT().Decrypt(mock.Anything).RunAndReturn(func(b []byte) ([]byte, error) {
		return b[3:], nil
	})
	c.EXPECT().GetEncryptor(mock.Anything, mock.Anything).Return(e, []byte("123"), nil)
	c.EXPECT().GetDecryptor(mock.Anything, mock.Anything, mock.Anything).Return(d, nil)
	resetCipher(t)
	RegisterCipher(c)

	msg, _ := builder.WithCipher(&CipherConfig{
		EzID: 1,
	}).BuildMutable()

	msg2, err := AsMutableInsertMessageV1(msg)
	assert.NoError(t, err)
	body, err := msg2.Body(context.Background())
	assert.NoError(t, err)
	assert.Equal(t, body.ShardName, "123123")
	assert.Equal(t, 42, msg2.EstimateSize())

	msg2.OverwriteBody(&msgpb.InsertRequest{
		ShardName: "overwritten",
	})
	body, err = msg2.Body(context.Background())
	assert.NoError(t, err)
	assert.Equal(t, body.ShardName, "overwritten")
}

// TestCheckIfMessageFromStreaming tests CheckIfMessageFromStreaming function.
func TestCheckIfMessageFromStreaming(t *testing.T) {
	assert.False(t, CheckIfMessageFromStreaming(nil))
	assert.False(t, CheckIfMessageFromStreaming(map[string]string{}))
	assert.True(t, CheckIfMessageFromStreaming(map[string]string{
		messageVersion: "1",
	}))
}

func TestReplicateHeader(t *testing.T) {
}

func TestWithWALTermIdempotent(t *testing.T) {
	msg := NewMutableMessageBeforeAppend([]byte("payload"), map[string]string{})
	// Setting WAL term twice should not panic (was a panic before the fix).
	msg.WithWALTerm(1)
	assert.NotPanics(t, func() {
		msg.WithWALTerm(2)
	})
}

func TestBroadcastControlChannelOnly(t *testing.T) {
	// WithControlChannelBroadcast builds a header with no vchannel.
	// The broadcaster adds the control channel later.
	msg, err := NewCreateDatabaseMessageBuilderV2().
		WithHeader(&CreateDatabaseMessageHeader{}).
		WithBody(&CreateDatabaseMessageBody{}).
		WithControlChannelBroadcast(OptBuildBroadcastAckSyncUp()).
		BuildBroadcast()
	assert.NoError(t, err)
	assert.Empty(t, msg.BroadcastHeader().VChannels)
	assert.Equal(t, BroadcastAckModeSyncUp, msg.BroadcastHeader().AckMode)

	// A message that skipped the broadcaster must not be split.
	msg.WithBroadcastID(1)
	assert.Panics(t, func() { msg.SplitIntoMutableMessage() })

	// A builder that chose neither WithBroadcast nor WithControlChannelBroadcast is not a broadcast builder.
	assert.Panics(t, func() {
		NewCreateDatabaseMessageBuilderV2().
			WithHeader(&CreateDatabaseMessageHeader{}).
			WithBody(&CreateDatabaseMessageBody{}).
			MustBuildBroadcast()
	})

	// Data vchannels are required when WithBroadcast is used.
	assert.Panics(t, func() {
		NewCreateDatabaseMessageBuilderV2().
			WithHeader(&CreateDatabaseMessageHeader{}).
			WithBody(&CreateDatabaseMessageBody{}).
			WithBroadcast(nil)
	})

	// A single-vchannel builder is not a broadcast builder.
	assert.Panics(t, func() {
		NewCreateDatabaseMessageBuilderV2().
			WithHeader(&CreateDatabaseMessageHeader{}).
			WithBody(&CreateDatabaseMessageBody{}).
			WithVChannel("v1").
			MustBuildBroadcast()
	})
}

func TestWithBroadcastControlChannel(t *testing.T) {
	build := func(vchannels []string) BroadcastMutableMessage {
		b := NewCreateCollectionMessageBuilderV1().
			WithHeader(&CreateCollectionMessageHeader{}).
			WithBody(&msgpb.CreateCollectionRequest{})
		if len(vchannels) > 0 {
			b.WithBroadcast(vchannels, OptBuildBroadcastAckSyncUp())
		} else {
			b.WithControlChannelBroadcast(OptBuildBroadcastAckSyncUp())
		}
		return b.MustBuildBroadcast()
	}
	const cchannel = "by-dev-rootcoord-dml_0_vcchan"

	// Missing: appended at the end, the other header fields survive.
	msg := WithBroadcastControlChannel(build([]string{"v1", "v2"}).OverwriteBroadcastHeader(7, NewExclusiveClusterResourceKey()), cchannel)
	assert.Equal(t, []string{"v1", "v2", cchannel}, sortedExceptLast(msg.BroadcastHeader().VChannels))
	assert.Equal(t, uint64(7), msg.BroadcastHeader().BroadcastID)
	assert.Equal(t, BroadcastAckModeSyncUp, msg.BroadcastHeader().AckMode)
	assert.Len(t, msg.BroadcastHeader().ResourceKeys, 1)
	assert.Len(t, msg.SplitIntoMutableMessage(), 3)

	// Present: no duplicate.
	msg = WithBroadcastControlChannel(build([]string{"v1", cchannel}), cchannel)
	assert.ElementsMatch(t, []string{"v1", cchannel}, msg.BroadcastHeader().VChannels)

	// Control channel only: the control channel is the only vchannel.
	msg = WithBroadcastControlChannel(build(nil), cchannel)
	assert.Equal(t, []string{cchannel}, msg.BroadcastHeader().VChannels)
}

// sortedExceptLast sorts all but the last element. WithBroadcast deduplicates through a set,
// so the order of the caller's vchannels is not stable. The control channel must be last.
func sortedExceptLast(in []string) []string {
	out := append([]string{}, in...)
	sort.Strings(out[:len(out)-1])
	return out
}

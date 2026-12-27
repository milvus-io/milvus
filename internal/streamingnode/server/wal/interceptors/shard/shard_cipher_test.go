package shard

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.uber.org/atomic"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks/streamingnode/server/wal/interceptors/shard/mock_shards"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/shard/shards"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func testEncryptedSchema(ezID string) *schemapb.CollectionSchema {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		},
	}
	if ezID != "" {
		schema.Properties = []*commonpb.KeyValuePair{
			{Key: common.EncryptionEzIDKey, Value: ezID},
		}
	}
	return schema
}

func testInsertV2Msg(t *testing.T, collID int64, ezCfg *message.CipherConfig) message.MutableMessage {
	t.Helper()
	b := message.NewInsertMessageBuilderV2().
		WithVChannel("p1_1v0").
		WithHeader(&message.InsertMessageHeaderV2{
			CollectionId: collID,
			Partitions:   []*message.PartitionSegmentAssignment{{PartitionId: 10, Rows: 1}},
		}).
		WithBody(&message.InsertMessageBody{
			Rows: &messagespb.InsertRows{
				PrimaryKeys: &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1}}}},
				RowIdsEncoding: &messagespb.InsertRows_RowIds{
					RowIds: &schemapb.LongArray{Data: []int64{1}},
				},
			},
		})
	if ezCfg != nil {
		b.WithCipherExpected(ezCfg)
	}
	msg, err := b.BuildMutable()
	require.NoError(t, err)
	return msg.WithTimeTick(100).WithLastConfirmedUseMessageID()
}

func testDeleteV1Msg(t *testing.T, collID int64, ezCfg *message.CipherConfig) message.MutableMessage {
	t.Helper()
	b := message.NewDeleteMessageBuilderV1().
		WithVChannel("p1_1v0").
		WithHeader(&message.DeleteMessageHeader{CollectionId: collID, Rows: 2}).
		WithBody(&msgpb.DeleteRequest{CollectionID: collID, NumRows: 2})
	if ezCfg != nil {
		b.WithCipherExpected(ezCfg)
	}
	msg, err := b.BuildMutable()
	require.NoError(t, err)
	return msg.WithTimeTick(100).WithLastConfirmedUseMessageID()
}

func TestShardInterceptorResolveCipherEzIDValidation(t *testing.T) {
	paramtable.Init()
	item := &paramtable.Get().FunctionCfg.EnableWriteBeforeMaterialization
	old := item.SwapTempValue("false")
	defer item.SwapTempValue(old)

	const collID = int64(101)
	const ezID = int64(77)

	t.Run("mismatched _ce ezID vs collection schema rejected before RecordDelete", func(t *testing.T) {
		sm := mock_shards.NewMockShardManager(t)
		sm.EXPECT().CheckIfCollectionExists(collID).Return(nil).Once()
		sm.EXPECT().GetCollectionSchemaSnapshot(collID).Return(testEncryptedSchema("88")).Once()

		impl := &shardInterceptor{shardManager: sm}
		impl.initOpTable()

		_, err := impl.DoAppend(t.Context(), testDeleteV1Msg(t, collID, &message.CipherConfig{EzID: 77, CollectionID: collID}), func(context.Context, message.MutableMessage) (message.MessageID, error) {
			t.Fatal("appendOp must not be called on ezID mismatch")
			return nil, nil
		})
		require.Error(t, err)
		require.True(t, status.AsStreamingError(err).IsUnrecoverable())
	})

	t.Run("legacy insert v1 rejects malformed _ce or _ch+_ce and forwards valid ezID", func(t *testing.T) {
		sm := mock_shards.NewMockShardManager(t)
		sm.EXPECT().CheckIfCollectionSchemaVersionMatch(mock.Anything).Return(int32(0), nil).Times(3)
		sm.EXPECT().GetCollectionSchemaSnapshot(collID).Return(testEncryptedSchema("77")).Once()
		sm.EXPECT().AssignSegment(mock.Anything).Return(&shards.AssignSegmentResult{SegmentID: 777, Acknowledge: atomic.NewInt32(1)}, nil).Once()

		impl := &shardInterceptor{shardManager: sm}
		impl.initOpTable()

		// Malformed _ce on legacy insert V1.
		legacyBadCE := message.NewInsertMessageBuilderV1().
			WithVChannel("p1_1v0").
			WithHeader(&message.InsertMessageHeader{CollectionId: collID, Partitions: []*message.PartitionSegmentAssignment{{PartitionId: 10, Rows: 1}}}).
			WithBody(&msgpb.InsertRequest{CollectionID: collID, NumRows: 1}).
			MustBuildMutable().
			WithTimeTick(100).WithLastConfirmedUseMessageID()
		legacyBadCE.Properties().ToRawMap()["_ce"] = "not-a-number"

		_, err := impl.DoAppend(t.Context(), legacyBadCE, func(context.Context, message.MutableMessage) (message.MessageID, error) {
			t.Fatal("appendOp must not be called on malformed _ce")
			return nil, nil
		})
		require.Error(t, err)
		require.True(t, status.AsStreamingError(err).IsUnrecoverable())
		require.Contains(t, status.AsStreamingError(err).Cause, "not-a-number")

		// Both _ch and _ce present simultaneously.
		legacyBoth := message.NewInsertMessageBuilderV1().
			WithVChannel("p1_1v0").
			WithHeader(&message.InsertMessageHeader{CollectionId: collID, Partitions: []*message.PartitionSegmentAssignment{{PartitionId: 10, Rows: 1}}}).
			WithBody(&msgpb.InsertRequest{CollectionID: collID, NumRows: 1}).
			MustBuildMutable().
			WithTimeTick(100).WithLastConfirmedUseMessageID()
		ch, encErr := message.EncodeProto(&messagespb.CipherHeader{EzId: ezID, SafeKey: []byte("k")})
		require.NoError(t, encErr)
		legacyBoth.Properties().ToRawMap()["_ch"] = ch
		legacyBoth.Properties().ToRawMap()["_ce"] = "77"

		_, err = impl.DoAppend(t.Context(), legacyBoth, func(context.Context, message.MutableMessage) (message.MessageID, error) {
			t.Fatal("appendOp must not be called when both _ch and _ce are set")
			return nil, nil
		})
		require.Error(t, err)
		require.True(t, status.AsStreamingError(err).IsUnrecoverable())

		// Valid _ce on legacy insert V1 attaches only ezID to ctx (no encryptor/key passed).
		legacyOK, buildErr := message.NewInsertMessageBuilderV1().
			WithVChannel("p1_1v0").
			WithHeader(&message.InsertMessageHeader{CollectionId: collID, Partitions: []*message.PartitionSegmentAssignment{{PartitionId: 10, Rows: 1}}}).
			WithBody(&msgpb.InsertRequest{CollectionID: collID, NumRows: 1}).
			WithCipherExpected(&message.CipherConfig{EzID: ezID, CollectionID: collID}).
			BuildMutable()
		require.NoError(t, buildErr)
		legacyOK = legacyOK.WithTimeTick(100).WithLastConfirmedUseMessageID()

		var seenTarget utility.WALCipherTarget
		var seenOK bool
		_, err = impl.DoAppend(t.Context(), legacyOK, func(ctx context.Context, _ message.MutableMessage) (message.MessageID, error) {
			seenTarget, seenOK = utility.GetWALCipherTarget(ctx)
			return walimplstest.NewTestMessageID(5), nil
		})
		require.NoError(t, err)
		require.True(t, seenOK)
		require.Equal(t, utility.WALCipherTarget{EzID: ezID, CollectionID: collID}, seenTarget)
	})
}

func TestShardInterceptorResolveCipherEzIDSuccessAndCDCSecondary(t *testing.T) {
	paramtable.Init()
	item := &paramtable.Get().FunctionCfg.EnableWriteBeforeMaterialization
	old := item.SwapTempValue("false")
	defer item.SwapTempValue(old)

	const collID = int64(202)
	const ezID = int64(55)

	t.Run("insert v2 with _ce attaches {ezID, collectionID} target to ctx without touching cipher plugin", func(t *testing.T) {
		sm := mock_shards.NewMockShardManager(t)
		sm.EXPECT().CheckIfCollectionSchemaVersionMatch(mock.Anything).Return(int32(0), nil).Once()
		sm.EXPECT().GetCollectionSchemaSnapshot(collID).Return(testEncryptedSchema("55")).Once()
		sm.EXPECT().AssignSegments(mock.Anything).Return([]*shards.AssignSegmentResult{{SegmentID: 500, Acknowledge: atomic.NewInt32(1)}}, nil).Once()

		impl := &shardInterceptor{shardManager: sm}
		impl.initOpTable()

		var seenTarget utility.WALCipherTarget
		var seenOK bool
		msg := testInsertV2Msg(t, collID, &message.CipherConfig{EzID: ezID, CollectionID: collID})
		_, err := impl.DoAppend(t.Context(), msg, func(ctx context.Context, m message.MutableMessage) (message.MessageID, error) {
			seenTarget, seenOK = utility.GetWALCipherTarget(ctx)
			require.True(t, message.HasCipherExpected(m))
			require.False(t, message.HasCipherHeader(m))
			return walimplstest.NewTestMessageID(1), nil
		})
		require.NoError(t, err)
		require.True(t, seenOK)
		require.Equal(t, utility.WALCipherTarget{EzID: ezID, CollectionID: collID}, seenTarget)
	})

	t.Run("CDC secondary plaintext message resolves local schema cipher.ezID when cluster encryption enabled", func(t *testing.T) {
		patch := mockey.Mock(hookutil.IsClusterEncryptionEnabled).Return(true).Build()
		defer patch.UnPatch()

		sm := mock_shards.NewMockShardManager(t)
		sm.EXPECT().CheckIfCollectionExists(collID).Return(nil).Once()
		sm.EXPECT().GetCollectionSchemaSnapshot(collID).Return(testEncryptedSchema("55")).Once()
		sm.EXPECT().RecordDelete("p1_1v0", uint64(100), uint64(2), mock.Anything).Once()

		impl := &shardInterceptor{shardManager: sm}
		impl.initOpTable()

		// Plaintext message from Primary WAB via CDC: no _ce, no _ch, carries ReplicateHeader.
		msg := testDeleteV1Msg(t, collID, nil).WithReplicateHeader(&message.ReplicateHeader{
			ClusterID:              "primary",
			MessageID:              walimplstest.NewTestMessageID(1),
			LastConfirmedMessageID: walimplstest.NewTestMessageID(1),
			TimeTick:               100,
			VChannel:               "p1_1v0",
		})
		var seenTarget utility.WALCipherTarget
		var seenOK bool
		_, err := impl.DoAppend(t.Context(), msg, func(ctx context.Context, _ message.MutableMessage) (message.MessageID, error) {
			seenTarget, seenOK = utility.GetWALCipherTarget(ctx)
			return walimplstest.NewTestMessageID(2), nil
		})
		require.NoError(t, err)
		require.True(t, seenOK)
		require.Equal(t, utility.WALCipherTarget{EzID: ezID, CollectionID: collID}, seenTarget)
	})

	t.Run("schema cipher.ezID without cluster encryption skips fallback when _ce absent but keeps _ce fail-closed", func(t *testing.T) {
		patch := mockey.Mock(hookutil.IsClusterEncryptionEnabled).Return(false).Build()
		defer patch.UnPatch()

		sm := mock_shards.NewMockShardManager(t)
		sm.EXPECT().CheckIfCollectionExists(collID).Return(nil).Times(2)
		sm.EXPECT().GetCollectionSchemaSnapshot(collID).Return(testEncryptedSchema("55")).Once()
		sm.EXPECT().RecordDelete("p1_1v0", uint64(100), uint64(2), mock.Anything).Times(2)

		impl := &shardInterceptor{shardManager: sm}
		impl.initOpTable()

		// Historical cipher.ezID on an unencrypted cluster without _ce: must NOT attach WALCipherTarget.
		var seenOK bool
		_, err := impl.DoAppend(t.Context(), testDeleteV1Msg(t, collID, nil), func(ctx context.Context, _ message.MutableMessage) (message.MessageID, error) {
			_, seenOK = utility.GetWALCipherTarget(ctx)
			return walimplstest.NewTestMessageID(10), nil
		})
		require.NoError(t, err)
		require.False(t, seenOK, "must not attach WALCipherTarget when cluster encryption is disabled and _ce is absent")

		// Explicit _ce on an unencrypted cluster: MUST still attach WALCipherTarget so wal_adaptor fails closed.
		var seenTarget utility.WALCipherTarget
		_, err = impl.DoAppend(t.Context(), testDeleteV1Msg(t, collID, &message.CipherConfig{EzID: ezID, CollectionID: collID}), func(ctx context.Context, _ message.MutableMessage) (message.MessageID, error) {
			seenTarget, seenOK = utility.GetWALCipherTarget(ctx)
			return walimplstest.NewTestMessageID(11), nil
		})
		require.NoError(t, err)
		require.True(t, seenOK, "explicit _ce must stay fail-closed even when cluster encryption is disabled")
		require.Equal(t, utility.WALCipherTarget{EzID: ezID, CollectionID: collID}, seenTarget)
	})

	t.Run("legacy _ch message bypasses WAL-boundary target without double encryption", func(t *testing.T) {
		sm := mock_shards.NewMockShardManager(t)
		sm.EXPECT().CheckIfCollectionExists(collID).Return(nil).Once()
		sm.EXPECT().RecordDelete("p1_1v0", uint64(100), uint64(2), mock.Anything).Once()

		impl := &shardInterceptor{shardManager: sm}
		impl.initOpTable()

		msg := testDeleteV1Msg(t, collID, nil)
		ch, err := message.EncodeProto(&messagespb.CipherHeader{EzId: ezID, SafeKey: []byte("old")})
		require.NoError(t, err)
		msg.Properties().ToRawMap()["_ch"] = ch

		var seenOK bool
		_, err = impl.DoAppend(t.Context(), msg, func(ctx context.Context, _ message.MutableMessage) (message.MessageID, error) {
			_, seenOK = utility.GetWALCipherTarget(ctx)
			return walimplstest.NewTestMessageID(3), nil
		})
		require.NoError(t, err)
		require.False(t, seenOK)
	})
}

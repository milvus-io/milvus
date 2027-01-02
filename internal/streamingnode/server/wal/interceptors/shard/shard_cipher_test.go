package shard

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	uberatomic "go.uber.org/atomic"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/hook"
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
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

var shardTestCipherDelegate = &struct{ hook.Cipher }{}

func useShardTestCipher(t *testing.T, c hook.Cipher) {
	t.Helper()
	shardTestCipherDelegate.Cipher = c
	message.RegisterCipher(shardTestCipherDelegate)
	t.Cleanup(func() { shardTestCipherDelegate.Cipher = nil })
}

type shardTestAESBox struct{ key []byte }

func (b shardTestAESBox) Encrypt(plain []byte) ([]byte, error) {
	block, err := aes.NewCipher(b.key)
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	nonce := make([]byte, gcm.NonceSize())
	return gcm.Seal(nonce, nonce, plain, nil), nil
}

func (b shardTestAESBox) Decrypt(ciphertext []byte) ([]byte, error) {
	block, err := aes.NewCipher(b.key)
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	ns := gcm.NonceSize()
	return gcm.Open(nil, ciphertext[:ns], ciphertext[ns:], nil)
}

type shardTestCipher struct {
	box              shardTestAESBox
	mu               sync.RWMutex
	getEncryptorErr  error
	getEncryptorCnt  atomic.Int64
	getDecryptorCnt  atomic.Int64
	lastEzID         atomic.Int64
	lastCollectionID atomic.Int64
}

func (c *shardTestCipher) Init(map[string]string) error { return nil }

func (c *shardTestCipher) GetEncryptor(ezID, collectionID int64) (hook.Encryptor, []byte, error) {
	c.getEncryptorCnt.Add(1)
	c.lastEzID.Store(ezID)
	c.lastCollectionID.Store(collectionID)
	c.mu.RLock()
	err := c.getEncryptorErr
	c.mu.RUnlock()
	if err != nil {
		return nil, nil, err
	}
	return c.box, []byte("sk"), nil
}

func (c *shardTestCipher) GetDecryptor(int64, int64, []byte) (hook.Decryptor, error) {
	c.getDecryptorCnt.Add(1)
	return c.box, nil
}

func (c *shardTestCipher) GetUnsafeKey(int64, int64) []byte { return c.box.key }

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

func testInsertV1Msg(t *testing.T, collID int64) message.MutableMessage {
	t.Helper()
	msg, err := message.NewInsertMessageBuilderV1().
		WithVChannel("p1_1v0").
		WithHeader(&message.InsertMessageHeader{
			CollectionId: collID,
			Partitions:   []*message.PartitionSegmentAssignment{{PartitionId: 10, Rows: 1}},
		}).
		WithBody(&msgpb.InsertRequest{CollectionID: collID, NumRows: 1}).
		BuildMutable()
	require.NoError(t, err)
	return msg.WithTimeTick(100).WithLastConfirmedUseMessageID()
}

func testInsertV2Msg(t *testing.T, collID int64) message.MutableMessage {
	t.Helper()
	msg, err := message.NewInsertMessageBuilderV2().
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
		}).
		BuildMutable()
	require.NoError(t, err)
	return msg.WithTimeTick(100).WithLastConfirmedUseMessageID()
}

func testUpsertV2Msg(t *testing.T, collID int64) message.MutableMessage {
	t.Helper()
	pkIDs := &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1}}}}
	msg, err := message.NewUpsertMessageBuilderV2().
		WithVChannel("p1_1v0").
		WithHeader(&message.UpsertMessageHeader{
			CollectionId: collID,
			Partitions:   []*message.PartitionSegmentAssignment{{PartitionId: 10, Rows: 1}},
			DeleteRows:   1,
		}).
		WithBody(&message.UpsertMessageBody{
			Rows: &messagespb.InsertRows{
				PrimaryKeys:    pkIDs,
				RowIdsEncoding: &messagespb.InsertRows_RowIds{RowIds: &schemapb.LongArray{Data: []int64{1}}},
			},
			DeleteEffects: []*messagespb.UpsertDeleteEffect{
				{
					KeySource: &messagespb.UpsertDeleteEffect_PrimaryKeys{PrimaryKeys: pkIDs},
					Scope:     &messagespb.UpsertDeleteEffect_AllPartitions{AllPartitions: &messagespb.UpsertAllPartitions{}},
				},
			},
		}).
		BuildMutable()
	require.NoError(t, err)
	return msg.WithTimeTick(100).WithLastConfirmedUseMessageID()
}

func testDeleteV1Msg(t *testing.T, collID int64) message.MutableMessage {
	t.Helper()
	msg, err := message.NewDeleteMessageBuilderV1().
		WithVChannel("p1_1v0").
		WithHeader(&message.DeleteMessageHeader{CollectionId: collID, Rows: 2}).
		WithBody(&msgpb.DeleteRequest{CollectionID: collID, NumRows: 2, Timestamps: []uint64{10, 20}}).
		BuildMutable()
	require.NoError(t, err)
	return msg.WithTimeTick(100).WithLastConfirmedUseMessageID()
}

func TestShardInterceptorPrepareWALCipherR1AndR2(t *testing.T) {
	paramtable.Init()
	item := &paramtable.Get().FunctionCfg.EnableWriteBeforeMaterialization
	old := item.SwapTempValue("false")
	defer item.SwapTempValue(old)

	const collID = int64(202)
	const ezID = int64(55)

	t.Run("R1: encrypted schema without cluster encryption enabled still encrypts and fails closed if cipher unavailable", func(t *testing.T) {
		patch := mockey.Mock(hookutil.IsClusterEncryptionEnabled).Return(false).Build()
		defer patch.UnPatch()

		// Cipher unavailable (both-nodes-drifted / CDC secondary without plugin): must fail closed
		// BEFORE any AssignSegment/AssignSegments/RecordDelete call.
		useShardTestCipher(t, &shardTestCipher{getEncryptorErr: merr.WrapErrServiceInternalMsg("cipher plugin not loaded")})

		smFail := mock_shards.NewMockShardManager(t)
		smFail.EXPECT().CheckIfCollectionSchemaVersionMatch(mock.Anything).Return(int32(0), nil).Times(3)
		smFail.EXPECT().CheckIfCollectionExists(collID).Return(nil).Once()
		smFail.EXPECT().GetCollectionSchemaSnapshot(collID).Return(testEncryptedSchema("55")).Times(4)
		// Deliberately NO AssignSegment / AssignSegments / RecordDelete expectations:
		// any accounting call before encryption failure fails the test immediately.

		implFail := &shardInterceptor{shardManager: smFail}
		implFail.initOpTable()

		for _, tc := range []struct {
			name string
			msg  message.MutableMessage
		}{
			{"legacy_insert_v1", testInsertV1Msg(t, collID)},
			{"insert_v2", testInsertV2Msg(t, collID)},
			{"upsert_v2", testUpsertV2Msg(t, collID)},
			{"cdc_secondary_delete_v1", testDeleteV1Msg(t, collID).WithReplicateHeader(&message.ReplicateHeader{
				ClusterID:              "primary",
				MessageID:              walimplstest.NewTestMessageID(1),
				LastConfirmedMessageID: walimplstest.NewTestMessageID(1),
				TimeTick:               100,
				VChannel:               "p1_1v0",
			})},
		} {
			_, err := implFail.DoAppend(t.Context(), tc.msg, func(context.Context, message.MutableMessage) (message.MessageID, error) {
				t.Fatalf("%s: appendOp must not be called when encryption fails", tc.name)
				return nil, nil
			})
			require.Error(t, err, tc.name)
			require.True(t, status.AsStreamingError(err).IsUnrecoverable(), tc.name)
			require.False(t, merr.IsRetryableErr(err), tc.name)
		}

		// With healthy cipher plugin (even when IsClusterEncryptionEnabled() == false),
		// encrypts body pre-accounting, keeps outMsg plaintext, and attaches PreEncryptedWALBody.
		tc := &shardTestCipher{box: shardTestAESBox{key: bytes.Repeat([]byte{0x22}, 32)}}
		useShardTestCipher(t, tc)

		smOK := mock_shards.NewMockShardManager(t)
		smOK.EXPECT().CheckIfCollectionSchemaVersionMatch(mock.Anything).Return(int32(0), nil).Once()
		smOK.EXPECT().GetCollectionSchemaSnapshot(collID).Return(testEncryptedSchema("55")).Once()
		smOK.EXPECT().AssignSegments(mock.Anything).Return([]*shards.AssignSegmentResult{{SegmentID: 500, Acknowledge: uberatomic.NewInt32(1)}}, nil).Once()

		implOK := &shardInterceptor{shardManager: smOK}
		implOK.initOpTable()

		var seenDecision utility.WALCipherDecision
		var seenOK bool
		msg := testInsertV2Msg(t, collID)
		_, err := implOK.DoAppend(t.Context(), msg, func(ctx context.Context, m message.MutableMessage) (message.MessageID, error) {
			seenDecision, seenOK = utility.GetWALCipherDecision(ctx)
			require.False(t, message.HasCipherHeader(m), "outMsg must remain plaintext through shard and downstream interceptors")
			// Downstream interceptors (e.g. partialupdate) can read body without decrypting.
			_, bodyErr := message.MustAsMutableInsertMessageV2(m).Body(ctx)
			require.NoError(t, bodyErr)
			require.Zero(t, tc.getDecryptorCnt.Load())
			// Assembling the final frame after OverwriteHeader (segment assignment) succeeds.
			outbound, asmErr := message.AssembleEncryptedWALMessage(m, seenDecision.Encrypted)
			require.NoError(t, asmErr)
			require.True(t, message.HasCipherHeader(outbound))
			require.EqualValues(t, 500, message.MustAsMutableInsertMessageV2(outbound).Header().GetPartitions()[0].GetSegmentAssignment().GetSegmentId())
			return walimplstest.NewTestMessageID(1), nil
		})
		require.NoError(t, err)
		require.True(t, seenOK)
		require.NotNil(t, seenDecision.Encrypted)
		require.EqualValues(t, 1, tc.getEncryptorCnt.Load())
		require.EqualValues(t, ezID, tc.lastEzID.Load())
		require.EqualValues(t, collID, tc.lastCollectionID.Load())
	})

	t.Run("R1: invalid cipher.ezID <= 0 in schema fails closed before accounting", func(t *testing.T) {
		for _, badEz := range []string{"0", "-5", "not-a-number"} {
			sm := mock_shards.NewMockShardManager(t)
			sm.EXPECT().CheckIfCollectionExists(collID).Return(nil).Once()
			sm.EXPECT().GetCollectionSchemaSnapshot(collID).Return(testEncryptedSchema(badEz)).Once()

			impl := &shardInterceptor{shardManager: sm}
			impl.initOpTable()

			_, err := impl.DoAppend(t.Context(), testDeleteV1Msg(t, collID), func(context.Context, message.MutableMessage) (message.MessageID, error) {
				t.Fatalf("bad ezID %q: appendOp must not be called", badEz)
				return nil, nil
			})
			require.Error(t, err, badEz)
			require.True(t, status.AsStreamingError(err).IsUnrecoverable(), badEz)
		}
	})

	t.Run("R2: nil collection schema fails closed on Delete and LegacyInsert before accounting", func(t *testing.T) {
		sm := mock_shards.NewMockShardManager(t)
		sm.EXPECT().CheckIfCollectionExists(collID).Return(nil).Once()
		sm.EXPECT().CheckIfCollectionSchemaVersionMatch(mock.Anything).Return(int32(0), nil).Once()
		sm.EXPECT().GetCollectionSchemaSnapshot(collID).Return(nil).Times(2)

		impl := &shardInterceptor{shardManager: sm}
		impl.initOpTable()

		_, err := impl.DoAppend(t.Context(), testDeleteV1Msg(t, collID), func(context.Context, message.MutableMessage) (message.MessageID, error) {
			t.Fatal("appendOp must not be called when Delete schema is nil")
			return nil, nil
		})
		require.Error(t, err)
		require.True(t, status.AsStreamingError(err).IsUnrecoverable())

		_, err = impl.DoAppend(t.Context(), testInsertV1Msg(t, collID), func(context.Context, message.MutableMessage) (message.MessageID, error) {
			t.Fatal("appendOp must not be called when LegacyInsert schema is nil")
			return nil, nil
		})
		require.Error(t, err)
		require.True(t, status.AsStreamingError(err).IsUnrecoverable())
	})

	t.Run("plaintext schema attaches verified plaintext decision without touching cipher", func(t *testing.T) {
		tc := &shardTestCipher{box: shardTestAESBox{key: bytes.Repeat([]byte{0x11}, 32)}}
		useShardTestCipher(t, tc)

		sm := mock_shards.NewMockShardManager(t)
		sm.EXPECT().CheckIfCollectionExists(collID).Return(nil).Once()
		sm.EXPECT().GetCollectionSchemaSnapshot(collID).Return(testEncryptedSchema("")).Once()
		sm.EXPECT().RecordDelete("p1_1v0", uint64(100), uint64(2), mock.Anything).Once()

		impl := &shardInterceptor{shardManager: sm}
		impl.initOpTable()

		var seenDecision utility.WALCipherDecision
		var seenOK bool
		_, err := impl.DoAppend(t.Context(), testDeleteV1Msg(t, collID), func(ctx context.Context, _ message.MutableMessage) (message.MessageID, error) {
			seenDecision, seenOK = utility.GetWALCipherDecision(ctx)
			return walimplstest.NewTestMessageID(2), nil
		})
		require.NoError(t, err)
		require.True(t, seenOK)
		require.Nil(t, seenDecision.Encrypted)
		require.Zero(t, tc.getEncryptorCnt.Load())
	})

	t.Run("legacy or CDC _ch message passes through without re-encrypting or schema lookup", func(t *testing.T) {
		tc := &shardTestCipher{box: shardTestAESBox{key: bytes.Repeat([]byte{0x11}, 32)}}
		useShardTestCipher(t, tc)

		sm := mock_shards.NewMockShardManager(t)
		sm.EXPECT().CheckIfCollectionExists(collID).Return(nil).Once()
		sm.EXPECT().RecordDelete("p1_1v0", uint64(100), uint64(2), mock.Anything).Once()

		impl := &shardInterceptor{shardManager: sm}
		impl.initOpTable()

		msg := testDeleteV1Msg(t, collID)
		ch, err := message.EncodeProto(&messagespb.CipherHeader{EzId: ezID, SafeKey: []byte("old")})
		require.NoError(t, err)
		msg.Properties().ToRawMap()["_ch"] = ch

		var seenOK bool
		_, err = impl.DoAppend(t.Context(), msg, func(ctx context.Context, _ message.MutableMessage) (message.MessageID, error) {
			_, seenOK = utility.GetWALCipherDecision(ctx)
			return walimplstest.NewTestMessageID(3), nil
		})
		require.NoError(t, err)
		require.False(t, seenOK)
		require.Zero(t, tc.getEncryptorCnt.Load())
	})
}

func TestShardInterceptorPrepareWALCipherErrorClassification(t *testing.T) {
	paramtable.Init()
	item := &paramtable.Get().FunctionCfg.EnableWriteBeforeMaterialization
	old := item.SwapTempValue("false")
	defer item.SwapTempValue(old)

	const collID = int64(303)

	t.Run("ctx canceled during encryption returns OnShutdownError instead of raw ctx.Err", func(t *testing.T) {
		useShardTestCipher(t, &shardTestCipher{getEncryptorErr: errors.New("kms call aborted")})

		sm := mock_shards.NewMockShardManager(t)
		sm.EXPECT().CheckIfCollectionExists(collID).Return(nil).Once()
		sm.EXPECT().GetCollectionSchemaSnapshot(collID).Return(testEncryptedSchema("77")).Once()

		impl := &shardInterceptor{shardManager: sm}
		impl.initOpTable()

		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		_, err := impl.DoAppend(ctx, testDeleteV1Msg(t, collID), func(context.Context, message.MutableMessage) (message.MessageID, error) {
			t.Fatal("appendOp must not be called on shutdown encryption failure")
			return nil, nil
		})
		require.Error(t, err)
		sErr := status.AsStreamingError(err)
		require.NotNil(t, sErr)
		require.True(t, sErr.IsOnShutdown(), "expected OnShutdownError, got %v", err)
		require.NotErrorIs(t, err, context.Canceled, "must wrap as OnShutdownError, not raw ctx.Err()")
	})

	t.Run("ErrKmsKeyInvalid, transient ErrServiceUnavailable, and permanent errors classify cleanly", func(t *testing.T) {
		for _, tc := range []struct {
			name                     string
			pluginErr                error
			expectKmsCode            bool
			expectUnavailableRejCode bool
		}{
			{
				name:                     "ErrKmsKeyInvalid joined with ErrServiceUnavailable",
				pluginErr:                errors.Join(merr.ErrServiceUnavailable, errors.Wrap(message.ErrKmsKeyInvalid, "revoked")),
				expectKmsCode:            true,
				expectUnavailableRejCode: false,
			},
			{
				name:                     "transient ErrServiceUnavailable",
				pluginErr:                merr.ErrServiceUnavailable,
				expectKmsCode:            false,
				expectUnavailableRejCode: true,
			},
			{
				name:                     "permanent plugin error",
				pluginErr:                errors.New("corrupt cipher payload"),
				expectKmsCode:            false,
				expectUnavailableRejCode: false,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				useShardTestCipher(t, &shardTestCipher{getEncryptorErr: tc.pluginErr})

				sm := mock_shards.NewMockShardManager(t)
				sm.EXPECT().CheckIfCollectionExists(collID).Return(nil).Once()
				sm.EXPECT().GetCollectionSchemaSnapshot(collID).Return(testEncryptedSchema("77")).Once()

				impl := &shardInterceptor{shardManager: sm}
				impl.initOpTable()

				_, err := impl.DoAppend(t.Context(), testDeleteV1Msg(t, collID), func(context.Context, message.MutableMessage) (message.MessageID, error) {
					t.Fatal("appendOp must not be called")
					return nil, nil
				})
				require.Error(t, err)
				sErr := status.AsStreamingError(err)
				require.True(t, sErr.IsUnrecoverable())
				require.Equal(t, tc.expectUnavailableRejCode, sErr.IsUnavailableRejection())
				require.Equal(t, tc.expectKmsCode, message.IsKmsKeyInvalidError(err))
				require.False(t, merr.IsRetryableErr(err), "must not leak retriable merr directly")
				require.False(t, merr.Status(err).GetRetriable(), "raw streaming error must not carry retriable merr")
			})
		}
	})

	t.Run("Delete body encrypted cleanly and round-trips through AssembleEncryptedWALMessage", func(t *testing.T) {
		box := shardTestAESBox{key: bytes.Repeat([]byte{0x44}, 32)}
		tc := &shardTestCipher{box: box}
		useShardTestCipher(t, tc)

		sm := mock_shards.NewMockShardManager(t)
		sm.EXPECT().CheckIfCollectionExists(collID).Return(nil).Once()
		sm.EXPECT().GetCollectionSchemaSnapshot(collID).Return(testEncryptedSchema("77")).Once()
		sm.EXPECT().RecordDelete("p1_1v0", uint64(100), uint64(2), mock.Anything).Once()

		impl := &shardInterceptor{shardManager: sm}
		impl.initOpTable()

		msg := testDeleteV1Msg(t, collID)
		origBody := message.MustAsMutableDeleteMessageV1(msg).MustBody()
		_, err := impl.DoAppend(t.Context(), msg, func(ctx context.Context, m message.MutableMessage) (message.MessageID, error) {
			decision, ok := utility.GetWALCipherDecision(ctx)
			require.True(t, ok)
			require.NotNil(t, decision.Encrypted)
			outbound, asmErr := message.AssembleEncryptedWALMessage(m, decision.Encrypted)
			require.NoError(t, asmErr)
			imm := outbound.IntoImmutableMessage(walimplstest.NewTestMessageID(9))
			gotBody, decErr := message.MustAsImmutableDeleteMessageV1(imm).Body(ctx)
			require.NoError(t, decErr)
			require.True(t, proto.Equal(origBody, gotBody))
			return walimplstest.NewTestMessageID(9), nil
		})
		require.NoError(t, err)
	})
}

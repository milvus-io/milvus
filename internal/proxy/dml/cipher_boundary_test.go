package dml

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mq/msgstream"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestRepackMessagesEmitCipherExpectedAtProxy(t *testing.T) {
	for _, typ := range []message.MessageType{message.MessageTypeInsert, message.MessageTypeUpsert} {
		t.Run(typ.String(), func(t *testing.T) {
			source, result := newIdempotentRepackInsertMsg(4)
			cache := NewMockCache(t)
			cache.EXPECT().GetPartitionID(mock.Anything, "db", "coll", source.PartitionName).Return(int64(300), nil)

			cipherCfg := &message.CipherConfig{
				EzID:         88,
				CollectionID: source.GetCollectionID(),
			}
			var (
				msgs []message.MutableMessage
				err  error
			)
			switch typ {
			case message.MessageTypeInsert:
				msgs, err = repackInsertMessages(t.Context(), cache, []string{"p_100v0"}, source, result.IDs, nil, upsertPackingSchema(), 0, cipherCfg, "")
			case message.MessageTypeUpsert:
				msgs, err = repackUpsertMessages(t.Context(), cache, []string{"p_100v0"}, source, result.IDs, nil, upsertPackingSchema(), 0, cipherCfg, nil, "", nil, 0)
			}
			require.NoError(t, err)
			require.Len(t, msgs, 1)
			require.True(t, message.HasCipherExpected(msgs[0]), "Proxy must emit _ce for WAL-boundary encryption")
			require.False(t, message.HasCipherHeader(msgs[0]), "Proxy must not emit _ch")
			ezID, ok, err := message.CipherExpectedEzID(msgs[0])
			require.NoError(t, err)
			require.True(t, ok)
			require.EqualValues(t, 88, ezID)
		})
	}
}

func TestInsertTaskCipherClusterGate(t *testing.T) {
	for _, tc := range []struct {
		name           string
		clusterEnabled bool
		ezIDProp       string
		wantCE         bool
		wantEzID       int64
	}{
		{name: "cluster_enabled", clusterEnabled: true, ezIDProp: "99", wantCE: true, wantEzID: 99},
		{name: "cluster_disabled", clusterEnabled: false, ezIDProp: "99", wantCE: false},
		{name: "non_positive_ezid", clusterEnabled: true, ezIDProp: "0", wantCE: false},
		{name: "plain_collection", clusterEnabled: true, ezIDProp: "", wantCE: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clusterPatch := mockey.Mock(hookutil.IsClusterEncryptionEnabled).Return(tc.clusterEnabled).Build()
			defer clusterPatch.UnPatch()

			source, result := newIdempotentRepackInsertMsg(2)
			cache := NewMockCache(t)
			cache.EXPECT().GetPartitionID(mock.Anything, "db", "coll", source.PartitionName).Return(int64(300), nil)

			var captured []message.MutableMessage
			fakeWAL := newPartialUpdateCASTestWAL(t, 1)
			fakeWAL.appendHook = func(_ context.Context, msgs ...message.MutableMessage) streaming.AppendResponses {
				captured = msgs
				return streaming.AppendResponses{Responses: []streaming.AppendResponse{{AppendResult: &types.AppendResult{TimeTick: 10}}}}
			}
			oldWAL := streaming.WAL()
			streaming.SetWALForTest(fakeWAL)
			t.Cleanup(func() { streaming.SetWALForTest(oldWAL) })

			schema := upsertPackingSchema()
			if tc.ezIDProp != "" {
				schema.Properties = []*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: tc.ezIDProp}}
			}
			it := &InsertTask{
				baseTask:     baseTask{MetaCache: cache},
				ctx:          t.Context(),
				collectionID: source.GetCollectionID(),
				vChannels:    []string{"p_100v0"},
				insertMsg:    source,
				result:       result,
				schema:       schema,
			}
			require.NoError(t, it.Execute(t.Context()))
			require.True(t, merr.Ok(it.result.GetStatus()))
			require.Len(t, captured, 1)
			require.False(t, message.HasCipherHeader(captured[0]))
			if tc.wantCE {
				require.True(t, message.HasCipherExpected(captured[0]))
				ezID, ok, err := message.CipherExpectedEzID(captured[0])
				require.NoError(t, err)
				require.True(t, ok)
				require.EqualValues(t, tc.wantEzID, ezID)
			} else {
				require.False(t, message.HasCipherExpected(captured[0]))
			}
		})
	}
}

func TestDeleteTaskNilSchemaAndEncryptedSchema(t *testing.T) {
	mockRepack := mockey.Mock(repackDeleteMessages).Return([]*msgstream.DeleteMsg{{
		DeleteRequest: &msgpb.DeleteRequest{
			CollectionID: 100,
			ShardName:    "p_100v0",
			NumRows:      1,
		},
	}}, int64(1), nil).Build()
	defer mockRepack.UnPatch()

	var captured []message.MutableMessage
	fakeWAL := newPartialUpdateCASTestWAL(t, 1)
	fakeWAL.appendHook = func(_ context.Context, msgs ...message.MutableMessage) streaming.AppendResponses {
		captured = msgs
		return streaming.AppendResponses{Responses: []streaming.AppendResponse{{AppendResult: &types.AppendResult{TimeTick: 10}}}}
	}
	oldWAL := streaming.WAL()
	streaming.SetWALForTest(fakeWAL)
	t.Cleanup(func() { streaming.SetWALForTest(oldWAL) })

	// 1. dt.schema == nil must not panic even when cluster encryption is enabled.
	t.Run("nil_schema", func(t *testing.T) {
		clusterPatch := mockey.Mock(hookutil.IsClusterEncryptionEnabled).Return(true).Build()
		defer clusterPatch.UnPatch()

		dtNil := &DeleteTask{
			req:          &milvuspb.DeleteRequest{Expr: "id == 1"},
			collectionID: 100,
			vChannels:    []string{"p_100v0"},
		}
		require.NoError(t, dtNil.Execute(t.Context()))
		require.Len(t, captured, 1)
		require.False(t, message.HasCipherExpected(captured[0]))
		require.False(t, message.HasCipherHeader(captured[0]))
	})

	// 2. Encrypted schema emits _ce when cluster encryption is enabled.
	t.Run("cluster_enabled", func(t *testing.T) {
		clusterPatch := mockey.Mock(hookutil.IsClusterEncryptionEnabled).Return(true).Build()
		defer clusterPatch.UnPatch()

		dtEnc := &DeleteTask{
			req:          &milvuspb.DeleteRequest{Expr: "id == 1"},
			collectionID: 100,
			vChannels:    []string{"p_100v0"},
			schema: &schemaInfo{
				CollectionSchema: &schemapb.CollectionSchema{
					Properties: []*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: "99"}},
				},
			},
		}
		require.NoError(t, dtEnc.Execute(t.Context()))
		require.Len(t, captured, 1)
		require.True(t, message.HasCipherExpected(captured[0]))
		require.False(t, message.HasCipherHeader(captured[0]))
		ezID, ok, err := message.CipherExpectedEzID(captured[0])
		require.NoError(t, err)
		require.True(t, ok)
		require.EqualValues(t, 99, ezID)
	})

	// 3. Historical cipher.ezID succeeds as plaintext without _ce when cluster encryption is disabled.
	t.Run("cluster_disabled", func(t *testing.T) {
		clusterPatch := mockey.Mock(hookutil.IsClusterEncryptionEnabled).Return(false).Build()
		defer clusterPatch.UnPatch()

		dtEnc := &DeleteTask{
			req:          &milvuspb.DeleteRequest{Expr: "id == 1"},
			collectionID: 100,
			vChannels:    []string{"p_100v0"},
			schema: &schemaInfo{
				CollectionSchema: &schemapb.CollectionSchema{
					Properties: []*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: "99"}},
				},
			},
		}
		require.NoError(t, dtEnc.Execute(t.Context()))
		require.Len(t, captured, 1)
		require.False(t, message.HasCipherExpected(captured[0]))
		require.False(t, message.HasCipherHeader(captured[0]))
	})

	// 4. Non-positive cipher.ezID does not emit _ce.
	t.Run("non_positive_ezid", func(t *testing.T) {
		clusterPatch := mockey.Mock(hookutil.IsClusterEncryptionEnabled).Return(true).Build()
		defer clusterPatch.UnPatch()

		dtZero := &DeleteTask{
			req:          &milvuspb.DeleteRequest{Expr: "id == 1"},
			collectionID: 100,
			vChannels:    []string{"p_100v0"},
			schema: &schemaInfo{
				CollectionSchema: &schemapb.CollectionSchema{
					Properties: []*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: "0"}},
				},
			},
		}
		require.NoError(t, dtZero.Execute(t.Context()))
		require.Len(t, captured, 1)
		require.False(t, message.HasCipherExpected(captured[0]))
		require.False(t, message.HasCipherHeader(captured[0]))
	})
}

func TestPrepareIdempotencyKeyCipherClusterGate(t *testing.T) {
	paramtable.Init()

	t.Run("cluster_enabled_rejects_encrypted", func(t *testing.T) {
		clusterPatch := mockey.Mock(hookutil.IsClusterEncryptionEnabled).Return(true).Build()
		defer clusterPatch.UnPatch()

		it := &InsertTask{collectionID: 100, idempotencyKey: "idem-key"}
		err := it.prepareIdempotencyKey([]*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: "99"}})
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.Contains(t, err.Error(), "idempotent write is not supported for an encrypted collection")
	})

	t.Run("cluster_disabled_allows_historical_ezid", func(t *testing.T) {
		clusterPatch := mockey.Mock(hookutil.IsClusterEncryptionEnabled).Return(false).Build()
		defer clusterPatch.UnPatch()

		it := &InsertTask{collectionID: 100, idempotencyKey: "idem-key"}
		err := it.prepareIdempotencyKey([]*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: "99"}})
		require.NoError(t, err)
		require.True(t, it.idempotencyEnabled)
	})

	t.Run("cluster_enabled_allows_non_positive_ezid", func(t *testing.T) {
		clusterPatch := mockey.Mock(hookutil.IsClusterEncryptionEnabled).Return(true).Build()
		defer clusterPatch.UnPatch()

		it := &InsertTask{collectionID: 100, idempotencyKey: "idem-key"}
		err := it.prepareIdempotencyKey([]*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: "0"}})
		require.NoError(t, err)
		require.True(t, it.idempotencyEnabled)
	})
}

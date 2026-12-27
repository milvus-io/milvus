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
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mq/msgstream"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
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

	// 1. dt.schema == nil must not panic.
	dtNil := &DeleteTask{
		req:          &milvuspb.DeleteRequest{Expr: "id == 1"},
		collectionID: 100,
		vChannels:    []string{"p_100v0"},
	}
	require.NoError(t, dtNil.Execute(t.Context()))
	require.Len(t, captured, 1)
	require.False(t, message.HasCipherExpected(captured[0]))
	require.False(t, message.HasCipherHeader(captured[0]))

	// 2. Encrypted schema emits _ce without touching Proxy KMS cipher plugin.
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
}

func TestPrepareIdempotencyKeyRejectsEncryptedWithoutProxyPlugin(t *testing.T) {
	// Even without Proxy's cipher plugin loaded, encrypted collections must
	// still reject idempotent writes based on collection cipher.ezID.
	it := &InsertTask{collectionID: 100, idempotencyKey: "idem-key"}
	err := it.prepareIdempotencyKey([]*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: "99"}})
	require.Error(t, err)
	require.Contains(t, err.Error(), "idempotent write is not supported for an encrypted collection")
}

package dml

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/hook"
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
)

func TestProxyDMLPacksPlaintextWithoutCipherPlugin(t *testing.T) {
	initPatch := mockey.Mock(hookutil.InitOnceCipher).To(func() {
		t.Fatal("Proxy DML must not call InitOnceCipher")
	}).Build()
	defer initPatch.UnPatch()
	getCipherPatch := mockey.Mock(hookutil.GetCipher).To(func() hook.Cipher {
		t.Fatal("Proxy DML must not call GetCipher")
		return nil
	}).Build()
	defer getCipherPatch.UnPatch()

	t.Run("insert_encrypted_schema", func(t *testing.T) {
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
		schema.Properties = []*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: "99"}}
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
	})

	t.Run("delete_nil_and_encrypted_schema", func(t *testing.T) {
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

		for _, schema := range []*schemaInfo{
			nil,
			{
				CollectionSchema: &schemapb.CollectionSchema{
					Properties: []*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: "99"}},
				},
			},
		} {
			dt := &DeleteTask{
				req:          &milvuspb.DeleteRequest{Expr: "id == 1"},
				collectionID: 100,
				vChannels:    []string{"p_100v0"},
				schema:       schema,
			}
			require.NoError(t, dt.Execute(t.Context()))
			require.Len(t, captured, 1)
			require.False(t, message.HasCipherHeader(captured[0]))
		}
	})
}

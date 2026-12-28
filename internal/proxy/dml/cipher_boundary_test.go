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
	"github.com/milvus-io/milvus/internal/proxy/metacache"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mq/msgstream"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestProxyDMLPacksPlaintextWithoutCipherPlugin(t *testing.T) {
	paramtable.Init()
	initPatch := mockey.Mock(hookutil.InitOnceCipher).To(func() {
		t.Fatal("Proxy DML must not call InitOnceCipher")
	}).Build()
	defer initPatch.UnPatch()
	getCipherPatch := mockey.Mock(hookutil.GetCipher).To(func() hook.Cipher {
		t.Fatal("Proxy DML must not call GetCipher")
		return nil
	}).Build()
	defer getCipherPatch.UnPatch()
	enabledPatch := mockey.Mock(hookutil.IsClusterEncryptionEnabled).To(func() bool {
		t.Fatal("Proxy DML must not call IsClusterEncryptionEnabled")
		return false
	}).Build()
	defer enabledPatch.UnPatch()

	t.Run("insert_encrypted_and_plaintext_schema", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			ezID string
			want *message.CipherConfig
		}{
			{name: "cmek", ezID: "99", want: &message.CipherConfig{EzID: 99, CollectionID: 100}},
			{name: "plaintext", ezID: "", want: nil},
		} {
			t.Run(tc.name, func(t *testing.T) {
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
				if tc.ezID != "" {
					schema.Properties = []*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: tc.ezID}}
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
				require.Equal(t, tc.want, message.FallbackCipherConfig(captured[0]))
				require.NotContains(t, captured[0].IntoMessageProto().GetProperties(), "_ch")
			})
		}
	})

	t.Run("upsert_encrypted_and_plaintext_schema", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			ezID string
			want *message.CipherConfig
		}{
			{name: "cmek", ezID: "99", want: &message.CipherConfig{EzID: 99, CollectionID: 100}},
			{name: "plaintext", ezID: "", want: nil},
		} {
			t.Run(tc.name, func(t *testing.T) {
				source, result := newIdempotentRepackInsertMsg(2)
				cache := NewMockCache(t)
				cache.EXPECT().GetPartitionID(mock.Anything, "db", "coll", source.PartitionName).Return(int64(300), nil)

				schema := upsertPackingSchema()
				if tc.ezID != "" {
					schema.Properties = []*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: tc.ezID}}
				}
				deletion := &msgpb.DeleteRequest{
					DbName:         "db",
					CollectionName: "coll",
					CollectionID:   source.GetCollectionID(),
					PartitionID:    300,
					PartitionName:  source.PartitionName,
					PrimaryKeys:    result.GetIDs(),
				}
				msgs, err := repackUpsertMessages(t.Context(), cache, []string{"p_100v0"}, source, result.GetIDs(), nil, schema, 1, nil, "", deletion, 10)
				require.NoError(t, err)
				require.Len(t, msgs, 1)
				require.False(t, message.HasCipherHeader(msgs[0]))
				require.Equal(t, tc.want, message.FallbackCipherConfig(msgs[0]))
				require.NotContains(t, msgs[0].IntoMessageProto().GetProperties(), "_ch")
			})
		}
	})

	t.Run("delete_nil_plaintext_and_encrypted_schema", func(t *testing.T) {
		mockRepack := mockey.Mock(packDeleteMessages).Return([]*msgstream.DeleteMsg{{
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

		for _, tc := range []struct {
			name   string
			schema *schemaInfo
			want   *message.CipherConfig
		}{
			{name: "nil_schema", schema: nil, want: nil},
			{name: "plaintext", schema: &schemaInfo{CollectionSchema: &schemapb.CollectionSchema{}}, want: nil},
			{
				name: "cmek",
				schema: &schemaInfo{
					CollectionSchema: &schemapb.CollectionSchema{
						Properties: []*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: "99"}},
					},
				},
				want: &message.CipherConfig{EzID: 99, CollectionID: 100},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				dt := &DeleteTask{
					req:          &milvuspb.DeleteRequest{Expr: "id == 1"},
					collectionID: 100,
					vChannels:    []string{"p_100v0"},
					schema:       tc.schema,
				}
				require.NoError(t, dt.Execute(t.Context()))
				require.Len(t, captured, 1)
				require.False(t, message.HasCipherHeader(captured[0]))
				require.Equal(t, tc.want, message.FallbackCipherConfig(captured[0]))
				require.NotContains(t, captured[0].IntoMessageProto().GetProperties(), "_ch")
			})
		}
	})

	t.Run("update_encrypted_and_plaintext_schema", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			ezID string
			want *message.CipherConfig
		}{
			{name: "cmek", ezID: "99", want: &message.CipherConfig{EzID: 99, CollectionID: 10}},
			{name: "plaintext", ezID: "", want: nil},
		} {
			t.Run(tc.name, func(t *testing.T) {
				rawSchema := updateTestSchema(&schemapb.FieldSchema{FieldID: 101, Name: "age", DataType: schemapb.DataType_Int32})
				if tc.ezID != "" {
					rawSchema.Properties = []*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: tc.ezID}}
				}
				schema := mustNewSchemaInfo(rawSchema)
				info := &metacache.CollectionInfo{CollID: 10, Schema: schema, VChannels: []string{"p_10v0"}}
				p := mockey.Mock((*metacache.MetaCache).GetCollectionInfo).Return(info, nil).Build()
				defer p.UnPatch()
				q := mockey.Mock((*metacache.CollectionInfo).GetWriteSchema).Return(schema, nil).Build()
				defer q.UnPatch()

				req := &milvuspb.UpdateRequest{
					DbName:         "default",
					CollectionName: "people",
					PrimaryKeys:    &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1}}}},
					Assignments:    []*milvuspb.UpdateAssignment{{FieldName: "age", Literal: updateScalar(&schemapb.ValueField{Data: &schemapb.ValueField_IntData{IntData: 35}})}},
				}
				task := NewUpdateTask(t.Context(), newTestCache(), req)
				require.NoError(t, task.PreExecute(t.Context()))
				require.Len(t, task.msgs, 1)
				require.False(t, message.HasCipherHeader(task.msgs[0]))
				require.Equal(t, tc.want, message.FallbackCipherConfig(task.msgs[0]))
				require.NotContains(t, task.msgs[0].IntoMessageProto().GetProperties(), "_ch")
			})
		}
	})
}

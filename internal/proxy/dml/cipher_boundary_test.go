package dml

import (
	"context"
	"io"
	"sync"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/hook"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/mocks/streamingcoord/mock_client"
	"github.com/milvus-io/milvus/internal/mocks/streamingnode/client/mock_handler"
	"github.com/milvus-io/milvus/internal/proxy/metacache"
	streamingcoordclient "github.com/milvus-io/milvus/internal/streamingcoord/client"
	streamingnodehandler "github.com/milvus-io/milvus/internal/streamingnode/client/handler"
	handlerproducer "github.com/milvus-io/milvus/internal/streamingnode/client/handler/producer"
	kvfactory "github.com/milvus-io/milvus/internal/util/dependency/kv"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mocks/proto/mock_streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/mq/msgstream"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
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

func newFakeStreamingNodeProducerForProxyCipherTest(
	t *testing.T,
	pchannel string,
	walBoundaryCipher bool,
	serverErr *status.StreamingError,
) handlerproducer.Producer {
	t.Helper()
	c := mock_streamingpb.NewMockStreamingNodeHandlerServiceClient(t)
	cc := mock_streamingpb.NewMockStreamingNodeHandlerService_ProduceClient(t)
	recvCh := make(chan *streamingpb.ProduceResponse, 10)
	var closeOnce sync.Once
	cc.EXPECT().Recv().RunAndReturn(func() (*streamingpb.ProduceResponse, error) {
		resp, ok := <-recvCh
		if !ok {
			return nil, io.EOF
		}
		return resp, nil
	})
	cc.EXPECT().Send(mock.Anything).RunAndReturn(func(pr *streamingpb.ProduceRequest) error {
		prod := pr.GetProduce()
		if prod == nil {
			return nil
		}
		if serverErr != nil {
			recvCh <- &streamingpb.ProduceResponse{
				Response: &streamingpb.ProduceResponse_Produce{
					Produce: &streamingpb.ProduceMessageResponse{
						RequestId: prod.GetRequestId(),
						Response: &streamingpb.ProduceMessageResponse_Error{
							Error: serverErr.AsPBError(),
						},
					},
				},
			}
			return nil
		}
		recvCh <- &streamingpb.ProduceResponse{
			Response: &streamingpb.ProduceResponse_Produce{
				Produce: &streamingpb.ProduceMessageResponse{
					RequestId: prod.GetRequestId(),
					Response: &streamingpb.ProduceMessageResponse_Result{
						Result: &streamingpb.ProduceMessageResponseResult{
							Id:              walimplstest.NewTestMessageID(prod.GetRequestId()).IntoProto(),
							LastConfirmedId: walimplstest.NewTestMessageID(prod.GetRequestId()).IntoProto(),
							Timetick:        100,
						},
					},
				},
			},
		}
		return nil
	}).Maybe()
	c.EXPECT().Produce(mock.Anything, mock.Anything).Return(cc, nil)
	cc.EXPECT().CloseSend().RunAndReturn(func() error {
		closeOnce.Do(func() {
			recvCh <- &streamingpb.ProduceResponse{Response: &streamingpb.ProduceResponse_Close{}}
			close(recvCh)
		})
		return nil
	})
	recvCh <- &streamingpb.ProduceResponse{
		Response: &streamingpb.ProduceResponse_Create{
			Create: &streamingpb.CreateProducerResponse{
				WalName:           "test",
				WalBoundaryCipher: walBoundaryCipher,
			},
		},
	}
	p, err := handlerproducer.CreateProducer(context.Background(), &handlerproducer.ProducerOptions{
		Assignment: &types.PChannelInfoAssigned{
			Channel: types.PChannelInfo{Name: pchannel, Term: 1},
			Node:    types.StreamingNodeInfo{ServerID: 1, Address: "localhost"},
		},
	}, c)
	require.NoError(t, err)
	return p
}

// TestProxyInsertCipherErrorRetriabilityEndToEnd exercises the full Proxy Insert
// -> streaming.WAL() -> ResumableProducer -> producerImpl -> InsertTask status
// projection path for both WAL-boundary and legacy-fallback encryption errors.
func TestProxyInsertCipherErrorRetriabilityEndToEnd(t *testing.T) {
	paramtable.Init()

	paths := []struct {
		name              string
		walBoundaryCipher bool
	}{
		{name: "wal_boundary", walBoundaryCipher: true},
		{name: "legacy_fallback", walBoundaryCipher: false},
	}

	cases := []struct {
		name               string
		vChannels          []string
		failVChannel       string
		idempotencyEnabled bool
		kmsErr             error
		walBoundaryErr     *status.StreamingError
		wantRetriable      bool
		wantCodeErr        error
		wantKmsInvalid     bool
	}{
		{
			name:               "single_shard_transient_kms_service_unavailable_retriable",
			vChannels:          []string{"p0_100v0"},
			failVChannel:       "p0_100v0",
			idempotencyEnabled: false,
			kmsErr:             merr.WrapErrServiceUnavailable("kms throttled"),
			walBoundaryErr:     status.NewUnavailableRejection("transient cipher error when encrypting message at WAL boundary: kms throttled"),
			wantRetriable:      true,
			wantCodeErr:        merr.ErrServiceUnavailable,
		},
		{
			name:               "multi_shard_partial_commit_transient_kms_no_idempotency_outcome_unknown",
			vChannels:          []string{"p0_100v0", "p1_100v1"},
			failVChannel:       "p1_100v1",
			idempotencyEnabled: false,
			kmsErr:             merr.WrapErrServiceUnavailable("kms throttled"),
			walBoundaryErr:     status.NewUnavailableRejection("transient cipher error when encrypting message at WAL boundary: kms throttled"),
			wantRetriable:      false,
			wantCodeErr:        merr.ErrServiceWriteOutcomeUnknown,
		},
		{
			name:               "multi_shard_partial_commit_transient_kms_with_idempotency_retriable",
			vChannels:          []string{"p0_100v0", "p1_100v1"},
			failVChannel:       "p1_100v1",
			idempotencyEnabled: true,
			kmsErr:             merr.WrapErrServiceUnavailable("kms throttled"),
			walBoundaryErr:     status.NewUnavailableRejection("transient cipher error when encrypting message at WAL boundary: kms throttled"),
			wantRetriable:      true,
			wantCodeErr:        merr.ErrServiceUnavailable,
		},
		{
			name:               "single_shard_revoked_kms_key_invalid_non_retriable",
			vChannels:          []string{"p0_100v0"},
			failVChannel:       "p0_100v0",
			idempotencyEnabled: false,
			kmsErr:             errors.Wrap(message.ErrKmsKeyInvalid, "revoked"),
			walBoundaryErr:     status.NewUnrecoverableError("kms key invalid when encrypting message at WAL boundary: revoked"),
			wantRetriable:      false,
			wantKmsInvalid:     true,
		},
		{
			name:               "multi_shard_partial_commit_revoked_kms_no_idempotency_outcome_unknown",
			vChannels:          []string{"p0_100v0", "p1_100v1"},
			failVChannel:       "p1_100v1",
			idempotencyEnabled: false,
			kmsErr:             errors.Wrap(message.ErrKmsKeyInvalid, "revoked"),
			walBoundaryErr:     status.NewUnrecoverableError("kms key invalid when encrypting message at WAL boundary: revoked"),
			wantRetriable:      false,
			wantCodeErr:        merr.ErrServiceWriteOutcomeUnknown,
		},
		{
			name:               "multi_shard_partial_commit_revoked_kms_with_idempotency_preserves_kms_error",
			vChannels:          []string{"p0_100v0", "p1_100v1"},
			failVChannel:       "p1_100v1",
			idempotencyEnabled: true,
			kmsErr:             errors.Wrap(message.ErrKmsKeyInvalid, "revoked"),
			walBoundaryErr:     status.NewUnrecoverableError("kms key invalid when encrypting message at WAL boundary: revoked"),
			wantRetriable:      false,
			wantKmsInvalid:     true,
		},
	}

	for _, path := range paths {
		for _, tc := range cases {
			t.Run(path.name+"/"+tc.name, func(t *testing.T) {
				coordClient := mock_client.NewMockClient(t)
				coordClient.EXPECT().Assignment().Return(nil).Maybe()
				coordClient.EXPECT().Close().Return().Maybe()

				hc := mock_handler.NewMockHandlerClient(t)
				hc.EXPECT().Close().Return().Maybe()
				hc.EXPECT().CreateProducer(mock.Anything, mock.Anything).RunAndReturn(
					func(_ context.Context, opts *streamingnodehandler.ProducerOptions) (handlerproducer.Producer, error) {
						var serverErr *status.StreamingError
						if path.walBoundaryCipher && opts.PChannel == tc.failVChannel[:2] {
							serverErr = tc.walBoundaryErr
						}
						return newFakeStreamingNodeProducerForProxyCipherTest(t, opts.PChannel, path.walBoundaryCipher, serverErr), nil
					},
				)

				etcdPatch := mockey.Mock(kvfactory.GetEtcdAndPath).Return(nil, "").Build()
				defer etcdPatch.UnPatch()
				coordPatch := mockey.Mock(streamingcoordclient.NewClient).Return(coordClient).Build()
				defer coordPatch.UnPatch()
				handlerPatch := mockey.Mock(streamingnodehandler.NewHandlerClient).Return(hc).Build()
				defer handlerPatch.UnPatch()

				if !path.walBoundaryCipher {
					encPatch := mockey.Mock(message.EncryptMutableMessageForWAL).To(
						func(msg message.MutableMessage, ezID, collID int64) (message.MutableMessage, error) {
							if msg.VChannel() == tc.failVChannel {
								return nil, tc.kmsErr
							}
							return msg, nil
						},
					).Build()
					defer encPatch.UnPatch()
				}

				oldWAL := streaming.WAL()
				streaming.RecoverWALForTest()
				defer func() {
					_ = streaming.Release()
					streaming.SetWALForTest(oldWAL)
				}()

				source, result := newIdempotentRepackInsertMsg(8)
				cache := NewMockCache(t)
				cache.EXPECT().GetPartitionID(mock.Anything, "db", "coll", source.PartitionName).Return(int64(300), nil)

				schema := upsertPackingSchema()
				schema.Properties = []*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: "99"}}

				it := &InsertTask{
					baseTask:           baseTask{MetaCache: cache},
					ctx:                t.Context(),
					collectionID:       source.GetCollectionID(),
					vChannels:          tc.vChannels,
					insertMsg:          source,
					result:             result,
					schema:             schema,
					idempotencyEnabled: tc.idempotencyEnabled,
					idempotencyKey:     map[bool]string{true: "idem-key"}[tc.idempotencyEnabled],
				}

				require.NoError(t, it.Execute(t.Context()))
				st := it.result.GetStatus()
				require.NotNil(t, st)
				require.Equal(t, tc.wantRetriable, st.GetRetriable(), "status=%v", st)
				if tc.wantCodeErr == merr.ErrServiceWriteOutcomeUnknown {
					assertWriteOutcomeUnknownStatus(t, st)
				} else if tc.wantCodeErr != nil {
					require.ErrorIs(t, merr.Error(st), tc.wantCodeErr)
				}
				if tc.wantKmsInvalid {
					require.True(t, message.IsKmsKeyInvalidError(merr.Error(st)), "expected kms key invalid in status: %v", st)
				}
			})
		}
	}
}

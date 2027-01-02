package dml

import (
	"context"
	"fmt"
	"io"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/mq/msgstream"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestStreamingMutationErrorProjection(t *testing.T) {
	missing := errors.Wrap(status.NewTransactionNotFound(42), "append")
	cas := status.NewPartialUpdateRetryable("conflict")
	schema := status.NewSchemaVersionMismatch("schema changed")
	unknown := status.MarkAppendOutcomeUnknown(io.ErrUnexpectedEOF)
	unavailable := merr.WrapErrServiceUnavailable("kms throttled")
	joinedCipherErr := errors.Join(status.NewUnrecoverableError("failed to encrypt message at WAL boundary"), unavailable)
	unrecoverableCipherErr := status.NewUnrecoverableError("failed to encrypt message at WAL boundary")
	for _, tc := range []struct {
		name               string
		errs               []error
		idempotencyEnabled bool
		want               error
	}{
		{"success", []error{nil, nil}, false, nil},
		{"missing", []error{missing}, false, merr.ErrServiceWriteOutcomeUnknown},
		{"missing with idempotency", []error{missing}, true, merr.ErrServiceWriteOutcomeUnknown},
		{"autocommit unknown", []error{unknown}, false, merr.ErrServiceWriteOutcomeUnknown},
		{"autocommit unknown with idempotency", []error{unknown}, true, merr.ErrServiceWriteOutcomeUnknown},
		{"cas then autocommit unknown", []error{cas, unknown}, false, merr.ErrServiceWriteOutcomeUnknown},
		{"schema then autocommit unknown", []error{schema, unknown}, false, merr.ErrServiceWriteOutcomeUnknown},
		{"autocommit unknown then cas", []error{unknown, cas}, false, merr.ErrServiceWriteOutcomeUnknown},
		{"cas then missing", []error{cas, missing}, false, merr.ErrServiceWriteOutcomeUnknown},
		{"schema then missing", []error{schema, missing}, false, merr.ErrServiceWriteOutcomeUnknown},
		{"missing then schema", []error{missing, schema}, false, merr.ErrServiceWriteOutcomeUnknown},
		{"multiple cas", []error{cas, cas}, false, cas},
		{"cas then transport", []error{cas, io.ErrUnexpectedEOF}, false, io.ErrUnexpectedEOF},
		{"transport then cas", []error{io.ErrUnexpectedEOF, cas}, false, io.ErrUnexpectedEOF},
		{"deadline", []error{context.DeadlineExceeded}, false, context.DeadlineExceeded},
		{"explicit expiry", []error{status.NewTransactionExpired("expired")}, false, nil},
		{"same text without code", []error{status.NewUnrecoverableError(missing.Error())}, false, nil},
		{"all shards retriable unavailable", []error{unavailable, unavailable}, false, unavailable},
		{"partial commit then retriable unavailable", []error{nil, unavailable}, false, merr.ErrServiceWriteOutcomeUnknown},
		{"retriable unavailable then partial commit", []error{unavailable, nil}, false, merr.ErrServiceWriteOutcomeUnknown},
		{"partial commit then retriable unavailable with idempotency", []error{nil, unavailable}, true, unavailable},
		{"retriable unavailable then partial commit with idempotency", []error{unavailable, nil}, true, unavailable},
		{"partial commit then joined unrecoverable and retriable", []error{nil, joinedCipherErr}, false, merr.ErrServiceWriteOutcomeUnknown},
		{"partial commit then non-retriable unrecoverable", []error{nil, unrecoverableCipherErr}, false, unrecoverableCipherErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resp := streaming.AppendResponses{}
			var channels []string
			for i, err := range tc.errs {
				channels = append(channels, fmt.Sprintf("v%d", i))
				var appendRes *types.AppendResult
				if err == nil {
					appendRes = &types.AppendResult{TimeTick: uint64(100 + i)}
				}
				resp.Responses = append(resp.Responses, streaming.AppendResponse{AppendResult: appendRes, Error: err})
			}
			want := tc.want
			if want == nil {
				want = tc.errs[0]
			}
			err := unwrapStreamingMutationError(resp, newStreamingErrorTestMessages(channels...), tc.idempotencyEnabled)
			require.ErrorIs(t, err, want)
			switch want {
			case merr.ErrServiceWriteOutcomeUnknown:
				assertWriteOutcomeUnknownStatus(t, merr.Status(err))
			case unavailable:
				require.True(t, merr.Status(err).GetRetriable())
			case unrecoverableCipherErr:
				require.False(t, merr.Status(err).GetRetriable())
			}
		})
	}
}

func assertWriteOutcomeUnknownStatus(t *testing.T, st *commonpb.Status) {
	t.Helper()
	// Exercise the actual MutationResult payload seen by SDKs, not only Go errors.
	wire, err := proto.Marshal(&milvuspb.MutationResult{Status: st})
	require.NoError(t, err)
	var decoded milvuspb.MutationResult
	require.NoError(t, proto.Unmarshal(wire, &decoded))
	st = decoded.GetStatus()
	require.Equal(t, int32(13), st.GetCode())
	require.False(t, st.GetRetriable())
	require.NotEqual(t, "true", st.GetExtraInfo()[merr.InputErrorFlagKey])
	require.Contains(t, st.GetReason(), "write result is unknown because the transaction outcome could not be determined")
	require.Contains(t, st.GetReason(), "write may have succeeded")
	require.Contains(t, st.GetReason(), "retrying may result in duplicate data")
	require.NotContains(t, st.GetReason(), "STREAMING_CODE")
	require.NotContains(t, st.GetReason(), "transaction 42")
	require.ErrorIs(t, merr.Error(st), merr.ErrServiceWriteOutcomeUnknown)
}

func TestMutationTasksReportWriteOutcomeUnknown(t *testing.T) {
	for _, autocommit := range []bool{false, true} {
		for _, operation := range []string{"insert", "delete", "upsert", "partial replace", "partial relative"} {
			t.Run(fmt.Sprintf("%s/autocommit=%t", operation, autocommit), func(t *testing.T) {
				// Supply an error after the same serialization used by the server.
				wire, err := proto.Marshal(status.NewTransactionNotFound(42).AsPBError())
				require.NoError(t, err)
				var decoded streamingpb.StreamingError
				require.NoError(t, proto.Unmarshal(wire, &decoded))
				fakeWAL := newPartialUpdateCASTestWAL(t, 1)
				var failedVChannel string
				fakeWAL.appendHook = func(_ context.Context, msgs ...message.MutableMessage) streaming.AppendResponses {
					require.NotEmpty(t, msgs)
					failedVChannel = msgs[len(msgs)-1].VChannel()
					resp := streaming.AppendResponses{}
					for _, msg := range msgs {
						var err error = status.NewPartialUpdateRetryable("another shard rejected CAS")
						if msg.VChannel() == failedVChannel {
							err = status.New(decoded.Code, decoded.Cause)
							if autocommit {
								err = status.MarkAppendOutcomeUnknown(io.ErrUnexpectedEOF)
							}
						}
						resp.Responses = append(resp.Responses, streaming.AppendResponse{Error: err})
					}
					return resp
				}
				oldWAL := streaming.WAL()
				streaming.SetWALForTest(fakeWAL)
				t.Cleanup(func() { streaming.SetWALForTest(oldWAL) })

				var st *commonpb.Status
				switch operation {
				case "insert":
					patch := mockey.Mock(packInsertOrUpsertMessages).Return(newStreamingErrorTestMessages("insert-v1", "insert-v2"), nil).Build()
					defer patch.UnPatch()
					task := &InsertTask{
						ctx: context.Background(), vChannels: []string{"test-vchannel"},
						insertMsg: &msgstream.InsertMsg{InsertRequest: &msgpb.InsertRequest{Base: &commonpb.MsgBase{}}},
						result:    &milvuspb.MutationResult{}, schema: &schemapb.CollectionSchema{},
					}
					require.NoError(t, task.Execute(context.Background()))
					st = task.result.Status
				case "delete":
					patch := mockey.Mock(packDeleteMessages).Return([]*msgstream.DeleteMsg{{DeleteRequest: &msgpb.DeleteRequest{CollectionID: 1, NumRows: 1, ShardName: "delete-v1"}}}, int64(1), nil).Build()
					defer patch.UnPatch()
					task := &DeleteTask{req: &milvuspb.DeleteRequest{Expr: "id in [1]"}, vChannels: []string{"delete-v1"}}
					st = merr.Status(task.Execute(context.Background()))
				default:
					partial := operation != "upsert"
					task, msgs, _ := partialUpdateCASTestTask(t, partial, []int64{10}, []int64{10}, []int64{10})
					if partial {
						preparePartialUpdateCASTestGroups(t, task)
						msgs, _ = buildPartialUpdateCASTestMessages(t, task.collectionID, partialUpdateCASTestVChannels,
							[]int64{10}, []int64{10}, task.partialUpdateCASGroups)
					}
					if operation == "partial replace" {
						task.req.FieldOps[0].Op = schemapb.FieldPartialUpdateOp_REPLACE
					}
					insertPatch := mockey.Mock((*UpsertTask).packUpsertMessages).Return(msgs, nil).Build()
					defer insertPatch.UnPatch()
					st = merr.Status(task.Execute(context.Background()))
				}
				assertWriteOutcomeUnknownStatus(t, st)
				require.Contains(t, st.GetReason(), "vchannel="+failedVChannel)
				require.Equal(t, 1, fakeWAL.appendCalls, "unknown outcomes must not replay the write")
			})
		}
	}
}

func newStreamingErrorTestMessages(channels ...string) []message.MutableMessage {
	msgs := make([]message.MutableMessage, 0, len(channels))
	for _, channel := range channels {
		msgs = append(msgs, message.NewInsertMessageBuilderV1().WithHeader(&message.InsertMessageHeader{CollectionId: 1}).WithBody(&msgpb.InsertRequest{CollectionID: 1}).WithVChannel(channel).MustBuildMutable())
	}
	return msgs
}

func TestStreamingMutationErrorCarriesFailingVChannel(t *testing.T) {
	for _, channels := range [][]string{{"healthy-v", "failed-v", "healthy-v"}, {"healthy-v", "healthy-v", "failed-v"}, {"failed-v", "healthy-v", "failed-v"}} {
		msgs := newStreamingErrorTestMessages(channels...)
		resp := streaming.AppendResponses{}
		for _, channel := range channels {
			var err error = status.NewPartialUpdateRetryable("conflict")
			if channel == "failed-v" {
				err = status.NewTransactionNotFound(42)
			}
			resp.Responses = append(resp.Responses, streaming.AppendResponse{Error: err})
		}
		st := merr.Status(unwrapStreamingMutationError(resp, msgs, false))
		assertWriteOutcomeUnknownStatus(t, st)
		require.Contains(t, st.GetReason(), "vchannel=failed-v")
		require.NotContains(t, st.GetReason(), "healthy-v")
	}
}

func TestPartialMultiShardCommitWithRetriableErrorNotRetriable(t *testing.T) {
	retriableErrors := []struct {
		name string
		err  error
	}{
		{
			name: "service_unavailable",
			err:  merr.WrapErrServiceUnavailable("kms throttled"),
		},
		{
			name: "joined_unrecoverable_and_service_unavailable",
			err:  errors.Join(status.NewUnrecoverableError("failed to encrypt message at WAL boundary"), merr.WrapErrServiceUnavailable("kms throttled")),
		},
	}

	for _, errCase := range retriableErrors {
		for _, operation := range []string{"insert", "insert_idempotent", "upsert", "delete", "update"} {
			t.Run(fmt.Sprintf("%s/%s", operation, errCase.name), func(t *testing.T) {
				fakeWAL := newPartialUpdateCASTestWAL(t, 1)
				fakeWAL.appendHook = func(_ context.Context, msgs ...message.MutableMessage) streaming.AppendResponses {
					require.Len(t, msgs, 2)
					return streaming.AppendResponses{
						Responses: []streaming.AppendResponse{
							{AppendResult: &types.AppendResult{TimeTick: 100}},
							{Error: errCase.err},
						},
					}
				}
				oldWAL := streaming.WAL()
				streaming.SetWALForTest(fakeWAL)
				t.Cleanup(func() { streaming.SetWALForTest(oldWAL) })

				var st *commonpb.Status
				switch operation {
				case "insert", "insert_idempotent":
					patch := mockey.Mock(packInsertOrUpsertMessages).Return(newStreamingErrorTestMessages("insert-v1", "insert-v2"), nil).Build()
					defer patch.UnPatch()
					task := &InsertTask{
						ctx: context.Background(), vChannels: []string{"insert-v1", "insert-v2"},
						insertMsg:          &msgstream.InsertMsg{InsertRequest: &msgpb.InsertRequest{Base: &commonpb.MsgBase{}}},
						result:             &milvuspb.MutationResult{},
						schema:             &schemapb.CollectionSchema{},
						idempotencyEnabled: operation == "insert_idempotent",
						idempotencyKey:     map[bool]string{true: "idem-key"}[operation == "insert_idempotent"],
					}
					require.NoError(t, task.Execute(context.Background()))
					st = task.result.Status
				case "upsert":
					task, _, _ := partialUpdateCASTestTask(t, false, []int64{10}, []int64{10}, []int64{10})
					msgs := newStreamingErrorTestMessages("upsert-v1", "upsert-v2")
					packPatch := mockey.Mock((*UpsertTask).packUpsertMessages).Return(msgs, nil).Build()
					defer packPatch.UnPatch()
					st = merr.Status(task.Execute(context.Background()))
				case "delete":
					patch := mockey.Mock(packDeleteMessages).Return([]*msgstream.DeleteMsg{
						{DeleteRequest: &msgpb.DeleteRequest{CollectionID: 1, NumRows: 1, ShardName: "delete-v1"}},
						{DeleteRequest: &msgpb.DeleteRequest{CollectionID: 1, NumRows: 1, ShardName: "delete-v2"}},
					}, int64(2), nil).Build()
					defer patch.UnPatch()
					task := &DeleteTask{req: &milvuspb.DeleteRequest{Expr: "id in [1, 2]"}, vChannels: []string{"delete-v1", "delete-v2"}}
					st = merr.Status(task.Execute(context.Background()))
				case "update":
					task := &UpdateTask{
						info: &collectionInfo{CollID: 1},
						msgs: newStreamingErrorTestMessages("update-v1", "update-v2"),
					}
					st = merr.Status(task.Execute(context.Background()))
				}
				if operation == "insert_idempotent" {
					require.True(t, st.GetRetriable())
					require.NotErrorIs(t, merr.Error(st), merr.ErrServiceWriteOutcomeUnknown)
					if errCase.name == "service_unavailable" {
						require.ErrorIs(t, merr.Error(st), merr.ErrServiceUnavailable)
					}
				} else {
					assertWriteOutcomeUnknownStatus(t, st)
				}
				require.Equal(t, 1, fakeWAL.appendCalls)
			})
		}
	}
}

func TestZeroCommitRetriableErrorPreservedAcrossDMLTasks(t *testing.T) {
	retriableErr := merr.WrapErrServiceUnavailable("transient cipher error: kms throttled")
	for _, operation := range []string{"insert", "upsert", "delete", "update"} {
		t.Run(operation, func(t *testing.T) {
			fakeWAL := newPartialUpdateCASTestWAL(t, 1)
			fakeWAL.appendHook = func(_ context.Context, msgs ...message.MutableMessage) streaming.AppendResponses {
				require.Len(t, msgs, 1)
				return streaming.AppendResponses{
					Responses: []streaming.AppendResponse{{Error: retriableErr}},
				}
			}
			oldWAL := streaming.WAL()
			streaming.SetWALForTest(fakeWAL)
			t.Cleanup(func() { streaming.SetWALForTest(oldWAL) })

			var st *commonpb.Status
			switch operation {
			case "insert":
				patch := mockey.Mock(packInsertOrUpsertMessages).Return(newStreamingErrorTestMessages("insert-v1"), nil).Build()
				defer patch.UnPatch()
				task := &InsertTask{
					ctx: context.Background(), vChannels: []string{"insert-v1"},
					insertMsg: &msgstream.InsertMsg{InsertRequest: &msgpb.InsertRequest{Base: &commonpb.MsgBase{}}},
					result:    &milvuspb.MutationResult{},
					schema:    &schemapb.CollectionSchema{},
				}
				require.NoError(t, task.Execute(context.Background()))
				st = task.result.Status
			case "upsert":
				task, _, _ := partialUpdateCASTestTask(t, false, []int64{10}, []int64{10}, []int64{10})
				packPatch := mockey.Mock((*UpsertTask).packUpsertMessages).Return(newStreamingErrorTestMessages("upsert-v1"), nil).Build()
				defer packPatch.UnPatch()
				st = merr.Status(task.Execute(context.Background()))
			case "delete":
				patch := mockey.Mock(packDeleteMessages).Return([]*msgstream.DeleteMsg{
					{DeleteRequest: &msgpb.DeleteRequest{CollectionID: 1, NumRows: 1, ShardName: "delete-v1"}},
				}, int64(1), nil).Build()
				defer patch.UnPatch()
				task := &DeleteTask{req: &milvuspb.DeleteRequest{Expr: "id in [1]"}, vChannels: []string{"delete-v1"}}
				st = merr.Status(task.Execute(context.Background()))
			case "update":
				task := &UpdateTask{
					info: &collectionInfo{CollID: 1},
					msgs: newStreamingErrorTestMessages("update-v1"),
				}
				st = merr.Status(task.Execute(context.Background()))
			}
			require.True(t, st.GetRetriable(), "status=%v", st)
			require.ErrorIs(t, merr.Error(st), merr.ErrServiceUnavailable)
			require.Equal(t, 1, fakeWAL.appendCalls)
		})
	}
}

package coordinator

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/querycoordv2"
	"github.com/milvus-io/milvus/internal/rootcoord"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/internal/util/ddlrequest"
	streamingstatus "github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/rootcoordpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func ddlRPC(t *testing.T, method string) context.Context {
	t.Helper()
	out, err := ddlrequest.Outgoing(ddlrequest.Ingress(t.Context(), method, nil), method, nil, true)
	require.NoError(t, err)
	md, ok := metadata.FromOutgoingContext(out)
	require.True(t, ok)
	received := metadata.NewIncomingContext(t.Context(), md)
	return received
}

func TestDDLAdmission(t *testing.T) {
	ctx := t.Context()
	d := newDDLDispatcher()
	id := ddlrequest.Identity{Key: "one", Digest: "first"}
	release, err := d.acquire(ctx, id)
	require.NoError(t, err)
	_, err = d.acquire(ctx, ddlrequest.Identity{Key: id.Key, Digest: "different"})
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	other, err := d.acquire(ctx, ddlrequest.Identity{Key: "other", Digest: id.Digest})
	require.NoError(t, err)
	other()
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = d.acquire(canceled, id)
	require.ErrorIs(t, err, context.Canceled)

	wait := func() <-chan error {
		done := make(chan error, 1)
		go func() {
			unlock, err := d.acquire(ctx, id)
			if err == nil {
				unlock()
			}
			done <- err
		}()
		return done
	}
	admitted := wait()
	select {
	case <-admitted:
		t.Fatal("another owner entered the same operation")
	case <-time.After(20 * time.Millisecond):
	}
	release()
	require.NoError(t, <-admitted)
	release, err = d.acquire(ctx, id)
	require.NoError(t, err)
	stopped := wait()
	coord := &mixCoordImpl{ddls: d}
	coord.GracefulStop()
	coord.GracefulStop()
	require.ErrorIs(t, <-stopped, merr.ErrServiceUnavailable)
	release()
	_, err = d.acquire(ctx, id)
	require.ErrorIs(t, err, merr.ErrServiceUnavailable)
	require.Empty(t, d.owners)
}

func TestDDLDispatch(t *testing.T) {
	method := datapb.DataCoord_DropSnapshot_FullMethodName
	info := &grpc.UnaryServerInfo{FullMethod: method}
	ctx := ddlRPC(t, method)
	s := &mixCoordImpl{}
	legacy := func(ctx context.Context, req any) (any, error) {
		require.Nil(t, ddlrequest.Current(ctx))
		return req, nil
	}
	response, err := s.InterceptDDL(t.Context(), "original", info, legacy)
	require.NoError(t, err)
	require.Equal(t, "original", response)
	response, err = s.InterceptDDL(ctx, "read", &grpc.UnaryServerInfo{FullMethod: datapb.DataCoord_DescribeSnapshot_FullMethodName}, legacy)
	require.NoError(t, err)
	require.Equal(t, "read", response)
	_, err = s.InterceptDDL(ctx, nil, info, legacy)
	require.Equal(t, codes.Unavailable, status.Code(err))

	s.ddls = newDDLDispatcher()
	bad := metadata.NewIncomingContext(ctx, metadata.Pairs("milvus-internal-ddl-v1", "malformed"))
	response, err = s.InterceptDDL(bad, nil, info, legacy)
	require.NoError(t, err)
	require.Error(t, merr.Error(response.(*commonpb.Status)))
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = s.InterceptDDL(canceled, nil, info, legacy)
	require.ErrorIs(t, err, context.Canceled)

	defer mockey.Mock(broadcast.GetWithContext).Return(nil, nil).Build().UnPatch()
	var found *types.BroadcastAppendResult
	var lookupErr error
	defer mockey.Mock(broadcaster.LookupDDL).To(func(ctx context.Context, bc broadcaster.Broadcaster, op *ddlrequest.Operation) (*types.BroadcastAppendResult, error) {
		op.Registered = found != nil
		return found, lookupErr
	}).Build().UnPatch()
	var saved proto.Message
	var saveErr, loadErr error
	defer mockey.Mock((*ddlrequest.Operation).Load).To(func(op *ddlrequest.Operation, ctx context.Context, store kv.MetaKv) (proto.Message, error) {
		return saved, loadErr
	}).Build().UnPatch()
	defer mockey.Mock((*ddlrequest.Operation).Save).To(func(op *ddlrequest.Operation, ctx context.Context, store kv.MetaKv, msg proto.Message) error {
		if saveErr == nil {
			saved = proto.Clone(msg)
		}
		return saveErr
	}).Build().UnPatch()

	calls := 0
	handle := func(ctx context.Context, req any) (any, error) {
		op := ddlrequest.Current(ctx)
		require.True(t, op.Valid())
		calls++
		return req, nil
	}
	call := func(req any) *commonpb.Status {
		reply, err := s.InterceptDDL(ctx, req, info, handle)
		require.NoError(t, err)
		return reply.(*commonpb.Status)
	}
	loadErr = merr.ErrIoFailed
	require.ErrorIs(t, merr.Error(call(merr.Success())), loadErr)
	loadErr = nil
	lookupErr = ddlrequest.Conflict()
	require.ErrorIs(t, merr.Error(call(merr.Success())), merr.ErrParameterInvalid)
	lookupErr = streamingstatus.NewOnShutdownError("closing")
	_, err = s.InterceptDDL(ctx, nil, info, handle)
	require.Equal(t, codes.Unavailable, status.Code(err))
	lookupErr = nil
	require.Zero(t, calls)

	// A lost successful no-op response must survive before a same-name
	// snapshot appears. The new handler must never be called.
	require.True(t, merr.Ok(call(merr.Success())))
	require.True(t, merr.Ok(call(merr.Status(merr.ErrSnapshotNotFound))))
	require.Equal(t, 1, calls)
	saved = nil
	failure := merr.Status(merr.WrapErrParameterInvalidMsg("conflict"))
	require.True(t, proto.Equal(failure, call(failure)))
	require.True(t, proto.Equal(failure, call(merr.Success())))
	require.Equal(t, 2, calls)
	saved = nil
	require.False(t, merr.Ok(call(merr.Status(merr.ErrServiceUnavailable))))
	require.Nil(t, saved)
	saveErr = merr.ErrIoFailed
	require.ErrorIs(t, merr.Error(call(merr.Success())), saveErr)
	saveErr = nil
	require.Error(t, merr.Error(call(struct{}{})))
	require.Error(t, merr.Error(call(&datapb.FlushResponse{})))
	_, err = s.InterceptDDL(ctx, nil, info, func(ctx context.Context, _ any) (any, error) {
		ddlrequest.Current(ctx).Interrupted = true
		return merr.Success(), nil
	})
	require.Equal(t, codes.Unavailable, status.Code(err))
	response, err = s.InterceptDDL(ctx, nil, info, func(ctx context.Context, _ any) (any, error) {
		ddlrequest.Current(ctx).Uncertain = true
		return merr.Success(), nil
	})
	require.NoError(t, err)
	require.ErrorIs(t, merr.Error(response.(*commonpb.Status)), merr.ErrServiceUnavailable)
	require.Nil(t, saved)
	found = &types.BroadcastAppendResult{}
	require.True(t, merr.Ok(call(failure)))
	require.Nil(t, saved)
	found = nil
	partition := rootcoordpb.RootCoord_CreatePartitionV2_FullMethodName
	response, err = s.InterceptDDL(ddlRPC(t, partition), &rootcoordpb.CreatePartitionResponse{Status: merr.Success(), PartitionID: 10}, &grpc.UnaryServerInfo{FullMethod: partition}, handle)
	require.NoError(t, err)
	require.Equal(t, "true", response.(*rootcoordpb.CreatePartitionResponse).GetStatus().GetExtraInfo()[ddlrequest.PartitionPublished])
	require.Empty(t, s.ddls.owners)

	t.Run("status lookup never enters the write handler", func(t *testing.T) {
		saved = nil
		method := datapb.DataCoord_DropIndex_FullMethodName
		wire := ddlRPC(t, method)
		const header = "milvus-internal-ddl-v1"
		value := metadata.ValueFromIncomingContext(wire, header)[0]
		request := func(mode string) *commonpb.Status {
			in := metadata.NewIncomingContext(wire, metadata.Pairs(header, value+":"+mode))
			reply, err := s.InterceptDDL(in, nil, &grpc.UnaryServerInfo{FullMethod: method}, nil)
			require.NoError(t, err)
			require.NoError(t, ddlrequest.Mode(mode).CheckReply(reply))
			return reply.(*commonpb.Status)
		}
		require.Error(t, merr.Error(request("invalid")))
		require.True(t, proto.Equal(ddlrequest.LookupMiss(), request("lookup")))
		require.Nil(t, saved)
		saveErr = merr.ErrIoFailed
		require.ErrorIs(t, merr.Error(request("noop")), saveErr)
		saveErr = nil
		require.True(t, proto.Equal(merr.Success(), request("noop")))
		require.True(t, proto.Equal(merr.Success(), saved))
		require.True(t, proto.Equal(merr.Success(), request("lookup")))
		require.True(t, proto.Equal(merr.Success(), request("noop")))
		saved = nil
		found = &types.BroadcastAppendResult{}
		require.True(t, proto.Equal(merr.Success(), request("lookup")))
		require.Nil(t, saved)
		found = nil
	})

	t.Run("create always identifies the original collection", func(t *testing.T) {
		method := rootcoordpb.RootCoord_CreateCollection_FullMethodName
		wire := ddlRPC(t, method)
		create := func(id int64) *commonpb.Status {
			reply, err := s.InterceptDDL(wire, nil, &grpc.UnaryServerInfo{FullMethod: method}, func(ctx context.Context, _ any) (any, error) {
				ddlrequest.Current(ctx).CollectionID = id
				return merr.Success(), nil
			})
			require.NoError(t, err)
			return reply.(*commonpb.Status)
		}
		require.ErrorIs(t, merr.Error(create(0)), merr.ErrDataIntegrity)
		require.Nil(t, saved)
		require.Equal(t, "23", create(23).GetExtraInfo()[ddlrequest.CreatedCollectionID])
		require.Equal(t, "23", create(24).GetExtraInfo()[ddlrequest.CreatedCollectionID])
		saved = nil
		found = &types.BroadcastAppendResult{Duplicated: message.NewCreateCollectionMessageBuilderV1().
			WithHeader(&message.CreateCollectionMessageHeader{CollectionId: 42}).
			WithBody(&message.CreateCollectionRequest{}).WithBroadcast([]string{"p1"}).MustBuildBroadcast()}
		require.Equal(t, "42", create(24).GetExtraInfo()[ddlrequest.CreatedCollectionID])
		require.Nil(t, saved)
	})
}

func TestDDLResultRecovery(t *testing.T) {
	s := &mixCoordImpl{rootcoordServer: &rootcoord.Core{}}
	ctx := t.Context()
	result := func(msg message.BroadcastMutableMessage) *types.BroadcastAppendResult {
		return &types.BroadcastAppendResult{Duplicated: msg}
	}
	partition := message.NewCreatePartitionMessageBuilderV1().
		WithHeader(&message.CreatePartitionMessageHeader{CollectionId: 9, PartitionId: 10}).
		WithBody(&message.CreatePartitionRequest{PartitionID: 10}).WithBroadcast([]string{"p1"}).MustBuildBroadcast()
	imported := message.NewImportMessageBuilderV1().WithHeader(&message.ImportMessageHeader{}).
		WithBody(&msgpb.ImportMsg{JobID: 111}).WithBroadcast([]string{"p1"}).MustBuildBroadcast()
	restored := message.NewRestoreSnapshotMessageBuilderV2().WithHeader(&message.RestoreSnapshotMessageHeader{JobId: 222}).
		WithBody(&message.RestoreSnapshotMessageBody{}).WithControlChannelBroadcast().MustBuildBroadcast()
	refresh := message.NewRefreshExternalCollectionMessageBuilderV2().WithHeader(&message.RefreshExternalCollectionMessageHeader{JobId: 333}).
		WithBody(&message.RefreshExternalCollectionMessageBody{}).WithControlChannelBroadcast().MustBuildBroadcast()
	for _, test := range []struct {
		method   string
		original message.BroadcastMutableMessage
		want     proto.Message
	}{
		{rootcoordpb.RootCoord_CreatePartitionV2_FullMethodName, partition, &rootcoordpb.CreatePartitionResponse{Status: merr.Success(), PartitionID: 10}},
		{datapb.DataCoord_ImportV2_FullMethodName, imported, &internalpb.ImportResponse{Status: merr.Success(), JobID: "111"}},
		{datapb.DataCoord_RestoreSnapshot_FullMethodName, restored, &datapb.RestoreSnapshotResponse{Status: merr.Success(), JobId: 222}},
		{datapb.DataCoord_RefreshExternalCollection_FullMethodName, refresh, &datapb.RefreshExternalCollectionResponse{Status: merr.Success(), JobId: 333}},
		{rootcoordpb.RootCoord_AlterCollectionSchema_FullMethodName, partition, &milvuspb.AlterCollectionSchemaResponse{AlterStatus: merr.Success()}},
		{rootcoordpb.RootCoord_TruncateCollection_FullMethodName, partition, &milvuspb.TruncateCollectionResponse{Status: merr.Success()}},
	} {
		op := &ddlrequest.Operation{Method: test.method}
		got, err := s.replayDDL(ctx, op, result(test.original))
		require.NoError(t, err)
		require.True(t, proto.Equal(test.want, got), test.method)
		if test.original != partition {
			_, err = s.replayDDL(ctx, op, result(partition))
			require.Error(t, err)
		}
	}
	for method, incomplete := range map[string]message.BroadcastMutableMessage{
		rootcoordpb.RootCoord_CreatePartitionV2_FullMethodName:    message.NewCreatePartitionMessageBuilderV1().WithHeader(&message.CreatePartitionMessageHeader{}).WithBody(&message.CreatePartitionRequest{}).WithBroadcast([]string{"p1"}).MustBuildBroadcast(),
		datapb.DataCoord_ImportV2_FullMethodName:                  message.NewImportMessageBuilderV1().WithHeader(&message.ImportMessageHeader{}).WithBody(&msgpb.ImportMsg{}).WithBroadcast([]string{"p1"}).MustBuildBroadcast(),
		datapb.DataCoord_RestoreSnapshot_FullMethodName:           message.NewRestoreSnapshotMessageBuilderV2().WithHeader(&message.RestoreSnapshotMessageHeader{}).WithBody(&message.RestoreSnapshotMessageBody{}).WithControlChannelBroadcast().MustBuildBroadcast(),
		datapb.DataCoord_RefreshExternalCollection_FullMethodName: message.NewRefreshExternalCollectionMessageBuilderV2().WithHeader(&message.RefreshExternalCollectionMessageHeader{}).WithBody(&message.RefreshExternalCollectionMessageBody{}).WithControlChannelBroadcast().MustBuildBroadcast(),
	} {
		_, err := s.replayDDL(ctx, &ddlrequest.Operation{Method: method}, result(incomplete))
		require.ErrorIs(t, err, merr.ErrDataIntegrity, method)
	}
	for _, method := range []string{datapb.DataCoord_ExportSnapshot_FullMethodName, datapb.DataCoord_PinSnapshotData_FullMethodName} {
		_, err := s.replayDDL(ctx, &ddlrequest.Operation{Method: method}, result(restored))
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
	}
	defer mockey.Mock((*rootcoord.Core).SyncFileResources).To(func(_ *rootcoord.Core, action string) error {
		return merr.WrapErrServiceInternalMsg("%s failed", action)
	}).Build().UnPatch()
	for _, method := range []string{rootcoordpb.RootCoord_AddFileResource_FullMethodName, rootcoordpb.RootCoord_RemoveFileResource_FullMethodName} {
		reply, err := s.replayDDL(ctx, &ddlrequest.Operation{Method: method}, result(partition))
		require.NoError(t, err)
		require.True(t, strings.Contains(reply.(*commonpb.Status).GetReason(), "failed"))
	}
}

func TestDDLResumeAfterACK(t *testing.T) {
	s := &mixCoordImpl{ddls: newDDLDispatcher(), queryCoordServer: &querycoordv2.Server{}, rootcoordServer: &rootcoord.Core{}}
	defer mockey.Mock(broadcast.GetWithContext).Return(nil, nil).Build().UnPatch()
	defer mockey.Mock(broadcaster.LookupDDL).To(func(_ context.Context, _ broadcaster.Broadcaster, op *ddlrequest.Operation) (*types.BroadcastAppendResult, error) {
		op.Registered = true
		return &types.BroadcastAppendResult{}, nil
	}).Build().UnPatch()
	var saved proto.Message
	defer mockey.Mock((*ddlrequest.Operation).Load).To(func(*ddlrequest.Operation, context.Context, kv.MetaKv) (proto.Message, error) { return saved, nil }).Build().UnPatch()
	defer mockey.Mock((*ddlrequest.Operation).Save).To(func(_ *ddlrequest.Operation, _ context.Context, _ kv.MetaKv, reply proto.Message) error {
		saved = reply
		return nil
	}).Build().UnPatch()
	var waitErr error
	resumed := 0
	defer mockey.Mock((*querycoordv2.Server).ReplayReleasePartitions).To(func(*querycoordv2.Server, context.Context, message.BroadcastMutableMessage) error {
		resumed++
		return waitErr
	}).Build().UnPatch()
	defer mockey.Mock((*rootcoord.Core).SyncFileResources).To(func(*rootcoord.Core, string) error { resumed++; return waitErr }).Build().UnPatch()
	for _, method := range []string{querypb.QueryCoord_ReleasePartitions_FullMethodName, rootcoordpb.RootCoord_AddFileResource_FullMethodName, rootcoordpb.RootCoord_RemoveFileResource_FullMethodName} {
		info := &grpc.UnaryServerInfo{FullMethod: method}
		ctx := ddlRPC(t, method)
		run := func() *commonpb.Status {
			got, err := s.InterceptDDL(ctx, nil, info, nil)
			require.NoError(t, err)
			return got.(*commonpb.Status)
		}
		saved = nil
		resumed = 0
		waitErr = merr.ErrIoFailed
		require.ErrorIs(t, merr.Error(run()), waitErr)
		require.Nil(t, saved)
		waitErr = nil
		require.True(t, merr.Ok(run()))
		require.NotNil(t, saved)
		require.True(t, merr.Ok(run()))
		require.Equal(t, 2, resumed)
	}
}

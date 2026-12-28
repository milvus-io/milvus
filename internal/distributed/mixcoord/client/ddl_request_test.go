package grpcmixcoordclient

import (
	"context"
	"net"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"

	"github.com/milvus-io/milvus/internal/util/ddlrequest"
	"github.com/milvus-io/milvus/internal/util/grpcclient"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/proto/rootcoordpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/requestutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestDDLRetryConnection(t *testing.T) {
	paramtable.Init()
	for _, tc := range []struct {
		name          string
		first, second bool
		attempts      int
	}{
		{"upgraded", true, true, 2},
		{"legacy", false, false, 2},
		{"upgrade", false, true, 1},
		{"rollback", true, false, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			calls := make(chan ddlrequest.Identity, 2)
			var received atomic.Int32
			server := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
				if err := stream.RecvMsg(&datapb.CreateSnapshotRequest{}); err != nil {
					return err
				}
				id, err := ddlrequest.Incoming(stream.Context())
				if err != nil {
					return err
				}
				calls <- id
				if received.Add(1) == 1 {
					return status.Error(codes.Unavailable, "ambiguous first reply")
				}
				return stream.SendMsg(merr.Success())
			}))
			go server.Serve(listener)
			defer server.Stop()

			base := grpcclient.NewClientBase[MixCoordClient](&Params.RootCoordGrpcClientCfg, "milvus.proto.rootcoord.RootCoord")
			c := &Client{grpcClient: base, ctx: t.Context()}
			defer c.Close()
			base.SetRole(typeutil.MixCoordRole)
			var dials atomic.Int32
			base.SetGetAddrFunc(func() (string, error) {
				c.ddlReplay = tc.second
				if dials.Add(1) == 1 {
					c.ddlReplay = tc.first
				}
				return listener.Addr().String(), nil
			})
			base.SetNewGrpcClientFunc(c.newGrpcClient)
			base.MaxAttempts = 2
			base.InitialBackoff = 0.001
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			req := &datapb.CreateSnapshotRequest{Name: "snapshot"}
			resp, err := c.CreateSnapshot(ddlrequest.Ingress(ctx, "CreateSnapshot", req), req)
			if tc.attempts == 1 {
				require.ErrorContains(t, err, "capability changed")
			} else {
				require.NoError(t, merr.CheckRPCCall(resp, err))
			}
			require.EqualValues(t, 2, dials.Load())
			require.Len(t, calls, tc.attempts)
			first := <-calls
			require.Equal(t, tc.first, first.Valid())
			if tc.attempts == 2 {
				require.Equal(t, first, <-calls)
			}
		})
	}
}

// Exercise the real Proxy-side wrapper for every write (including methods
// that call ReCall directly). Force a lost connection, a retryable business
// status, then a terminal error. All three deliveries must carry one identity.
func TestDDLAllWriteRetries(t *testing.T) {
	paramtable.Init()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	type delivery struct {
		method string
		id     ddlrequest.Identity
	}
	var deliveries []delivery
	var mu sync.Mutex
	server := grpc.NewServer(grpc.UnknownServiceHandler(func(_ any, stream grpc.ServerStream) error {
		if err := stream.RecvMsg(&emptypb.Empty{}); err != nil {
			return err
		}
		method, ok := grpc.MethodFromServerStream(stream)
		if !ok || !ddlrequest.IsWrite(method) {
			return status.Error(codes.Unimplemented, "unexpected write method")
		}
		id, err := ddlrequest.Incoming(stream.Context())
		if err != nil {
			return err
		}
		mu.Lock()
		deliveries = append(deliveries, delivery{method, id})
		attempt := len(deliveries)
		mu.Unlock()
		switch attempt {
		case 1:
			return status.Error(codes.Unavailable, "lost response")
		case 2:
			return stream.SendMsg(ddlrequest.NewResponse(method, merr.Status(merr.ErrServiceUnavailable)))
		default:
			return stream.SendMsg(ddlrequest.NewResponse(method, merr.Status(merr.WrapErrParameterInvalidMsg("terminal"))))
		}
	}))
	go server.Serve(listener)
	defer server.Stop()

	base := grpcclient.NewClientBase[MixCoordClient](&Params.RootCoordGrpcClientCfg, "milvus.proto.rootcoord.RootCoord")
	c := &Client{grpcClient: base, ctx: t.Context(), sess: &sessionutil.Session{}, ddlReplay: true}
	defer c.Close()
	base.SetRole(typeutil.MixCoordRole)
	base.SetGetAddrFunc(func() (string, error) { return listener.Addr().String(), nil })
	base.SetNewGrpcClientFunc(c.newGrpcClient)
	base.MaxAttempts = 4
	base.InitialBackoff = 0.001
	for _, svc := range []*grpc.ServiceDesc{&rootcoordpb.RootCoord_ServiceDesc, &datapb.DataCoord_ServiceDesc, &querypb.QueryCoord_ServiceDesc} {
		for _, rpc := range svc.Methods {
			method := "/" + svc.ServiceName + "/" + rpc.MethodName
			if !ddlrequest.IsWrite(method) {
				continue
			}
			t.Run(rpc.MethodName, func(t *testing.T) {
				mu.Lock()
				deliveries = nil
				mu.Unlock()
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				invoke := reflect.ValueOf(c).MethodByName(rpc.MethodName)
				require.True(t, invoke.IsValid())
				in := reflect.New(invoke.Type().In(1).Elem())
				ctx = ddlrequest.Ingress(ctx, rpc.MethodName, in.Interface())
				out := invoke.Call([]reflect.Value{reflect.ValueOf(ctx), in})
				require.Nil(t, out[1].Interface())
				st, ok := requestutil.GetStatusFromResponse(out[0].Interface())
				require.True(t, ok)
				require.ErrorIs(t, merr.Error(st), merr.ErrParameterInvalid)
				mu.Lock()
				defer mu.Unlock()
				require.Len(t, deliveries, 3)
				require.Equal(t, method, deliveries[0].method)
				require.True(t, deliveries[0].id.Valid())
				require.Equal(t, deliveries[0], deliveries[1])
				require.Equal(t, deliveries[0], deliveries[2])
			})
		}
	}
}

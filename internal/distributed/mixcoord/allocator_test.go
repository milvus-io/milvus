// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package grpcmixcoord

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/tap"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/util/grpcclient"
	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/rootcoordpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/netutil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type recoveringMix struct{ mockMix }

type recoveryServices struct {
	streamingpb.UnimplementedStreamingCoordAssignmentServiceServer
	pkindexpb.UnimplementedPKIndexCoordServiceServer
}

func (m *recoveringMix) RegisterStreamingCoordGRPCService(server *grpc.Server) {
	streamingpb.RegisterStreamingCoordAssignmentServiceServer(server, &recoveryServices{})
}

func (m *recoveringMix) RegisterPKIndexCoordGRPCService(server *grpc.Server) {
	pkindexpb.RegisterPKIndexCoordServiceServer(server, &recoveryServices{})
}

func (s *recoveryServices) AssignmentDiscover(stream streamingpb.StreamingCoordAssignmentService_AssignmentDiscoverServer) error {
	return stream.Send(&streamingpb.AssignmentDiscoverResponse{})
}

func (s *recoveryServices) GetRecoveryManifests(context.Context, *pkindexpb.GetRecoveryManifestsRequest) (*pkindexpb.GetRecoveryManifestsResponse, error) {
	return &pkindexpb.GetRecoveryManifestsResponse{Status: merr.Success()}, nil
}

func (m *recoveringMix) AllocTimestamp(context.Context, *rootcoordpb.AllocTimestampRequest) (*rootcoordpb.AllocTimestampResponse, error) {
	return &rootcoordpb.AllocTimestampResponse{Status: merr.Success(), Timestamp: 123}, nil
}

func (m *recoveringMix) AllocID(context.Context, *rootcoordpb.AllocIDRequest) (*rootcoordpb.AllocIDResponse, error) {
	return &rootcoordpb.AllocIDResponse{Status: merr.Success(), ID: 456}, nil
}

func TestAllocationsDuringRecovery(t *testing.T) {
	paramtable.Init()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	listener, err := netutil.NewListener(netutil.OptIP("127.0.0.1"), netutil.OptPort(0))
	require.NoError(t, err)
	ready, recovered := make(chan struct{}), make(chan struct{})
	s := &Server{
		ctx: ctx, cancel: cancel, listener: listener,
		mixCoord: &recoveringMix{}, allocatorsReady: ready, recoveryDone: recovered,
		grpcErrChan: make(chan error, 1), grpcServing: make(chan struct{}),
	}
	defer s.Stop()
	s.initGrpcServer()
	require.NoError(t, s.start())
	// A pre-upgrade client sends both kinds of RPC on the same connection.
	conn, err := grpc.NewClient(listener.Address(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	client := rootcoordpb.NewRootCoordClient(conn)
	pk := pkindexpb.NewPKIndexCoordServiceClient(conn)

	short, stop := context.WithTimeout(ctx, 100*time.Millisecond)
	defer stop()
	_, err = client.AllocID(short, &rootcoordpb.AllocIDRequest{Count: 1})
	require.Equal(t, codes.DeadlineExceeded, status.Code(err))

	close(ready)
	ts, err := client.AllocTimestamp(ctx, &rootcoordpb.AllocTimestampRequest{Count: 1})
	require.NoError(t, err)
	require.EqualValues(t, 123, ts.GetTimestamp())
	_, err = client.ListDatabases(ctx, &milvuspb.ListDatabasesRequest{})
	require.Equal(t, codes.Unavailable, status.Code(err))
	require.ErrorIs(t, err, grpcclient.ErrMixCoordRecovering)
	_, err = s.admitRPC(ctx, &tap.Info{FullMethodName: streamingpb.StreamingCoordBroadcastService_Ack_FullMethodName})
	require.ErrorIs(t, err, grpcclient.ErrMixCoordRecovering)

	// A pending discovery stream must not block other RPCs on this connection.
	stream, err := streamingpb.NewStreamingCoordAssignmentServiceClient(conn).AssignmentDiscover(ctx)
	require.NoError(t, err)
	discovered := make(chan error, 1)
	go func() {
		_, err := stream.Recv()
		discovered <- err
	}()
	pending, cancelPending := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancelPending()
	_, err = pk.GetRecoveryManifests(pending, &pkindexpb.GetRecoveryManifestsRequest{})
	require.Equal(t, codes.DeadlineExceeded, status.Code(err))
	id, err := client.AllocID(ctx, &rootcoordpb.AllocIDRequest{Count: 1})
	require.NoError(t, err)
	require.EqualValues(t, 456, id.GetID())
	select {
	case err := <-discovered:
		t.Fatalf("discovery returned before recovery: %v", err)
	case <-s.grpcServing:
		t.Fatal("extension engine released before recovery")
	default:
	}

	close(recovered)
	require.NoError(t, <-discovered)
	_, err = pk.GetRecoveryManifests(ctx, &pkindexpb.GetRecoveryManifestsRequest{})
	require.NoError(t, err)
	resp, err := client.ListDatabases(ctx, &milvuspb.ListDatabasesRequest{})
	require.NoError(t, merr.CheckRPCCall(resp, err))
	require.NoError(t, s.waitGrpcServing(ctx))
}

func TestRecoveryWaitCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		s := &Server{ctx: ctx, recoveryDone: make(chan struct{})}
		wait := func(ctx context.Context, method string) <-chan error {
			done := make(chan error, 1)
			go func() { done <- s.waitForRecovery(ctx, method) }()
			synctest.Wait()
			require.Empty(t, done)
			return done
		}

		req, cancel := context.WithCancel(t.Context())
		update := wait(req, streamingpb.StreamingCoordAssignmentService_UpdateReplicateConfiguration_FullMethodName)
		commit := wait(t.Context(), pkindexpb.PKIndexCoordService_CommitFlush_FullMethodName)
		cancel()
		require.ErrorIs(t, <-update, context.Canceled)
		stop()
		require.Equal(t, codes.Unavailable, status.Code(<-commit))
	})
}

func TestCanceledServerRejectsRPCs(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	recovered := make(chan struct{})
	s := &Server{ctx: ctx, recoveryDone: recovered}
	cancel()

	checkRejected := func(method string) {
		_, err := s.admitRPC(t.Context(), &tap.Info{FullMethodName: method})
		require.Equal(t, codes.Unavailable, status.Code(err))
		require.NotErrorIs(t, err, grpcclient.ErrMixCoordRecovering)
	}
	checkRejected(rootcoordpb.RootCoord_AllocID_FullMethodName)
	checkRejected(rootcoordpb.RootCoord_AllocTimestamp_FullMethodName)
	close(recovered)
	checkRejected(rootcoordpb.RootCoord_ListDatabases_FullMethodName)
}

func TestStopBeforeAllocatorsReady(t *testing.T) {
	paramtable.Init()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	listener, err := netutil.NewListener(netutil.OptIP("127.0.0.1"), netutil.OptPort(0))
	require.NoError(t, err)
	s := &Server{
		ctx: ctx, cancel: cancel, listener: listener, mixCoord: &mockMix{},
		allocatorsReady: make(chan struct{}), recoveryDone: make(chan struct{}),
		grpcServing: make(chan struct{}), grpcErrChan: make(chan error, 1),
	}
	s.initGrpcServer()
	require.NoError(t, s.start())
	require.NoError(t, s.Stop())
	require.False(t, s.grpcReady.Load())
	ln, err := netutil.NewListener(netutil.OptPort(listener.Port()))
	require.NoError(t, err)
	ln.Close()
}

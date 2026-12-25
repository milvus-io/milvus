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
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/util/grpcclient"
	"github.com/milvus-io/milvus/pkg/v3/proto/rootcoordpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/netutil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type recoveringMix struct{ mockMix }

type assignmentServer struct {
	streamingpb.UnimplementedStreamingCoordAssignmentServiceServer
}

func (m *recoveringMix) RegisterStreamingCoordGRPCService(server *grpc.Server) {
	streamingpb.RegisterStreamingCoordAssignmentServiceServer(server, &assignmentServer{})
}

func (s *assignmentServer) AssignmentDiscover(stream streamingpb.StreamingCoordAssignmentService_AssignmentDiscoverServer) error {
	return stream.Send(&streamingpb.AssignmentDiscoverResponse{})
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
	streamCall := func() error {
		stream, err := streamingpb.NewStreamingCoordAssignmentServiceClient(conn).AssignmentDiscover(ctx)
		if err != nil {
			return err
		}
		_, err = stream.Recv()
		return err
	}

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
	require.ErrorIs(t, streamCall(), grpcclient.ErrMixCoordRecovering)
	id, err := client.AllocID(ctx, &rootcoordpb.AllocIDRequest{Count: 1})
	require.NoError(t, err)
	require.EqualValues(t, 456, id.GetID())
	select {
	case <-s.grpcServing:
		t.Fatal("extension engine released before recovery")
	default:
	}

	close(recovered)
	resp, err := client.ListDatabases(ctx, &milvuspb.ListDatabasesRequest{})
	require.NoError(t, merr.CheckRPCCall(resp, err))
	require.NoError(t, streamCall())
	require.NoError(t, s.waitGrpcServing(ctx))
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

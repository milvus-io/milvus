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

package grpcproxy

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestQueryContextForwarding(t *testing.T) {
	ctx := t.Context()
	component := mocks.NewMockProxy(t)
	server := &Server{proxy: component}
	req := &milvuspb.QueryContextRequest{DbName: "events", CollectionName: "steps"}
	expected := &milvuspb.QueryContextResults{Status: merr.Success(), SessionTs: 123}
	component.EXPECT().QueryContext(ctx, req).Return(expected, nil).Once()
	result, err := server.QueryContext(ctx, req)
	require.NoError(t, err)
	require.Same(t, expected, result)
}

// A pre-QueryContext server has no method descriptor for the RPC.
// Exercise actual gRPC dispatch so a silent downgrade to Query fails this test.
func TestQueryContextOldServer(t *testing.T) {
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	desc := milvuspb.MilvusService_ServiceDesc
	desc.Methods = nil
	for _, m := range milvuspb.MilvusService_ServiceDesc.Methods {
		if m.MethodName != "QueryContext" {
			desc.Methods = append(desc.Methods, m)
		}
	}
	component := mocks.NewMockProxy(t)
	server.RegisterService(&desc, &Server{proxy: component})
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	conn, err := grpc.NewClient("passthrough:///legacy", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	require.NoError(t, err)
	defer conn.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	client := milvuspb.NewMilvusServiceClient(conn)
	result, err := client.QueryContext(ctx, &milvuspb.QueryContextRequest{CollectionName: "events"})
	require.Nil(t, result)
	require.Equal(t, codes.Unimplemented, status.Code(err))
	require.Contains(t, status.Convert(err).Message(), "QueryContext")
	component.AssertNotCalled(t, "Query", mock.Anything, mock.Anything)

	// The same connection still serves the legacy Query method.
	component.EXPECT().Query(mock.Anything, mock.MatchedBy(func(q *milvuspb.QueryRequest) bool {
		return q.GetCollectionName() == "events" && q.GetExpr() == "id == 7"
	})).Return(&milvuspb.QueryResults{Status: merr.Success(), SessionTs: 123}, nil).Once()
	rows, err := client.Query(ctx, &milvuspb.QueryRequest{CollectionName: "events", Expr: "id == 7"})
	require.NoError(t, err)
	require.EqualValues(t, 123, rows.GetSessionTs())
}

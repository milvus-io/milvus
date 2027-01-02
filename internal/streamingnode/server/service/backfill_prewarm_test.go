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

package service

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/interceptor"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
)

type backfillPrewarmWAL struct{ wal.WAL }

func (*backfillPrewarmWAL) StartBackfillPrewarm(context.Context, *streamingpb.StartBackfillPrewarmRequest) (*streamingpb.StartBackfillPrewarmResponse, error) {
	panic("unpatched")
}

func (*backfillPrewarmWAL) QueryBackfillPrewarmState(context.Context, *streamingpb.QueryBackfillPrewarmStateRequest) (*streamingpb.QueryBackfillPrewarmStateResponse, error) {
	panic("unpatched")
}

func TestBackfillPrewarmServiceTransport(t *testing.T) {
	mockey.PatchConvey("StartBackfillPrewarm and QueryBackfillPrewarmState transport and validation", t, func() {
		var ownershipErr error
		var provider wal.WAL = &backfillPrewarmWAL{}
		mockey.Mock((*analyzerManager).GetAvailableWAL).To(func(_ *analyzerManager, channel types.PChannelInfo) (wal.WAL, error) {
			require.Equal(t, "p", channel.Name)
			require.EqualValues(t, 2, channel.Term)
			return provider, ownershipErr
		}).Build()
		startCalls := mockey.Mock((*backfillPrewarmWAL).StartBackfillPrewarm).To(func(_ *backfillPrewarmWAL, _ context.Context, req *streamingpb.StartBackfillPrewarmRequest) (*streamingpb.StartBackfillPrewarmResponse, error) {
			require.Equal(t, "p_1v0", req.GetVchannel())
			require.EqualValues(t, 10, req.GetIndexId())
			return &streamingpb.StartBackfillPrewarmResponse{
				State: streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_LOADING_BASE,
			}, nil
		}).Build()
		queryCalls := mockey.Mock((*backfillPrewarmWAL).QueryBackfillPrewarmState).To(func(_ *backfillPrewarmWAL, _ context.Context, req *streamingpb.QueryBackfillPrewarmStateRequest) (*streamingpb.QueryBackfillPrewarmStateResponse, error) {
			return &streamingpb.QueryBackfillPrewarmStateResponse{
				State:            streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_CAUGHT_UP,
				ReplayedTimeTick: 120,
				ObservedTimeTick: 125,
			}, nil
		}).Build()

		listener := bufconn.Listen(1024 * 1024)
		server := grpc.NewServer(grpc.UnaryInterceptor(interceptor.NewServiceUnaryServerInterceptor()))
		streamingpb.RegisterStreamingNodeHandlerServiceServer(server, NewHandlerService(&analyzerManager{}))
		go server.Serve(listener)
		defer server.Stop()

		conn, err := grpc.NewClient("passthrough:///backfill",
			grpc.WithUnaryInterceptor(interceptor.NewServiceUnaryClientInterceptor()),
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return listener.Dial() }))
		require.NoError(t, err)
		defer conn.Close()
		client := streamingpb.NewStreamingNodeHandlerServiceClient(conn)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		pchannel := &streamingpb.PChannelInfo{Name: "p", Term: 2}
		startResp, err := client.StartBackfillPrewarm(ctx, &streamingpb.StartBackfillPrewarmRequest{
			Pchannel:     pchannel,
			Vchannel:     "p_1v0",
			CollectionId: 1,
			IndexId:      10,
			CutTimeTick:  100,
		})
		require.NoError(t, err)
		require.Equal(t, streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_LOADING_BASE, startResp.GetState())

		queryResp, err := client.QueryBackfillPrewarmState(ctx, &streamingpb.QueryBackfillPrewarmStateRequest{
			Pchannel:     pchannel,
			Vchannel:     "p_1v0",
			CollectionId: 1,
			IndexId:      10,
		})
		require.NoError(t, err)
		require.Equal(t, streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_CAUGHT_UP, queryResp.GetState())
		require.EqualValues(t, 120, queryResp.GetReplayedTimeTick())
		require.EqualValues(t, 125, queryResp.GetObservedTimeTick())

		// Wrong streaming node ownership error propagates cleanly.
		ownershipErr = status.NewUnmatchedChannelTerm("p", 2, 3)
		_, err = client.StartBackfillPrewarm(ctx, &streamingpb.StartBackfillPrewarmRequest{
			Pchannel: pchannel, Vchannel: "p_1v0", CollectionId: 1, IndexId: 10,
		})
		require.True(t, status.AsStreamingError(err).IsWrongStreamingNode())

		// Unsupported WAL returns unrecoverable error.
		ownershipErr = nil
		provider = &fieldAnalyzerWAL{}
		_, err = client.QueryBackfillPrewarmState(ctx, &streamingpb.QueryBackfillPrewarmStateRequest{
			Pchannel: pchannel, Vchannel: "p_1v0", IndexId: 10,
		})
		require.True(t, status.AsStreamingError(err).IsUnrecoverable())

		// Invalid inputs rejected with InvalidArgument before touching walManager.
		for _, invalid := range []*streamingpb.StartBackfillPrewarmRequest{
			{},
			{Pchannel: pchannel, Vchannel: "invalid", IndexId: 10},
			{Pchannel: &streamingpb.PChannelInfo{Name: "other"}, Vchannel: "p_1v0", IndexId: 10},
			{Pchannel: pchannel, Vchannel: "p_1v0", CollectionId: 2, IndexId: 10},
			{Pchannel: pchannel, Vchannel: "p_1v0", CollectionId: 1, IndexId: 0},
		} {
			_, err = client.StartBackfillPrewarm(ctx, invalid)
			require.True(t, status.AsStreamingError(err).IsInvalidArgument(), "%v", err)
		}
		for _, invalid := range []*streamingpb.QueryBackfillPrewarmStateRequest{
			{},
			{Pchannel: pchannel, Vchannel: "invalid"},
			{Pchannel: &streamingpb.PChannelInfo{Name: "other"}, Vchannel: "p_1v0"},
			{Pchannel: pchannel, Vchannel: "p_1v0", CollectionId: 2},
			{Pchannel: pchannel, Vchannel: "p_1v0", IndexId: -1},
		} {
			_, err = client.QueryBackfillPrewarmState(ctx, invalid)
			require.True(t, status.AsStreamingError(err).IsInvalidArgument(), "%v", err)
		}
		require.Equal(t, 1, startCalls.Times())
		require.Equal(t, 1, queryCalls.Times())
	})
}

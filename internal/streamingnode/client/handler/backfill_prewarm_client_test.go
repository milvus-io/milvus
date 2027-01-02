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

package handler

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/milvus-io/milvus/internal/streamingnode/client/handler/registry"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/contextutil"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type backfillPrewarmRPC struct {
	streamingpb.StreamingNodeHandlerServiceClient
}

func (*backfillPrewarmRPC) StartBackfillPrewarm(context.Context, *streamingpb.StartBackfillPrewarmRequest, ...grpc.CallOption) (*streamingpb.StartBackfillPrewarmResponse, error) {
	panic("unpatched")
}

func (*backfillPrewarmRPC) QueryBackfillPrewarmState(context.Context, *streamingpb.QueryBackfillPrewarmStateRequest, ...grpc.CallOption) (*streamingpb.QueryBackfillPrewarmStateResponse, error) {
	panic("unpatched")
}

type localBackfillWAL struct{ wal.WAL }

func (*localBackfillWAL) StartBackfillPrewarm(context.Context, *streamingpb.StartBackfillPrewarmRequest) (*streamingpb.StartBackfillPrewarmResponse, error) {
	return &streamingpb.StartBackfillPrewarmResponse{
		State: streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_LOADING_BASE,
	}, nil
}

func (*localBackfillWAL) QueryBackfillPrewarmState(context.Context, *streamingpb.QueryBackfillPrewarmStateRequest) (*streamingpb.QueryBackfillPrewarmStateResponse, error) {
	return &streamingpb.QueryBackfillPrewarmStateResponse{
		State:            streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_CAUGHT_UP,
		ReplayedTimeTick: 50,
		ObservedTimeTick: 55,
	}, nil
}

func TestBackfillPrewarmClientRemoteMigrationRetry(t *testing.T) {
	mockey.PatchConvey("retries on pchannel migration without mutating caller request", t, func() {
		term := int64(1)
		mockey.Mock(registry.GetLocalAvailableWAL).Return(nil, registry.ErrNoStreamingNodeDeployed).Build()
		mockey.Mock((*analyzerWatcher).Get).To(func(*analyzerWatcher, context.Context, string) *types.PChannelInfoAssigned {
			return &types.PChannelInfoAssigned{
				Channel: types.PChannelInfo{Name: "p", Term: term, AccessMode: types.AccessModeRW},
				Node:    types.StreamingNodeInfo{ServerID: 10 + term},
			}
		}).Build()
		mockey.Mock((*analyzerWatcher).Watch).To(func(_ *analyzerWatcher, _ context.Context, _ string, _ *types.PChannelInfoAssigned) error {
			term++
			return nil
		}).Build()
		reports := mockey.Mock((*analyzerTrigger).ReportAssignmentError).Return(nil).Build()
		mockey.Mock((*analyzerService).GetService).Return(&backfillPrewarmRPC{}, nil).Build()

		startCalls := 0
		mockey.Mock((*backfillPrewarmRPC).StartBackfillPrewarm).To(func(_ *backfillPrewarmRPC, ctx context.Context, req *streamingpb.StartBackfillPrewarmRequest, _ ...grpc.CallOption) (*streamingpb.StartBackfillPrewarmResponse, error) {
			startCalls++
			node, ok := contextutil.GetPickServerID(ctx)
			require.True(t, ok)
			require.Equal(t, 10+term, node)
			require.Equal(t, term, req.GetPchannel().GetTerm())
			if startCalls == 1 {
				return nil, status.NewChannelNotExist("moved")
			}
			return &streamingpb.StartBackfillPrewarmResponse{
				State: streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_LOADING_BASE,
			}, nil
		}).Build()
		mockey.Mock((*backfillPrewarmRPC).QueryBackfillPrewarmState).To(func(_ *backfillPrewarmRPC, _ context.Context, req *streamingpb.QueryBackfillPrewarmStateRequest, _ ...grpc.CallOption) (*streamingpb.QueryBackfillPrewarmStateResponse, error) {
			require.Equal(t, term, req.GetPchannel().GetTerm())
			return &streamingpb.QueryBackfillPrewarmStateResponse{
				State:            streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_REPLAYING,
				ReplayedTimeTick: 100,
			}, nil
		}).Build()

		client := &handlerClientImpl{
			lifetime:         typeutil.NewLifetime(),
			watcher:          &analyzerWatcher{},
			service:          &analyzerService{},
			rebalanceTrigger: &analyzerTrigger{},
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		startReq := &streamingpb.StartBackfillPrewarmRequest{Vchannel: "p_1v0", CollectionId: 1, IndexId: 9, CutTimeTick: 80}
		resp, err := client.StartBackfillPrewarm(ctx, startReq)
		require.NoError(t, err)
		require.Nil(t, startReq.Pchannel, "caller request must not be mutated")
		require.Equal(t, streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_LOADING_BASE, resp.GetState())
		require.Equal(t, 2, startCalls)
		require.Equal(t, 1, reports.Times())

		queryReq := &streamingpb.QueryBackfillPrewarmStateRequest{Vchannel: "p_1v0", CollectionId: 1, IndexId: 9}
		qResp, err := client.QueryBackfillPrewarmState(ctx, queryReq)
		require.NoError(t, err)
		require.Nil(t, queryReq.Pchannel)
		require.Equal(t, streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_REPLAYING, qResp.GetState())
	})
}

func TestBackfillPrewarmClientLocalBypassAndValidation(t *testing.T) {
	mockey.PatchConvey("bypasses gRPC when local RW WAL is available and validates inputs", t, func() {
		mockey.Mock(registry.GetLocalAvailableWAL).Return(&localBackfillWAL{}, nil).Build()
		mockey.Mock((*analyzerWatcher).Get).To(func(*analyzerWatcher, context.Context, string) *types.PChannelInfoAssigned {
			return &types.PChannelInfoAssigned{
				Channel: types.PChannelInfo{Name: "p", Term: 3, AccessMode: types.AccessModeRW},
				Node:    types.StreamingNodeInfo{ServerID: 1},
			}
		}).Build()

		client := &handlerClientImpl{
			lifetime: typeutil.NewLifetime(),
			watcher:  &analyzerWatcher{},
		}
		ctx := context.Background()

		resp, err := client.StartBackfillPrewarm(ctx, &streamingpb.StartBackfillPrewarmRequest{Vchannel: "p_1v0", CollectionId: 1, IndexId: 7})
		require.NoError(t, err)
		require.Equal(t, streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_LOADING_BASE, resp.GetState())

		qResp, err := client.QueryBackfillPrewarmState(ctx, &streamingpb.QueryBackfillPrewarmStateRequest{Vchannel: "p_1v0", CollectionId: 1, IndexId: 7})
		require.NoError(t, err)
		require.Equal(t, streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_CAUGHT_UP, qResp.GetState())

		// Input validation rejects bad vchannels, collection mismatch, and non-positive index ID.
		_, err = client.StartBackfillPrewarm(ctx, &streamingpb.StartBackfillPrewarmRequest{Vchannel: "bad", IndexId: 7})
		require.True(t, status.AsStreamingError(err).IsInvalidArgument())
		_, err = client.StartBackfillPrewarm(ctx, &streamingpb.StartBackfillPrewarmRequest{Vchannel: "p_1v0", CollectionId: 2, IndexId: 7})
		require.True(t, status.AsStreamingError(err).IsInvalidArgument())
		_, err = client.StartBackfillPrewarm(ctx, &streamingpb.StartBackfillPrewarmRequest{Vchannel: "p_1v0", CollectionId: 1, IndexId: 0})
		require.True(t, status.AsStreamingError(err).IsInvalidArgument())
		_, err = client.QueryBackfillPrewarmState(ctx, &streamingpb.QueryBackfillPrewarmStateRequest{Vchannel: "p_1v0", IndexId: -1})
		require.True(t, status.AsStreamingError(err).IsInvalidArgument())

		// Closed client returns OnShutdownError.
		client.lifetime.SetState(typeutil.LifetimeStateStopped)
		_, err = client.StartBackfillPrewarm(ctx, &streamingpb.StartBackfillPrewarmRequest{Vchannel: "p_1v0", IndexId: 7})
		require.True(t, status.AsStreamingError(err).IsOnShutdown())
		_, err = client.QueryBackfillPrewarmState(ctx, &streamingpb.QueryBackfillPrewarmStateRequest{Vchannel: "p_1v0", IndexId: 7})
		require.True(t, status.AsStreamingError(err).IsOnShutdown())
	})
}

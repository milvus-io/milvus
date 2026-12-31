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

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/streamingnode/client/handler/registry"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type backfillPrewarmLocalWAL interface {
	StartBackfillPrewarm(context.Context, *streamingpb.StartBackfillPrewarmRequest) (*streamingpb.StartBackfillPrewarmResponse, error)
	QueryBackfillPrewarmState(context.Context, *streamingpb.QueryBackfillPrewarmStateRequest) (*streamingpb.QueryBackfillPrewarmStateResponse, error)
}

func (hc *handlerClientImpl) StartBackfillPrewarm(
	ctx context.Context,
	req *streamingpb.StartBackfillPrewarmRequest,
) (*streamingpb.StartBackfillPrewarmResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !hc.lifetime.Add(typeutil.LifetimeStateWorking) {
		return nil, status.NewOnShutdownError("handler client is closing")
	}
	defer hc.lifetime.Done()

	pchannel, collectionID, _, err := funcutil.ParseVChannel(req.GetVchannel())
	if err != nil || collectionID == 0 {
		return nil, status.NewInvalidArgument("start backfill prewarm requires a canonical collection vchannel")
	}
	if req.GetCollectionId() != 0 && req.GetCollectionId() != collectionID {
		return nil, status.NewInvalidArgument("collection_id %d does not match vchannel %s", req.GetCollectionId(), req.GetVchannel())
	}
	if req.GetIndexId() <= 0 {
		return nil, status.NewInvalidArgument("start backfill prewarm requires positive index_id")
	}

	logger := mlog.With(mlog.FieldPChannel(pchannel), mlog.FieldVChannel(req.GetVchannel()), mlog.String("handler", "backfill-prewarm"))
	response, err := hc.createHandlerAfterStreamingNodeReady(ctx, logger, pchannel, func(ctx context.Context, assign *types.PChannelInfoAssigned) (any, error) {
		if assign.Channel.AccessMode != types.AccessModeRW {
			return nil, status.NewInner("backfill prewarm requires an RW channel")
		}
		request := proto.Clone(req).(*streamingpb.StartBackfillPrewarmRequest)
		request.Pchannel = types.NewProtoFromPChannelInfo(assign.Channel)
		localWAL, err := registry.GetLocalAvailableWAL(assign.Channel)
		if err == nil {
			provider, ok := wal.Unwrap(localWAL).(backfillPrewarmLocalWAL)
			if !ok {
				return nil, status.NewUnrecoverableError("local WAL does not support backfill prewarm")
			}
			return provider.StartBackfillPrewarm(ctx, request)
		}
		if !shouldUseRemoteWAL(err) {
			return nil, err
		}
		client, err := hc.service.GetService(ctx)
		if err != nil {
			return nil, err
		}
		return client.StartBackfillPrewarm(ctx, request)
	})
	if err != nil {
		return nil, err
	}
	return response.(*streamingpb.StartBackfillPrewarmResponse), nil
}

func (hc *handlerClientImpl) QueryBackfillPrewarmState(
	ctx context.Context,
	req *streamingpb.QueryBackfillPrewarmStateRequest,
) (*streamingpb.QueryBackfillPrewarmStateResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !hc.lifetime.Add(typeutil.LifetimeStateWorking) {
		return nil, status.NewOnShutdownError("handler client is closing")
	}
	defer hc.lifetime.Done()

	pchannel, collectionID, _, err := funcutil.ParseVChannel(req.GetVchannel())
	if err != nil || collectionID == 0 {
		return nil, status.NewInvalidArgument("query backfill prewarm state requires a canonical collection vchannel")
	}
	if req.GetCollectionId() != 0 && req.GetCollectionId() != collectionID {
		return nil, status.NewInvalidArgument("collection_id %d does not match vchannel %s", req.GetCollectionId(), req.GetVchannel())
	}
	if req.GetIndexId() < 0 {
		return nil, status.NewInvalidArgument("index_id must be nonnegative")
	}

	logger := mlog.With(mlog.FieldPChannel(pchannel), mlog.FieldVChannel(req.GetVchannel()), mlog.String("handler", "backfill-prewarm"))
	response, err := hc.createHandlerAfterStreamingNodeReady(ctx, logger, pchannel, func(ctx context.Context, assign *types.PChannelInfoAssigned) (any, error) {
		if assign.Channel.AccessMode != types.AccessModeRW {
			return nil, status.NewInner("backfill prewarm state query requires an RW channel")
		}
		request := proto.Clone(req).(*streamingpb.QueryBackfillPrewarmStateRequest)
		request.Pchannel = types.NewProtoFromPChannelInfo(assign.Channel)
		localWAL, err := registry.GetLocalAvailableWAL(assign.Channel)
		if err == nil {
			provider, ok := wal.Unwrap(localWAL).(backfillPrewarmLocalWAL)
			if !ok {
				return nil, status.NewUnrecoverableError("local WAL does not support backfill prewarm")
			}
			return provider.QueryBackfillPrewarmState(ctx, request)
		}
		if !shouldUseRemoteWAL(err) {
			return nil, err
		}
		client, err := hc.service.GetService(ctx)
		if err != nil {
			return nil, err
		}
		return client.QueryBackfillPrewarmState(ctx, request)
	})
	if err != nil {
		return nil, err
	}
	return response.(*streamingpb.QueryBackfillPrewarmStateResponse), nil
}

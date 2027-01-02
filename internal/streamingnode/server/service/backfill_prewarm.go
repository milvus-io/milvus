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

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
)

type backfillPrewarmProvider interface {
	StartBackfillPrewarm(context.Context, *streamingpb.StartBackfillPrewarmRequest) (*streamingpb.StartBackfillPrewarmResponse, error)
	QueryBackfillPrewarmState(context.Context, *streamingpb.QueryBackfillPrewarmStateRequest) (*streamingpb.QueryBackfillPrewarmStateResponse, error)
}

func (hs *handlerServiceImpl) StartBackfillPrewarm(
	ctx context.Context,
	req *streamingpb.StartBackfillPrewarmRequest,
) (*streamingpb.StartBackfillPrewarmResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	pchannel, collectionID, _, err := funcutil.ParseVChannel(req.GetVchannel())
	if err != nil || collectionID == 0 || req.GetPchannel() == nil || req.GetPchannel().GetName() != pchannel {
		return nil, status.NewInvalidArgument("start backfill prewarm requires a canonical collection vchannel and matching pchannel")
	}
	if req.GetCollectionId() != 0 && req.GetCollectionId() != collectionID {
		return nil, status.NewInvalidArgument("collection_id %d does not match vchannel %s", req.GetCollectionId(), req.GetVchannel())
	}
	if req.GetIndexId() <= 0 {
		return nil, status.NewInvalidArgument("start backfill prewarm requires positive index_id")
	}
	raw, err := hs.walManager.GetAvailableWAL(types.NewPChannelInfoFromProto(req.GetPchannel()))
	if err != nil {
		return nil, err
	}
	provider, ok := wal.Unwrap(raw).(backfillPrewarmProvider)
	if !ok {
		return nil, status.NewUnrecoverableError("WAL does not support backfill prewarm")
	}
	return provider.StartBackfillPrewarm(ctx, req)
}

func (hs *handlerServiceImpl) QueryBackfillPrewarmState(
	ctx context.Context,
	req *streamingpb.QueryBackfillPrewarmStateRequest,
) (*streamingpb.QueryBackfillPrewarmStateResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	pchannel, collectionID, _, err := funcutil.ParseVChannel(req.GetVchannel())
	if err != nil || collectionID == 0 || req.GetPchannel() == nil || req.GetPchannel().GetName() != pchannel {
		return nil, status.NewInvalidArgument("query backfill prewarm state requires a canonical collection vchannel and matching pchannel")
	}
	if req.GetCollectionId() != 0 && req.GetCollectionId() != collectionID {
		return nil, status.NewInvalidArgument("collection_id %d does not match vchannel %s", req.GetCollectionId(), req.GetVchannel())
	}
	if req.GetIndexId() < 0 {
		return nil, status.NewInvalidArgument("index_id must be nonnegative")
	}
	raw, err := hs.walManager.GetAvailableWAL(types.NewPChannelInfoFromProto(req.GetPchannel()))
	if err != nil {
		return nil, err
	}
	provider, ok := wal.Unwrap(raw).(backfillPrewarmProvider)
	if !ok {
		return nil, status.NewUnrecoverableError("WAL does not support backfill prewarm")
	}
	return provider.QueryBackfillPrewarmState(ctx, req)
}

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

package adaptor

import (
	"context"

	snpkindex "github.com/milvus-io/milvus/internal/streamingnode/server/pkindex"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func (w *walAdaptorImpl) StartBackfillPrewarm(
	ctx context.Context,
	req *streamingpb.StartBackfillPrewarmRequest,
) (*streamingpb.StartBackfillPrewarmResponse, error) {
	rec, done, err := w.acquirePKIndexForPrewarm(ctx)
	if err != nil {
		return nil, err
	}
	defer done()
	return rec.StartBackfillPrewarm(ctx, req)
}

func (w *walAdaptorImpl) QueryBackfillPrewarmState(
	ctx context.Context,
	req *streamingpb.QueryBackfillPrewarmStateRequest,
) (*streamingpb.QueryBackfillPrewarmStateResponse, error) {
	rec, done, err := w.acquirePKIndexForPrewarm(ctx)
	if err != nil {
		return nil, err
	}
	defer done()
	return rec.QueryBackfillPrewarmState(ctx, req)
}

func (w *walAdaptorImpl) acquirePKIndexForPrewarm(ctx context.Context) (*snpkindex.Recovery, func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if !w.lifetime.Add(typeutil.LifetimeStateWorking) {
		return nil, nil, status.NewOnShutdownError("WAL is closing")
	}
	if w.rwWALImpls.Channel().AccessMode != types.AccessModeRW {
		w.lifetime.Done()
		return nil, nil, status.NewUnrecoverableError("backfill prewarm requires the primary RW WAL")
	}
	if w.param == nil || w.param.RecoveryStorage == nil || w.param.RecoveryStorage.PKIndex() == nil {
		w.lifetime.Done()
		return nil, nil, status.NewUnrecoverableError("primary key index is disabled on this WAL")
	}
	return w.param.RecoveryStorage.PKIndex(), w.lifetime.Done, nil
}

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
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/mocks/streamingnode/server/wal/mock_recovery"
	snpkindex "github.com/milvus-io/milvus/internal/streamingnode/server/pkindex"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestWALAdaptorBackfillPrewarm(t *testing.T) {
	mockey.PatchConvey("walAdaptorImpl delegates backfill prewarm RPCs and checks lifecycle", t, func() {
		channel := types.PChannelInfo{Name: "p", Term: 1, AccessMode: types.AccessModeRW}
		mockey.Mock((*analyzerWALTest).Channel).To(func(*analyzerWALTest) types.PChannelInfo { return channel }).Build()

		ctx := context.Background()
		env := snpkindex.NewFakeEnv(t, t.TempDir())
		rec, err := snpkindex.Recover(ctx, env.Manager, snpkindex.RecoveryParam{
			PChannelConfig: snpkindex.PChannelConfig{
				PChannel: channel,
				Seed:     10,
			},
		})
		require.NoError(t, err)
		require.NoError(t, rec.Run(ctx))
		defer rec.Close(ctx)

		rs := mock_recovery.NewMockRecoveryStorage(t)
		rs.EXPECT().PKIndex().Return(rec).Maybe()
		w := &walAdaptorImpl{
			roWALAdaptorImpl: &roWALAdaptorImpl{lifetime: typeutil.NewLifetime()},
			rwWALImpls:       &analyzerWALTest{},
			param:            &interceptors.InterceptorBuildParam{RecoveryStorage: rs},
		}

		// Query on unpinned vchannel returns UNKNOWN.
		qResp, err := w.QueryBackfillPrewarmState(ctx, &streamingpb.QueryBackfillPrewarmStateRequest{
			Vchannel: "p_1v0",
			IndexId:  100,
		})
		require.NoError(t, err)
		require.Equal(t, streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_UNKNOWN, qResp.GetState())

		// Start on unpinned vchannel returns unrecoverable error.
		_, err = w.StartBackfillPrewarm(ctx, &streamingpb.StartBackfillPrewarmRequest{
			Vchannel:     "p_1v0",
			CollectionId: 1,
			IndexId:      100,
			CutTimeTick:  50,
		})
		require.Error(t, err)
		require.True(t, status.AsStreamingError(err).IsUnrecoverable())

		// Disabled PKIndex returns unrecoverable error.
		rsDisabled := mock_recovery.NewMockRecoveryStorage(t)
		rsDisabled.EXPECT().PKIndex().Return(nil)
		w.param.RecoveryStorage = rsDisabled
		_, err = w.QueryBackfillPrewarmState(ctx, &streamingpb.QueryBackfillPrewarmStateRequest{Vchannel: "p_1v0"})
		require.True(t, status.AsStreamingError(err).IsUnrecoverable())

		// RO mode returns unrecoverable error.
		w.param.RecoveryStorage = rs
		channel.AccessMode = types.AccessModeRO
		_, err = w.StartBackfillPrewarm(ctx, &streamingpb.StartBackfillPrewarmRequest{Vchannel: "p_1v0", IndexId: 100})
		require.True(t, status.AsStreamingError(err).IsUnrecoverable())

		// Canceled context propagates.
		channel.AccessMode = types.AccessModeRW
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		_, err = w.QueryBackfillPrewarmState(canceled, &streamingpb.QueryBackfillPrewarmStateRequest{Vchannel: "p_1v0"})
		require.ErrorIs(t, err, context.Canceled)

		// Closing WAL returns OnShutdownError.
		w.lifetime.SetState(typeutil.LifetimeStateStopped)
		_, err = w.StartBackfillPrewarm(ctx, &streamingpb.StartBackfillPrewarmRequest{Vchannel: "p_1v0", IndexId: 100})
		require.True(t, status.AsStreamingError(err).IsOnShutdown())
	})
}

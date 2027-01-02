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

package streaming

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/mocks/streamingnode/client/mock_handler"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
)

func TestPKIndexBackfillClientDelegation(t *testing.T) {
	mockey.PatchConvey("WALAccesser.PKIndexBackfillClient delegates to handlerClient", t, func() {
		h := &mock_handler.MockHandlerClient{}
		mockey.Mock((*mock_handler.MockHandlerClient).StartBackfillPrewarm).To(func(_ *mock_handler.MockHandlerClient, _ context.Context, req *streamingpb.StartBackfillPrewarmRequest) (*streamingpb.StartBackfillPrewarmResponse, error) {
			require.Equal(t, "p_1v0", req.GetVchannel())
			return &streamingpb.StartBackfillPrewarmResponse{
				State: streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_LOADING_BASE,
			}, nil
		}).Build()
		mockey.Mock((*mock_handler.MockHandlerClient).QueryBackfillPrewarmState).To(func(_ *mock_handler.MockHandlerClient, _ context.Context, req *streamingpb.QueryBackfillPrewarmStateRequest) (*streamingpb.QueryBackfillPrewarmStateResponse, error) {
			require.Equal(t, "p_1v0", req.GetVchannel())
			return &streamingpb.QueryBackfillPrewarmStateResponse{
				State:            streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_CAUGHT_UP,
				ReplayedTimeTick: 100,
			}, nil
		}).Build()

		w := &walAccesserImpl{handlerClient: h}
		startResp, err := w.PKIndexBackfillClient().StartBackfillPrewarm(context.Background(), &streamingpb.StartBackfillPrewarmRequest{
			Vchannel: "p_1v0",
			IndexId:  10,
		})
		require.NoError(t, err)
		require.Equal(t, streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_LOADING_BASE, startResp.GetState())

		queryResp, err := w.PKIndexBackfillClient().QueryBackfillPrewarmState(context.Background(), &streamingpb.QueryBackfillPrewarmStateRequest{
			Vchannel: "p_1v0",
			IndexId:  10,
		})
		require.NoError(t, err)
		require.Equal(t, streamingpb.BackfillPrewarmState_BACKFILL_PREWARM_STATE_CAUGHT_UP, queryResp.GetState())
		require.EqualValues(t, 100, queryResp.GetReplayedTimeTick())

		require.Nil(t, (&noopWALAccesser{}).PKIndexBackfillClient())
	})
}

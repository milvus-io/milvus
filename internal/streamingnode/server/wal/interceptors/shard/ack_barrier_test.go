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

package shard

import (
	"context"
	"fmt"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/mocks/streamingnode/server/wal/interceptors/shard/mock_shards"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/shard/shards"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
)

func TestAckModeDoesNotIntroduceAllocationFence(t *testing.T) {
	// No manager is installed: a message without shard semantics must never
	// call allocation/Flush APIs, regardless of its ACK strength or scope.
	impl := &shardInterceptor{}
	impl.initOpTable()
	for _, mode := range []message.BroadcastAckMode{message.BroadcastAckModeNone, message.BroadcastAckModeSyncUp, message.BroadcastAckModeBarrier} {
		for _, channel := range []string{"p_1v0", "p_vcchan", "p"} {
			t.Run(mode.String()+"/"+channel, func(t *testing.T) {
				builder := message.NewCreateIndexMessageBuilderV2().WithHeader(&message.CreateIndexMessageHeader{CollectionId: 1}).WithBody(&message.CreateIndexMessageBody{})
				if channel == "p" {
					builder.WithClusterLevelBroadcast(message.ClusterChannels{Channels: []string{"p"}, ControlChannel: "p_vcchan"}, message.OptBuildBroadcastAckMode(mode))
				} else {
					builder.WithBroadcast([]string{channel}, message.OptBuildBroadcastAckMode(mode))
				}
				msg := builder.MustBuildBroadcast().WithBroadcastID(42).SplitIntoMutableMessage()[0].WithTimeTick(100)
				called := false
				_, err := impl.DoAppend(t.Context(), msg, func(context.Context, message.MutableMessage) (message.MessageID, error) {
					called = true
					return rmq.NewRmqID(1), nil
				})
				require.NoError(t, err)
				require.True(t, called)
			})
		}
	}
}

func TestSnapshotAndTruncateFenceIndependentlyOfAckMode(t *testing.T) {
	for _, mode := range []message.BroadcastAckMode{message.BroadcastAckModeNone, message.BroadcastAckModeSyncUp, message.BroadcastAckModeBarrier} {
		for _, truncate := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/truncate=%v", mode, truncate), func(t *testing.T) {
				manager := &mock_shards.MockShardManager{}
				impl := &shardInterceptor{shardManager: manager}
				impl.initOpTable()
				var broadcast message.BroadcastMutableMessage
				if truncate {
					broadcast = message.NewTruncateCollectionMessageBuilderV2().WithHeader(&message.TruncateCollectionMessageHeader{CollectionId: 1}).WithBody(&message.TruncateCollectionMessageBody{}).WithBroadcast([]string{"p_1v0"}, message.OptBuildBroadcastAckMode(mode)).MustBuildBroadcast()
				} else {
					broadcast = message.NewCreateSnapshotMessageBuilderV2().WithHeader(&message.CreateSnapshotMessageHeader{CollectionId: 1}).WithBody(&message.CreateSnapshotMessageBody{}).WithBroadcast([]string{"p_1v0"}, message.OptBuildBroadcastAckMode(mode)).MustBuildBroadcast()
				}
				msg := broadcast.WithBroadcastID(42).SplitIntoMutableMessage()[0].WithTimeTick(100)
				calls := 0
				var failure error
				patch := mockey.Mock((*mock_shards.MockShardManager).FlushAndFenceSegmentAllocUntil).To(func(_ *mock_shards.MockShardManager, id int64, tick uint64) ([]int64, error) {
					require.EqualValues(t, 1, id)
					require.EqualValues(t, 100, tick)
					calls++
					return []int64{10}, failure
				}).Build()
				defer patch.UnPatch()
				_, err := impl.DoAppend(t.Context(), msg, func(_ context.Context, m message.MutableMessage) (message.MessageID, error) {
					require.Equal(t, 1, calls, "fence must run exactly once before append")
					if truncate {
						require.Equal(t, []int64{10}, message.MustAsMutableTruncateCollectionMessageV2(m).Header().GetSegmentIds())
					}
					return rmq.NewRmqID(1), nil
				})
				require.NoError(t, err)
				require.Equal(t, 1, calls)
				failure = shards.ErrCollectionNotFound
				_, err = impl.DoAppend(t.Context(), msg, func(context.Context, message.MutableMessage) (message.MessageID, error) {
					t.Fatal("failed message-specific fence must prevent append")
					return nil, nil
				})
				require.Error(t, err)
			})
		}
	}
}

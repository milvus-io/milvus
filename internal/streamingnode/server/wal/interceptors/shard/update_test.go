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
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/mocks/streamingnode/server/wal/interceptors/shard/mock_shards"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/shard/shards"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/splitstate"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
)

func TestPKUpdateAppendValidation(t *testing.T) {
	for _, name := range []string{"missing_version", "wrong_collection", "schema_mismatch", "missing_collection", "missing_schema", "canceled", "invalid_partition", "missing_partition", "dropped_collection", "valid"} {
		t.Run(name, func(t *testing.T) {
			manager := mock_shards.NewMockShardManager(t)
			manager.EXPECT().SplitState("p_10v0").Return(splitstate.State{}).Maybe()
			impl := &shardInterceptor{shardManager: manager}
			impl.initOpTable()
			header := &message.UpdateMessageHeader{CollectionId: 10, SchemaVersion: proto.Int32(7), PartitionId: -1}
			body := &message.UpdateMessageBody{}
			switch name {
			case "missing_version":
				header.SchemaVersion = nil
			case "wrong_collection":
				header.CollectionId = 11
			case "schema_mismatch":
				manager.EXPECT().CheckIfCollectionSchemaVersionMatch(mock.Anything).Return(int32(8), shards.ErrCollectionSchemaVersionNotMatch)
			case "missing_collection":
				manager.EXPECT().CheckIfCollectionSchemaVersionMatch(mock.Anything).Return(int32(0), shards.ErrCollectionNotFound)
			case "missing_schema":
				manager.EXPECT().CheckIfCollectionSchemaVersionMatch(mock.Anything).Return(int32(0), shards.ErrCollectionSchemaNotFound)
			case "canceled":
				manager.EXPECT().CheckIfCollectionSchemaVersionMatch(mock.Anything).Return(int32(0), context.Canceled)
			default:
				manager.EXPECT().CheckIfCollectionSchemaVersionMatch(mock.MatchedBy(func(h *message.InsertMessageHeader) bool {
					return h.GetCollectionId() == 10 && h.SchemaVersion != nil && h.GetSchemaVersion() == 7
				})).Return(int32(7), nil)
				if name == "invalid_partition" {
					header.PartitionId = 0
				}
				if name == "missing_partition" {
					header.PartitionId = 20
					manager.EXPECT().CheckIfPartitionExists(shards.PartitionUniqueKey{CollectionID: 10, PartitionID: 20}).Return(shards.ErrPartitionNotFound)
				}
				if name == "dropped_collection" {
					header.PartitionId = 20
					manager.EXPECT().CheckIfPartitionExists(shards.PartitionUniqueKey{CollectionID: 10, PartitionID: 20}).Return(shards.ErrCollectionNotFound)
				}
			}
			msg := message.NewUpdateMessageBuilderV2().WithVChannel("p_10v0").WithHeader(header).WithBody(body).MustBuildMutable()
			ctx := t.Context()
			if name == "invalid_partition" {
				msg = message.WithTestMessageBody(msg, []byte{0xff})
			}
			appended := false
			id, err := impl.DoAppend(ctx, msg, func(context.Context, message.MutableMessage) (message.MessageID, error) {
				appended = true
				return nil, nil
			})
			require.Equal(t, name == "valid", appended)
			if name == "valid" {
				require.NoError(t, err)
				return
			}
			require.Nil(t, id)
			require.Error(t, err)
			switch name {
			case "missing_collection", "dropped_collection":
				require.ErrorIs(t, err, shards.ErrCollectionNotFound)
				require.True(t, status.AsStreamingError(err).IsUnrecoverable())
			case "missing_schema":
				require.ErrorIs(t, err, shards.ErrCollectionSchemaNotFound)
				require.True(t, status.AsStreamingError(err).IsUnrecoverable())
			case "missing_partition":
				require.ErrorIs(t, err, shards.ErrPartitionNotFound)
				require.True(t, status.AsStreamingError(err).IsUnrecoverable())
			case "canceled":
				require.ErrorIs(t, err, context.Canceled)
			}
			if name == "invalid_partition" {
				require.ErrorContains(t, err, "invalid UPDATE partition scope")
			}
			if name == "schema_mismatch" {
				require.True(t, status.AsStreamingError(err).IsSchemaVersionMismatch())
			}
		})
	}
}

func TestUpdateShardForwardsBodyWithoutDecoding(t *testing.T) {
	for _, path := range []string{"local", "replicated"} {
		t.Run(path, func(t *testing.T) {
			manager := mock_shards.NewMockShardManager(t)
			manager.EXPECT().SplitState("p_10v0").Return(splitstate.State{}).Once()
			manager.EXPECT().CheckIfCollectionSchemaVersionMatch(mock.Anything).Return(int32(7), nil).Once()
			impl := &shardInterceptor{shardManager: manager}
			impl.initOpTable()
			header := &message.UpdateMessageHeader{CollectionId: 10, SchemaVersion: proto.Int32(7), PartitionId: common.AllPartitionsID}
			update := message.NewUpdateMessageBuilderV2().WithVChannel("p_10v0").WithHeader(header).
				WithBody(&message.UpdateMessageBody{}).MustBuildMutable()
			// An invalid protobuf makes any attempt by the shard to decode the payload observable.
			msg := message.WithTestMessageBody(update, []byte{0xff})
			if path == "replicated" {
				msg.WithReplicateHeader(&message.ReplicateHeader{
					ClusterID: "source", TimeTick: 10,
					MessageID: walimplstest.NewTestMessageID(10), LastConfirmedMessageID: walimplstest.NewTestMessageID(1),
				})
			}
			wantID := walimplstest.NewTestMessageID(11)
			id, err := impl.DoAppend(t.Context(), msg, func(_ context.Context, got message.MutableMessage) (message.MessageID, error) {
				require.Same(t, msg, got)
				return wantID, nil
			})
			require.NoError(t, err)
			require.Equal(t, wantID, id)
		})
	}
}

func TestPKUpdateSplitAdmission(t *testing.T) {
	const (
		src = "p0_10v0"
		t1  = "p1_10v1"
		t2  = "p2_10v2"
	)
	splitMeta := &streamingpb.VChannelSplitState{
		SplitTaskId:     42,
		SourceVchannel:  src,
		TargetVchannels: []string{t1, t2},
	}
	header := &message.UpdateMessageHeader{CollectionId: 10, SchemaVersion: proto.Int32(1), PartitionId: common.AllPartitionsID}
	buildMsg := func(st *message.SplitTarget) message.MutableMessage {
		b := message.NewUpdateMessageBuilderV2().WithVChannel(src).WithHeader(header).WithBody(&message.UpdateMessageBody{})
		if st != nil {
			b = b.WithSplitTarget(st)
		}
		return b.MustBuildMutable()
	}
	tag := &message.SplitTarget{Ordinal: 0, Vchannel: t1}

	cases := []struct {
		name      string
		state     splitstate.State
		target    *message.SplitTarget
		wantStale bool
		wantFence bool
	}{
		{
			name:   "normal_without_split_target",
			state:  splitstate.State{},
			target: nil,
		},
		{
			name:      "normal_with_split_target_stale",
			state:     splitstate.State{},
			target:    tag,
			wantStale: true,
		},
		{
			name:      "preparing_source_untagged_stale",
			state:     splitstate.State{VChannelState: streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_SOURCE_PREPARING, Split: splitMeta},
			target:    nil,
			wantStale: true,
		},
		{
			name:      "preparing_source_tagged_stale",
			state:     splitstate.State{VChannelState: streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_SOURCE_PREPARING, Split: splitMeta},
			target:    tag,
			wantStale: true,
		},
		{
			name:      "preparing_target_fenced",
			state:     splitstate.State{VChannelState: streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_TARGET_PREPARING, Split: splitMeta},
			target:    nil,
			wantFence: true,
		},
		{
			name:      "split_fenced_source_fenced",
			state:     splitstate.State{VChannelState: streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_FENCED, Split: splitMeta},
			target:    tag,
			wantFence: true,
		},
		{
			name:      "splitted_source_fenced",
			state:     splitstate.State{VChannelState: streamingpb.VChannelState_VCHANNEL_STATE_SPLITTED, Split: splitMeta},
			target:    nil,
			wantFence: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			manager := mock_shards.NewMockShardManager(t)
			manager.EXPECT().SplitState(src).Return(tc.state).Once()
			if !tc.wantStale && !tc.wantFence {
				manager.EXPECT().CheckIfCollectionSchemaVersionMatch(mock.Anything).Return(int32(1), nil).Once()
			}
			impl := &shardInterceptor{shardManager: manager}
			impl.initOpTable()

			appended := false
			_, err := impl.DoAppend(t.Context(), buildMsg(tc.target), func(context.Context, message.MutableMessage) (message.MessageID, error) {
				appended = true
				return walimplstest.NewTestMessageID(1), nil
			})
			if tc.wantStale {
				require.False(t, appended)
				require.True(t, status.AsStreamingError(err).IsRoutingStale())
				return
			}
			if tc.wantFence {
				require.False(t, appended)
				require.True(t, status.AsStreamingError(err).IsShardFenced())
				return
			}
			require.NoError(t, err)
			require.True(t, appended)
		})
	}
}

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

package ddl

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/datacoord/snapshot"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/registry"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestSnapshotAckOnceCapturesPrimaryAndReplicaCut(t *testing.T) {
	var captured *datapb.SnapshotShardCapture
	fail := false
	patch := mockey.Mock((*snapshot.Manager).CaptureSnapshotShard).To(func(_ *snapshot.Manager, _ context.Context, c *datapb.SnapshotShardCapture, _ *viewpb.DataVersion) (*datapb.SnapshotShardCapture, error) {
		captured = proto.Clone(c).(*datapb.SnapshotShardCapture)
		if fail {
			return nil, merr.WrapErrServiceUnavailableMsg("catalog unavailable")
		}
		return captured, nil
	}).Build()
	defer patch.UnPatch()
	callbacks := &Callbacks{Deps: Deps{SnapshotManager: &snapshot.Manager{}}}
	registry.ResetRegistration()
	callbacks.RegisterSnapshotCallbacks()
	t.Cleanup(registry.ResetRegistration)
	cases := []struct {
		name, channel string
		enabled       bool
		id            int64
		origin        *message.ReplicateHeader
		invalid, skip bool
	}{
		{name: "primary", channel: "p_1v0", enabled: true, id: 42},
		{name: "replica", channel: "p_1v0", enabled: true, id: 42, origin: &message.ReplicateHeader{ClusterID: "primary", TimeTick: 70, MessageID: rmq.NewRmqID(3), LastConfirmedMessageID: rmq.NewRmqID(2)}},
		{name: "control", channel: "p_vcchan", enabled: true, id: 42, skip: true},
		{name: "legacy", channel: "p_1v0", id: 42, skip: true},
		{name: "invalid", channel: "p_1v0", enabled: true, invalid: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			captured = nil
			var opts []message.OptBuildBroadcast
			if tc.enabled {
				opts = append(opts, message.OptBuildBroadcastAckBarrier())
			}
			b := message.NewCreateSnapshotMessageBuilderV2().WithHeader(&message.CreateSnapshotMessageHeader{SnapshotId: tc.id, CollectionId: 1}).WithBody(&message.CreateSnapshotMessageBody{}).WithBroadcast([]string{tc.channel}, opts...).MustBuildBroadcast()
			msgID := rmq.NewRmqID(1)
			mutable := b.WithBroadcastID(42).SplitIntoMutableMessage()[0].WithTimeTick(100).WithLastConfirmed(msgID)
			if tc.origin != nil {
				mutable.WithReplicateHeader(tc.origin)
			}
			msg := message.MustAsImmutableCreateSnapshotMessageV2(mutable.IntoImmutableMessage(msgID))
			metadata, err := callbacks.CreateSnapshotV2AckOnceCallback(t.Context(), message.AckResultCreateSnapshotMessageV2{Message: msg})
			if tc.invalid {
				require.ErrorIs(t, err, merr.ErrDataIntegrity)
				require.Nil(t, captured)
				return
			}
			require.NoError(t, err)
			if tc.skip {
				require.Nil(t, captured)
				return
			}
			require.True(t, proto.Equal(captured, metadata))
			require.EqualValues(t, 42, captured.GetSnapshotId())
			require.EqualValues(t, 1, captured.GetCollectionId())
			require.Equal(t, tc.channel, captured.GetLocalCut().GetChannelName())
			require.EqualValues(t, 100, captured.GetLocalCut().GetTimestamp())
			require.NotEmpty(t, captured.GetLocalCut().GetMsgID())
			if tc.origin != nil {
				require.Equal(t, "primary", captured.GetSourceClusterId())
				require.EqualValues(t, 70, captured.GetSourceTimeTick())
			} else {
				require.EqualValues(t, 100, captured.GetSourceTimeTick())
			}
			fail = true
			_, err = callbacks.CreateSnapshotV2AckOnceCallback(t.Context(), message.AckResultCreateSnapshotMessageV2{Message: msg})
			require.ErrorIs(t, err, merr.ErrServiceUnavailable)
			fail = false
		})
	}
}

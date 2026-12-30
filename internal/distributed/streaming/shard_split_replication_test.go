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
	"strings"
	"testing"

	"github.com/apache/pulsar-client-go/pulsar"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/mocks/streamingcoord/mock_client"
	"github.com/milvus-io/milvus/internal/mocks/streamingnode/client/mock_handler"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	pulsarwal "github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/pulsar"
	"github.com/milvus-io/milvus/pkg/v3/util/replicateutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestShardSplitReplicatedControlsUseLocalAddressesAndCertificates(t *testing.T) {
	conf := &commonpb.ReplicateConfiguration{
		Clusters: []*commonpb.MilvusCluster{
			{ClusterId: "pri", Pchannels: []string{"pri_0", "pri_1", "pri_2"}},
			{ClusterId: "sec", Pchannels: []string{"sec_0", "sec_1", "sec_2"}},
		},
		CrossClusterTopology: []*commonpb.CrossClusterTopology{{SourceClusterId: "pri", TargetClusterId: "sec"}},
	}
	graph := replicateutil.MustNewConfigHelper("sec", conf)
	service := replicateService{walAccesserImpl: &walAccesserImpl{clusterID: "sec"}}
	src := "pri_0_1v0"
	targets := []string{"pri_1_1v1", "pri_2_1v2"}
	msgs := []message.MutableMessage{
		message.NewImportMessageBuilderV1().WithHeader(&message.ImportMessageHeader{
			CommitByCoordinator: true,
			ShardRouting:        &internalpb.ImportShardRouting{LogicalVchannels: []string{targets[0], targets[1]}, PhysicalVchannels: []string{src, src}, ResidueToLogical: []uint32{1, 0}},
		}).WithBody(&msgpb.ImportMsg{}).WithVChannel(src).MustBuildMutable(),
		message.NewPrepareShardSplitMessageBuilderV2().WithHeader(&message.PrepareShardSplitMessageHeader{
			SourceVchannel:   src,
			TargetVchannels:  []string{targets[0], targets[1]},
			SealedSegmentIds: []int64{9},
		}).WithBody(&message.PrepareShardSplitMessageBody{}).WithVChannel(src).MustBuildMutable(),
		message.NewSwitchShardSplitMessageBuilderV2().WithHeader(&message.SwitchShardSplitMessageHeader{
			SourceVchannel:   src,
			TargetVchannels:  []string{targets[0], targets[1]},
			SwitchTimeTick:   123,
			SealedSegmentIds: []int64{9},
		}).WithBody(&message.SwitchShardSplitMessageBody{}).WithVChannel(src).MustBuildMutable(),
	}
	for _, msg := range msgs {
		immutable := msg.WithLastConfirmedUseMessageID().WithTimeTick(321).IntoImmutableMessage(pulsarwal.NewPulsarID(pulsar.NewMessageID(1, 2, 3, 4)))
		replay := message.MustNewReplicateMessage("pri", immutable.IntoImmutableMessageProto())
		require.NoError(t, service.overwriteSplitMessage(graph.GetCluster("pri"), replay))
		switch replay.MessageType() {
		case message.MessageTypeImport:
			h := message.MustAsMutableImportMessageV1(replay).Header()
			require.True(t, h.GetCommitByCoordinator())
			require.Equal(t, []string{"sec_1_1v1", "sec_2_1v2"}, h.ShardRouting.LogicalVchannels)
			require.Equal(t, []string{"sec_0_1v0", "sec_0_1v0"}, h.ShardRouting.PhysicalVchannels)
			require.Equal(t, []uint32{1, 0}, h.ShardRouting.ResidueToLogical)
		case message.MessageTypePrepareShardSplit:
			v := message.MustAsMutablePrepareShardSplitMessageV2(replay)
			require.Empty(t, v.Header().SealedSegmentIds)
			require.Equal(t, "sec_0_1v0", v.Header().SourceVchannel)
			require.Equal(t, []string{"sec_1_1v1", "sec_2_1v2"}, v.Header().TargetVchannels)
		case message.MessageTypeSwitchShardSplit:
			v := message.MustAsMutableSwitchShardSplitMessageV2(replay)
			require.Zero(t, v.Header().SwitchTimeTick)
			require.Empty(t, v.Header().SealedSegmentIds)
			require.Equal(t, "sec_0_1v0", v.Header().SourceVchannel)
			require.Equal(t, []string{"sec_1_1v1", "sec_2_1v2"}, v.Header().TargetVchannels)
		}
	}
	m := splitChannelMapper(func(n string) (string, error) {
		if strings.Contains(n, "bad") {
			return "", context.Canceled
		}
		return n, nil
	})
	badSrc := "bad"
	require.ErrorIs(t, m.header(&badSrc, []string{"a", "b"}), context.Canceled)
	require.Error(t, m.header(&src, []string{"a"}))
	require.Error(t, m.header(&src, []string{"a", "bad"}))

	restoreRaw := message.NewRestoreSnapshotMessageBuilderV2().
		WithHeader(&message.RestoreSnapshotMessageHeader{CollectionId: 100, JobId: 77, SnapshotId: 99}).
		WithBody(&message.RestoreSnapshotMessageBody{
			Collection: &msgpb.CreateCollectionRequest{
				PhysicalChannelNames: []string{"pri_1", "pri_2"},
				VirtualChannelNames:  []string{"pri_1_100v0", "pri_2_100v1"},
			},
			ShardRouting: &datapb.SnapshotShardRouting{
				ShardModulus: 4,
				Shards: []*datapb.ShardResidues{
					{Vchannel: "pri_1_100v0", Residues: []uint32{0, 2}},
					{Vchannel: "pri_2_100v1", Residues: []uint32{1, 3}},
				},
			},
		}).
		WithVChannel("pri_1_100v0").
		MustBuildMutable()
	restoreImm := restoreRaw.WithLastConfirmedUseMessageID().WithTimeTick(321).IntoImmutableMessage(pulsarwal.NewPulsarID(pulsar.NewMessageID(1, 2, 3, 4)))
	restoreReplay := message.MustNewReplicateMessage("pri", restoreImm.IntoImmutableMessageProto())
	require.NoError(t, service.overwriteRestoreSnapshotMessage(graph.GetCluster("pri"), restoreReplay))
	restoredBody := message.MustAsMutableRestoreSnapshotMessageV2(restoreReplay).MustBody()
	require.Equal(t, []string{"sec_1", "sec_2"}, restoredBody.GetCollection().GetPhysicalChannelNames())
	require.Equal(t, []string{"sec_1_100v0", "sec_2_100v1"}, restoredBody.GetCollection().GetVirtualChannelNames())
	require.Equal(t, []*datapb.ShardResidues{
		{Vchannel: "sec_1_100v0", Residues: []uint32{0, 2}},
		{Vchannel: "sec_2_100v1", Residues: []uint32{1, 3}},
	}, restoredBody.GetShardRouting().GetShards())
}

func TestReplicateAppendRejectsUnmappedChannelInsideSplitMessage(t *testing.T) {
	// The outer WAL address maps successfully. The embedded split header uses a
	// physical channel added on the primary but absent from the local config.
	source := "pri_0_9v0"
	target0 := "pri_1_9v1"
	unmapped := "pri_3_9v3"
	cfg := replicateutil.MustNewConfigHelper("sec", &commonpb.ReplicateConfiguration{
		Clusters: []*commonpb.MilvusCluster{
			{ClusterId: "pri", Pchannels: []string{"pri_0", "pri_1", "pri_2"}},
			{ClusterId: "sec", Pchannels: []string{"sec_0", "sec_1", "sec_2"}},
		},
		CrossClusterTopology: []*commonpb.CrossClusterTopology{{SourceClusterId: "pri", TargetClusterId: "sec"}},
	})
	cases := []struct {
		name string
		msg  message.MutableMessage
	}{
		{"import physical alias", message.NewImportMessageBuilderV1().
			WithHeader(&message.ImportMessageHeader{ShardRouting: &internalpb.ImportShardRouting{LogicalVchannels: []string{target0, target0}, PhysicalVchannels: []string{source, unmapped}}}).
			WithBody(&msgpb.ImportMsg{}).WithVChannel(source).MustBuildMutable()},
		{"prepare target route", message.NewPrepareShardSplitMessageBuilderV2().
			WithHeader(&message.PrepareShardSplitMessageHeader{SourceVchannel: source, TargetVchannels: []string{target0, unmapped}}).
			WithBody(&message.PrepareShardSplitMessageBody{}).WithVChannel(source).MustBuildMutable()},
		{"switch target route", message.NewSwitchShardSplitMessageBuilderV2().
			WithHeader(&message.SwitchShardSplitMessageHeader{SourceVchannel: source, TargetVchannels: []string{target0, unmapped}}).
			WithBody(&message.SwitchShardSplitMessageBody{}).WithVChannel(source).MustBuildMutable()},
		{"restore snapshot shard routing", message.NewRestoreSnapshotMessageBuilderV2().
			WithHeader(&message.RestoreSnapshotMessageHeader{CollectionId: 9, JobId: 1, SnapshotId: 2}).
			WithBody(&message.RestoreSnapshotMessageBody{
				Collection: &msgpb.CreateCollectionRequest{
					PhysicalChannelNames: []string{"pri_0", "pri_1"},
					VirtualChannelNames:  []string{source, target0},
				},
				ShardRouting: &datapb.SnapshotShardRouting{
					ShardModulus: 4,
					Shards: []*datapb.ShardResidues{
						{Vchannel: source, Residues: []uint32{0, 2}},
						{Vchannel: unmapped, Residues: []uint32{1, 3}},
					},
				},
			}).WithVChannel(source).MustBuildMutable()},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client := mock_client.NewMockClient(t)
			assignment := mock_client.NewMockAssignmentService(t)
			client.EXPECT().Assignment().Return(assignment).Once()
			assignment.EXPECT().GetReplicateConfiguration(mock.Anything).Return(cfg, nil).Once()
			handler := mock_handler.NewMockHandlerClient(t)
			service := replicateService{walAccesserImpl: &walAccesserImpl{clusterID: "sec", lifetime: typeutil.NewLifetime(), streamingCoordClient: client, handlerClient: handler}}
			immutable := tc.msg.WithLastConfirmedUseMessageID().WithTimeTick(321).IntoImmutableMessage(pulsarwal.NewPulsarID(pulsar.NewMessageID(1, 2, 3, 4)))
			replay := message.MustNewReplicateMessage("pri", immutable.IntoImmutableMessageProto())
			result, err := service.Append(t.Context(), replay)
			require.Nil(t, result)
			require.Error(t, err)
			require.Equal(t, streamingpb.StreamingCode_STREAMING_CODE_REPLICATE_VIOLATION, status.AsStreamingError(err).Code)
			handler.AssertNotCalled(t, "CreateProducer", mock.Anything, mock.Anything)
		})
	}
}

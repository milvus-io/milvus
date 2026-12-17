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
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/mocks/streamingcoord/mock_client"
	"github.com/milvus-io/milvus/internal/mocks/streamingnode/client/mock_handler"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	pulsarwal "github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/pulsar"
	"github.com/milvus-io/milvus/pkg/v3/util/replicateutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestShardSplitReplicatedControlsUseLocalAddressesAndCertificates(t *testing.T) {
	conf := &commonpb.ReplicateConfiguration{Clusters: []*commonpb.MilvusCluster{{ClusterId: "pri", Pchannels: []string{"pri_0", "pri_1", "pri_2"}}, {ClusterId: "sec", Pchannels: []string{"sec_0", "sec_1", "sec_2"}}}, CrossClusterTopology: []*commonpb.CrossClusterTopology{{SourceClusterId: "pri", TargetClusterId: "sec"}}}
	graph := replicateutil.MustNewConfigHelper("sec", conf)
	service := replicateService{walAccesserImpl: &walAccesserImpl{clusterID: "sec"}}
	src := "pri_0_1v0"
	targets := []string{"pri_1_1v1", "pri_2_1v2"}
	image := &etcdpb.ShardRoutingImage{VirtualChannelNames: []string{src, targets[0], targets[1]}, PhysicalChannelNames: []string{"pri_0", "pri_1", "pri_2"}, ShardInfos: []*etcdpb.CollectionShardInfo{{}, {PhysicalWriteVchannel: src}, {PhysicalWriteVchannel: src}}, PublishedShardTopology: &etcdpb.PublishedShardTopology{ReadShardEpoch: 1, ReadVchannels: []string{src}}}
	msgs := []message.MutableMessage{
		message.NewImportMessageBuilderV1().WithHeader(&message.ImportMessageHeader{CommitByCoordinator: true, ShardRouting: &internalpb.ImportShardRouting{LogicalVchannels: targets, PhysicalVchannels: []string{src, src}, ResidueToLogical: []uint32{1, 0}}}).WithBody(&msgpb.ImportMsg{}).WithVChannel(src).MustBuildMutable(),
		message.NewPrepareShardSplitMessageBuilderV2().WithHeader(&message.PrepareShardSplitMessageHeader{SourceVchannel: src, TargetVchannels: targets, SealedSegmentIds: []int64{9}}).WithBody(&message.PrepareShardSplitMessageBody{BaseRoutingImage: proto.CloneOf(image), RoutingPostImage: proto.CloneOf(image)}).WithVChannel(src).MustBuildMutable(),
		message.NewSwitchShardSplitMessageBuilderV2().WithHeader(&message.SwitchShardSplitMessageHeader{SourceVchannel: src, TargetVchannels: targets, SwitchTimeTick: 123, SealedSegmentIds: []int64{9}}).WithBody(&message.SwitchShardSplitMessageBody{RoutingPostImage: proto.CloneOf(image)}).WithVChannel(src).MustBuildMutable(),
	}
	checkImage := func(t *testing.T, im *etcdpb.ShardRoutingImage) {
		require.Equal(t, []string{"sec_0_1v0", "sec_1_1v1", "sec_2_1v2"}, im.VirtualChannelNames)
		require.Equal(t, []string{"sec_0", "sec_1", "sec_2"}, im.PhysicalChannelNames)
		require.Equal(t, "sec_0_1v0", im.ShardInfos[1].GetPhysicalWriteVchannel())
		require.Equal(t, []string{"sec_0_1v0"}, im.PublishedShardTopology.ReadVchannels)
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
			checkImage(t, v.MustBody().BaseRoutingImage)
			checkImage(t, v.MustBody().RoutingPostImage)
		case message.MessageTypeSwitchShardSplit:
			v := message.MustAsMutableSwitchShardSplitMessageV2(replay)
			require.Zero(t, v.Header().SwitchTimeTick)
			require.Empty(t, v.Header().SealedSegmentIds)
			checkImage(t, v.MustBody().RoutingPostImage)
		}
	}
	m := splitChannelMapper(func(n string) (string, error) {
		if strings.Contains(n, "bad") {
			return "", context.Canceled
		}
		return n, nil
	})
	require.Error(t, m.image(nil))
	require.Error(t, m.image(&etcdpb.ShardRoutingImage{VirtualChannelNames: []string{"s"}}))
	bad := proto.CloneOf(image)
	bad.ShardInfos[1].PhysicalWriteVchannel = "bad"
	require.ErrorIs(t, m.image(bad), context.Canceled)
	badRead := proto.CloneOf(image)
	badRead.PublishedShardTopology.ReadVchannels = []string{"bad"}
	require.ErrorIs(t, m.image(badRead), context.Canceled)
	badPch := proto.CloneOf(image)
	badPch.PhysicalChannelNames[0] = "bad"
	require.ErrorIs(t, m.image(badPch), context.Canceled)
	badSrc := "bad"
	require.ErrorIs(t, m.header(&badSrc, []string{"a", "b"}), context.Canceled)
	require.Error(t, m.header(&src, []string{"a"}))
	require.Error(t, m.header(&src, []string{"a", "bad"}))
}

func TestReplicateAppendRejectsUnmappedChannelInsideSplitMessage(t *testing.T) {
	// The outer WAL address maps successfully. The embedded split uses a
	// physical channel added on the primary but absent from the local config.
	source := "pri_0_9v0"
	targets := []string{"pri_1_9v1", "pri_2_9v2"}
	unmapped := "pri_3_9v3"
	image := &etcdpb.ShardRoutingImage{
		VirtualChannelNames:  []string{source, targets[0], targets[1], unmapped},
		PhysicalChannelNames: []string{"pri_0", "pri_1", "pri_2", "pri_3"},
	}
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
			WithHeader(&message.ImportMessageHeader{ShardRouting: &internalpb.ImportShardRouting{LogicalVchannels: targets, PhysicalVchannels: []string{source, unmapped}}}).
			WithBody(&msgpb.ImportMsg{}).WithVChannel(source).MustBuildMutable()},
		{"prepare route", message.NewPrepareShardSplitMessageBuilderV2().
			WithHeader(&message.PrepareShardSplitMessageHeader{SourceVchannel: source, TargetVchannels: targets}).
			WithBody(&message.PrepareShardSplitMessageBody{RoutingPostImage: image}).WithVChannel(source).MustBuildMutable()},
		{"activate route", message.NewSwitchShardSplitMessageBuilderV2().
			WithHeader(&message.SwitchShardSplitMessageHeader{SourceVchannel: source, TargetVchannels: targets}).
			WithBody(&message.SwitchShardSplitMessageBody{RoutingPostImage: image}).WithVChannel(source).MustBuildMutable()},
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

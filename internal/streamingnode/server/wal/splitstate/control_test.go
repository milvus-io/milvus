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

package splitstate

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
)

func TestSplitPreparingLifecycleAndOrdinal(t *testing.T) {
	c := control(&message.PrepareShardSplitMessageHeader{
		CollectionId:    4,
		SplitTaskId:     7,
		SourceVchannel:  "s",
		TargetVchannels: []string{"a", "b"},
	})
	source, err := c.Next(message.MessageTypePrepareShardSplit, "s", 10, State{})
	require.NoError(t, err)
	require.Equal(t, streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_SOURCE_PREPARING, source.VChannelState)
	require.EqualValues(t, 10, source.Split.GetPrepareTimeTick())
	_, err = Target(source, "s", nil, false)
	require.True(t, status.AsStreamingError(err).IsRoutingStale())
	_, err = Target(source, "s", &message.SplitTarget{Ordinal: 1, Vchannel: "primary-b"}, false)
	require.True(t, status.AsStreamingError(err).IsRoutingStale())
	tag, err := Target(source, "s", &message.SplitTarget{Ordinal: 1, Vchannel: "primary-b"}, true)
	require.NoError(t, err)
	require.Equal(t, "b", tag)
	tag, err = Target(source, "s", &message.SplitTarget{Ordinal: 0, Vchannel: "a"}, false)
	require.NoError(t, err)
	require.Equal(t, "a", tag)

	// Redelivery of the same task is idempotent and preserves the first PrepareTimeTick.
	replay, err := c.Next(message.MessageTypePrepareShardSplit, "s", 15, source)
	require.NoError(t, err)
	require.Equal(t, source.VChannelState, replay.VChannelState)
	require.True(t, proto.Equal(source.Split, replay.Split))

	// A different task cannot overwrite an active split source.
	other := control(&message.PrepareShardSplitMessageHeader{
		CollectionId:    4,
		SplitTaskId:     8,
		SourceVchannel:  "s",
		TargetVchannels: []string{"c", "d"},
	})
	_, err = other.Next(message.MessageTypePrepareShardSplit, "s", 12, source)
	require.True(t, status.AsStreamingError(err).IsUnrecoverable())

	// Target transitions into SPLIT_TARGET_PREPARING and fences writes.
	target, err := c.Next(message.MessageTypePrepareShardSplit, "a", 12, State{})
	require.NoError(t, err)
	require.Equal(t, streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_TARGET_PREPARING, target.VChannelState)
	require.Zero(t, target.Split.GetPrepareTimeTick())
	require.Nil(t, target.Split.GetPrepareLastConfirmedMessageId())
	_, err = Target(target, "a", nil, false)
	require.True(t, status.AsStreamingError(err).IsShardFenced())

	// Normal shard rejects unexpected _st and accepts nil _st.
	gotNormal, err := Target(State{}, "u", nil, false)
	require.NoError(t, err)
	require.Empty(t, gotNormal)
	_, err = Target(State{}, "u", &message.SplitTarget{Ordinal: 0, Vchannel: "a"}, false)
	require.True(t, status.AsStreamingError(err).IsRoutingStale())

	// Invalid local channel, invalid headers, and unsupported control kind are rejected.
	_, err = c.Next(message.MessageTypePrepareShardSplit, "other", 10, State{})
	require.Error(t, err)
	_, err = c.Next(message.MessageTypeSwitchShardSplit, "s", 20, source)
	require.Error(t, err)
}

func TestControlExtractionAndTargetGenesis(t *testing.T) {
	schema := &schemapb.CollectionSchema{Name: "c"}
	id := walimplstest.NewTestMessageID(10)
	lcmID := walimplstest.NewTestMessageID(8)
	prepMut := message.NewPrepareShardSplitMessageBuilderV2().WithVChannel("a").
		WithHeader(&message.PrepareShardSplitMessageHeader{
			CollectionId:    4,
			SplitTaskId:     7,
			SourceVchannel:  "s",
			TargetVchannels: []string{"a", "b"},
		}).
		WithBody(&message.PrepareShardSplitMessageBody{Schema: schema, PartitionIds: []int64{100}}).
		MustBuildMutable().WithTimeTick(10).WithLastConfirmed(lcmID)

	mc := Mutable(prepMut)
	prepImm := prepMut.IntoImmutableMessage(id)
	ic := Immutable(prepImm)
	require.EqualValues(t, 7, mc.GetSplitTaskId())
	require.EqualValues(t, 7, ic.GetSplitTaskId())
	require.True(t, proto.Equal(lcmID.IntoProto(), ic.PrepareLastConfirmedMessageID))

	srcState, err := ic.Next(message.MessageTypePrepareShardSplit, "s", 10, State{})
	require.NoError(t, err)
	require.EqualValues(t, 10, srcState.Split.GetPrepareTimeTick())
	require.True(t, proto.Equal(lcmID.IntoProto(), srcState.Split.GetPrepareLastConfirmedMessageId()))

	genesis := TargetGenesis(prepImm)
	require.Equal(t, "a", genesis.VChannel())
	require.EqualValues(t, 4, genesis.Header().GetCollectionId())
	require.Equal(t, []int64{100}, genesis.Header().GetPartitionIds())
	require.Equal(t, "c", genesis.MustBody().GetCollectionSchema().GetName())

	nonSplit := message.NewManualFlushMessageBuilderV2().WithVChannel("s").
		WithHeader(&message.ManualFlushMessageHeader{CollectionId: 4}).
		WithBody(&message.ManualFlushMessageBody{}).MustBuildMutable().WithTimeTick(11).WithLastConfirmed(id)
	require.Panics(t, func() { Mutable(nonSplit) })
	require.Panics(t, func() { Immutable(nonSplit.IntoImmutableMessage(id)) })
}

func TestValidateAdmission(t *testing.T) {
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
	normal := State{}
	preparingSrc := State{VChannelState: streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_SOURCE_PREPARING, Split: splitMeta}
	preparingTgt := State{VChannelState: streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_TARGET_PREPARING, Split: splitMeta}

	localTag := &message.SplitTarget{Ordinal: 0, Vchannel: t1}
	remoteTag := &message.SplitTarget{Ordinal: 0, Vchannel: "remote_10v1"}
	replHdr := &message.ReplicateHeader{
		ClusterID:              "primary",
		MessageID:              walimplstest.NewTestMessageID(1),
		LastConfirmedMessageID: walimplstest.NewTestMessageID(1),
		TimeTick:               10,
		VChannel:               "remote_10v0",
	}

	buildDML := func(st *message.SplitTarget, replicated bool) []message.MutableMessage {
		insV1 := message.NewInsertMessageBuilderV1().WithVChannel(src).
			WithHeader(&message.InsertMessageHeader{CollectionId: 10}).
			WithBody(&msgpb.InsertRequest{CollectionID: 10})
		insV2 := message.NewInsertMessageBuilderV2().WithVChannel(src).
			WithHeader(&message.InsertMessageHeaderV2{CollectionId: 10}).
			WithBody(&message.InsertMessageBody{})
		upsert := message.NewUpsertMessageBuilderV2().WithVChannel(src).
			WithHeader(&message.UpsertMessageHeader{CollectionId: 10}).
			WithBody(&message.UpsertMessageBody{})
		del := message.NewDeleteMessageBuilderV1().WithVChannel(src).
			WithHeader(&message.DeleteMessageHeader{CollectionId: 10}).
			WithBody(&msgpb.DeleteRequest{CollectionID: 10})
		if st != nil {
			insV1 = insV1.WithSplitTarget(st)
			insV2 = insV2.WithSplitTarget(st)
			upsert = upsert.WithSplitTarget(st)
			del = del.WithSplitTarget(st)
		}
		msgs := []message.MutableMessage{insV1.MustBuildMutable(), insV2.MustBuildMutable(), upsert.MustBuildMutable(), del.MustBuildMutable()}
		if replicated {
			for i := range msgs {
				msgs[i] = msgs[i].WithReplicateHeader(replHdr)
			}
		}
		return msgs
	}

	for _, m := range buildDML(nil, false) {
		require.NoError(t, ValidateAdmission(m, normal))
		require.True(t, status.AsStreamingError(ValidateAdmission(m, preparingSrc)).IsRoutingStale())
		require.True(t, status.AsStreamingError(ValidateAdmission(m, preparingTgt)).IsShardFenced())
	}
	for _, m := range buildDML(localTag, false) {
		require.True(t, status.AsStreamingError(ValidateAdmission(m, normal)).IsRoutingStale())
		require.NoError(t, ValidateAdmission(m, preparingSrc))
		require.True(t, status.AsStreamingError(ValidateAdmission(m, preparingTgt)).IsShardFenced())
	}
	for _, m := range buildDML(remoteTag, false) {
		require.True(t, status.AsStreamingError(ValidateAdmission(m, preparingSrc)).IsRoutingStale())
	}
	for _, m := range buildDML(remoteTag, true) {
		require.NoError(t, ValidateAdmission(m, preparingSrc))
		require.True(t, status.AsStreamingError(ValidateAdmission(m, preparingTgt)).IsShardFenced())
	}

	buildUpdate := func(st *message.SplitTarget) message.MutableMessage {
		b := message.NewUpdateMessageBuilderV2().WithVChannel(src).
			WithHeader(&message.UpdateMessageHeader{CollectionId: 10}).
			WithBody(&message.UpdateMessageBody{})
		if st != nil {
			b = b.WithSplitTarget(st)
		}
		return b.MustBuildMutable()
	}
	require.NoError(t, ValidateAdmission(buildUpdate(nil), normal))
	require.True(t, status.AsStreamingError(ValidateAdmission(buildUpdate(localTag), normal)).IsRoutingStale())
	require.True(t, status.AsStreamingError(ValidateAdmission(buildUpdate(nil), preparingSrc)).IsRoutingStale())
	require.True(t, status.AsStreamingError(ValidateAdmission(buildUpdate(localTag), preparingSrc)).IsRoutingStale())
	require.True(t, status.AsStreamingError(ValidateAdmission(buildUpdate(nil), preparingTgt)).IsShardFenced())
	require.True(t, status.AsStreamingError(ValidateAdmission(buildUpdate(localTag), preparingTgt)).IsShardFenced())

	txnAndCreate := []message.MutableMessage{
		message.NewCreateSegmentMessageBuilderV2().WithVChannel(src).WithHeader(&message.CreateSegmentMessageHeader{CollectionId: 10}).WithBody(&message.CreateSegmentMessageBody{}).MustBuildMutable(),
		message.NewBeginTxnMessageBuilderV2().WithVChannel(src).WithHeader(&message.BeginTxnMessageHeader{}).WithBody(&message.BeginTxnMessageBody{}).MustBuildMutable(),
		message.NewCommitTxnMessageBuilderV2().WithVChannel(src).WithHeader(&message.CommitTxnMessageHeader{}).WithBody(&message.CommitTxnMessageBody{}).MustBuildMutable(),
	}
	for _, m := range txnAndCreate {
		require.NoError(t, ValidateAdmission(m, normal))
		require.NoError(t, ValidateAdmission(m, preparingSrc))
		require.True(t, status.AsStreamingError(ValidateAdmission(m, preparingTgt)).IsShardFenced())
	}

	alwaysAdmitted := []message.MutableMessage{
		message.NewManualFlushMessageBuilderV2().WithVChannel(src).WithHeader(&message.ManualFlushMessageHeader{CollectionId: 10}).WithBody(&message.ManualFlushMessageBody{}).MustBuildMutable(),
		message.NewFlushMessageBuilderV2().WithVChannel(src).WithSplitTarget(localTag).WithHeader(&message.FlushMessageHeader{CollectionId: 10}).WithBody(&message.FlushMessageBody{}).MustBuildMutable(),
	}
	for _, m := range alwaysAdmitted {
		for _, st := range []State{normal, preparingSrc, preparingTgt} {
			require.NoError(t, ValidateAdmission(m, st), st.VChannelState.String())
		}
	}
}

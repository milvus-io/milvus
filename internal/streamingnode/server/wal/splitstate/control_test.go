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
	c := PrepareControl{
		CollectionID:         4,
		SplitTaskID:          7,
		SourceVChannel:       "s",
		Targets:              []string{"a", "b"},
		ShardModulus:         2,
		FirstTargetResidues:  []uint32{0},
		SecondTargetResidues: []uint32{1},
	}
	source, err := c.NextPrepare("s", 10, State{})
	require.NoError(t, err)
	require.Equal(t, streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_SOURCE_PREPARING, source.VChannelState)
	require.EqualValues(t, 2, source.Split.GetShardModulus())
	require.Equal(t, []uint32{0}, source.Split.GetFirstTargetResidues())
	require.Equal(t, []uint32{1}, source.Split.GetSecondTargetResidues())
	_, err = Target(source, "s", nil)
	require.True(t, status.AsStreamingError(err).IsRoutingStale())
	_, err = Target(source, "s", &message.SplitTarget{Ordinal: 1, Vchannel: "primary-b"})
	require.True(t, status.AsStreamingError(err).IsRoutingStale())
	tag, err := Target(source, "s", &message.SplitTarget{Ordinal: 0, Vchannel: "a"})
	require.NoError(t, err)
	require.Equal(t, "a", tag)

	// Redelivery of the same task is idempotent.
	replay, err := c.NextPrepare("s", 15, source)
	require.NoError(t, err)
	require.Equal(t, source.VChannelState, replay.VChannelState)
	require.True(t, proto.Equal(source.Split, replay.Split))
	require.True(t, source.Equal(State{VChannelState: replay.VChannelState, Split: proto.CloneOf(replay.Split)}))
	require.False(t, source.Equal(State{}))

	// A different task cannot overwrite an active split source.
	other := PrepareControl{
		CollectionID:         4,
		SplitTaskID:          8,
		SourceVChannel:       "s",
		Targets:              []string{"c", "d"},
		ShardModulus:         2,
		FirstTargetResidues:  []uint32{0},
		SecondTargetResidues: []uint32{1},
	}
	_, err = other.NextPrepare("s", 12, source)
	require.True(t, status.AsStreamingError(err).IsUnrecoverable())

	// Target transitions into SPLIT_TARGET_PREPARING and fences writes.
	target, err := c.NextPrepare("a", 12, State{})
	require.NoError(t, err)
	require.Equal(t, streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_TARGET_PREPARING, target.VChannelState)
	_, err = Target(target, "a", nil)
	require.True(t, status.AsStreamingError(err).IsShardFenced())

	// Normal shard rejects unexpected _st and accepts nil _st.
	gotNormal, err := Target(State{}, "u", nil)
	require.NoError(t, err)
	require.Empty(t, gotNormal)
	_, err = Target(State{}, "u", &message.SplitTarget{Ordinal: 0, Vchannel: "a"})
	require.True(t, status.AsStreamingError(err).IsRoutingStale())

	// Invalid local channel, invalid headers, and invalid self-contained residues are rejected.
	_, err = c.NextPrepare("other", 10, State{})
	require.Error(t, err)
	_, err = (PrepareControl{SplitTaskID: 0, SourceVChannel: "s", Targets: []string{"a", "b"}, ShardModulus: 2, FirstTargetResidues: []uint32{0}, SecondTargetResidues: []uint32{1}}).NextPrepare("s", 10, State{})
	require.Error(t, err)
	_, err = (PrepareControl{SplitTaskID: 7, SourceVChannel: "s", Targets: []string{"a", "b"}}).NextPrepare("s", 10, State{})
	require.Error(t, err)
	_, err = (PrepareControl{SplitTaskID: 7, SourceVChannel: "s", Targets: []string{"a", "b"}, ShardModulus: 4, FirstTargetResidues: []uint32{0}, SecondTargetResidues: []uint32{0}}).NextPrepare("s", 10, State{})
	require.Error(t, err)
}

func TestControlExtractionAndTargetGenesis(t *testing.T) {
	schema := &schemapb.CollectionSchema{Name: "c"}
	id := walimplstest.NewTestMessageID(10)
	lcmID := walimplstest.NewTestMessageID(8)
	prepMut := message.NewPrepareShardSplitMessageBuilderV2().WithVChannel("a").
		WithHeader(&message.PrepareShardSplitMessageHeader{
			CollectionId:         4,
			SplitTaskId:          7,
			SourceVchannel:       "s",
			TargetVchannels:      []string{"a", "b"},
			ShardModulus:         4,
			FirstTargetResidues:  []uint32{1},
			SecondTargetResidues: []uint32{3},
		}).
		WithBody(&message.PrepareShardSplitMessageBody{Schema: schema, PartitionIds: []int64{100}}).
		MustBuildMutable().WithTimeTick(10).WithLastConfirmed(lcmID)

	mc := PrepareFromMutable(prepMut)
	prepImm := prepMut.IntoImmutableMessage(id)
	ic := PrepareFromImmutable(prepImm)
	require.EqualValues(t, 7, mc.SplitTaskID)
	require.EqualValues(t, 7, ic.SplitTaskID)
	require.EqualValues(t, 4, ic.ShardModulus)
	require.Equal(t, []uint32{1}, ic.FirstTargetResidues)
	require.Equal(t, []uint32{3}, ic.SecondTargetResidues)

	srcState, err := ic.NextPrepare("s", 10, State{})
	require.NoError(t, err)
	require.Equal(t, streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_SOURCE_PREPARING, srcState.VChannelState)

	genesis := TargetGenesis(prepImm)
	require.Equal(t, "a", genesis.VChannel())
	require.EqualValues(t, 4, genesis.Header().GetCollectionId())
	require.Equal(t, []int64{100}, genesis.Header().GetPartitionIds())
	require.Equal(t, "c", genesis.MustBody().GetCollectionSchema().GetName())

	nonSplit := message.NewManualFlushMessageBuilderV2().WithVChannel("s").
		WithHeader(&message.ManualFlushMessageHeader{CollectionId: 4}).
		WithBody(&message.ManualFlushMessageBody{}).MustBuildMutable().WithTimeTick(11).WithLastConfirmed(id)
	require.Panics(t, func() { PrepareFromMutable(nonSplit) })
	require.Panics(t, func() { PrepareFromImmutable(nonSplit.IntoImmutableMessage(id)) })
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
	wrongTag := &message.SplitTarget{Ordinal: 0, Vchannel: "wrong_10v1"}

	buildDML := func(st *message.SplitTarget) []message.MutableMessage {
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
		return []message.MutableMessage{insV1.MustBuildMutable(), insV2.MustBuildMutable(), upsert.MustBuildMutable(), del.MustBuildMutable()}
	}

	for _, m := range buildDML(nil) {
		require.NoError(t, ValidateAdmission(m, normal))
		require.True(t, status.AsStreamingError(ValidateAdmission(m, preparingSrc)).IsRoutingStale())
		require.True(t, status.AsStreamingError(ValidateAdmission(m, preparingTgt)).IsShardFenced())
	}
	for _, m := range buildDML(localTag) {
		require.True(t, status.AsStreamingError(ValidateAdmission(m, normal)).IsRoutingStale())
		require.NoError(t, ValidateAdmission(m, preparingSrc))
		require.True(t, status.AsStreamingError(ValidateAdmission(m, preparingTgt)).IsShardFenced())
	}
	for _, m := range buildDML(wrongTag) {
		require.True(t, status.AsStreamingError(ValidateAdmission(m, preparingSrc)).IsRoutingStale())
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

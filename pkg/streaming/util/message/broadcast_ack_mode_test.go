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

package message

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/descriptorpb"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

//nolint:staticcheck // Tests historical bool decoding and compatibility writes.
func TestBroadcastAckModesCompatibilityAndReplay(t *testing.T) {
	for _, tc := range []struct {
		name     string
		mode     BroadcastAckMode
		old      bool
		expected BroadcastAckMode
	}{
		{name: "legacy fast", expected: BroadcastAckModeNone},
		{name: "legacy sync", old: true, expected: BroadcastAckModeSyncUp},
		{name: "explicit none", mode: BroadcastAckModeNone, old: true, expected: BroadcastAckModeNone},
		{name: "sync", mode: BroadcastAckModeSyncUp, expected: BroadcastAckModeSyncUp},
		{name: "barrier", mode: BroadcastAckModeBarrier, expected: BroadcastAckModeBarrier},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newBroadcastHeaderFromProto(&messagespb.BroadcastHeader{AckSyncUp: tc.old, AckMode: tc.mode})
			require.Equal(t, tc.expected, h.AckMode)
		})
	}
	require.Panics(t, func() { newBroadcastHeaderFromProto(&messagespb.BroadcastHeader{AckMode: 99}) })
	require.Panics(t, func() { OptBuildBroadcastAckMode(99) })

	// An explicit UNSPECIFIED resets a previous SYNC_UP option, including its legacy flag.
	header := &messagespb.BroadcastHeader{}
	OptBuildBroadcastAckSyncUp()(header)
	OptBuildBroadcastAckMode(messagespb.BroadcastAckMode_BROADCAST_ACK_MODE_UNSPECIFIED)(header)
	require.Equal(t, BroadcastAckModeNone, header.AckMode)
	require.False(t, header.GetAckSyncUp())
	for _, mode := range []BroadcastAckMode{BroadcastAckModeNone, BroadcastAckModeSyncUp, BroadcastAckModeBarrier} {
		b := NewCreateIndexMessageBuilderV2().WithHeader(&CreateIndexMessageHeader{}).WithBody(&CreateIndexMessageBody{}).WithBroadcast([]string{"p_1v0", "p_vcchan"}, OptBuildBroadcastAckMode(mode)).MustBuildBroadcast().WithBroadcastID(42)
		for _, m := range b.SplitIntoMutableMessage() {
			require.Equal(t, mode, m.BroadcastHeader().AckMode)
			wireHeader := m.(*messageImpl).broadcastHeader()
			require.Equal(t, mode, wireHeader.AckMode)
			require.Equal(t, mode != BroadcastAckModeNone, wireHeader.GetAckSyncUp())
			id := testMessageID("1")
			original := m.WithTimeTick(100).WithLastConfirmed(id).IntoImmutableMessage(id)
			replica, err := NewReplicateMessage("primary", original.IntoImmutableMessageProto())
			require.NoError(t, err)
			require.Equal(t, mode, replica.BroadcastHeader().AckMode)
			wire := replica.IntoMessageProto()
			replay := NewMutableMessageBeforeAppend(wire.GetPayload(), wire.GetProperties())
			require.Equal(t, mode, replay.BroadcastHeader().AckMode)
			require.Equal(t, mode == BroadcastAckModeBarrier, IsAckBarrier(replay))
		}
	}
	require.False(t, IsAckBarrier(NewTimeTickMessageBuilderV1().WithVChannel("p").WithHeader(&TimeTickMessageHeader{}).WithBody(&msgpb.TimeTickMsg{}).MustBuildMutable()))
	field := (&messagespb.BroadcastHeader{}).ProtoReflect().Descriptor().Fields().ByName("ack_sync_up")
	require.True(t, field.Options().(*descriptorpb.FieldOptions).GetDeprecated())
	require.EqualValues(t, 4, field.Number())
}

func TestBroadcastAckModeUnknownIsUnsupported(t *testing.T) {
	defer func() { require.ErrorIs(t, recover().(error), merr.ErrServiceUnimplemented) }()
	newBroadcastHeaderFromProto(&messagespb.BroadcastHeader{AckMode: 99})
	t.Fatal("unknown mode was accepted")
}

func TestBroadcastDataViewAnchorRequiresBarrier(t *testing.T) {
	build := func(opts ...OptBuildBroadcast) *BroadcastHeader {
		return NewCreateSnapshotMessageBuilderV2().WithHeader(&CreateSnapshotMessageHeader{CollectionId: 7}).WithBody(&CreateSnapshotMessageBody{}).WithBroadcast([]string{"v1"}, opts...).MustBuildBroadcast().BroadcastHeader()
	}
	require.Panics(t, func() { OptBuildBroadcastDataViewAnchor(0) })
	require.Panics(t, func() { build(OptBuildBroadcastDataViewAnchor(7)) })
	require.EqualValues(t, 7, build(OptBuildBroadcastDataViewAnchor(7), OptBuildBroadcastAckBarrier()).DataViewCollectionID)
	require.Zero(t, build(OptBuildBroadcastAckBarrier()).DataViewCollectionID)
}

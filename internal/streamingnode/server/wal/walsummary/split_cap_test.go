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

package walsummary

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/rmq"
)

type capTestHandler struct {
	events chan wal.TransformLogStreamEvent
}

func (h *capTestHandler) Handle(ev wal.TransformLogStreamEvent) { h.events <- ev }
func (h *capTestHandler) Close()                                {}

func TestSplitSourceSwitchCapsTransformLogSyncUp(t *testing.T) {
	ctx := t.Context()
	m, _ := newTestManagerWithStore(t)

	stream := NewDispatchStream(m)
	defer stream.Close()

	srcVC := "p0_1v0"
	h := &capTestHandler{events: make(chan wal.TransformLogStreamEvent, 16)}
	sub, err := stream.Subscribe(ctx, wal.TransformLogSubscriptionOption{
		VChannel:           srcVC,
		StartAfterTimeTick: 0,
		Handler:            h,
	})
	require.NoError(t, err)
	defer sub.Close()

	// Drain initial SyncUp(0).
	select {
	case <-h.events:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for initial SyncUp")
	}

	// Observe SwitchShardSplit on source S at T_switch = 100.
	sw := message.NewSwitchShardSplitMessageBuilderV2().
		WithVChannel(srcVC).
		WithHeader(&message.SwitchShardSplitMessageHeader{
			CollectionId:    1,
			SplitTaskId:     9,
			SourceVchannel:  srcVC,
			TargetVchannels: []string{"p1_1v1", "p2_1v2"},
		}).
		WithBody(&message.SwitchShardSplitMessageBody{}).
		MustBuildMutable().WithTimeTick(100).WithLastConfirmedUseMessageID().IntoImmutableMessage(rmq.NewRmqID(1))
	m.ObserveMessage(ctx, sw)

	// Subsequent PChannel TimeTick at 500 must NOT advance S's TransformLog SyncUp past 100.
	tt := message.NewTimeTickMessageBuilderV1().WithAllVChannel().WithHeader(&message.TimeTickMessageHeader{}).WithBody(&msgpb.TimeTickMsg{}).MustBuildMutable().WithTimeTick(500).WithLastConfirmedUseMessageID().IntoImmutableMessage(rmq.NewRmqID(2))
	m.ObserveMessage(ctx, tt)

	// SplitSwitchCap is 100 while raw ReadTransform still exposes physical coverage (500)
	// so Summary-backed L0Materializer can materialize post-switch RetireSplitSource/Drop boundaries.
	require.EqualValues(t, 100, m.SplitSwitchCap(srcVC))
	batch, err := m.ReadTransform(ctx, srcVC, 0, 500, ReadLimits{MaxRows: 100, MaxBytes: 1 << 20})
	require.NoError(t, err)
	require.EqualValues(t, 500, batch.ReadableThrough)

	// Unbounded local Stream subscription on srcVC must also cap SyncUp at 100.
	localStream := NewStream(m)
	defer localStream.Close()
	localH := &capTestHandler{events: make(chan wal.TransformLogStreamEvent, 16)}
	localSub, err := localStream.Subscribe(ctx, wal.TransformLogSubscriptionOption{
		VChannel:           srcVC,
		StartAfterTimeTick: 0,
		Handler:            localH,
	})
	require.NoError(t, err)
	defer localSub.Close()
	select {
	case ev := <-localH.events:
		require.NotNil(t, ev.SyncUp)
		require.LessOrEqual(t, ev.SyncUp.TimeTick, uint64(100))
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for capped local Stream SyncUp")
	}

	// Any emitted DispatchStream SyncUp events must never exceed T_switch = 100.
	deadline := time.After(200 * time.Millisecond)
	for {
		select {
		case ev := <-h.events:
			if ev.SyncUp != nil {
				require.LessOrEqual(t, ev.SyncUp.TimeTick, uint64(100))
			}
		case <-deadline:
			return
		}
	}
}

func TestRestoreTransformGCTimeTicksRestoresSplitSwitchCap(t *testing.T) {
	ctx := t.Context()
	m, _ := newTestManagerWithStore(t)

	fencedSrc := "p0_1v0"
	compactRetired := "p0_2v0"
	targetVC := "p0_1v1"

	m.RestoreTransformGCTimeTicks(map[string]*streamingpb.VChannelMeta{
		fencedSrc: {
			Vchannel:                      fencedSrc,
			State:                         streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_FENCED,
			TransformMaterializedTimeTick: 80,
			CollectionInfo: &streamingpb.CollectionInfoOfVChannel{
				CollectionId: 1,
				Schemas: []*streamingpb.CollectionSchemaOfVChannel{{
					Schema:             &schemapb.CollectionSchema{Name: "c"},
					State:              streamingpb.VChannelSchemaState_VCHANNEL_SCHEMA_STATE_NORMAL,
					CheckpointTimeTick: 10,
				}},
			},
			Split: &streamingpb.VChannelSplitState{
				SplitTaskId:    7,
				SourceVchannel: fencedSrc,
				SwitchTimeTick: 120,
			},
		},
		compactRetired: {
			Vchannel:           compactRetired,
			State:              streamingpb.VChannelState_VCHANNEL_STATE_SPLITTED,
			CheckpointTimeTick: 200,
			CollectionInfo:     &streamingpb.CollectionInfoOfVChannel{CollectionId: 2},
			Split: &streamingpb.VChannelSplitState{
				SplitTaskId:    8,
				SourceVchannel: compactRetired,
				SwitchTimeTick: 150,
			},
		},
		targetVC: {
			Vchannel:       targetVC,
			State:          streamingpb.VChannelState_VCHANNEL_STATE_NORMAL,
			CollectionInfo: &streamingpb.CollectionInfoOfVChannel{CollectionId: 1},
			Split: &streamingpb.VChannelSplitState{
				SplitTaskId:    7,
				SourceVchannel: fencedSrc,
				SwitchTimeTick: 120,
			},
		},
	})

	// PChannel advances past 120 to 500 after restart without re-observing SwitchShardSplit.
	tt := message.NewTimeTickMessageBuilderV1().WithAllVChannel().
		WithHeader(&message.TimeTickMessageHeader{}).WithBody(&msgpb.TimeTickMsg{}).
		MustBuildMutable().WithTimeTick(500).WithLastConfirmedUseMessageID().IntoImmutableMessage(rmq.NewRmqID(10))
	m.ObserveMessage(ctx, tt)

	// Restored splitSwitchCap caps fencedSrc's SplitSwitchCap and unbounded subscriptions at 120,
	// while raw ReadTransform keeps full physical coverage (500) for Summary L0Materializer.
	require.EqualValues(t, 120, m.SplitSwitchCap(fencedSrc))
	require.Zero(t, m.SplitSwitchCap(targetVC))
	require.Zero(t, m.SplitSwitchCap(compactRetired))

	dispatch := NewDispatchStream(m)
	defer dispatch.Close()
	dh := &capTestHandler{events: make(chan wal.TransformLogStreamEvent, 8)}
	dsub, err := dispatch.Subscribe(ctx, wal.TransformLogSubscriptionOption{
		VChannel:           fencedSrc,
		StartAfterTimeTick: 0,
		Handler:            dh,
	})
	require.NoError(t, err)
	defer dsub.Close()
	select {
	case ev := <-dh.events:
		require.NotNil(t, ev.SyncUp)
		require.EqualValues(t, 120, ev.SyncUp.TimeTick)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for restored DispatchStream capped SyncUp")
	}

	srcBatch, err := m.ReadTransform(ctx, fencedSrc, 0, 500, ReadLimits{MaxRows: 100, MaxBytes: 1 << 20})
	require.NoError(t, err)
	require.EqualValues(t, 500, srcBatch.ReadableThrough)

	tgtBatch, err := m.ReadTransform(ctx, targetVC, 0, 500, ReadLimits{MaxRows: 100, MaxBytes: 1 << 20})
	require.NoError(t, err)
	require.EqualValues(t, 500, tgtBatch.ReadableThrough)

	m.mu.Lock()
	_, hasCompactCap := m.splitSwitchCap[compactRetired]
	_, hasTargetCap := m.splitSwitchCap[targetVC]
	m.mu.Unlock()
	require.False(t, hasCompactCap, "compact split tombstone must not restore splitSwitchCap")
	require.False(t, hasTargetCap, "split target must not restore splitSwitchCap")
}

type toctouSplitCapReader struct {
	TransformReader
	preCap uint64
	batch  TransformBatch
}

func (r *toctouSplitCapReader) SplitSwitchCap(string) uint64 { return r.preCap }

func (r *toctouSplitCapReader) ReadTransform(context.Context, string, uint64, uint64, ReadLimits) (TransformBatch, error) {
	return r.batch, nil
}

func TestSplitSwitchCapAtomicBatchAndStartAfterCap(t *testing.T) {
	// [M1] When SwitchShardSplit(T_switch=100) lands between pre-read SplitSwitchCap()
	// (returning 0) and ReadTransform() (returning atomic batch.SplitSwitchCap=100),
	// Stream must filter entries > 100 and clamp SyncUp to 100.
	t.Run("toctou_atomic_batch_cap", func(t *testing.T) {
		reader := &toctouSplitCapReader{
			preCap: 0,
			batch: TransformBatch{
				Entries: []*streamingpb.TransformLogEntry{
					{TimeTick: 90},
					{TimeTick: 120},
				},
				CoveredThrough:      150,
				ReadableThrough:     200,
				FastForwardTimeTick: 150,
				SplitSwitchCap:      100,
			},
		}
		stream := NewStream(reader)
		defer stream.Close()
		h := &capTestHandler{events: make(chan wal.TransformLogStreamEvent, 8)}
		sub, err := stream.Subscribe(t.Context(), wal.TransformLogSubscriptionOption{
			VChannel:           "p0_1v0",
			StartAfterTimeTick: 50,
			Handler:            h,
		})
		require.NoError(t, err)
		defer sub.Close()

		ev1 := <-h.events
		require.NotNil(t, ev1.Entry)
		require.EqualValues(t, 90, ev1.Entry.GetTimeTick())

		ev2 := <-h.events
		require.Nil(t, ev2.Entry)
		require.NotNil(t, ev2.SyncUp)
		require.EqualValues(t, 100, ev2.SyncUp.TimeTick)
	})

	// [M1] StartAfterTimeTick > capTick > 0 must clamp SyncUp to capTick instead of overshooting.
	t.Run("start_after_exceeds_cap", func(t *testing.T) {
		reader := &toctouSplitCapReader{
			preCap: 100,
			batch: TransformBatch{
				CoveredThrough:  150,
				ReadableThrough: 200,
				SplitSwitchCap:  100,
			},
		}
		stream := NewStream(reader)
		defer stream.Close()
		h := &capTestHandler{events: make(chan wal.TransformLogStreamEvent, 8)}
		sub, err := stream.Subscribe(t.Context(), wal.TransformLogSubscriptionOption{
			VChannel:           "p0_1v0",
			StartAfterTimeTick: 150,
			Handler:            h,
		})
		require.NoError(t, err)
		defer sub.Close()

		ev := <-h.events
		require.NotNil(t, ev.SyncUp)
		require.EqualValues(t, 100, ev.SyncUp.TimeTick)
	})
}

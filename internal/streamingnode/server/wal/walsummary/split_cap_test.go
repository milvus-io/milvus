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
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal"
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

	// ReadTransform must also report ReadableThrough capped at 100 for srcVC.
	batch, err := m.ReadTransform(ctx, srcVC, 0, 500, ReadLimits{MaxRows: 100, MaxBytes: 1 << 20})
	require.NoError(t, err)
	require.LessOrEqual(t, batch.ReadableThrough, uint64(100))

	// Any emitted SyncUp events must never exceed T_switch = 100.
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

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

package broadcaster

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	catalog "github.com/milvus-io/milvus/internal/metastore/kv/streamingcoord"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/registry"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/resource"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestSnapshotAckOnceBeforeControlAckPersistsCapture(t *testing.T) {
	paramtable.Init()
	registry.ResetRegistration()
	t.Cleanup(registry.ResetRegistration)
	meta := catalog.NewCataLog(nil)
	patch := mockey.Mock(mockey.GetMethod(meta, "SaveBroadcastTask")).Return(nil).Build()
	t.Cleanup(func() { patch.UnPatch() })
	resource.InitForTest(resource.OptStreamingCatalog(meta))
	msg := message.NewCreateSnapshotMessageBuilderV2().WithHeader(&message.CreateSnapshotMessageHeader{SnapshotId: 42, CollectionId: 1}).WithBody(&message.CreateSnapshotMessageBody{}).WithBroadcast([]string{"p_1v0", "p_vcchan"}, message.OptBuildBroadcastAckBarrier()).MustBuildBroadcast()
	msg = msg.WithBroadcastID(42)
	scheduler := newAckCallbackScheduler(mlog.With())
	task := newBroadcastTaskFromBroadcastMessage(msg, newBroadcasterMetrics(), scheduler)
	task.SetLogger(mlog.With())
	calls := 0
	fail := true
	registry.RegisterCreateSnapshotV2AckOnceCallback(func(_ context.Context, result message.AckResultCreateSnapshotMessageV2) error {
		if result.Message.VChannel() == "p_vcchan" {
			return nil
		}
		calls++
		if fail {
			return merr.WrapErrServiceUnavailableMsg("capture persistence unavailable")
		}
		return nil
	})
	ack := schemaTestAck(msg, "p_1v0", 100)
	require.ErrorIs(t, task.Ack(t.Context(), ack), merr.ErrServiceUnavailable)
	select {
	case <-task.allAcked:
		t.Fatal("failed capture completed the broadcast")
	default:
	}
	fail = false
	require.NoError(t, task.Ack(t.Context(), ack))
	require.Equal(t, 2, calls)
	require.NoError(t, task.Ack(t.Context(), ack))
	require.Equal(t, 2, calls, "persisted ACK must not recapture a shard")
	require.False(t, task.joinAckCallbackScheduled)
	require.NoError(t, task.Ack(t.Context(), schemaTestAck(msg, "p_vcchan", 101)))
	select {
	case <-task.allAcked:
	default:
		t.Fatal("successful capture did not complete ACK")
	}
}

func TestGenericBroadcastAckModes(t *testing.T) {
	paramtable.Init()
	registry.ResetRegistration()
	t.Cleanup(registry.ResetRegistration)
	catalog := catalog.NewCataLog(nil)
	patch := mockey.Mock(mockey.GetMethod(catalog, "SaveBroadcastTask")).Return(nil).Build()
	defer patch.UnPatch()
	resource.InitForTest(resource.OptStreamingCatalog(catalog))
	for _, mode := range []message.BroadcastAckMode{message.BroadcastAckModeNone, message.BroadcastAckModeSyncUp, message.BroadcastAckModeBarrier} {
		t.Run(mode.String(), func(t *testing.T) {
			msg := message.NewCreateIndexMessageBuilderV2().WithHeader(&message.CreateIndexMessageHeader{}).WithBody(&message.CreateIndexMessageBody{}).WithBroadcast([]string{"p_1v0", "p_vcchan"}, message.OptBuildBroadcastAckMode(mode)).MustBuildBroadcast().WithBroadcastID(42)
			scheduler := newAckCallbackScheduler(mlog.With())
			task := newBroadcastTaskFromBroadcastMessage(msg, newBroadcasterMetrics(), scheduler)
			task.SetLogger(mlog.With())
			result := map[string]*types.AppendResult{}
			for _, channel := range []string{"p_1v0", "p_vcchan"} {
				result[channel] = &types.AppendResult{MessageID: walimplstest.NewTestMessageID(1), LastConfirmedMessageID: walimplstest.NewTestMessageID(1), TimeTick: 100}
			}
			require.NoError(t, task.FastAck(t.Context(), result))
			if mode == message.BroadcastAckModeNone {
				require.True(t, isAllDone(task.task))
				return
			}
			require.False(t, isAllDone(task.task), "both stronger modes disable FastAck")
			ack := schemaTestAck(msg, "p_1v0", 100)
			require.NoError(t, task.Ack(t.Context(), ack))
			require.NoError(t, task.Ack(t.Context(), schemaTestAck(msg, "p_vcchan", 101)))
			require.True(t, isAllDone(task.task))
			replay := newBroadcastTaskFromProto(task.task, newBroadcasterMetrics(), scheduler)
			require.Equal(t, mode == message.BroadcastAckModeBarrier, message.IsAckBarrier(replay.msg))
		})
	}
}

func TestAckOnceShardIODoesNotBlockControlOrDuplicateCancellation(t *testing.T) {
	paramtable.Init()
	registry.ResetRegistration()
	t.Cleanup(registry.ResetRegistration)
	catalog := catalog.NewCataLog(nil)
	patch := mockey.Mock(mockey.GetMethod(catalog, "SaveBroadcastTask")).Return(nil).Build()
	defer patch.UnPatch()
	resource.InitForTest(resource.OptStreamingCatalog(catalog))
	msg := message.NewCreateSnapshotMessageBuilderV2().WithHeader(&message.CreateSnapshotMessageHeader{SnapshotId: 42, CollectionId: 1}).WithBody(&message.CreateSnapshotMessageBody{}).WithBroadcast([]string{"p_1v0", "p_vcchan"}, message.OptBuildBroadcastAckBarrier()).MustBuildBroadcast().WithBroadcastID(42)
	task := newBroadcastTaskFromBroadcastMessage(msg, newBroadcasterMetrics(), newAckCallbackScheduler(mlog.With()))
	task.SetLogger(mlog.With())
	started, release := make(chan struct{}), make(chan struct{})
	registry.RegisterCreateSnapshotV2AckOnceCallback(func(ctx context.Context, result message.AckResultCreateSnapshotMessageV2) error {
		if result.Message.VChannel() == "p_vcchan" {
			return nil
		}
		close(started)
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- task.Ack(ctx, schemaTestAck(msg, "p_1v0", 100)) }()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("capture not started")
	}
	control := make(chan error, 1)
	go func() { control <- task.Ack(ctx, schemaTestAck(msg, "p_vcchan", 101)) }()
	select {
	case err := <-control:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("capture held task mutex")
	}
	duplicateCtx, stop := context.WithCancel(ctx)
	stop()
	require.ErrorIs(t, task.Ack(duplicateCtx, schemaTestAck(msg, "p_1v0", 100)), context.Canceled)
	close(release)
	require.NoError(t, <-done)
	require.NoError(t, task.Ack(ctx, schemaTestAck(msg, "p_1v0", 100)), "duplicate must not rerun capture")
}

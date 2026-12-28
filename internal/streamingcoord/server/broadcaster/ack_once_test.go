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
	"google.golang.org/protobuf/proto"

	catalog "github.com/milvus-io/milvus/internal/metastore/kv/streamingcoord"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/registry"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/resource"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestPendingBroadcastTaskBacksOffOnCatalogFailure(t *testing.T) {
	paramtable.Init()
	registry.ResetRegistration()
	t.Cleanup(registry.ResetRegistration)
	store := catalog.NewCataLog(nil)
	save := mockey.Mock(mockey.GetMethod(store, "SaveBroadcastTask")).Return(merr.ErrServiceNotReady).Build()
	defer save.UnPatch()
	resource.InitForTest(resource.OptStreamingCatalog(store))

	for _, phase := range []string{"InitializeRecovery", "FastAck"} {
		t.Run(phase, func(t *testing.T) {
			msg := createNewBroadcastMsg([]string{"v1"}).WithBroadcastID(42)
			task := newBroadcastTaskFromBroadcastMessage(msg, newBroadcasterMetrics(), newAckCallbackScheduler(mlog.With()))
			task.SetLogger(mlog.With())
			pending := newPendingBroadcastTask(task)
			if phase == "FastAck" {
				// The initial save and WAL append already succeeded.
				task.dirty = false
				pending.pendingMessages = nil
				pending.appendResult["v1"] = &types.AppendResult{
					MessageID: walimplstest.NewTestMessageID(2), LastConfirmedMessageID: walimplstest.NewTestMessageID(1), TimeTick: 100,
				}
			}
			start := time.Now()
			require.ErrorIs(t, pending.Execute(t.Context()), merr.ErrServiceNotReady)
			require.True(t, pending.NextInstant().After(start))
			require.Equal(t, phase == "FastAck", isAllDone(task.task))
		})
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
			provider := &testViewProvider{}
			source := provider.source()
			task.dataViews = &source
			result := map[string]*types.AppendResult{}
			for _, channel := range []string{"p_1v0", "p_vcchan"} {
				result[channel] = &types.AppendResult{MessageID: walimplstest.NewTestMessageID(1), LastConfirmedMessageID: walimplstest.NewTestMessageID(1), TimeTick: 100}
			}
			require.NoError(t, task.FastAck(t.Context(), result))
			if mode == message.BroadcastAckModeNone {
				require.True(t, isAllDone(task.task))
				require.Zero(t, provider.next)
				return
			}
			require.False(t, isAllDone(task.task), "both stronger modes disable FastAck")
			ack := schemaTestAck(msg, "p_1v0", 100)
			require.NoError(t, task.Ack(t.Context(), ack, nil))
			require.NoError(t, task.Ack(t.Context(), schemaTestAck(msg, "p_vcchan", 101), nil))
			require.True(t, isAllDone(task.task))
			_, acks := task.BroadcastResult()
			require.Nil(t, acks["p_vcchan"].AckDataVersion)
			require.Equal(t, mode == message.BroadcastAckModeBarrier, acks["p_1v0"].AckDataVersion != nil)
			require.Equal(t, mode == message.BroadcastAckModeBarrier, provider.next == 1)
			task.releaseDataViewRefs()
			replay := newBroadcastTaskFromProto(task.task, newBroadcasterMetrics(), scheduler)
			require.Equal(t, mode == message.BroadcastAckModeBarrier, message.IsAckBarrier(replay.msg))
		})
	}
}

func TestAckOnceShardIODoesNotBlockControlOrDuplicateCancellation(t *testing.T) {
	register := prepareTestAckOnce(t)
	paramtable.Init()
	catalog := catalog.NewCataLog(nil)
	patch := mockey.Mock(mockey.GetMethod(catalog, "SaveBroadcastTask")).Return(nil).Build()
	defer patch.UnPatch()
	resource.InitForTest(resource.OptStreamingCatalog(catalog))
	msg := message.NewCommitImportMessageBuilderV2().WithHeader(&message.CommitImportMessageHeader{CollectionId: 1}).WithBody(&message.CommitImportMessageBody{}).WithBroadcast([]string{"p_1v0", "p_vcchan"}, message.OptBuildBroadcastAckSyncUp()).MustBuildBroadcast().WithBroadcastID(42)
	task := newBroadcastTaskFromBroadcastMessage(msg, newBroadcasterMetrics(), newAckCallbackScheduler(mlog.With()))
	task.SetLogger(mlog.With())
	provider := &testViewProvider{}
	source := provider.source()
	require.NoError(t, task.attachDataViews(t.Context(), &source))
	started, release := make(chan struct{}), make(chan struct{})
	register(func(ctx context.Context, result message.AckResultCommitImportMessageV2) error {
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
	go func() { done <- task.Ack(ctx, schemaTestAck(msg, "p_1v0", 100), nil) }()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("callback not started")
	}
	require.Zero(t, provider.next, "SYNC_UP must not pin a DataView")
	control := make(chan error, 1)
	go func() { control <- task.Ack(ctx, schemaTestAck(msg, "p_vcchan", 101), nil) }()
	select {
	case err := <-control:
		require.NoError(t, err)
	case <-time.After(time.Second):
		t.Fatal("callback held task mutex")
	}
	duplicateCtx, stop := context.WithCancel(ctx)
	stop()
	require.ErrorIs(t, task.Ack(duplicateCtx, schemaTestAck(msg, "p_1v0", 100), nil), context.Canceled)
	close(release)
	require.NoError(t, <-done)
	require.NoError(t, task.Ack(ctx, schemaTestAck(msg, "p_1v0", 100), nil), "duplicate must not rerun callback")
	require.Zero(t, provider.next)
	require.Zero(t, provider.released)
	require.NoError(t, task.MarkAckCallbackDone(ctx))
	require.Zero(t, provider.released)
}

func TestFailedAckOnceCannotRideAnotherCheckpoint(t *testing.T) {
	register := prepareTestAckOnce(t)
	paramtable.Init()
	resource.InitForTest(resource.OptStreamingCatalog(&schemaTestCatalog{}))
	var saved *streamingpb.BroadcastTask
	defer mockey.Mock((*schemaTestCatalog).SaveBroadcastTask).To(func(_ context.Context, _ uint64, task *streamingpb.BroadcastTask) error {
		saved = proto.CloneOf(task)
		return nil
	}).Build().UnPatch()

	const failed, other, control = "p_1v0", "q_1v1", "x_vcchan"
	msg := message.NewCommitImportMessageBuilderV2().
		WithHeader(&message.CommitImportMessageHeader{CollectionId: 1, CommitByCoordinator: true}).
		WithBody(&message.CommitImportMessageBody{}).
		WithBroadcast([]string{failed, other, control}, message.OptBuildBroadcastAckSyncUp()).
		MustBuildBroadcast().WithBroadcastID(20)
	scheduler := newAckCallbackScheduler(mlog.With())
	defer scheduler.notifier.Cancel()
	task := newBroadcastTaskFromBroadcastMessage(msg, newBroadcasterMetrics(), scheduler)
	task.SetLogger(mlog.With())
	calls := make(map[string]int)
	register(func(_ context.Context, result message.AckResultCommitImportMessageV2) error {
		ch := result.Message.VChannel()
		calls[ch]++
		if ch == failed && calls[ch] == 1 {
			return merr.ErrServiceNotReady
		}
		return nil
	})
	ack := schemaTestAck(msg, failed, 100)
	require.ErrorIs(t, task.Ack(t.Context(), ack, nil), merr.ErrServiceNotReady)
	for _, channel := range []string{control, other} {
		require.NoError(t, task.Ack(t.Context(), schemaTestAck(msg, channel, 101), nil))
	}
	idx := findIdxOfVChannel(failed, msg.BroadcastHeader().VChannels)
	require.Zero(t, saved.AckedVchannelBitmap[idx])
	require.Zero(t, saved.AckedCheckpoints[idx].GetTimeTick())
	require.False(t, task.allAckedClosed)
	replay := newBroadcastTaskFromProto(saved, newBroadcasterMetrics(), scheduler)
	replay.SetLogger(mlog.With())
	require.NoError(t, replay.Ack(t.Context(), schemaTestAck(msg, other, 102), nil))
	require.NoError(t, replay.Ack(t.Context(), ack, nil))
	require.True(t, replay.allAckedClosed)
	require.Equal(t, 2, calls[failed])
	require.Equal(t, 1, calls[other])
	_, results := replay.BroadcastResult()
	require.EqualValues(t, 100, results[failed].TimeTick)
	require.EqualValues(t, 101, results[other].TimeTick)
}

// CommitImport supplies a message type for framework tests only.
func prepareTestAckOnce(t *testing.T) func(registry.MessageAckOnceCallback[*message.CommitImportMessageHeader, *message.CommitImportMessageBody]) {
	t.Helper()
	registry.ResetRegistration()
	t.Cleanup(registry.ResetRegistration)
	return registry.PrepareAckOnceForTest[*message.CommitImportMessageHeader, *message.CommitImportMessageBody]()
}

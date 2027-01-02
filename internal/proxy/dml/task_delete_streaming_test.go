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

package dml

import (
	"context"
	"fmt"
	"strconv"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/mocks/distributed/mock_streaming"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func testDeleteMutableMsgWithRows(vchannel string, rows uint64) message.MutableMessage {
	return message.NewDeleteMessageBuilderV1().
		WithVChannel(vchannel).
		WithHeader(&message.DeleteMessageHeader{CollectionId: 1, Rows: rows}).
		WithBody(&msgpb.DeleteRequest{}).
		MustBuildMutable()
}

func testDeleteMutableMsg(vchannel string) message.MutableMessage {
	return testDeleteMutableMsgWithRows(vchannel, 1)
}

func TestSplitMessagesIntoWaves(t *testing.T) {
	t.Run("empty input returns nil", func(t *testing.T) {
		assert.Nil(t, splitMessagesIntoWaves(nil))
		assert.Nil(t, splitMessagesIntoWaves([]message.MutableMessage{}))
	})

	t.Run("single message per vchannel returns one wave", func(t *testing.T) {
		m0 := testDeleteMutableMsgWithRows("v0", 1)
		m1 := testDeleteMutableMsgWithRows("v1", 2)
		m2 := testDeleteMutableMsgWithRows("v2", 3)

		waves := splitMessagesIntoWaves([]message.MutableMessage{m0, m1, m2})
		require.Len(t, waves, 1)
		assert.Equal(t, []message.MutableMessage{m0, m1, m2}, waves[0])
	})

	t.Run("uneven multi-vchannel waves preserve unique vchannels and per-vchannel order", func(t *testing.T) {
		v0m0 := testDeleteMutableMsgWithRows("v0", 1)
		v0m1 := testDeleteMutableMsgWithRows("v0", 2)
		v0m2 := testDeleteMutableMsgWithRows("v0", 3)
		v1m0 := testDeleteMutableMsgWithRows("v1", 10)
		v2m0 := testDeleteMutableMsgWithRows("v2", 20)
		v2m1 := testDeleteMutableMsgWithRows("v2", 21)

		cases := []struct {
			name string
			msgs []message.MutableMessage
		}{
			{
				name: "grouped by vchannel",
				msgs: []message.MutableMessage{v0m0, v0m1, v0m2, v1m0, v2m0, v2m1},
			},
			{
				name: "interleaved across vchannels",
				msgs: []message.MutableMessage{v0m0, v1m0, v0m1, v2m0, v0m2, v2m1},
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				waves := splitMessagesIntoWaves(tc.msgs)
				require.Len(t, waves, 3)
				assert.Len(t, waves[0], 3)
				assert.Len(t, waves[1], 2)
				assert.Len(t, waves[2], 1)

				perVChannel := make(map[string][]uint64)
				for _, wave := range waves {
					seen := make(map[string]struct{}, len(wave))
					for _, msg := range wave {
						vc := msg.VChannel()
						_, dup := seen[vc]
						require.False(t, dup, "duplicate vchannel %s in same wave", vc)
						seen[vc] = struct{}{}
						perVChannel[vc] = append(perVChannel[vc], message.MustAsMutableDeleteMessageV1(msg).Header().Rows)
					}
				}
				assert.Equal(t, map[string][]uint64{
					"v0": {1, 2, 3},
					"v1": {10},
					"v2": {20, 21},
				}, perVChannel)
			})
		}
	})
}

func buildDeleteKeysPerVChannel(t *testing.T, vChannels []string, counts []int) (*schemapb.IDs, map[string][]string) {
	t.Helper()
	require.Len(t, counts, len(vChannels))

	expectedByVChannel := make(map[string][]string, len(vChannels))
	var allKeys []string
	totalNeeded := 0
	for _, c := range counts {
		totalNeeded += c
	}

	for seq := 0; len(allKeys) < totalNeeded; seq++ {
		key := fmt.Sprintf("pk-%061d", seq)
		singleID := &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: []string{key}}}}
		hashed, err := typeutil.HashPK2Channels(singleID, vChannels)
		require.NoError(t, err)
		chIdx := int(hashed[0])
		vc := vChannels[chIdx]
		if len(expectedByVChannel[vc]) < counts[chIdx] {
			expectedByVChannel[vc] = append(expectedByVChannel[vc], key)
			allKeys = append(allKeys, key)
		}
	}

	return &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: allKeys}}}, expectedByVChannel
}

func singleDeleteMsgSizeLimit(t *testing.T, vchannel, key string) int {
	t.Helper()
	prev := paramtable.Get().QuotaConfig.MaxDeleteSize.SwapTempValue("-1")
	defer paramtable.Get().QuotaConfig.MaxDeleteSize.SwapTempValue(prev)

	singleID := &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: []string{key}}}}
	msgs, _, err := repackDeleteMessages(
		t.Context(), singleID, []string{vchannel}, allocator.NewLocalAllocator(200, 300),
		1000, 1, "collection", 2, "partition", "default",
	)
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	// Add a small margin for msgID varint length while still rejecting 2 keys (~70+ extra bytes).
	return msgs[0].Size() + 10
}

type stubTsoAllocator struct {
	alloc func(ctx context.Context) (Timestamp, error)
	calls int
}

func (s *stubTsoAllocator) AllocOne(ctx context.Context) (Timestamp, error) {
	s.calls++
	return s.alloc(ctx)
}

func newTestDeleteTaskForWaves(vChannels []string, keys *schemapb.IDs, ts uint64) DeleteTask {
	return DeleteTask{
		collectionID: 1,
		partitionID:  2,
		vChannels:    vChannels,
		ts:           ts,
		idAllocator:  allocator.NewLocalAllocator(200, 300),
		tsoAllocator: &mockTsoAllocator{},
		primaryKeys:  keys,
		req: &milvuspb.DeleteRequest{
			CollectionName: "collection",
			PartitionName:  "partition",
			DbName:         "default",
			Expr:           "pk in [...]",
		},
	}
}

func TestDeleteTaskExecuteWaves(t *testing.T) {
	paramtable.Init()
	oldLimit := paramtable.Get().QuotaConfig.MaxDeleteSize.SwapTempValue("-1")
	oldWAL := streaming.WAL()
	t.Cleanup(func() {
		paramtable.Get().QuotaConfig.MaxDeleteSize.SwapTempValue(oldLimit)
		streaming.SetWALForTest(oldWAL)
	})

	vChannels3 := []string{"vchan-0", "vchan-1", "vchan-2"}
	keys3, expected3 := buildDeleteKeysPerVChannel(t, vChannels3, []int{3, 1, 2})
	singleLimit := singleDeleteMsgSizeLimit(t, vChannels3[0], expected3[vChannels3[0]][0])

	t.Run("empty msgs skips AppendMessages and keeps zero sessionTS and count", func(t *testing.T) {
		paramtable.Get().QuotaConfig.MaxDeleteSize.SwapTempValue("-1")
		wal := mock_streaming.NewMockWALAccesser(t)
		streaming.SetWALForTest(wal)

		emptyKeys := &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{}}}
		task := newTestDeleteTaskForWaves(vChannels3, emptyKeys, 1000)
		require.NoError(t, task.Execute(t.Context()))
		assert.Zero(t, task.count)
		assert.Zero(t, task.sessionTS)
	})

	t.Run("single wave when each vchannel fits within MaxDeleteSize", func(t *testing.T) {
		paramtable.Get().QuotaConfig.MaxDeleteSize.SwapTempValue("-1")
		wal := mock_streaming.NewMockWALAccesser(t)
		streaming.SetWALForTest(wal)

		wal.EXPECT().AppendMessages(mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(
			func(ctx context.Context, msgs ...message.MutableMessage) streaming.AppendResponses {
				require.Len(t, msgs, 3)
				resp := types.NewAppendResponseN(3)
				tts := []uint64{110, 130, 120}
				for i, msg := range msgs {
					assert.Equal(t, vChannels3[i], msg.VChannel())
					resp.FillResponseAtIdx(types.AppendResponse{AppendResult: &types.AppendResult{TimeTick: tts[i]}}, i)
				}
				return resp
			}).Once()

		task := newTestDeleteTaskForWaves(vChannels3, keys3, 1000)
		tso := &stubTsoAllocator{alloc: func(context.Context) (Timestamp, error) {
			return 9999, nil
		}}
		task.tsoAllocator = tso
		require.NoError(t, task.Execute(t.Context()))
		assert.Equal(t, int64(6), task.count)
		assert.Equal(t, uint64(130), task.sessionTS)
		assert.Zero(t, tso.calls, "non-ignored delete must not allocate an extra post-append TSO")
	})

	t.Run("multi-vchannel uneven split appends sequential waves and tracks max sessionTS", func(t *testing.T) {
		paramtable.Get().QuotaConfig.MaxDeleteSize.SwapTempValue(strconv.Itoa(singleLimit))
		wal := mock_streaming.NewMockWALAccesser(t)
		streaming.SetWALForTest(wal)

		receivedByVChannel := make(map[string][]string, len(vChannels3))
		waveOrder := 0
		recordWave := func(ctx context.Context, expectedWave int, expectedVCs []string, tts []uint64, msgs []message.MutableMessage) streaming.AppendResponses {
			require.Equal(t, expectedWave, waveOrder)
			waveOrder++
			require.Len(t, msgs, len(expectedVCs))
			resp := types.NewAppendResponseN(len(msgs))
			seen := make(map[string]struct{}, len(msgs))
			for i, msg := range msgs {
				vc := msg.VChannel()
				assert.Equal(t, expectedVCs[i], vc)
				_, dup := seen[vc]
				require.False(t, dup)
				seen[vc] = struct{}{}

				typed := message.MustAsMutableDeleteMessageV1(msg)
				body, err := typed.Body(ctx)
				require.NoError(t, err)
				assert.LessOrEqual(t, proto.Size(body), singleLimit)
				assert.Equal(t, uint64(1), typed.Header().Rows)
				receivedByVChannel[vc] = append(receivedByVChannel[vc], body.PrimaryKeys.GetStrId().Data...)
				resp.FillResponseAtIdx(types.AppendResponse{AppendResult: &types.AppendResult{TimeTick: tts[i]}}, i)
			}
			return resp
		}

		// Wave 0 has 3 msgs (v0, v1, v2) and holds the global max TimeTick (350) to verify max across waves.
		wal.EXPECT().AppendMessages(mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(
			func(ctx context.Context, msgs ...message.MutableMessage) streaming.AppendResponses {
				return recordWave(ctx, 0, []string{"vchan-0", "vchan-1", "vchan-2"}, []uint64{100, 350, 200}, msgs)
			}).Once()
		// Wave 1 has 2 msgs (v0, v2).
		wal.EXPECT().AppendMessages(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(
			func(ctx context.Context, msgs ...message.MutableMessage) streaming.AppendResponses {
				return recordWave(ctx, 1, []string{"vchan-0", "vchan-2"}, []uint64{250, 260}, msgs)
			}).Once()
		// Wave 2 has 1 msg (v0).
		wal.EXPECT().AppendMessages(mock.Anything, mock.Anything).RunAndReturn(
			func(ctx context.Context, msgs ...message.MutableMessage) streaming.AppendResponses {
				return recordWave(ctx, 2, []string{"vchan-0"}, []uint64{300}, msgs)
			}).Once()

		task := newTestDeleteTaskForWaves(vChannels3, keys3, 1000)
		require.NoError(t, task.Execute(t.Context()))
		assert.Equal(t, 3, waveOrder)
		assert.Equal(t, expected3, receivedByVChannel)
		assert.Equal(t, int64(6), task.count)
		assert.Equal(t, uint64(350), task.sessionTS)
	})

	vChannels2 := []string{"vchan-0", "vchan-1"}
	keys2, _ := buildDeleteKeysPerVChannel(t, vChannels2, []int{2, 2})

	t.Run("fail-fast on wave 0 unrecoverable error skips remaining waves", func(t *testing.T) {
		paramtable.Get().QuotaConfig.MaxDeleteSize.SwapTempValue(strconv.Itoa(singleLimit))
		wal := mock_streaming.NewMockWALAccesser(t)
		streaming.SetWALForTest(wal)

		wal.EXPECT().AppendMessages(mock.Anything, mock.Anything, mock.Anything).Return(streaming.AppendResponses{
			Responses: []streaming.AppendResponse{
				{Error: status.NewUnrecoverableError("unrecoverable delete error")},
				{AppendResult: &types.AppendResult{TimeTick: 100}},
			},
		}).Once()

		task := newTestDeleteTaskForWaves(vChannels2, keys2, 1000)
		err := task.Execute(t.Context())
		require.Error(t, err)
		assert.True(t, status.AsStreamingError(err).IsUnrecoverable())
		assert.Zero(t, task.count)
	})

	t.Run("fail-fast on mid-sequence wave 1 error skips remaining waves", func(t *testing.T) {
		paramtable.Get().QuotaConfig.MaxDeleteSize.SwapTempValue(strconv.Itoa(singleLimit))
		wal := mock_streaming.NewMockWALAccesser(t)
		streaming.SetWALForTest(wal)

		// Wave 0 (3 msgs: v0, v1, v2) succeeds.
		wal.EXPECT().AppendMessages(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(streaming.AppendResponses{
			Responses: []streaming.AppendResponse{
				{AppendResult: &types.AppendResult{TimeTick: 100}},
				{AppendResult: &types.AppendResult{TimeTick: 101}},
				{AppendResult: &types.AppendResult{TimeTick: 102}},
			},
		}).Once()
		// Wave 1 (2 msgs: v0, v2) fails; Wave 2 (1 msg: v0) is intentionally not mocked and must not be called.
		wal.EXPECT().AppendMessages(mock.Anything, mock.Anything, mock.Anything).Return(streaming.AppendResponses{
			Responses: []streaming.AppendResponse{
				{Error: status.NewUnrecoverableError("wave 1 failed")},
				{AppendResult: &types.AppendResult{TimeTick: 200}},
			},
		}).Once()

		task := newTestDeleteTaskForWaves(vChannels3, keys3, 1000)
		err := task.Execute(t.Context())
		require.Error(t, err)
		assert.True(t, status.AsStreamingError(err).IsUnrecoverable())
		assert.ErrorContains(t, err, "wave 1 failed")
		// On error DeleteRunner does not report DeleteCnt; earlier waves remain persisted
		// and callers explicitly decide whether to retry.
		assert.Zero(t, task.count)
		assert.Zero(t, task.sessionTS)
	})

	t.Run("wave 0 rate limit preserves ErrServiceRateLimit for SDK retry", func(t *testing.T) {
		paramtable.Get().QuotaConfig.MaxDeleteSize.SwapTempValue(strconv.Itoa(singleLimit))
		wal := mock_streaming.NewMockWALAccesser(t)
		streaming.SetWALForTest(wal)

		wal.EXPECT().AppendMessages(mock.Anything, mock.Anything, mock.Anything).Return(streaming.AppendResponses{
			Responses: []streaming.AppendResponse{
				{Error: merr.WrapErrServiceRateLimit(0, "reach the limit")},
				{Error: merr.WrapErrServiceRateLimit(0, "reach the limit")},
			},
		}).Once()

		task := newTestDeleteTaskForWaves(vChannels2, keys2, 1000)
		err := task.Execute(t.Context())
		require.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrServiceRateLimit)
		assert.True(t, merr.IsRetryableErr(err))
		st := merr.Status(err)
		assert.Equal(t, int32(8), st.GetCode())
		assert.True(t, st.GetRetriable())
		assert.Equal(t, commonpb.ErrorCode_RateLimit, st.GetErrorCode())
		assert.Zero(t, task.count)
	})

	t.Run("wave 0 partial commit with rate limit maps to non-retriable ErrServiceWriteOutcomeUnknown", func(t *testing.T) {
		paramtable.Get().QuotaConfig.MaxDeleteSize.SwapTempValue(strconv.Itoa(singleLimit))
		wal := mock_streaming.NewMockWALAccesser(t)
		streaming.SetWALForTest(wal)

		wal.EXPECT().AppendMessages(mock.Anything, mock.Anything, mock.Anything).Return(streaming.AppendResponses{
			Responses: []streaming.AppendResponse{
				{Error: merr.WrapErrServiceRateLimit(0, "reach the limit")},
				{AppendResult: &types.AppendResult{TimeTick: 100}},
			},
		}).Once()

		task := newTestDeleteTaskForWaves(vChannels2, keys2, 1000)
		err := task.Execute(t.Context())
		require.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrServiceWriteOutcomeUnknown)
		assert.NotErrorIs(t, err, merr.ErrServiceRateLimit)
		assert.False(t, merr.IsRetryableErr(err))
		st := merr.Status(err)
		assert.Equal(t, int32(13), st.GetCode())
		assert.False(t, st.GetRetriable())
		assert.Equal(t, commonpb.ErrorCode_UnexpectedError, st.GetErrorCode())
		assert.Zero(t, task.count)
	})

	t.Run("mid-sequence wave 1 rate limit maps to non-retriable ErrServiceWriteOutcomeUnknown", func(t *testing.T) {
		paramtable.Get().QuotaConfig.MaxDeleteSize.SwapTempValue(strconv.Itoa(singleLimit))
		wal := mock_streaming.NewMockWALAccesser(t)
		streaming.SetWALForTest(wal)

		// Wave 0 (3 msgs: v0, v1, v2) succeeds.
		wal.EXPECT().AppendMessages(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(streaming.AppendResponses{
			Responses: []streaming.AppendResponse{
				{AppendResult: &types.AppendResult{TimeTick: 100}},
				{AppendResult: &types.AppendResult{TimeTick: 101}},
				{AppendResult: &types.AppendResult{TimeTick: 102}},
			},
		}).Once()
		// Wave 1 (2 msgs: v0, v2) hits rate limit; Wave 2 (1 msg: v0) is intentionally not mocked and must not be called.
		wal.EXPECT().AppendMessages(mock.Anything, mock.Anything, mock.Anything).Return(streaming.AppendResponses{
			Responses: []streaming.AppendResponse{
				{Error: merr.WrapErrServiceRateLimit(0, "reach the limit")},
				{AppendResult: &types.AppendResult{TimeTick: 200}},
			},
		}).Once()

		task := newTestDeleteTaskForWaves(vChannels3, keys3, 1000)
		err := task.Execute(t.Context())
		require.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrServiceWriteOutcomeUnknown)
		assert.NotErrorIs(t, err, merr.ErrServiceRateLimit)
		assert.False(t, merr.IsRetryableErr(err))
		st := merr.Status(err)
		assert.Equal(t, int32(13), st.GetCode())
		assert.False(t, st.GetRetriable())
		assert.Equal(t, commonpb.ErrorCode_UnexpectedError, st.GetErrorCode())
		assert.Equal(t, merr.SystemError, merr.GetErrorType(err))
		assert.Zero(t, task.count)
		assert.Zero(t, task.sessionTS)
	})

	t.Run("wave error unwrapping preserves per-wave vchannel index alignment", func(t *testing.T) {
		// Autocommit Delete does not emit MarkAppendOutcomeUnknown on its own (only local
		// CAS Upsert does). We inject it here strictly to verify DeleteTask.Execute passes
		// the current wave slice ([vchan-0, vchan-1]) rather than the full msgs slice
		// ([vchan-0, vchan-0, vchan-1, vchan-1]) into unwrapStreamingMutationError(resp, wave),
		// so index 1 maps to vchan-1 instead of vchan-0.
		paramtable.Get().QuotaConfig.MaxDeleteSize.SwapTempValue(strconv.Itoa(singleLimit))
		wal := mock_streaming.NewMockWALAccesser(t)
		streaming.SetWALForTest(wal)

		wal.EXPECT().AppendMessages(mock.Anything, mock.Anything, mock.Anything).Return(streaming.AppendResponses{
			Responses: []streaming.AppendResponse{
				{AppendResult: &types.AppendResult{TimeTick: 100}},
				{Error: status.MarkAppendOutcomeUnknown(errors.New("timeout"))},
			},
		}).Once()

		task := newTestDeleteTaskForWaves(vChannels2, keys2, 1000)
		err := task.Execute(t.Context())
		require.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrServiceWriteOutcomeUnknown)
		assert.Contains(t, err.Error(), "vchannel=vchan-1")
		assert.Zero(t, task.count)
	})

	t.Run("all waves ignored allocates fresh post-append TSO covering earlier concurrent delete", func(t *testing.T) {
		paramtable.Get().QuotaConfig.MaxDeleteSize.SwapTempValue(strconv.Itoa(singleLimit))
		wal := mock_streaming.NewMockWALAccesser(t)
		streaming.SetWALForTest(wal)

		// Simulate a concurrent delete committing at WAL timetick 2000 (later than
		// this task's pre-append dt.ts=1000) before our waves are ignored.
		globalClock := uint64(1000)
		concurrentDeleteTT := uint64(2000)
		appends := 0
		wal.EXPECT().AppendMessages(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(
			func(context.Context, ...message.MutableMessage) streaming.AppendResponses {
				appends++
				if globalClock < concurrentDeleteTT {
					globalClock = concurrentDeleteTT
				}
				return streaming.AppendResponses{
					Responses: []streaming.AppendResponse{
						{Error: status.NewIgnoreOperation("no matching pks")},
						{Error: status.NewIgnoreOperation("no matching pks")},
					},
				}
			}).Times(2)

		tso := &stubTsoAllocator{alloc: func(context.Context) (Timestamp, error) {
			require.Equal(t, 2, appends, "fresh TSO must be allocated after all waves finish")
			globalClock++
			return globalClock, nil
		}}

		task := newTestDeleteTaskForWaves(vChannels2, keys2, 1000)
		task.tsoAllocator = tso
		require.NoError(t, task.Execute(t.Context()))
		assert.Equal(t, int64(4), task.count)
		assert.Equal(t, 1, tso.calls)
		assert.GreaterOrEqual(t, task.sessionTS, concurrentDeleteTT, "ignored delete must not return pre-append dt.ts earlier than the delete that removed the row")
		assert.Equal(t, uint64(2001), task.sessionTS)
	})

	t.Run("partial ignored vchannel allocates fresh post-append TSO above earlier concurrent delete", func(t *testing.T) {
		paramtable.Get().QuotaConfig.MaxDeleteSize.SwapTempValue("-1")
		wal := mock_streaming.NewMockWALAccesser(t)
		streaming.SetWALForTest(wal)

		// vchan-0 commits at timetick 1500, while vchan-1 is ignored because an
		// earlier concurrent delete removed its keys at WAL timetick 2200.
		concurrentDeleteTT := uint64(2200)
		wal.EXPECT().AppendMessages(mock.Anything, mock.Anything, mock.Anything).Return(streaming.AppendResponses{
			Responses: []streaming.AppendResponse{
				{AppendResult: &types.AppendResult{TimeTick: 1500}},
				{Error: status.NewIgnoreOperation("no matching pks")},
			},
		}).Once()

		tso := &stubTsoAllocator{alloc: func(context.Context) (Timestamp, error) {
			return concurrentDeleteTT + 1, nil
		}}

		task := newTestDeleteTaskForWaves(vChannels2, keys2, 1000)
		task.tsoAllocator = tso
		require.NoError(t, task.Execute(t.Context()))
		assert.Equal(t, int64(4), task.count)
		assert.Equal(t, 1, tso.calls)
		assert.Equal(t, uint64(2201), task.sessionTS)
	})

	t.Run("post-append TSO failure maps retryable error to ErrServiceWriteOutcomeUnknown even when all vchannels ignored", func(t *testing.T) {
		paramtable.Get().QuotaConfig.MaxDeleteSize.SwapTempValue("-1")
		wal := mock_streaming.NewMockWALAccesser(t)
		streaming.SetWALForTest(wal)

		// Even when every vchannel returned IgnoreOperation (maxTS == 0), an
		// ignored response can come from a ResumableProducer retry of an earlier
		// attempt that persisted before its response was lost. A retryable TSO
		// error must therefore map to ErrServiceWriteOutcomeUnknown.
		wal.EXPECT().AppendMessages(mock.Anything, mock.Anything, mock.Anything).Return(streaming.AppendResponses{
			Responses: []streaming.AppendResponse{
				{Error: status.NewIgnoreOperation("no matching pks")},
				{Error: status.NewIgnoreOperation("no matching pks")},
			},
		}).Once()

		task := newTestDeleteTaskForWaves(vChannels2, keys2, 1000)
		task.tsoAllocator = &stubTsoAllocator{alloc: func(context.Context) (Timestamp, error) {
			return 0, merr.WrapErrServiceUnavailable("tso unavailable")
		}}
		err := task.Execute(t.Context())
		require.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrServiceWriteOutcomeUnknown)
		assert.False(t, merr.IsRetryableErr(err))
		assert.Zero(t, task.count)
		assert.Zero(t, task.sessionTS)
	})

	t.Run("post-append TSO failure maps retryable error to ErrServiceWriteOutcomeUnknown when another vchannel committed", func(t *testing.T) {
		paramtable.Get().QuotaConfig.MaxDeleteSize.SwapTempValue("-1")
		wal := mock_streaming.NewMockWALAccesser(t)
		streaming.SetWALForTest(wal)

		wal.EXPECT().AppendMessages(mock.Anything, mock.Anything, mock.Anything).Return(streaming.AppendResponses{
			Responses: []streaming.AppendResponse{
				{AppendResult: &types.AppendResult{TimeTick: 1500}},
				{Error: status.NewIgnoreOperation("no matching pks")},
			},
		}).Once()

		task := newTestDeleteTaskForWaves(vChannels2, keys2, 1000)
		task.tsoAllocator = &stubTsoAllocator{alloc: func(context.Context) (Timestamp, error) {
			return 0, merr.WrapErrServiceUnavailable("tso unavailable")
		}}
		err := task.Execute(t.Context())
		require.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrServiceWriteOutcomeUnknown)
		assert.False(t, merr.IsRetryableErr(err))
		assert.Zero(t, task.count)
		assert.Zero(t, task.sessionTS)
	})

	t.Run("wave 0 all ignored followed by wave 1 rate limit maps to ErrServiceWriteOutcomeUnknown", func(t *testing.T) {
		paramtable.Get().QuotaConfig.MaxDeleteSize.SwapTempValue(strconv.Itoa(singleLimit))
		wal := mock_streaming.NewMockWALAccesser(t)
		streaming.SetWALForTest(wal)

		// Even when wave 0 returns IgnoreOperation on every vchannel (for example,
		// after wave 0 persisted, lost its response, and producer retried), wave 1
		// failing with a retryable error must project to ErrServiceWriteOutcomeUnknown
		// so SDK interceptors do not silently replay wave 0 over reinserted keys.
		wal.EXPECT().AppendMessages(mock.Anything, mock.Anything, mock.Anything).Return(streaming.AppendResponses{
			Responses: []streaming.AppendResponse{
				{Error: status.NewIgnoreOperation("no matching pks")},
				{Error: status.NewIgnoreOperation("no matching pks")},
			},
		}).Once()
		wal.EXPECT().AppendMessages(mock.Anything, mock.Anything, mock.Anything).Return(streaming.AppendResponses{
			Responses: []streaming.AppendResponse{
				{Error: merr.WrapErrServiceRateLimit(0, "reach the limit")},
				{Error: status.NewIgnoreOperation("no matching pks")},
			},
		}).Once()

		task := newTestDeleteTaskForWaves(vChannels2, keys2, 1000)
		err := task.Execute(t.Context())
		require.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrServiceWriteOutcomeUnknown)
		assert.False(t, merr.IsRetryableErr(err))
		assert.Zero(t, task.count)
		assert.Zero(t, task.sessionTS)
	})

	t.Run("all-partitions delete all-ignored allocates fresh post-append TSO", func(t *testing.T) {
		paramtable.Get().QuotaConfig.MaxDeleteSize.SwapTempValue("-1")
		wal := mock_streaming.NewMockWALAccesser(t)
		streaming.SetWALForTest(wal)

		wal.EXPECT().AppendMessages(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(
			func(ctx context.Context, msgs ...message.MutableMessage) streaming.AppendResponses {
				require.Len(t, msgs, 2)
				for _, m := range msgs {
					body, err := message.MustAsMutableDeleteMessageV1(m).Body(ctx)
					require.NoError(t, err)
					assert.Equal(t, common.AllPartitionsID, body.GetPartitionID())
				}
				return streaming.AppendResponses{
					Responses: []streaming.AppendResponse{
						{Error: status.NewIgnoreOperation("no matching pks")},
						{Error: status.NewIgnoreOperation("no matching pks")},
					},
				}
			},
		).Once()

		tso := &stubTsoAllocator{alloc: func(context.Context) (Timestamp, error) {
			return 2500, nil
		}}
		task := newTestDeleteTaskForWaves(vChannels2, keys2, 1000)
		task.partitionID = common.AllPartitionsID
		task.req.PartitionName = ""
		task.tsoAllocator = tso
		require.NoError(t, task.Execute(t.Context()))
		assert.Equal(t, int64(4), task.count)
		assert.Equal(t, 1, tso.calls)
		assert.Equal(t, uint64(2500), task.sessionTS)
	})
}

func TestUnwrapStreamingDeleteError(t *testing.T) {
	msgs := []message.MutableMessage{testDeleteMutableMsg("v0"), testDeleteMutableMsg("v1")}

	t.Run("all vchannels ignored returns hasIgnored=true, nil error, and MaxTimeTick is 0", func(t *testing.T) {
		ignored := errors.Mark(status.NewIgnoreOperation("no matching pks"), errors.New("ignored sentinel"))
		resp := streaming.AppendResponses{
			Responses: []streaming.AppendResponse{
				{Error: ignored},
				{Error: status.NewIgnoreOperation("no matching pks")},
			},
		}
		hasIgnored, err := unwrapStreamingDeleteError(resp, msgs)
		require.NoError(t, err)
		assert.True(t, hasIgnored)
		assert.Equal(t, uint64(0), resp.MaxTimeTick())
	})

	t.Run("mixed success and ignored returns hasIgnored=true, nil error, and keeps MaxTimeTick", func(t *testing.T) {
		resp := streaming.AppendResponses{
			Responses: []streaming.AppendResponse{
				{AppendResult: &types.AppendResult{TimeTick: 200}},
				{Error: status.NewIgnoreOperation("no matching pks")},
			},
		}
		hasIgnored, err := unwrapStreamingDeleteError(resp, msgs)
		require.NoError(t, err)
		assert.True(t, hasIgnored)
		assert.Equal(t, uint64(200), resp.MaxTimeTick())
	})

	t.Run("no ignored returns hasIgnored=false and nil error", func(t *testing.T) {
		resp := streaming.AppendResponses{
			Responses: []streaming.AppendResponse{
				{AppendResult: &types.AppendResult{TimeTick: 200}},
				{AppendResult: &types.AppendResult{TimeTick: 250}},
			},
		}
		hasIgnored, err := unwrapStreamingDeleteError(resp, msgs)
		require.NoError(t, err)
		assert.False(t, hasIgnored)
	})

	t.Run("mixed ignored and unknown outcome preserves exact vchannel index", func(t *testing.T) {
		unknownErr := status.MarkAppendOutcomeUnknown(errors.New("timeout"))
		resp := streaming.AppendResponses{
			Responses: []streaming.AppendResponse{
				{Error: status.NewIgnoreOperation("no matching pks")},
				{Error: unknownErr},
			},
		}
		hasIgnored, err := unwrapStreamingDeleteError(resp, msgs)
		assert.True(t, hasIgnored)
		require.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrServiceWriteOutcomeUnknown)
		assert.Contains(t, err.Error(), "vchannel=v1")
	})

	t.Run("mixed unrecoverable error and ignored surfaces unrecoverable error", func(t *testing.T) {
		unrec := status.NewUnrecoverableError("txn single-partition delete unsupported")
		resp := streaming.AppendResponses{
			Responses: []streaming.AppendResponse{
				{Error: unrec},
				{Error: status.NewIgnoreOperation("no matching pks")},
			},
		}
		hasIgnored, err := unwrapStreamingDeleteError(resp, msgs)
		assert.True(t, hasIgnored)
		require.Error(t, err)
		assert.True(t, status.AsStreamingError(err).IsUnrecoverable())
	})
}

// Exercise the production splitter with one logical Delete on one channel.
// Compare each failed attempt to the successful packing of the same keys, so
// skipping, replaying or reordering a key cannot hide behind a row count.
func TestDeleteSingleChannelPKWaves(t *testing.T) {
	paramtable.Init()
	const ts = 470000000000000000
	const channel = "vchan-0"
	limit := &paramtable.Get().QuotaConfig.MaxDeleteSize
	oldWAL := streaming.WAL()
	t.Cleanup(func() {
		streaming.SetWALForTest(oldWAL)
	})
	// Each row adds an 8-byte INT64 or a 1027-byte encoded string plus a
	// 9-byte timestamp. With 64 rows, the 256 B and 4096 B limits force
	// multiple waves even before accounting for the fixed request fields.
	var ints []int64
	var longKeys []string
	for i := range 64 {
		ints = append(ints, (1<<50)+int64(i))
		longKeys = append(longKeys, fmt.Sprintf("%01024d", i))
	}
	for _, tc := range []struct {
		name string
		keys *schemapb.IDs
		size int
	}{
		{"int64", &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: ints}}}, 256},
		{"varchar", &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: longKeys}}}, 4096},
	} {
		t.Run(tc.name, func(t *testing.T) {
			previous := limit.SwapTempValue(strconv.Itoa(tc.size))
			t.Cleanup(func() { limit.SwapTempValue(previous) })
			execute := func(t *testing.T, failAt int) ([][]any, error) {
				t.Helper()
				wal := mock_streaming.NewMockWALAccesser(t)
				streaming.SetWALForTest(wal)
				var waves [][]any
				next := 0
				wal.EXPECT().AppendMessages(mock.Anything, mock.Anything).RunAndReturn(
					func(ctx context.Context, msgs ...message.MutableMessage) streaming.AppendResponses {
						require.Len(t, msgs, 1)
						require.Equal(t, channel, msgs[0].VChannel())
						msg := message.MustAsMutableDeleteMessageV1(msgs[0])
						body, err := msg.Body(ctx)
						require.NoError(t, err)
						require.LessOrEqual(t, proto.Size(body), tc.size)
						n := typeutil.GetSizeOfIDs(body.PrimaryKeys)
						require.Positive(t, n)
						require.EqualValues(t, n, msg.Header().Rows)
						require.Len(t, body.Timestamps, n)
						// Every non-final wave must be the largest prefix that fits.
						next += n
						if next < typeutil.GetSizeOfIDs(tc.keys) {
							extended := proto.Clone(body).(*msgpb.DeleteRequest)
							typeutil.AppendPKs(extended.PrimaryKeys, typeutil.GetPK(tc.keys, int64(next)))
							extended.NumRows++
							extended.Timestamps = append(extended.Timestamps, ts)
							require.Greater(t, proto.Size(extended), tc.size, "wave %d could fit key %d", len(waves)+1, next)
						}
						keys := make([]any, n)
						for i := range keys {
							require.EqualValues(t, ts, body.Timestamps[i])
							keys[i] = typeutil.GetPK(body.PrimaryKeys, int64(i))
						}
						waves = append(waves, keys)
						r := streaming.AppendResponse{AppendResult: &types.AppendResult{TimeTick: ts + uint64(len(waves))}}
						if len(waves)-1 == failAt {
							r = streaming.AppendResponse{Error: merr.WrapErrServiceRateLimit(0, "injected rate limit")}
						}
						return streaming.AppendResponses{Responses: []streaming.AppendResponse{r}}
					})
				task := newTestDeleteTaskForWaves([]string{channel}, tc.keys, ts)
				err := task.Execute(t.Context())
				if err != nil {
					require.Zero(t, task.count)
					require.Zero(t, task.sessionTS)
				} else {
					require.EqualValues(t, typeutil.GetSizeOfIDs(tc.keys), task.count)
					require.Equal(t, ts+uint64(len(waves)), task.sessionTS)
				}
				return waves, err
			}
			complete, err := execute(t, -1)
			require.NoError(t, err)
			require.GreaterOrEqual(t, len(complete), 3)
			var all []any
			for _, wave := range complete {
				all = append(all, wave...)
			}
			require.Len(t, all, typeutil.GetSizeOfIDs(tc.keys))
			for i, key := range all {
				require.Equal(t, typeutil.GetPK(tc.keys, int64(i)), key)
			}
			t.Run("first append rejected", func(t *testing.T) {
				waves, err := execute(t, 0)
				require.ErrorIs(t, err, merr.ErrServiceRateLimit)
				require.Equal(t, complete[:1], waves)
			})
			t.Run("second append rejected", func(t *testing.T) {
				waves, err := execute(t, 1)
				require.ErrorIs(t, err, merr.ErrServiceWriteOutcomeUnknown)
				require.False(t, merr.IsRetryableErr(err))
				require.Equal(t, complete[:2], waves)
			})
		})
	}
}

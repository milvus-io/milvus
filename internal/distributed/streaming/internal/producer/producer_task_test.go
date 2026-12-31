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

package producer

import (
	"cmp"
	"context"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bytedance/mockey"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"golang.org/x/time/rate"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/mocks/streamingnode/client/handler/mock_producer"
	"github.com/milvus-io/milvus/internal/streamingnode/client/handler"
	"github.com/milvus-io/milvus/internal/streamingnode/client/handler/producer"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	upsertfixture "github.com/milvus-io/milvus/pkg/v3/streaming/util/message/testutils"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/ratelimit"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/walimplstest"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestBatchCommitProduce(t *testing.T) {
	t.Run("EmptyTasks", func(t *testing.T) {
		resp := BatchCommitProduce(context.Background())
		assert.Equal(t, 0, len(resp.Responses))
	})

	t.Run("SingleTask_Success", func(t *testing.T) {
		p := mock_producer.NewMockProducer(t)
		p.EXPECT().Append(mock.Anything, mock.Anything).Return(&types.AppendResult{}, nil)
		p.EXPECT().Available().Return(make(chan struct{})).Maybe()
		p.EXPECT().IsAvailable().Return(true).Maybe()
		p.EXPECT().Close().Return().Maybe()

		rp := NewResumableProducer(func(ctx context.Context, opts *handler.ProducerOptions) (producer.Producer, error) {
			return p, nil
		}, &ProducerOptions{PChannel: "test"})
		defer rp.Close()

		msg := createRealInsertMessage(t, "test-v")

		task, err := rp.BeginProduce(t.Context(), msg)
		require.NoError(t, err)

		resp := BatchCommitProduce(context.Background(), task)
		assert.Equal(t, 1, len(resp.Responses))
		assert.NoError(t, resp.UnwrapFirstError())
	})

	t.Run("MultipleTasks_Success", func(t *testing.T) {
		p := mock_producer.NewMockProducer(t)
		p.EXPECT().Append(mock.Anything, mock.Anything).Return(&types.AppendResult{}, nil).Twice()
		p.EXPECT().Available().Return(make(chan struct{})).Maybe()
		p.EXPECT().IsAvailable().Return(true).Maybe()
		p.EXPECT().Close().Return().Maybe()

		rp := NewResumableProducer(func(ctx context.Context, opts *handler.ProducerOptions) (producer.Producer, error) {
			return p, nil
		}, &ProducerOptions{PChannel: "test"})
		defer rp.Close()

		msg1 := createRealInsertMessage(t, "test-v")
		msg2 := createRealInsertMessage(t, "test-v")

		task1, err := rp.BeginProduce(t.Context(), msg1)
		require.NoError(t, err)
		task2, err := rp.BeginProduce(t.Context(), msg2)
		require.NoError(t, err)

		resp := BatchCommitProduce(context.Background(), task1, task2)
		assert.Equal(t, 2, len(resp.Responses))
		assert.NoError(t, resp.UnwrapFirstError())
	})

	t.Run("SingleTask_CommitError", func(t *testing.T) {
		p := mock_producer.NewMockProducer(t)
		p.EXPECT().Append(mock.Anything, mock.Anything).Return(nil, status.NewUnrecoverableError("unrecoverable"))
		p.EXPECT().Available().Return(make(chan struct{})).Maybe()
		p.EXPECT().IsAvailable().Return(true).Maybe()
		p.EXPECT().Close().Return().Maybe()

		rp := NewResumableProducer(func(ctx context.Context, opts *handler.ProducerOptions) (producer.Producer, error) {
			return p, nil
		}, &ProducerOptions{PChannel: "test"})
		defer rp.Close()

		msg := createRealInsertMessage(t, "test-v")

		task, err := rp.BeginProduce(t.Context(), msg)
		require.NoError(t, err)

		resp := BatchCommitProduce(context.Background(), task)
		assert.Equal(t, 1, len(resp.Responses))
		assert.Error(t, resp.UnwrapFirstError())
	})
}

func testReservation(r *rate.Reservation) *produceReservation {
	return &produceReservation{reservations: []*rate.Reservation{r}}
}

func TestWaitForReservationOK(t *testing.T) {
	t.Run("Immediate", func(t *testing.T) {
		limiter := rate.NewLimiter(rate.Inf, 100)
		res := limiter.ReserveN(time.Now(), 10)
		task := &ProduceGuard{r: testReservation(res)}
		err := waitForReservationOK(context.Background(), &ProduceGuard{}, task)
		assert.NoError(t, err)
	})

	t.Run("WithDelay", func(t *testing.T) {
		p := &ResumableProducer{opts: &ProducerOptions{PChannel: "test"}}
		synctest.Test(t, func(t *testing.T) {
			start := time.Now()
			limiter := rate.NewLimiter(10, 10)
			require.True(t, limiter.AllowN(start, 10))
			first := &ProduceGuard{producer: p, r: testReservation(limiter.ReserveN(start, 5))}
			second := &ProduceGuard{producer: p, r: testReservation(limiter.ReserveN(start, 5))}
			require.NoError(t, waitForReservationOK(t.Context(), second, first))
			require.Equal(t, time.Second, time.Since(start))
		})
	})

	t.Run("ContextCanceled", func(t *testing.T) {
		limiter := rate.NewLimiter(1, 1)
		limiter.ReserveN(time.Now(), 1)
		res := limiter.ReserveN(time.Now(), 1)
		task := &ProduceGuard{r: testReservation(res)}

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		err := waitForReservationOK(ctx, task)
		assert.Error(t, err)
		assert.Equal(t, context.Canceled, err)
	})
}

func TestProduceGuard_Cancel(t *testing.T) {
	limiter := rate.NewLimiter(1, 1)
	res := limiter.ReserveN(time.Now(), 1)
	task := &ProduceGuard{r: testReservation(res)}
	task.Cancel()
}

func TestProduceGuard_Commit_NoMessages(t *testing.T) {
	task := &ProduceGuard{msgs: []message.MutableMessage{}}
	assert.Panics(t, func() {
		task.commit(context.Background())
	})
}

func TestProduceGuardCommitPartialUpdateMultiMessageUsesTxn(t *testing.T) {
	rp := &ResumableProducer{opts: &ProducerOptions{PChannel: "p1"}}

	first := createRealPartialUpdateUpsertMessage(t, "test-v")
	second := createRealPartialUpdateUpsertMessage(t, "test-v")

	var (
		mu           sync.Mutex
		seen         []message.MessageType
		bodyTxns     []*message.TxnContext
		commitMsg    message.MutableMessage
		beginTxnCtx  = &message.TxnContext{TxnID: 1, Keepalive: time.Second}
		producePatch = mockey.Mock((*ResumableProducer).produceInternal).To(
			func(_ *ResumableProducer, _ context.Context, m message.MutableMessage) (*types.AppendResult, error) {
				mu.Lock()
				defer mu.Unlock()

				seen = append(seen, m.MessageType())
				switch m.MessageType() {
				case message.MessageTypeBeginTxn:
					return &types.AppendResult{TxnCtx: beginTxnCtx}, nil
				case message.MessageTypeUpsert:
					bodyTxns = append(bodyTxns, m.TxnContext())
					return &types.AppendResult{TxnCtx: m.TxnContext()}, nil
				case message.MessageTypeCommitTxn:
					commitMsg = m
					return &types.AppendResult{TxnCtx: m.TxnContext()}, nil
				default:
					return &types.AppendResult{}, nil
				}
			}).Build()
	)
	defer producePatch.UnPatch()

	guard := &ProduceGuard{producer: rp, msgs: []message.MutableMessage{first, second}}
	result, err := guard.commit(context.Background())
	require.NoError(t, err)
	require.NotNil(t, result)
	assert.Equal(t, []message.MessageType{
		message.MessageTypeBeginTxn,
		message.MessageTypeUpsert,
		message.MessageTypeUpsert,
		message.MessageTypeCommitTxn,
	}, seen)
	require.Len(t, bodyTxns, 2)
	for _, bodyTxn := range bodyTxns {
		require.NotNil(t, bodyTxn)
		assert.Equal(t, beginTxnCtx.TxnID, bodyTxn.TxnID)
	}
	require.NotNil(t, commitMsg)
	require.True(t, message.HasPartialUpdateCAS(commitMsg))
	marker, ok := commitMsg.Properties().Get("_puc")
	require.True(t, ok)
	require.Empty(t, marker)
}

func TestProduceGuardPartialUpdateTxnExpiredReturnsCASRetry(t *testing.T) {
	msg := createRealPartialUpdateUpsertMessage(t, "test-v")
	guard := &ProduceGuard{
		producer: &ResumableProducer{opts: &ProducerOptions{PChannel: "p1"}},
		msgs:     []message.MutableMessage{msg},
	}

	attempts := 0
	m := mockey.Mock((*ProduceGuard).produceWithTxnOnce).To(
		func(*ProduceGuard, context.Context, ...message.MutableMessage) (*types.AppendResult, error) {
			attempts++
			if attempts == 1 {
				return nil, status.NewTransactionExpired("expired")
			}
			return &types.AppendResult{}, nil
		},
	).Build()
	defer m.UnPatch()

	_, err := guard.produceTxn(context.Background(), msg)

	require.Error(t, err)
	require.True(t, status.AsStreamingError(err).IsPartialUpdateRetryableCAS())
	require.Equal(t, 1, attempts)
}

func TestProduceTxnExpiredBackoff(t *testing.T) {
	p := &ResumableProducer{opts: &ProducerOptions{PChannel: t.Name()}, rateLimiter: newProduceRateLimiter(t.Name())}
	guard, err := p.BeginProduce(t.Context(), createRealInsertMessage(t, "v"), createRealInsertMessage(t, "v"))
	require.NoError(t, err)
	labels := []string{paramtable.GetStringNodeID(), p.opts.PChannel}
	retries := metrics.StreamingServiceClientProduceTxnExpiredRetryTotal.WithLabelValues(labels...)
	bytes := metrics.StreamingServiceClientProduceTxnExpiredRetryBytes.WithLabelValues(labels...)
	initialRetries, initialBytes := testutil.ToFloat64(retries), testutil.ToFloat64(bytes)

	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = guard.commit(canceled)
	require.ErrorIs(t, err, context.Canceled)

	synctest.Test(t, func(t *testing.T) {
		const expirations = 12
		var attempts []time.Time
		patch := mockey.Mock((*ProduceGuard).produceWithTxnOnce).To(
			func(*ProduceGuard, context.Context, ...message.MutableMessage) (*types.AppendResult, error) {
				attempts = append(attempts, time.Now())
				if len(attempts) <= expirations {
					return nil, status.NewTransactionExpired("expired")
				}
				return &types.AppendResult{}, nil
			}).Build()
		defer patch.UnPatch()

		_, err := guard.commit(t.Context())
		require.NoError(t, err)
		require.Len(t, attempts, expirations+1)
		interval := 100 * time.Millisecond
		for i := range expirations {
			delay := attempts[i+1].Sub(attempts[i])
			require.GreaterOrEqual(t, delay, interval/2)
			require.LessOrEqual(t, delay, interval+interval/2)
			interval = min(interval+interval/2, 5*time.Second)
		}
		require.EqualValues(t, expirations, testutil.ToFloat64(retries)-initialRetries)
		size := guard.msgs[0].EstimateSize() + guard.msgs[1].EstimateSize()
		require.EqualValues(t, expirations*size, testutil.ToFloat64(bytes)-initialBytes)
	})
}

func TestProduceTxnRetryAdmission(t *testing.T) {
	for _, tc := range []struct {
		name    string
		timeout time.Duration
		reject  bool
		mixed   bool
		wantErr error
	}{
		{name: "slowdown"},
		{name: "cancel during backoff", timeout: 10 * time.Millisecond, wantErr: context.DeadlineExceeded},
		{name: "cancel during reservation", timeout: 250 * time.Millisecond, wantErr: context.DeadlineExceeded},
		{name: "reject during backoff", reject: true, wantErr: merr.ErrServiceRateLimit},
		{name: "mixed batch bypasses rejection", reject: true, mixed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rl := newProduceRateLimiter(t.Name())
			p := &ResumableProducer{opts: &ProducerOptions{PChannel: rl.channel}, rateLimiter: rl}
			msgs := []message.MutableMessage{createRealInsertMessage(t, "v"), createRealInsertMessage(t, "v")}
			if tc.mixed {
				msgs[1] = message.NewBeginTxnMessageBuilderV2().WithVChannel("v").
					WithHeader(&message.BeginTxnMessageHeader{}).WithBody(&message.BeginTxnMessageBody{}).MustBuildMutable()
			}
			guard, err := p.BeginProduce(t.Context(), msgs...)
			require.NoError(t, err)

			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), cmp.Or(tc.timeout, 2*time.Second))
				defer cancel()
				// Switch state after the first attempt. With a full bucket of
				// one message, the second message costs one additional second.
				attempts := 0
				patch := mockey.Mock((*ProduceGuard).produceWithTxnOnce).To(
					func(*ProduceGuard, context.Context, ...message.MutableMessage) (*types.AppendResult, error) {
						attempts++
						if attempts > 1 {
							return &types.AppendResult{}, nil
						}
						if tc.reject {
							time.AfterFunc(25*time.Millisecond, func() {
								rl.UpdateRateLimitState(ratelimit.RateLimitState{State: streamingpb.WALRateLimitState_WAL_RATE_LIMIT_STATE_REJECT})
							})
						} else {
							size := msgs[0].EstimateSize()
							rl.UpdateRateLimitState(ratelimit.RateLimitState{
								State: streamingpb.WALRateLimitState_WAL_RATE_LIMIT_STATE_SLOWDOWN, Rate: int64(size),
							})
							rl.limiter.SetBurst(size)
						}
						return nil, status.NewTransactionExpired("expired")
					}).Build()
				defer patch.UnPatch()

				start := time.Now()
				result, err := guard.commit(ctx)
				if tc.wantErr != nil {
					require.ErrorIs(t, err, tc.wantErr)
					require.Nil(t, result)
					require.Equal(t, 1, attempts)
				} else {
					require.NoError(t, err)
					require.Equal(t, 2, attempts)
				}
				if tc.timeout > 0 {
					require.Equal(t, tc.timeout, time.Since(start))
					require.Positive(t, rl.limiter.Tokens(), "no outstanding retry debt after cancellation")
					return
				}
				wait := time.Since(start)
				if !tc.reject {
					wait -= time.Second
				}
				require.GreaterOrEqual(t, wait, 50*time.Millisecond)
				require.LessOrEqual(t, wait, 150*time.Millisecond)
			})
		})
	}
}

func TestProduceGuardOrdinaryTxnExpiredReplaysWholeTransaction(t *testing.T) {
	for _, upsert := range []bool{false, true} {
		t.Run(fmt.Sprintf("upsert_%t", upsert), func(t *testing.T) {
			msgs := []message.MutableMessage{
				createRealInsertMessage(t, "test-v"),
				createRealInsertMessage(t, "test-v"),
			}
			if upsert {
				msgs[0] = message.NewUpsertMessageBuilderV2().WithVChannel("test-v").WithHeader(&message.UpsertMessageHeader{CollectionId: 1}).WithBody(upsertfixture.Body(&msgpb.InsertRequest{CollectionID: 1}, nil)).MustBuildMutable()
			}
			guard := &ProduceGuard{
				producer: &ResumableProducer{opts: &ProducerOptions{PChannel: "p1"}},
				msgs:     msgs,
			}

			var (
				mu        sync.Mutex
				beginIDs  []message.TxnID
				bodyCount = make(map[message.TxnID]int)
				commitIDs []message.TxnID
			)
			nextTxnID := message.TxnID(1)
			producePatch := mockey.Mock((*ResumableProducer).produceInternal).To(
				func(_ *ResumableProducer, _ context.Context, msg message.MutableMessage) (*types.AppendResult, error) {
					mu.Lock()
					defer mu.Unlock()

					switch msg.MessageType() {
					case message.MessageTypeBeginTxn:
						txnCtx := &message.TxnContext{TxnID: nextTxnID, Keepalive: time.Second}
						nextTxnID++
						beginIDs = append(beginIDs, txnCtx.TxnID)
						return &types.AppendResult{TxnCtx: txnCtx}, nil
					case message.MessageTypeCommitTxn:
						txnID := msg.TxnContext().TxnID
						commitIDs = append(commitIDs, txnID)
						if txnID == 1 {
							require.Equal(t, len(msgs)+1, bodyCount[txnID])
							return nil, status.NewTransactionExpired("body count mismatch after a resent body")
						}
						return &types.AppendResult{TxnCtx: msg.TxnContext()}, nil
					default:
						txnID := msg.TxnContext().TxnID
						if txnID == 1 && bodyCount[txnID] == 0 {
							bodyCount[txnID]++ // Simulate one body persisted twice after an acknowledgement was lost.
						}
						bodyCount[txnID]++
						return &types.AppendResult{TxnCtx: msg.TxnContext()}, nil
					}
				},
			).Build()
			defer producePatch.UnPatch()

			result, err := guard.produceTxn(context.Background(), msgs...)

			require.NoError(t, err)
			require.NotNil(t, result)
			require.Equal(t, []message.TxnID{1, 2}, beginIDs)
			require.Equal(t, []message.TxnID{1, 2}, commitIDs)
			require.Equal(t, len(msgs)+1, bodyCount[1])
			require.Equal(t, len(msgs), bodyCount[2])
		})
	}
}

func TestProduceGuardCommitExistingPartialUpdateTxnIsNotRewrapped(t *testing.T) {
	rp := &ResumableProducer{opts: &ProducerOptions{PChannel: "p1"}}
	txnCtx := message.TxnContext{TxnID: 7, Keepalive: time.Second}
	replicateHeader := &message.ReplicateHeader{
		ClusterID:              "primary",
		MessageID:              walimplstest.NewTestMessageID(10),
		LastConfirmedMessageID: walimplstest.NewTestMessageID(9),
		TimeTick:               100,
		VChannel:               "test-v",
	}

	for _, tc := range []struct {
		name      string
		replicate bool
	}{
		{name: "local transactional message"},
		{name: "replicated transactional message", replicate: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			msg := createRealPartialUpdateUpsertMessage(t, "test-v").WithTxnContext(txnCtx)
			if tc.replicate {
				msg = msg.WithReplicateHeader(replicateHeader)
			}

			var seen []message.MutableMessage
			producePatch := mockey.Mock((*ResumableProducer).produceInternal).To(
				func(_ *ResumableProducer, _ context.Context, m message.MutableMessage) (*types.AppendResult, error) {
					seen = append(seen, m)
					if m.MessageType() == message.MessageTypeBeginTxn {
						return &types.AppendResult{TxnCtx: &message.TxnContext{TxnID: 99, Keepalive: time.Second}}, nil
					}
					return &types.AppendResult{TxnCtx: m.TxnContext()}, nil
				}).Build()
			defer producePatch.UnPatch()

			guard := &ProduceGuard{producer: rp, msgs: []message.MutableMessage{msg}}
			_, err := guard.commit(context.Background())
			require.NoError(t, err)
			require.Len(t, seen, 1)
			require.Equal(t, message.MessageTypeUpsert, seen[0].MessageType())
			require.Equal(t, txnCtx.TxnID, seen[0].TxnContext().TxnID)
			if tc.replicate {
				require.Equal(t, replicateHeader.ClusterID, seen[0].ReplicateHeader().ClusterID)
			} else {
				require.Nil(t, seen[0].ReplicateHeader())
			}
		})
	}
}

func TestProduceGuardCommitOrdinarySingleMessageAutoCommit(t *testing.T) {
	rp := &ResumableProducer{opts: &ProducerOptions{PChannel: "p1"}}
	msg := createRealInsertMessage(t, "test-v")

	var seen []message.MessageType
	producePatch := mockey.Mock((*ResumableProducer).produceInternal).To(
		func(_ *ResumableProducer, _ context.Context, m message.MutableMessage) (*types.AppendResult, error) {
			seen = append(seen, m.MessageType())
			return &types.AppendResult{}, nil
		}).Build()
	defer producePatch.UnPatch()

	guard := &ProduceGuard{producer: rp, msgs: []message.MutableMessage{msg}}
	result, err := guard.commit(context.Background())
	require.NoError(t, err)
	require.NotNil(t, result)
	assert.Equal(t, []message.MessageType{message.MessageTypeInsert}, seen)
}

func TestCommitTxnReturnsMarkerError(t *testing.T) {
	expected := status.NewUnrecoverableError("mark commit failed")
	patch := mockey.Mock(message.MarkPartialUpdateCASCommit).Return(expected).Build()
	defer patch.UnPatch()

	guard := &ProduceGuard{}
	result, err := guard.commitTxn(
		context.Background(),
		"test-v",
		&message.TxnContext{TxnID: 1},
		true,
		1,
	)
	require.Nil(t, result)
	require.ErrorIs(t, err, expected)
}

func TestBatchCommitProduce_ReservationError(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	limiter := rate.NewLimiter(1, 1)
	limiter.ReserveN(time.Now(), 1)
	res := limiter.ReserveN(time.Now(), 1)

	msg := createRealInsertMessage(t, "test-v")
	task := &ProduceGuard{r: testReservation(res), msgs: []message.MutableMessage{msg}}

	resp := BatchCommitProduce(ctx, task)
	assert.Equal(t, 1, len(resp.Responses))
	err := resp.UnwrapFirstError()
	assert.Error(t, err)
	assert.Equal(t, context.Canceled, err)
}

func TestProduceGuard_Commit_Txn(t *testing.T) {
	p := mock_producer.NewMockProducer(t)

	msg1 := createRealInsertMessage(t, "test-v")
	msg2 := createRealInsertMessage(t, "test-v")

	// 1. beginTxn
	p.EXPECT().Append(mock.Anything, mock.MatchedBy(func(m message.MutableMessage) bool {
		return m.MessageType() == message.MessageTypeBeginTxn
	})).Return(&types.AppendResult{TxnCtx: &message.TxnContext{}}, nil)

	// 2. appendTxnBody
	p.EXPECT().Append(mock.Anything, mock.MatchedBy(func(m message.MutableMessage) bool {
		return m.MessageType() != message.MessageTypeBeginTxn && m.MessageType() != message.MessageTypeCommitTxn
	})).Return(&types.AppendResult{}, nil).Twice()

	// 3. commitTxn
	p.EXPECT().Append(mock.Anything, mock.MatchedBy(func(m message.MutableMessage) bool {
		if m.MessageType() != message.MessageTypeCommitTxn {
			return false
		}
		return message.IdempotencyKeyOf(m) == "key-1"
	})).Return(&types.AppendResult{}, nil)
	p.EXPECT().Available().Return(make(chan struct{})).Maybe()
	p.EXPECT().IsAvailable().Return(true).Maybe()
	p.EXPECT().Close().Return().Maybe()

	rp := NewResumableProducer(func(ctx context.Context, opts *handler.ProducerOptions) (producer.Producer, error) {
		return p, nil
	}, &ProducerOptions{PChannel: "test"})
	defer rp.Close()

	task, err := rp.BeginProduceWithOptions(t.Context(), []message.MutableMessage{msg1, msg2}, ProduceOption{IdempotencyKey: "key-1"})
	require.NoError(t, err)

	resAppend, err := task.commit(context.Background())
	assert.NoError(t, err)
	assert.NotNil(t, resAppend)
}

func TestProduceGuard_Commit_SingleMessageKeepsProxyIdempotencyKey(t *testing.T) {
	// The proxy single-sources the idempotency key of a single insert onto the
	// message property. The producer must not stamp it again on the autocommit
	// path: only the commit-txn message it synthesizes itself needs the key.
	p := mock_producer.NewMockProducer(t)
	msg := createRealInsertMessage(t, "test-v")
	require.Empty(t, message.IdempotencyKeyOf(msg))

	p.EXPECT().Append(mock.Anything, mock.MatchedBy(func(m message.MutableMessage) bool {
		return m.MessageType() == message.MessageTypeInsert && message.IdempotencyKeyOf(m) == ""
	})).Return(&types.AppendResult{}, nil)
	p.EXPECT().Available().Return(make(chan struct{})).Maybe()
	p.EXPECT().IsAvailable().Return(true).Maybe()
	p.EXPECT().Close().Return().Maybe()

	rp := NewResumableProducer(func(ctx context.Context, opts *handler.ProducerOptions) (producer.Producer, error) {
		return p, nil
	}, &ProducerOptions{PChannel: "test"})
	defer rp.Close()

	task, err := rp.BeginProduceWithOptions(t.Context(), []message.MutableMessage{msg}, ProduceOption{IdempotencyKey: "key-1"})
	require.NoError(t, err)

	resAppend, err := task.commit(context.Background())
	assert.NoError(t, err)
	assert.NotNil(t, resAppend)
}

func TestIdempotencyKeyFromProduceOptions(t *testing.T) {
	assert.Empty(t, idempotencyKeyFromProduceOptions())
	assert.Empty(t, idempotencyKeyFromProduceOptions(ProduceOption{}))
	assert.Equal(t, "key-1", idempotencyKeyFromProduceOptions(ProduceOption{IdempotencyKey: "key-1"}))
	// The last non-empty option wins.
	assert.Equal(t, "key-2", idempotencyKeyFromProduceOptions(
		ProduceOption{IdempotencyKey: "key-1"},
		ProduceOption{IdempotencyKey: "key-2"},
	))

	// An empty key must not materialize the property at all: a keyless commit txn
	// message must carry no idempotency property, not an empty-valued one.
	msg := message.NewCommitTxnMessageBuilderV2().
		WithVChannel("test-v").
		WithHeader(&message.CommitTxnMessageHeader{}).
		WithBody(&message.CommitTxnMessageBody{}).
		WithIdempotencyKey(message.IdempotencyKey(idempotencyKeyFromProduceOptions())).
		MustBuildMutable()
	assert.Empty(t, message.IdempotencyKeyOf(msg))
	assert.NotContains(t, msg.Properties().ToRawMap(), "_ik")
}

func TestProduceGuard_Commit_TxnExpiredRetry(t *testing.T) {
	p := mock_producer.NewMockProducer(t)

	msg1 := createRealInsertMessage(t, "test-v")

	// First attempt fails with TxnExpired
	p.EXPECT().Append(mock.Anything, mock.Anything).Return(nil, status.NewTransactionExpired("expired"))
	p.EXPECT().Available().Return(make(chan struct{})).Maybe()
	p.EXPECT().IsAvailable().Return(true).Maybe()
	p.EXPECT().Close().Return().Maybe()

	rp := NewResumableProducer(func(ctx context.Context, opts *handler.ProducerOptions) (producer.Producer, error) {
		return p, nil
	}, &ProducerOptions{PChannel: "test"})
	defer rp.Close()

	task, err := rp.BeginProduce(t.Context(), msg1, msg1)
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	_, err = task.commit(ctx)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
}

func TestProduceGuard_Commit_Error(t *testing.T) {
	p := mock_producer.NewMockProducer(t)
	p.EXPECT().Append(mock.Anything, mock.Anything).Return(nil, status.NewUnrecoverableError("unrecoverable"))
	p.EXPECT().Available().Return(make(chan struct{})).Maybe()
	p.EXPECT().IsAvailable().Return(true).Maybe()
	p.EXPECT().Close().Return().Maybe()

	rp := NewResumableProducer(func(ctx context.Context, opts *handler.ProducerOptions) (producer.Producer, error) {
		return p, nil
	}, &ProducerOptions{PChannel: "test"})
	defer rp.Close()

	msg1 := createRealInsertMessage(t, "test-v")

	task, err := rp.BeginProduce(t.Context(), msg1)
	require.NoError(t, err)

	resAppend, err := task.commit(context.Background())
	assert.Error(t, err)
	assert.Nil(t, resAppend)
}

func validProducerPartialUpdateCAS() *messagespb.PartialUpdateCAS {
	return &messagespb.PartialUpdateCAS{
		ReadTs:               100,
		ObservedPchannelTerm: 2,
	}
}

func createRealPartialUpdateUpsertMessage(t *testing.T, vchannel string) message.MutableMessage {
	t.Helper()
	builder := message.NewUpsertMessageBuilderV2().
		WithHeader(&message.UpsertMessageHeader{CollectionId: 1}).
		WithBody(&message.UpsertMessageBody{}).
		WithVChannel(vchannel)
	require.NoError(t, builder.AddPartialUpdateCAS(validProducerPartialUpdateCAS()))
	return builder.MustBuildMutable()
}
